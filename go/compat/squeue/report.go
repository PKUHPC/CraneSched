// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package squeue

import (
	"io"
	"math"
	"strings"
	"syscall"

	"github.com/PKUHPC/CraneSched/go/compat/protocol/v45"
	"github.com/PKUHPC/CraneSched/go/compat/utils"
	pb "github.com/PKUHPC/CraneSched/go/generated/protos"
	"github.com/PKUHPC/CraneSched/go/internal/util"
	"github.com/tidwall/gjson"
	"golang.org/x/sys/unix"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func (o *options) writeReport(out io.Writer, s utils.DataParserOptions, argv []string, rows []row) error {
	if s.SpecOnly {
		switch {
		case o.steps:
			return utils.WriteSchema[v45.QueueStepsResponse](out, o.serializer, o.encoding)
		case o.onlyState:
			return utils.WriteSchema[v45.QueueStatesResponse](out, o.serializer, o.encoding)
		default:
			return utils.WriteSchema[v45.QueueResponse](out, o.serializer, o.encoding)
		}
	}
	meta := v45.NewMeta(argv, s.Plugin, o.clusterName)
	if o.steps {
		response := v45.QueueStepsResponse{Meta: meta}
		if len(rows) == 0 {
			response.Warnings = []v45.Warning{{Description: "Zero steps to dump"}}
		}
		for _, r := range rows {
			response.Steps = append(response.Steps, stepReport(r, o))
		}
		return utils.WriteReport(out, response, o.serializer, o.encoding, s.Complex)
	}
	if !o.onlyState {
		response := v45.QueueResponse{Meta: meta}
		if len(rows) == 0 {
			response.Warnings = []v45.Warning{{Description: "Zero jobs to dump"}}
		}
		for _, r := range rows {
			response.Jobs = append(response.Jobs, jobReport(r, o))
		}
		return utils.WriteReport(out, response, o.serializer, o.encoding, s.Complex)
	}
	response := v45.QueueStatesResponse{Meta: meta}
	for _, r := range rows {
		state, err := r.value("State", o)
		if err != nil {
			return err
		}
		response.Jobs = append(response.Jobs, v45.QueueJobState{JobID: r.id(), State: []string{state}})
	}
	return utils.WriteReport(out, response, o.serializer, o.encoding, s.Complex)
}

func number32(n uint32) v45.Number[v45.Int32] { return v45.Numeric[v45.Int32](uint64(n), false, false) }
func optional32(n *uint32) *v45.Number[v45.Int32] {
	if n == nil {
		return nil
	}
	return new(number32(*n))
}
func cpuNumber(n float64) *v45.Number[v45.Int32] {
	if n < 0 || n > math.MaxUint32 || math.Trunc(n) != n {
		return nil
	}
	return new(number32(uint32(n)))
}
func timestamp(t *timestamppb.Timestamp) *v45.Number[uint64] {
	if instant, ok := util.ParseCraneTimestamp(t); ok {
		return new(v45.Numeric[uint64](uint64(instant.Unix()), false, false))
	}
	return nil
}
func timeLimit(t *durationpb.Duration) v45.Number[v45.Int32] {
	if t == nil {
		return v45.Number[v45.Int32]{}
	}
	return v45.Numeric[v45.Int32](uint64(max(0, t.Seconds)+59)/60, false, t.Seconds >= util.MaxJobTimeLimit)
}

func (r row) reportPath(field string) (raw string, expanded *string) {
	raw, _ = r.ioPath(field, false)
	if value, ok := r.ioPath(field, true); ok {
		expanded = &value
	}
	return raw, expanded
}

func jobReport(r row, o *options) v45.QueueJob {
	j := r.job
	state, _ := r.value("State", o)
	reason, _ := r.value("Reason", o)
	group, _ := r.value("GroupName", o)
	result := v45.QueueJob{
		Account:                 j.Account,
		AllocatingNode:          j.SubmitHostname,
		BatchFlag:               j.Type == pb.JobType_Batch,
		Cluster:                 o.clusterName,
		Comment:                 gjson.Get(j.ExtraAttr, "comment").String(),
		EndTime:                 timestamp(j.EndTime),
		ExcludedNodes:           utils.CompressHosts(j.ExcludeNodes),
		GroupID:                 v45.Int32(j.Gid),
		GroupName:               group,
		JobID:                   v45.Int32(j.JobId),
		JobState:                []string{state},
		Name:                    j.Name,
		Nodes:                   j.GetCranedList(),
		NodeCount:               number32(j.NodeNum),
		Tasks:                   optional32(j.Ntasks),
		Partition:               j.Partition,
		Hold:                    j.Held,
		Priority:                number32(j.Priority),
		QoS:                     j.Qos,
		RequiredNodes:           utils.CompressHosts(j.ReqNodes),
		Requeue:                 j.RequeueEligible,
		RestartCnt:              v45.Int32(j.RequeueCount),
		ResvName:                j.Reservation,
		ScheduledNodes:          utils.CompressHosts(j.ScheduledNodes),
		StartTime:               timestamp(j.StartTime),
		StateReason:             reason,
		SubmitTime:              timestamp(j.SubmitTime),
		SubmitLine:              j.CmdLine,
		TimeLimit:               timeLimit(j.TimeLimit),
		UserID:                  v45.Int32(j.Uid),
		UserName:                j.Username,
		Wckey:                   strings.TrimPrefix(j.Wckey, "*"),
		CurrentWorkingDirectory: j.Cwd,
		ArrayJobID:              number32(0),
		ArrayMaxTasks:           number32(j.GetArraySpec().GetMaxConcurrent()),
	}
	if tres, ok := r.taskTRES(); ok {
		result.TRESPerTask = new(tres)
	}
	result.MaxCPUs = number32(0) // No separate CPU ceiling in Crane.
	if size := j.SubmittedSize; size != nil {
		result.TasksPerNode = new(number32(size.TasksPerNode))
	}
	result.MaxNodes = optional32(r.maxNodes())
	if deadline := timestamp(j.DeadlineTime); deadline != nil {
		result.Deadline = *deadline
	} else {
		result.Deadline = v45.Numeric[uint64](0, false, false)
	}
	result.ExitCode = reportExit(r.waitStatus("exit_code"))
	result.DerivedExitCode = reportExit(r.waitStatus("DerivedEC"))
	if j.Type == pb.JobType_Batch {
		result.Command = j.ScriptPath
	} else {
		result.Command = new(j.CmdLine)
	}
	if j.ArrayTask != nil {
		result.ArrayJobID = number32(j.ArrayTask.ArrayJobId)
		result.ArrayTaskID = number32(j.ArrayTask.TaskId)
	}
	if j.ArraySpec != nil {
		result.ArrayJobID = number32(j.JobId)
		result.ArrayTaskString = arrayRange(j.ArraySpec)
	}
	if r.task != nil {
		result.ArrayTaskID = number32(*r.task)
		result.ArrayTaskString = ""
	}
	if r.selection != "" {
		result.ArrayTaskString = r.selection
	}
	if len(j.ExecutionNode) > 0 {
		result.BatchHost = j.ExecutionNode[0]
	}
	result.Licenses = requestedLicenses(j.RequestedLicenses)
	result.LicensesAllocated = allocatedLicenses(j)
	if len(j.DependencyStatus.GetPending()) > 0 {
		result.Dependency, _ = r.value("Dependency", o)
	}
	result.StandardInput, result.StdinExpanded = r.reportPath("StdIn")
	result.StandardOutput, result.StdoutExpanded = r.reportPath("StdOut")
	result.StandardError, result.StderrExpanded = r.reportPath("StdErr")
	if rv := j.ReqTotalResView; rv != nil {
		result.TRESReqStr = new(resourceTRES(rv, j.NodeNum, true))
		if j.NodeNum != 0 {
			result.MinimumCPUsPerNode = cpuNumber(rv.CpuCount / float64(j.NodeNum))
		}
		if j.CpusPerTask != nil {
			result.CPUsPerTask = cpuNumber(*j.CpusPerTask)
		} else if j.GetNtasks() > 0 {
			result.CPUsPerTask = cpuNumber(rv.CpuCount / float64(j.GetNtasks()))
		}
		if j.MemoryPerCpu != nil {
			result.MemoryPerCPU = new(v45.Numeric[uint64](*j.MemoryPerCpu>>20, false, false))
			result.MemoryPerNode = new(v45.Number[uint64]{})
		} else if j.NodeNum != 0 {
			result.MemoryPerNode = new(v45.Numeric[uint64](rv.MemoryBytes/uint64(j.NodeNum)>>20, false, false))
			result.MemoryPerCPU = new(v45.Number[uint64]{})
		}
	}
	rv := j.AllocatedResView
	if j.Status == pb.JobStatus_Pending {
		rv = j.ReqTotalResView
	}
	if rv != nil {
		result.CPUs = cpuNumber(rv.CpuCount)
		result.BillableTRES = new(v45.Number[float64]{Set: true, Number: rv.CpuCount})
	}
	if j.Status != pb.JobStatus_Pending && j.AllocatedResView != nil {
		result.TRESAllocStr = new(resourceTRES(j.AllocatedResView, j.NodeNum, true))
	}
	result.TRESPerNode = strings.Join(gresParts(j.GresPerNode, ":"), ",")
	return result
}

func reportExit(status *uint32) *v45.QueueJobDerivedExitCode {
	if status == nil {
		return nil
	}
	exit := &v45.QueueJobDerivedExitCode{}
	if sig := *status & 127; sig != 0 {
		exit.Status = []string{"SIGNALED"}
		name := strings.TrimPrefix(unix.SignalName(syscall.Signal(sig)), "SIG")
		switch name {
		case "HUP", "INT", "QUIT", "ABRT", "KILL", "ALRM", "TERM", "CHLD", "USR1", "USR2", "PIPE", "URG", "CONT", "STOP", "TSTP", "TTIN", "TTOU", "XCPU":
		default:
			name = num(sig)
		}
		exit.Signal = v45.QueueJobDerivedExitCodeSignal{ID: number32(sig), Name: name}
		return exit
	}
	code := *status >> 8
	exit.Status = []string{"SUCCESS"}
	if code != 0 {
		exit.Status = []string{"ERROR"}
	}
	exit.ReturnCode = number32(code)
	return exit
}

func stepReport(r row, o *options) v45.QueueStep {
	j, s := r.job, r.step
	name, _ := r.value("StepName", o)
	state, _ := r.value("StepState", o)
	result := v45.QueueStep{
		Cluster:   o.clusterName,
		Name:      name,
		Nodes:     s.CranedList,
		Partition: j.Partition,
		State:     []string{state},
		ID:        r.stepID(),
		User:      r.userName(),
	}
	if a := j.ArrayTask; a != nil {
		result.Array = v45.QueueStepArray{JobID: v45.Int32(a.ArrayJobId), TaskID: new(v45.Int32(a.TaskId))}
	}
	if s.Ntasks != nil {
		result.NumberTasks = new(v45.Int32(*s.Ntasks))
	}
	special := s.StepType == pb.StepType_DAEMON || s.StepType == pb.StepType_PRIMARY && j.Type == pb.JobType_Batch
	if rv := s.AllocatedResView; rv != nil && !special {
		if n := cpuNumber(rv.CpuCount); n != nil {
			result.NumberCPUs = new(n.Number)
		}
		result.TRES.Allocation = new(resourceTRES(rv, s.NodeNum, false))
	}
	if !special {
		gres := s.GresPerNode
		if gres == nil {
			gres = j.GresPerNode
		}
		result.TRES.Per.Node = strings.Join(gresParts(gres, ":"), ",")
	}
	if tres, ok := r.taskTRES(); ok {
		result.TRES.Per.Task = new(tres)
	}
	result.Time = v45.QueueStepTime{Running: v45.Numeric[uint64](uint64(max(0, s.ElapsedTime.GetSeconds())), s.ElapsedTime == nil, false), Start: timestamp(s.StartTime), Limit: timeLimit(s.TimeLimit)}
	if special {
		// Slurm exposes these synthetic steps without a separate submission or CPU allocation.
		result.SubmitLine = new("")
		result.NumberCPUs = new(v45.Int32(0))
		result.TRES.Allocation = new("")
		result.Time.Limit = v45.Numeric[v45.Int32](0, false, true)
	}
	result.Stdin, result.StdinExpanded = r.reportPath("StdIn")
	result.Stdout, result.StdoutExpanded = r.reportPath("StdOut")
	result.Stderr, result.StderrExpanded = r.reportPath("StdErr")
	return result
}
