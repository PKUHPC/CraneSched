// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package squeue

import (
	"cmp"
	"fmt"
	"maps"
	"math"
	"os/user"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/PKUHPC/CraneSched/go/compat/utils"
	pb "github.com/PKUHPC/CraneSched/go/generated/protos"
	"github.com/PKUHPC/CraneSched/go/internal/util"
	"github.com/tidwall/gjson"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type jobState struct {
	long, short string
	statuses    []pb.JobStatus
}

// Slurm's --helpstate order includes states Crane cannot represent.
var slurmStates = []jobState{
	{"PENDING", "PD", []pb.JobStatus{pb.JobStatus_Pending}},
	{"RUNNING", "R", []pb.JobStatus{pb.JobStatus_Running}},
	{"SUSPENDED", "S", []pb.JobStatus{pb.JobStatus_Suspended}},
	{"COMPLETED", "CD", []pb.JobStatus{pb.JobStatus_Completed}},
	{"CANCELLED", "CA", []pb.JobStatus{pb.JobStatus_Cancelled}},
	{"FAILED", "F", []pb.JobStatus{pb.JobStatus_Failed}},
	{"TIMEOUT", "TO", []pb.JobStatus{pb.JobStatus_ExceedTimeLimit}},
	{long: "NODE_FAIL"},
	{long: "PREEMPTED"},
	{long: "BOOT_FAIL"},
	{"DEADLINE", "DL", []pb.JobStatus{pb.JobStatus_Deadline}},
	{"OUT_OF_MEMORY", "OOM", []pb.JobStatus{pb.JobStatus_OutOfMemory}},
	{"COMPLETING", "CG", []pb.JobStatus{pb.JobStatus_Completing}},
	{"CONFIGURING", "CF", []pb.JobStatus{pb.JobStatus_Configuring, pb.JobStatus_Starting}},
	{long: "EXPEDITING"},
	{long: "RESIZING"},
	{long: "RESV_DEL_HOLD"},
	{long: "REQUEUED"},
	{long: "REQUEUE_FED"},
	{long: "REQUEUE_HOLD"},
	{long: "REVOKED"},
	{long: "SIGNALING"},
	{long: "SPECIAL_EXIT"},
	{long: "STAGE_OUT"},
	{long: "STOPPED"},
}

var jobStates = func() map[pb.JobStatus]jobState {
	byStatus := make(map[pb.JobStatus]jobState)
	for _, state := range slurmStates {
		for _, status := range state.statuses {
			byStatus[status] = state
		}
	}
	return byStatus
}()

func stateNames(separator string) string {
	names := make([]string, len(slurmStates))
	for i, state := range slurmStates {
		names[i] = strings.ToLower(state.long)
	}
	return strings.Join(names, separator)
}

type row struct {
	selection string
	job       *pb.JobInfo
	step      *pb.StepInfo
	task      *uint32
}

func (r row) id() string {
	if r.selection != "" {
		return num(r.job.JobId) + "_[" + r.selection + "]"
	}
	if r.task != nil {
		return util.FormatJobIdFromArrayTaskId(r.job.JobId, r.task)
	}
	if util.IsPendingArrayParent(r.job) {
		return num(r.job.JobId) + "_[" + arrayRange(r.job.ArraySpec) + "]"
	}
	return util.FormatJobId(r.job.JobId, r.job.ArrayTask)
}
func (r row) stepID() string { return r.id() + "." + r.stepSuffix() }
func (r row) stepSuffix() string {
	switch r.step.StepType {
	case pb.StepType_DAEMON:
		return "extern"
	case pb.StepType_PRIMARY:
		if r.job.Type == pb.JobType_Batch {
			return "batch"
		}
	}
	offset := uint32(1)
	if r.job.Type == pb.JobType_Batch {
		offset = 2
	}
	return num(r.step.StepId - offset)
}
func num(n uint32) string { return strconv.FormatUint(uint64(n), 10) }
func duration(sec int64) string {
	if sec < 0 {
		return "INVALID"
	}
	switch {
	case sec >= 86400:
		return fmt.Sprintf("%d-%02d:%02d:%02d", sec/86400, sec/3600%24, sec/60%60, sec%60)
	case sec >= 3600:
		return fmt.Sprintf("%d:%02d:%02d", sec/3600, sec/60%60, sec%60)
	default:
		return fmt.Sprintf("%d:%02d", sec/60, sec%60)
	}
}
func slurmSeconds(s string) (int64, error) {
	if s == "infinite" || s == "unlimited" {
		return math.MaxInt64, nil
	}
	d, clock, days := strings.Cut(s, "-")
	if !days {
		clock = d
		d = "0"
	}
	parts := strings.Split(clock, ":")
	if len(parts) > 3 {
		return 0, fmt.Errorf("invalid time")
	}
	if days {
		for len(parts) < 3 {
			parts = append(parts, "0")
		}
	} else if len(parts) == 1 {
		parts = append(parts, "0")
	}
	ds, err := strconv.ParseUint(d, 10, 32)
	if err != nil {
		return 0, err
	}
	n := int64(0)
	for _, p := range parts {
		x, err := strconv.ParseUint(p, 10, 32)
		if err != nil {
			return 0, err
		}
		n = n*60 + int64(x)
	}
	return int64(ds)*86400 + n, nil
}
func (o *options) timestamp(stamp *timestamppb.Timestamp) string {
	t, ok := util.ParseCraneTimestamp(stamp)
	if !ok {
		return "N/A"
	}
	return o.formatTime(t)
}
func supported(f string) bool {
	switch f {
	case "StdIn", "StdOut", "StdErr", "tres-per-node", "tres-per-task", "LicensesAlloc", "NTPerNode", "MaxNodes", "MaxCPUs", "AllocNodes", "DerivedEC", "tres-alloc", "Account", "ArrayJobId", "ArrayTaskId", "JobArrayId", "JobId", "StepId", "StepName", "StepState", "BatchFlag", "BatchHost", "Cluster", "Command", "Comment", "CPUsPerTask", "cpus-per-task", "Deadline", "Dependency", "EndTime", "ExcNodes", "Exclusive", "exit_code", "GroupId", "GroupName", "Licenses", "MinCPUs", "MinMemory", "Name", "Nodes", "NodeList", "NumCPUs", "NumNodes", "NumTasks", "Partition", "PendingTime", "Priority", "PriorityLong", "QOS", "Reason", "ReasonList", "ReqNodes", "Requeue", "Reservation", "RestartCnt", "StartTime", "State", "StateCompact", "SubmitTime", "TimeLeft", "TimeLimit", "TimeUsed", "UserId", "UserName", "WCKey", "WorkDir", "SchedNodes", "OverSubscribe":
		return true
	default:
		return false
	}
}
func (r row) userName() string {
	if r.step == nil || r.job.Uid == r.step.Uid {
		return r.job.Username
	}
	uid := num(r.step.Uid)
	if account, err := user.LookupId(uid); err == nil {
		return account.Username
	}
	return uid
}

func requestedLicenses(request *pb.LicenseRequest) string {
	parts := make([]string, 0, len(request.GetEntries()))
	for _, entry := range request.GetEntries() {
		parts = append(parts, entry.Key+":"+num(entry.Count))
	}
	if request.GetAnyOf() {
		return strings.Join(parts, "|")
	}
	return strings.Join(parts, ",")
}

func allocatedLicenses(job *pb.JobInfo) string {
	// Allocations are keyed by name. Use submission order when rendering.
	remaining := maps.Clone(job.LicensesCount)
	var parts []string
	for _, entry := range job.RequestedLicenses.GetEntries() {
		if count, ok := remaining[entry.Key]; ok {
			parts = append(parts, entry.Key+":"+num(count))
			delete(remaining, entry.Key)
		}
	}
	return strings.Join(parts, ";")
}

func (r row) minMemory() uint64 {
	if r.job.MemoryPerCpu != nil {
		return *r.job.MemoryPerCpu
	}
	return r.job.GetReqTotalResView().GetMemoryBytes() / uint64(max(1, r.job.NodeNum))
}

func (r row) value(f string, o *options) (string, error) {
	j := r.job
	status := j.Status
	elapsed := j.ElapsedTime.GetSeconds()
	limit := j.TimeLimit.GetSeconds()
	start := j.StartTime
	requested := j.ReqTotalResView
	allocated := j.AllocatedResView
	nodes := j.NodeNum
	tasks := j.Ntasks
	name := j.Name
	hosts := j.GetCranedList()
	if s := r.step; s != nil {
		status = s.Status
		elapsed = s.ElapsedTime.GetSeconds()
		limit = s.TimeLimit.GetSeconds()
		start = s.StartTime
		requested = s.ReqTotalResView
		allocated = s.AllocatedResView
		nodes = s.NodeNum
		tasks = s.Ntasks
		name = s.Name
		if s.StepType == pb.StepType_DAEMON {
			name = "extern"
		} else if s.StepType == pb.StepType_PRIMARY && j.Type == pb.JobType_Batch {
			name = "batch"
		}
		hosts = s.CranedList
	}
	if status == pb.JobStatus_Pending {
		elapsed = 0
	}
	reason := cmp.Or(j.GetPendingReason(), "None")
	if reason == "Resource" {
		reason = "Resources"
	}
	switch f {
	case "JobId":
		return num(j.JobId), nil
	case "JobArrayId":
		id := r.id()
		if o.onlyState && r.selection != "" && !o.fullBitmapID && len(id) > 31 {
			// The default state-table JOBID buffer includes the terminating NUL.
			id = id[:31]
		}
		return id, nil
	case "StepId":
		return r.stepID(), nil
	case "ArrayJobId":
		if j.ArrayTask != nil {
			return num(j.ArrayTask.ArrayJobId), nil
		}
		if r.step != nil {
			return "0", nil
		}
		return num(j.JobId), nil
	case "ArrayTaskId":
		if r.selection != "" {
			return r.selection, nil
		}
		if r.task != nil {
			return num(*r.task), nil
		}
		if j.ArrayTask != nil {
			return num(j.ArrayTask.TaskId), nil
		}
		if j.ArraySpec != nil {
			return arrayRange(j.ArraySpec), nil
		}
		return "N/A", nil
	case "Cluster":
		return o.clusterName, nil
	case "Account":
		return j.Account, nil
	case "UserName":
		return cmp.Or(r.userName(), "(null)"), nil
	case "UserId":
		if r.step != nil {
			return num(r.step.Uid), nil
		}
		return num(j.Uid), nil
	case "GroupId":
		return num(j.Gid), nil
	case "GroupName":
		gid := num(j.Gid)
		g, err := user.LookupGroupId(gid)
		if err == nil {
			return g.Name, nil
		}
		return gid, nil
	case "Name", "StepName":
		return cmp.Or(name, "(null)"), nil
	case "Partition":
		return cmp.Or(j.Partition, "(null)"), nil
	case "QOS":
		return j.Qos, nil
	case "Reservation":
		return cmp.Or(j.Reservation, "(null)"), nil
	case "WCKey":
		return cmp.Or(strings.TrimPrefix(j.Wckey, "*"), "(null)"), nil
	case "Comment":
		return cmp.Or(gjson.Get(j.ExtraAttr, "comment").String(), "(null)"), nil
	case "Command":
		if j.Type == pb.JobType_Batch {
			if j.ScriptPath == nil {
				return "", fmt.Errorf("squeue: error: submitted script path is unavailable for job %d", j.JobId)
			}
			return cmp.Or(j.GetScriptPath(), "(null)"), nil
		}
		return cmp.Or(j.CmdLine, "(null)"), nil
	case "WorkDir":
		return j.Cwd, nil
	case "State", "StepState", "StateCompact":
		state, ok := jobStates[status]
		if !ok {
			return "?", nil
		}
		if f == "StateCompact" {
			return state.short, nil
		}
		return state.long, nil
	case "Reason":
		return reason, nil
	case "ReasonList":
		if status == pb.JobStatus_Pending {
			return "(" + reason + ")", nil
		}
		return hosts, nil
	case "NodeList", "Nodes":
		return hosts, nil
	case "SchedNodes":
		return cmp.Or(utils.CompressHosts(j.ScheduledNodes), "(null)"), nil
	case "StdIn", "StdOut", "StdErr":
		path, ok := r.ioPath(f, o.expand)
		if !ok {
			return "", unsupported("expanding %S (SLUID) in " + f)
		}
		if r.step == nil {
			return cmp.Or(path, "(null)"), nil
		}
		return path, nil
	case "tres-per-node":
		gres := j.GresPerNode
		if r.step != nil {
			gres = r.step.GresPerNode
		}
		return cmp.Or(strings.Join(gresParts(gres, ":"), ","), "N/A"), nil
	case "MaxNodes":
		limit := r.maxNodes()
		if limit == nil {
			if o.onlyState {
				return "0", nil
			}
			return "", fmt.Errorf("squeue: error: submitted node limit is unavailable for job %d", j.JobId)
		}
		return num(cmp.Or(*limit, j.NodeNum)), nil
	case "NTPerNode":
		if j.SubmittedSize == nil {
			return "N/A", nil
		}
		return num(j.SubmittedSize.TasksPerNode), nil
	case "tres-alloc":
		if status == pb.JobStatus_Pending {
			allocated = requested
		}
		if allocated == nil {
			return "N/A", nil
		}
		return resourceTRES(allocated, nodes, true), nil
	case "ReqNodes":
		return utils.CompressHosts(j.ReqNodes), nil
	case "ExcNodes":
		return utils.CompressHosts(j.ExcludeNodes), nil
	case "AllocNodes":
		return cmp.Or(j.SubmitHostname, "(null)"), nil
	case "BatchHost":
		if len(j.ExecutionNode) > 0 {
			return j.ExecutionNode[0], nil
		}
		return "n/a", nil
	case "BatchFlag":
		if j.Type == pb.JobType_Batch {
			return "1", nil
		}
		return "0", nil
	case "Priority":
		return fmt.Sprintf("%.14f", float64(j.Priority)/math.MaxUint32), nil
	case "PriorityLong":
		return num(j.Priority), nil
	case "StartTime":
		return o.timestamp(start), nil
	case "EndTime":
		return o.timestamp(j.EndTime), nil
	case "SubmitTime":
		return o.timestamp(j.SubmitTime), nil
	case "Deadline":
		return o.timestamp(j.DeadlineTime), nil
	case "TimeUsed":
		return duration(max(0, elapsed)), nil
	case "PendingTime":
		t, ok := util.ParseCraneTimestamp(j.SubmitTime)
		if !ok {
			return "0:00", nil
		}
		until := time.Now()
		if a, ok := util.ParseCraneTimestamp(start); ok && until.After(a) {
			until = a
		}
		return strconv.FormatInt(max(0, int64(until.Sub(t).Seconds())), 10), nil
	case "TimeLimit", "TimeLeft":
		if r.step != nil && (r.step.StepType == pb.StepType_DAEMON || r.step.StepType == pb.StepType_PRIMARY && j.Type == pb.JobType_Batch) {
			return "UNLIMITED", nil
		}
		if limit >= util.MaxJobTimeLimit {
			return "UNLIMITED", nil
		}
		if f == "TimeLeft" {
			limit = max(0, limit-elapsed)
		}
		return duration(limit), nil
	case "NumNodes":
		return num(nodes), nil
	case "NumTasks":
		if tasks == nil {
			return "N/A", nil
		}
		return num(*tasks), nil
	case "NumCPUs", "MaxCPUs", "MinCPUs", "CPUsPerTask", "cpus-per-task":
		cpus := requested.GetCpuCount()
		if (f == "NumCPUs" || f == "MaxCPUs") && status != pb.JobStatus_Pending && allocated.GetCpuCount() > 0 {
			cpus = allocated.GetCpuCount()
		}
		switch f {
		case "MinCPUs":
			if nodes > 0 {
				cpus /= float64(nodes)
			}
		case "CPUsPerTask", "cpus-per-task":
			if tasks == nil || *tasks == 0 {
				return "N/A", nil
			}
			cpus /= float64(*tasks)
		}
		if math.Trunc(cpus) != cpus {
			return "", fmt.Errorf("squeue: error: job %d has a fractional CPU count that Slurm cannot represent", j.JobId)
		}
		return strconv.FormatFloat(cpus, 'f', 0, 64), nil
	case "tres-per-task":
		value, ok := r.taskTRES()
		if !ok {
			return "", fmt.Errorf("squeue: error: CPU count per task cannot be represented for job %d", j.JobId)
		}
		if r.step == nil {
			return cmp.Or(value, "N/A"), nil
		}
		return cmp.Or(value, "(null)"), nil
	case "MinMemory":
		return memory(r.minMemory(), o.noConvert), nil
	case "Licenses":
		return cmp.Or(requestedLicenses(j.RequestedLicenses), "(null)"), nil
	case "LicensesAlloc":
		return cmp.Or(allocatedLicenses(j), "(null)"), nil
	case "Dependency":
		d := j.DependencyStatus
		var parts []string
		for _, dep := range d.GetPending() {
			kind := strings.ToLower(strings.ReplaceAll(dep.Type.String(), "_", ""))
			val := kind + ":" + num(dep.JobId)
			if dep.DelaySeconds > 0 {
				val += fmt.Sprintf("+%d", dep.DelaySeconds/60)
			}
			parts = append(parts, val+"(unfulfilled)")
		}
		sep := ","
		if d.GetIsOr() {
			sep = "?"
		}
		return cmp.Or(strings.Join(parts, sep), "(null)"), nil
	case "Requeue":
		if j.RequeueEligible == nil {
			return "", fmt.Errorf("squeue: error: requeue eligibility is unavailable for job %d", j.JobId)
		}
		if j.GetRequeueEligible() {
			return "1", nil
		}
		return "0", nil
	case "RestartCnt":
		return strconv.Itoa(int(j.RequeueCount)), nil
	case "Exclusive":
		if j.Exclusive {
			return "NODE", nil
		}
		return "NO", nil
	case "OverSubscribe":
		return "NO", nil
	case "exit_code", "DerivedEC":
		status := r.waitStatus(f)
		if status == nil {
			return "", fmt.Errorf("squeue: error: %s is unavailable for job %d", f, j.JobId)
		}
		return fmt.Sprintf("%d:%d", *status>>8, *status&127), nil
	}
	return "", unsupported("field " + f)
}

// The queue reports the pending node ceiling separately from the allocation.
// A CPU-only request above one CPU/task carries no implicit node maximum.
func (r row) maxNodes() *uint32 {
	j := r.job
	if j.Status != pb.JobStatus_Pending && len(j.ExecutionNode) > 0 {
		return new(uint32(0))
	}
	size := j.SubmittedSize
	if size == nil {
		return nil
	}
	if size.MaxNodes > 0 {
		return &j.NodeNum // the effective bound after task-count validation
	}
	if n := cmp.Or(size.Tasks, size.TasksPerNode); n > 0 {
		return new(n)
	}
	if j.GetCpusPerTask() > 1 {
		return new(uint32(0))
	}
	return &j.NodeNum
}

func (r row) waitStatus(field string) *uint32 {
	if field == "DerivedEC" {
		return r.job.MaxStepWaitStatus
	}
	code := r.job.ExitCode
	switch {
	case code < 256:
		return new(code << 8)
	case code > 256 && code < 320:
		return new(code - 256)
	default:
		return nil
	}
}

func memory(bytes uint64, noConvert bool) string {
	mb := bytes >> 20
	if !noConvert && mb > 0 {
		for _, u := range []struct {
			factor uint64
			suffix string
		}{{1 << 30, "P"}, {1 << 20, "T"}, {1 << 10, "G"}} {
			if mb%u.factor == 0 {
				return fmt.Sprintf("%d%s", mb/u.factor, u.suffix)
			}
		}
	}
	return fmt.Sprintf("%dM", mb)
}

// A step inherits its allocation’s per-task TRES unless it requests GRES
// independently. Batch and extern have no separate per-task request.
func (r row) taskTRES() (string, bool) {
	cpus := r.job.CpusPerTask
	if step := r.step; step != nil {
		if step.StepType == pb.StepType_DAEMON || step.StepType == pb.StepType_PRIMARY && r.job.Type == pb.JobType_Batch {
			return "", true
		}
		if step.GresPerNode != nil {
			cpus = step.CpusPerTask
		}
	}
	if cpus == nil {
		return "", true
	}
	n := cpuNumber(*cpus)
	if n == nil {
		return "", false
	}
	return fmt.Sprintf("cpu=%d", n.Number), true
}
func gresParts(g *pb.GresMap, sep string) []string {
	var parts []string
	for name, c := range g.GetNameGresMap() {
		var specified uint64
		for kind, n := range c.Specified {
			if n > 0 {
				parts = append(parts, fmt.Sprintf("gres/%s:%s%s%d", name, kind, sep, n))
				specified += n
			}
		}
		if c.Total > specified {
			parts = append(parts, fmt.Sprintf("gres/%s%s%d", name, sep, c.Total-specified))
		}
	}
	slices.Sort(parts)
	return parts
}
func (r row) ioPath(field string, expand bool) (string, bool) {
	j := r.job
	meta, cwd := j.IoMeta, j.Cwd
	if s := r.step; s != nil {
		meta, cwd = s.IoMeta, s.Cwd
	}

	if r.step != nil && r.step.StepType != pb.StepType_COMMON && j.Type == pb.JobType_Batch {
		return "", true
	}
	output := meta.GetOutputFilePattern()
	if output == "" && j.Type == pb.JobType_Batch {
		output = "Crane-" + num(j.JobId) + ".out"
	}
	var pattern string
	switch field {
	case "StdIn":
		pattern = cmp.Or(meta.GetInputFilePattern(), "/dev/null")
	case "StdOut":
		pattern = output
	case "StdErr":
		pattern = meta.GetErrorFilePattern()
	}
	if pattern == "" {
		return "", true
	}
	if r.step != nil && (pattern == "all" || meta == nil) {
		return "", true
	}
	if r.step != nil && !expand {
		return pattern, true
	}
	relative := !path.IsAbs(pattern)
	if expand {
		expanded, ok := r.expandPath(pattern)
		if !ok {
			return "", false
		}
		pattern = expanded
	}
	if relative && cwd != "" {
		return strings.TrimSuffix(cwd, "/") + "/" + pattern, true
	}
	return pattern, true
}

func (r row) expandPath(pattern string) (string, bool) {
	if strings.ContainsRune(pattern, '\\') {
		return strings.ReplaceAll(pattern, "\\", ""), true
	}
	j := r.job
	master, task := j.JobId, uint32(math.MaxUint32-1)
	if a := j.ArrayTask; a != nil {
		master, task = a.ArrayJobId, a.TaskId
	}
	if r.task != nil {
		task = *r.task
	}
	node := ""
	if r.step != nil {
		if hosts, err := utils.ParseHostList(r.step.CranedList); err == nil {
			for name := range hosts.Names() {
				node = name
				break
			}
		}
	} else if len(j.ExecutionNode) > 0 {
		node = j.ExecutionNode[0]
	}
	var out strings.Builder
	for i := 0; i < len(pattern); {
		if pattern[i] != '%' {
			out.WriteByte(pattern[i])
			i++
			continue
		}
		start := i
		i++
		width := 0
		for i < len(pattern) && pattern[i] >= '0' && pattern[i] <= '9' {
			width = min(10, width*10+int(pattern[i]-'0'))
			i++
		}
		if i == len(pattern) {
			break
		}
		writeNumber := func(n uint32) { fmt.Fprintf(&out, "%0*d", width, n) }
		switch pattern[i] {
		case '%':
			out.WriteByte('%')
		case 'S':
			return "", false
		case 'A':
			writeNumber(master)
		case 'a':
			writeNumber(task)
		case 'b':
			writeNumber(task % 10)
		case 'j', 'J':
			writeNumber(j.JobId)
			if pattern[i] == 'J' && r.step != nil && r.stepSuffix() != "batch" {
				out.WriteByte('.')
				out.WriteString(r.stepSuffix())
			}
		case 's':
			if r.step == nil || r.stepSuffix() == "batch" {
				out.WriteString("batch")
			} else if n, err := strconv.ParseUint(r.stepSuffix(), 10, 32); err == nil {
				writeNumber(uint32(n))
			} else {
				out.WriteString(r.stepSuffix())
			}
		case 'r':
			if r.step == nil {
				writeNumber(uint32(j.RequeueCount))
			} else {
				writeNumber(0)
			}
		case 'n', 't':
			writeNumber(0)
		case 'N':
			out.WriteString(node)
		case 'u':
			out.WriteString(r.userName())
		case 'x':
			out.WriteString(j.Name)
		default:
			out.WriteString(pattern[start : i+1])
		}
		i++
	}
	return out.String(), true
}

func taskRanges(ids []uint32) string {
	var groups []string
	for i := 0; i < len(ids); {
		end := i
		for end+1 < len(ids) && ids[end+1]-ids[end] == 1 {
			end++
		}
		s := num(ids[i])
		if end > i {
			s += "-" + num(ids[end])
		}
		groups = append(groups, s)
		i = end + 1
	}
	return strings.Join(groups, ",")
}

// The state table groups adjacent set bits, but spells out separated tasks.
func stateArrayBitmap(spec *pb.ArraySpec) string {
	if spec.GetStride() <= 1 {
		return util.FormatArraySpec(spec, false)
	}
	var b strings.Builder
	for i := uint64(spec.Start); i <= uint64(spec.End); i += uint64(spec.GetStride()) {
		if b.Len() > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.FormatUint(i, 10))
	}
	return b.String()
}

// The job record contains a compact bitmap display. Small noncontiguous
// arrays are enumerated even when the submission used a stride.
func arrayRange(s *pb.ArraySpec) string {
	if s.GetStride() < 2 || s.End < s.Start {
		return util.FormatArraySpec(s, true)
	}
	stride := s.GetStride()
	last := s.End - (s.End-s.Start)%stride
	count := (last-s.Start)/stride + 1
	if count > 5 && last-s.Start > 10 {
		return fmt.Sprintf("%d-%d:%d", s.Start, last, stride) + arrayLimit(s)
	}
	ids := make([]uint32, 0, count)
	for i := uint64(s.Start); i <= uint64(last); i += uint64(stride) {
		ids = append(ids, uint32(i))
	}
	return taskRanges(ids) + arrayLimit(s)
}

func arrayLimit(s *pb.ArraySpec) string {
	if n := s.GetMaxConcurrent(); n > 0 {
		return "%" + num(n)
	}
	return ""
}

func resourceTRES(rv *pb.ResourceView, nodes uint32, billing bool) string {
	cpu := strconv.FormatFloat(rv.GetCpuCount(), 'f', -1, 64)
	parts := []string{"cpu=" + cpu, "mem=" + memory(rv.GetMemoryBytes(), false), "node=" + num(nodes)}
	if billing {
		parts = append(parts, "billing="+cpu)
	}
	return strings.Join(append(parts, gresParts(rv.GetGresMap(), "=")...), ",")
}
