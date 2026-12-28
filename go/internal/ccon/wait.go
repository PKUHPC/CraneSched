/**
 * Copyright (c) 2025 Peking University and Peking University
 * Changsha Institute for Computing and Digital Economy
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of the
 * License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */

package ccon

import (
	"context"
	"errors"
	"fmt"
	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"github.com/PKUHPC/CraneSched/go/internal/util"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/olekukonko/tablewriter"
	"github.com/spf13/cobra"
)

const (
	defaultWaitIntervalSeconds        = 30
	minWaitIntervalSeconds            = 10
	maxWaitIntervalSeconds     int64  = math.MaxInt64 / int64(time.Second)
	waitTerminationSignalBase  uint32 = 256
	waitQueryTimeout                  = 30 * time.Second
	waitArchiveRetryInterval          = 250 * time.Millisecond
	waitArchiveGraceTimeout           = 5 * time.Second
)

type waitStepStatus struct {
	StepId   uint32 `json:"step_id"`
	Status   string `json:"status"`
	ExitCode uint32 `json:"exit_code"`
}

type waitResult struct {
	JobId uint32           `json:"job_id"`
	Steps []waitStepStatus `json:"steps"`
}

func resolveWaitTarget(args []string) (uint32, bool, error) {
	if len(args) > 1 {
		return 0, false, util.NewCraneErr(util.ErrorCmdArg, "wait accepts at most one argument: [JOBID]")
	}

	currentJobId, inJobStep, envErr := util.ParseJobNestedEnv()
	if len(args) == 0 {
		if envErr != nil {
			return 0, false, util.WrapCraneErr(util.ErrorCmdArg, "%v", envErr)
		}
		if !inJobStep {
			return 0, false, util.NewCraneErr(util.ErrorCmdArg, "wait requires a JOBID argument when used outside a job step (CRANE_JOB_ID is not set)")
		}
		if currentJobId == 0 {
			return 0, false, util.NewCraneErr(util.ErrorCmdArg, "invalid CRANE_JOB_ID '0'")
		}
		return currentJobId, false, nil
	}

	parsed, parseErr := strconv.ParseUint(args[0], 10, 32)
	if parseErr != nil || parsed == 0 {
		return 0, false, util.NewCraneErr(util.ErrorCmdArg, fmt.Sprintf("invalid job ID: %s", args[0]))
	}
	targetJobId := uint32(parsed)
	waitingOnCurrentJob := envErr == nil && inJobStep && currentJobId == targetJobId
	return targetJobId, !waitingOnCurrentJob, nil
}

func parseCurrentStepID() uint32 {
	stepStr, ok := os.LookupEnv("CRANE_STEP_ID")
	if !ok || stepStr == "" {
		return 0
	}
	parsed, err := strconv.ParseUint(stepStr, 10, 32)
	if err != nil || parsed == 0 {
		return 0
	}
	return uint32(parsed)
}

func parseWaitInterval(seconds int) (time.Duration, error) {
	if seconds < minWaitIntervalSeconds {
		return 0, util.NewCraneErr(util.ErrorCmdArg, fmt.Sprintf("poll interval must be at least %d seconds", minWaitIntervalSeconds))
	}
	if int64(seconds) > maxWaitIntervalSeconds {
		return 0, util.NewCraneErr(util.ErrorCmdArg, fmt.Sprintf("poll interval must be at most %d seconds", maxWaitIntervalSeconds))
	}
	return time.Duration(seconds) * time.Second, nil
}

func waitExecute(cmd *cobra.Command, args []string) error {
	jobId, waitForJobTerminal, err := resolveWaitTarget(args)
	if err != nil {
		return err
	}

	f := GetFlags()
	interval, err := parseWaitInterval(f.Wait.Interval)
	if err != nil {
		return err
	}

	var callerStepId uint32
	if !waitForJobTerminal {
		callerStepId = parseCurrentStepID()
	}

	result, err := waitForContainerSteps(jobId, waitForJobTerminal, callerStepId, interval, waitQueryTimeout, waitArchiveRetryInterval, waitArchiveGraceTimeout)
	if err != nil {
		return err
	}
	return finishWait(f, result)
}

func waitForContainerSteps(jobId uint32, waitForJobTerminal bool, callerStepId uint32, interval, queryTimeout, archiveRetry, archiveGrace time.Duration) (waitResult, error) {
	seenJob := false
	seenRequeueCount := int32(0)
	missingJob := false
	seenSteps := make(map[uint32]struct{})
	var (
		archiveDeadline time.Time
		lastMissing     []uint32
	)

	archiveTimeoutErr := func() error {
		if missingJob {
			return util.NewCraneErr(util.ErrorBackend, fmt.Sprintf("timed out waiting for archived status of container job %d", jobId))
		}
		return util.NewCraneErr(util.ErrorBackend, formatMissingWaitStepsError(jobId, lastMissing))
	}

	retryArchive := func() error {
		now := time.Now()
		if archiveDeadline.IsZero() {
			archiveDeadline = now.Add(archiveGrace)
		}
		if archiveDeadline.Sub(now) <= archiveRetry {
			return archiveTimeoutErr()
		}
		time.Sleep(archiveRetry)
		return nil
	}

	for {
		if !archiveDeadline.IsZero() && !time.Now().Before(archiveDeadline) {
			return waitResult{}, archiveTimeoutErr()
		}

		deadline := time.Now().Add(queryTimeout)
		if !archiveDeadline.IsZero() && archiveDeadline.Before(deadline) {
			deadline = archiveDeadline
		}
		ctx, cancel := context.WithDeadline(context.Background(), deadline)

		done, requeueCount, result, err := checkContainerStepsDoneContext(ctx, jobId, waitForJobTerminal, callerStepId)
		ctxErr := ctx.Err()
		cancel()
		if err != nil {
			if !archiveDeadline.IsZero() && errors.Is(ctxErr, context.DeadlineExceeded) && !time.Now().Before(archiveDeadline) {
				return waitResult{}, archiveTimeoutErr()
			}
			if waitForJobTerminal && seenJob && errors.Is(err, errContainerJobNotFound) {
				missingJob = true
				if timeoutErr := retryArchive(); timeoutErr != nil {
					return waitResult{}, timeoutErr
				}
				continue
			}
			return waitResult{}, err
		}

		if waitForJobTerminal && seenJob && requeueCount < seenRequeueCount {
			missingJob = true
			if timeoutErr := retryArchive(); timeoutErr != nil {
				return waitResult{}, timeoutErr
			}
			continue
		}

		if !seenJob {
			seenJob = true
			seenRequeueCount = requeueCount
		} else if requeueCount > seenRequeueCount {
			seenRequeueCount = requeueCount
			clear(seenSteps)
			archiveDeadline = time.Time{}
			lastMissing = nil
		}
		missingJob = false
		for _, step := range result.Steps {
			seenSteps[step.StepId] = struct{}{}
		}

		if done {
			missing := missingSeenSteps(seenSteps, result.Steps)
			if len(missing) == 0 {
				return result, nil
			}
			lastMissing = missing
			if timeoutErr := retryArchive(); timeoutErr != nil {
				return waitResult{}, timeoutErr
			}
			continue
		}

		archiveDeadline = time.Time{}
		lastMissing = nil
		time.Sleep(interval)
	}
}

func missingSeenSteps(seen map[uint32]struct{}, steps []waitStepStatus) []uint32 {
	if len(seen) == 0 {
		return nil
	}
	present := make(map[uint32]struct{}, len(steps))
	for _, step := range steps {
		present[step.StepId] = struct{}{}
	}
	var missing []uint32
	for id := range seen {
		if _, ok := present[id]; !ok {
			missing = append(missing, id)
		}
	}
	sort.Slice(missing, func(i, j int) bool {
		return missing[i] < missing[j]
	})
	return missing
}

func formatMissingWaitStepsError(jobId uint32, missing []uint32) string {
	stepRefs := make([]string, 0, len(missing))
	for _, id := range missing {
		stepRefs = append(stepRefs, fmt.Sprintf("%d.%d", jobId, id))
	}
	return fmt.Sprintf("timed out waiting for archived status of container step(s): %s", strings.Join(stepRefs, ", "))
}

func formatWaitExitCode(code uint32) string {
	if code >= waitTerminationSignalBase {
		return fmt.Sprintf("0:%d", code-waitTerminationSignalBase)
	}
	return fmt.Sprintf("%d:0", code)
}

func finishWait(f *Flags, result waitResult) error {
	if f.Global.Json {
		outputJson("wait", "", f.Wait, result)
		return nil
	}

	if len(result.Steps) == 0 {
		fmt.Printf("All container steps in job %d have finished.\n", result.JobId)
		return nil
	}

	table := tablewriter.NewWriter(os.Stdout)
	util.SetBorderlessTable(table)
	table.SetHeader([]string{"CONTAINER", "STATUS", "EXITCODE"})
	for _, step := range result.Steps {
		table.Append([]string{
			fmt.Sprintf("%d.%d", result.JobId, step.StepId),
			strings.ToUpper(step.Status),
			formatWaitExitCode(step.ExitCode),
		})
	}
	table.Render()
	return nil
}

func checkContainerStepsDoneContext(ctx context.Context, jobId uint32, waitForJobTerminal bool, callerStepId uint32) (bool, int32, waitResult, error) {
	job, err := getContainerJobContext(ctx, jobId)
	if err != nil {
		return false, 0, waitResult{}, err
	}

	result := waitResult{
		JobId: jobId,
		Steps: make([]waitStepStatus, 0, len(job.StepInfoList)),
	}

	allDone := !waitForJobTerminal || isTerminalStatus(job.Status)
	for _, step := range job.StepInfoList {
		// Skip daemon and non-container steps
		if step.StepId == 0 || step.ContainerMeta == nil {
			continue
		}
		if !waitForJobTerminal && callerStepId > 0 && step.StepId == callerStepId {
			return false, 0, waitResult{}, util.NewCraneErr(util.ErrorCmdArg,
				fmt.Sprintf("cannot wait on current job %d from inside container step %d.%d", jobId, jobId, callerStepId))
		}
		result.Steps = append(result.Steps, waitStepStatus{
			StepId:   step.StepId,
			Status:   step.Status.String(),
			ExitCode: step.GetExitCode(),
		})
		if !isTerminalStatus(step.Status) {
			allDone = false
		}
	}

	sort.Slice(result.Steps, func(i, j int) bool {
		return result.Steps[i].StepId < result.Steps[j].StepId
	})

	return allDone, job.GetRequeueCount(), result, nil
}

func isTerminalStatus(status protos.JobStatus) bool {
	switch status {
	case protos.JobStatus_Completed,
		protos.JobStatus_Failed,
		protos.JobStatus_Cancelled,
		protos.JobStatus_ExceedTimeLimit,
		protos.JobStatus_OutOfMemory,
		protos.JobStatus_Deadline:
		return true
	default:
		return false
	}
}
