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
	"os"
	"sort"
	"strings"
	"time"

	"github.com/olekukonko/tablewriter"
	"github.com/spf13/cobra"
)

const (
	defaultWaitIntervalSeconds        = 30
	minWaitIntervalSeconds            = 10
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

func waitExecute(cmd *cobra.Command, args []string) error {
	if len(args) != 0 {
		return util.NewCraneErr(util.ErrorCmdArg, "wait command does not accept any arguments")
	}

	jobId, stepMode, err := util.ParseJobNestedEnv()
	if err != nil {
		return util.WrapCraneErr(util.ErrorCmdArg, "invalid CRANE_JOB_ID: %v", err)
	}
	if !stepMode {
		return util.NewCraneErr(util.ErrorCmdArg, "wait can only be used inside a job step (CRANE_JOB_ID is not set)")
	}

	f := GetFlags()
	if f.Wait.Interval < minWaitIntervalSeconds {
		return util.NewCraneErr(util.ErrorCmdArg, fmt.Sprintf("poll interval must be at least %d seconds", minWaitIntervalSeconds))
	}

	interval := time.Duration(f.Wait.Interval) * time.Second
	result, err := waitForContainerSteps(jobId, interval, waitQueryTimeout, waitArchiveRetryInterval, waitArchiveGraceTimeout)
	if err != nil {
		return err
	}
	return finishWait(f, result)
}

func waitForContainerSteps(jobId uint32, interval, queryTimeout, archiveRetry, archiveGrace time.Duration) (waitResult, error) {
	seenSteps := make(map[uint32]struct{})
	var (
		archiveDeadline time.Time
		lastMissing     []uint32
	)

	for {
		if !archiveDeadline.IsZero() && !time.Now().Before(archiveDeadline) {
			return waitResult{}, util.NewCraneErr(util.ErrorBackend, formatMissingWaitStepsError(jobId, lastMissing))
		}

		var (
			ctx    context.Context
			cancel context.CancelFunc
		)
		if !archiveDeadline.IsZero() {
			deadline := archiveDeadline
			if queryTimeout > 0 {
				if capped := time.Now().Add(queryTimeout); capped.Before(deadline) {
					deadline = capped
				}
			}
			ctx, cancel = context.WithDeadline(context.Background(), deadline)
		} else if queryTimeout > 0 {
			ctx, cancel = context.WithTimeout(context.Background(), queryTimeout)
		} else {
			ctx, cancel = context.Background(), func() {}
		}

		done, result, err := checkContainerStepsDoneContext(ctx, jobId)
		ctxErr := ctx.Err()
		cancel()
		if err != nil {
			if !archiveDeadline.IsZero() && errors.Is(ctxErr, context.DeadlineExceeded) && !time.Now().Before(archiveDeadline) {
				return waitResult{}, util.NewCraneErr(util.ErrorBackend, formatMissingWaitStepsError(jobId, lastMissing))
			}
			return waitResult{}, err
		}
		for _, step := range result.Steps {
			seenSteps[step.StepId] = struct{}{}
		}

		if done {
			missing := missingSeenSteps(seenSteps, result.Steps)
			if len(missing) == 0 {
				return result, nil
			}
			lastMissing = missing
			now := time.Now()
			if archiveDeadline.IsZero() {
				archiveDeadline = now.Add(archiveGrace)
			}
			remaining := archiveDeadline.Sub(now)
			if remaining <= 0 {
				return waitResult{}, util.NewCraneErr(util.ErrorBackend, formatMissingWaitStepsError(jobId, missing))
			}
			sleepDuration := archiveRetry
			if interval < sleepDuration {
				sleepDuration = interval
			}
			if remaining < sleepDuration {
				sleepDuration = remaining
			}
			if sleepDuration > 0 {
				time.Sleep(sleepDuration)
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

func checkContainerStepsDone(jobId uint32) (bool, waitResult, error) {
	return checkContainerStepsDoneContext(context.Background(), jobId)
}

func checkContainerStepsDoneContext(ctx context.Context, jobId uint32) (bool, waitResult, error) {
	job, err := getContainerJobContext(ctx, jobId, true)
	if err != nil {
		return false, waitResult{}, err
	}

	result := waitResult{
		JobId: jobId,
		Steps: make([]waitStepStatus, 0, len(job.StepInfoList)),
	}

	var containerSteps []*protos.StepInfo
	for _, step := range job.StepInfoList {
		// Skip daemon and non-container steps
		if step.StepId == 0 || step.ContainerMeta == nil {
			continue
		}
		containerSteps = append(containerSteps, step)
	}

	if len(containerSteps) == 0 {
		return true, result, nil
	}

	allDone := true
	for _, step := range containerSteps {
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

	return allDone, result, nil
}

func isTerminalStatus(status protos.JobStatus) bool {
	switch status {
	case protos.JobStatus_Pending,
		protos.JobStatus_Running,
		protos.JobStatus_Configuring,
		protos.JobStatus_Starting,
		protos.JobStatus_Completing:
		return false
	default:
		return true
	}
}
