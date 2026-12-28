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
	"encoding/json"
	"errors"
	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"github.com/PKUHPC/CraneSched/go/internal/testutil"
	"github.com/PKUHPC/CraneSched/go/internal/util"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"google.golang.org/grpc"
)

type waitQuerySequenceClient struct {
	protos.CraneCtldClient
	requests []*protos.QueryJobsInfoRequest
	replies  []*protos.QueryJobsInfoReply
	blockAt  int // 1-based call index that blocks until ctx.Done()
}

func (c *waitQuerySequenceClient) QueryJobsInfo(ctx context.Context, request *protos.QueryJobsInfoRequest, _ ...grpc.CallOption) (*protos.QueryJobsInfoReply, error) {
	if request.Uid == nil {
		panic("missing caller UID")
	}
	c.requests = append(c.requests, request)
	callIdx := len(c.requests)
	if c.blockAt > 0 && callIdx == c.blockAt {
		if _, hasDeadline := ctx.Deadline(); !hasDeadline {
			return nil, errors.New("expected query context with deadline")
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(2 * time.Second):
			return nil, errors.New("test safety timeout: query context was not cancelled")
		}
	}
	idx := callIdx - 1
	if idx >= len(c.replies) {
		idx = len(c.replies) - 1
	}
	return c.replies[idx], nil
}

func makeWaitJobReply(jobID uint32, steps ...*protos.StepInfo) *protos.QueryJobsInfoReply {
	return makeWaitJobReplyWithStatus(jobID, protos.JobStatus_Running, steps...)
}

func makeWaitJobReplyWithStatus(jobID uint32, jobStatus protos.JobStatus, steps ...*protos.StepInfo) *protos.QueryJobsInfoReply {
	return makeWaitJobReplyWithRequeue(jobID, jobStatus, 0, steps...)
}

func makeWaitJobReplyWithRequeue(jobID uint32, jobStatus protos.JobStatus, requeueCount int32, steps ...*protos.StepInfo) *protos.QueryJobsInfoReply {
	return &protos.QueryJobsInfoReply{
		Ok: true,
		JobInfoList: []*protos.JobInfo{{
			JobId:           jobID,
			Type:            protos.JobType_Container,
			Status:          jobStatus,
			RequeueCount:    requeueCount,
			QueryVisibility: protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
			StepInfoList:    steps,
		}},
	}
}

func makeEmptyWaitJobReply() *protos.QueryJobsInfoReply {
	return &protos.QueryJobsInfoReply{Ok: true}
}

func makeContainerStepInfo(jobID, stepID uint32, status protos.JobStatus, exitCode uint32) *protos.StepInfo {
	return &protos.StepInfo{
		JobId:           jobID,
		StepId:          stepID,
		Type:            protos.JobType_Container,
		ContainerMeta:   &protos.ContainerJobAdditionalMeta{},
		Status:          status,
		ExitCode:        exitCode,
		QueryVisibility: protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
	}
}

func unsetEnvForTest(t *testing.T, key string) {
	t.Helper()
	t.Setenv(key, "")
	if err := os.Unsetenv(key); err != nil {
		t.Fatalf("unset %s: %v", key, err)
	}
}

func TestResolveWaitTarget(t *testing.T) {
	t.Run("no args inside job targets current job without waiting on parent terminal status", func(t *testing.T) {
		t.Setenv("CRANE_JOB_ID", "42")
		jobID, waitForJob, err := resolveWaitTarget(nil)
		if err != nil || jobID != 42 || waitForJob {
			t.Fatalf("resolveWaitTarget(nil) = (%d, %v, %v), want (42, false, nil)", jobID, waitForJob, err)
		}
	})

	t.Run("explicit JOBID matching current CRANE_JOB_ID avoids self-deadlock", func(t *testing.T) {
		t.Setenv("CRANE_JOB_ID", "42")
		jobID, waitForJob, err := resolveWaitTarget([]string{"42"})
		if err != nil || jobID != 42 || waitForJob {
			t.Fatalf("resolveWaitTarget([42]) = (%d, %v, %v), want (42, false, nil)", jobID, waitForJob, err)
		}
	})

	t.Run("explicit JOBID different from CRANE_JOB_ID waits for external job terminal status", func(t *testing.T) {
		t.Setenv("CRANE_JOB_ID", "42")
		jobID, waitForJob, err := resolveWaitTarget([]string{"99"})
		if err != nil || jobID != 99 || !waitForJob {
			t.Fatalf("resolveWaitTarget([99]) = (%d, %v, %v), want (99, true, nil)", jobID, waitForJob, err)
		}
	})

	t.Run("explicit JOBID outside job waits for external job terminal status", func(t *testing.T) {
		unsetEnvForTest(t, "CRANE_JOB_ID")
		jobID, waitForJob, err := resolveWaitTarget([]string{"77"})
		if err != nil || jobID != 77 || !waitForJob {
			t.Fatalf("resolveWaitTarget([77]) = (%d, %v, %v), want (77, true, nil)", jobID, waitForJob, err)
		}
	})

	t.Run("explicit JOBID succeeds even if CRANE_JOB_ID is invalid", func(t *testing.T) {
		t.Setenv("CRANE_JOB_ID", "bogus")
		jobID, waitForJob, err := resolveWaitTarget([]string{"77"})
		if err != nil || jobID != 77 || !waitForJob {
			t.Fatalf("resolveWaitTarget([77]) = (%d, %v, %v), want (77, true, nil)", jobID, waitForJob, err)
		}
	})

	t.Run("no args outside job fails with ErrorCmdArg", func(t *testing.T) {
		unsetEnvForTest(t, "CRANE_JOB_ID")
		_, _, err := resolveWaitTarget(nil)
		var craneErr *util.CraneError
		if !errors.As(err, &craneErr) || craneErr.Code != util.ErrorCmdArg || !strings.Contains(err.Error(), "CRANE_JOB_ID is not set") {
			t.Fatalf("err = %v, want ErrorCmdArg mentioning CRANE_JOB_ID is not set", err)
		}
	})

	for _, badEnv := range []string{"", "0", "bogus"} {
		t.Run("no args rejects invalid CRANE_JOB_ID="+badEnv, func(t *testing.T) {
			t.Setenv("CRANE_JOB_ID", badEnv)
			_, _, err := resolveWaitTarget(nil)
			var craneErr *util.CraneError
			if !errors.As(err, &craneErr) || craneErr.Code != util.ErrorCmdArg || !strings.Contains(err.Error(), "invalid CRANE_JOB_ID") {
				t.Fatalf("err = %v, want ErrorCmdArg mentioning invalid CRANE_JOB_ID", err)
			}
			if strings.Count(err.Error(), "invalid CRANE_JOB_ID") != 1 {
				t.Fatalf("err = %q, expected single invalid CRANE_JOB_ID prefix", err.Error())
			}
		})
	}

	for _, badArgs := range [][]string{{"0"}, {"abc"}, {"42.1"}, {"42", "43"}} {
		t.Run("rejects invalid args "+strings.Join(badArgs, " "), func(t *testing.T) {
			unsetEnvForTest(t, "CRANE_JOB_ID")
			_, _, err := resolveWaitTarget(badArgs)
			var craneErr *util.CraneError
			if !errors.As(err, &craneErr) || craneErr.Code != util.ErrorCmdArg {
				t.Fatalf("resolveWaitTarget(%v) err = %v, want ErrorCmdArg", badArgs, err)
			}
		})
	}
}

func TestCheckContainerStepsDoneSortsAndCapturesExitCodes(t *testing.T) {
	oldStub, oldFlags := stub, flags
	t.Cleanup(func() { stub, flags = oldStub, oldFlags })
	flags = &Flags{}

	client := &waitQuerySequenceClient{
		replies: []*protos.QueryJobsInfoReply{
			makeWaitJobReply(99,
				makeContainerStepInfo(99, 0, protos.JobStatus_Running, 0),
				&protos.StepInfo{
					JobId:           99,
					StepId:          1,
					Type:            protos.JobType_Container,
					Status:          protos.JobStatus_Running,
					QueryVisibility: protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
				},
				makeContainerStepInfo(99, 4, protos.JobStatus_OutOfMemory, 265),
				makeContainerStepInfo(99, 2, protos.JobStatus_Completed, 0),
				makeContainerStepInfo(99, 3, protos.JobStatus_Failed, 7),
			),
		},
	}
	stub = client

	done, result, err := checkContainerStepsDone(99)
	if err != nil {
		t.Fatalf("checkContainerStepsDone error: %v", err)
	}
	if !done {
		t.Fatalf("done = false, want true")
	}
	if len(client.requests) != 1 || !client.requests[0].OptionIncludeCompletedJobs {
		t.Fatalf("expected OptionIncludeCompletedJobs=true to hydrate archived steps, got requests=%+v", client.requests)
	}

	want := waitResult{
		JobId: 99,
		Steps: []waitStepStatus{
			{StepId: 2, Status: "Completed", ExitCode: 0},
			{StepId: 3, Status: "Failed", ExitCode: 7},
			{StepId: 4, Status: "OutOfMemory", ExitCode: 265},
		},
	}
	if !reflect.DeepEqual(result, want) {
		t.Fatalf("result = %+v, want %+v", result, want)
	}
}

func TestWaitForContainerStepsHandlesArchivalGap(t *testing.T) {
	t.Run("retries briefly until previously observed step reappears archived", func(t *testing.T) {
		oldStub, oldFlags := stub, flags
		t.Cleanup(func() { stub, flags = oldStub, oldFlags })
		flags = &Flags{}

		client := &waitQuerySequenceClient{
			replies: []*protos.QueryJobsInfoReply{
				makeWaitJobReply(42,
					makeContainerStepInfo(42, 2, protos.JobStatus_Completed, 0),
					makeContainerStepInfo(42, 3, protos.JobStatus_Running, 0),
				),
				// Simulate step 3 leaving RAM before MongoDB archival finishes.
				makeWaitJobReply(42,
					makeContainerStepInfo(42, 2, protos.JobStatus_Completed, 0),
				),
				// Next short retry observes archived step 3.
				makeWaitJobReply(42,
					makeContainerStepInfo(42, 2, protos.JobStatus_Completed, 0),
					makeContainerStepInfo(42, 3, protos.JobStatus_Failed, 7),
				),
			},
		}
		stub = client

		result, err := waitForContainerSteps(42, false, 5*time.Millisecond, time.Second, 5*time.Millisecond, 200*time.Millisecond)
		if err != nil {
			t.Fatalf("waitForContainerSteps error: %v", err)
		}
		if len(client.requests) != 3 {
			t.Fatalf("query count = %d, want 3", len(client.requests))
		}
		want := waitResult{
			JobId: 42,
			Steps: []waitStepStatus{
				{StepId: 2, Status: "Completed", ExitCode: 0},
				{StepId: 3, Status: "Failed", ExitCode: 7},
			},
		}
		if !reflect.DeepEqual(result, want) {
			t.Fatalf("result = %+v, want %+v", result, want)
		}
	})

	t.Run("returns backend error after grace timeout when observed step stays missing", func(t *testing.T) {
		oldStub, oldFlags := stub, flags
		t.Cleanup(func() { stub, flags = oldStub, oldFlags })
		flags = &Flags{}

		client := &waitQuerySequenceClient{
			replies: []*protos.QueryJobsInfoReply{
				makeWaitJobReply(42, makeContainerStepInfo(42, 2, protos.JobStatus_Running, 0)),
				makeWaitJobReply(42),
			},
		}
		stub = client

		_, err := waitForContainerSteps(42, false, 5*time.Millisecond, time.Second, 5*time.Millisecond, 25*time.Millisecond)
		var craneErr *util.CraneError
		if !errors.As(err, &craneErr) || craneErr.Code != util.ErrorBackend {
			t.Fatalf("err = %v, want *util.CraneError(ErrorBackend)", err)
		}
		if !strings.Contains(err.Error(), "42.2") {
			t.Fatalf("err = %q, want unresolved step 42.2", err.Error())
		}
		if len(client.requests) < 2 {
			t.Fatalf("expected initial observation and missing-step query before failing, got %d requests", len(client.requests))
		}
	})

	t.Run("returns backend error after grace timeout when partial observed steps stay missing", func(t *testing.T) {
		oldStub, oldFlags := stub, flags
		t.Cleanup(func() { stub, flags = oldStub, oldFlags })
		flags = &Flags{}

		client := &waitQuerySequenceClient{
			replies: []*protos.QueryJobsInfoReply{
				makeWaitJobReply(42,
					makeContainerStepInfo(42, 2, protos.JobStatus_Completed, 0),
					makeContainerStepInfo(42, 3, protos.JobStatus_Running, 0),
				),
				makeWaitJobReply(42,
					makeContainerStepInfo(42, 2, protos.JobStatus_Completed, 0),
				),
			},
		}
		stub = client

		_, err := waitForContainerSteps(42, false, 5*time.Millisecond, time.Second, 5*time.Millisecond, 25*time.Millisecond)
		var craneErr *util.CraneError
		if !errors.As(err, &craneErr) || craneErr.Code != util.ErrorBackend {
			t.Fatalf("err = %v, want *util.CraneError(ErrorBackend)", err)
		}
		if !strings.Contains(err.Error(), "42.3") || strings.Contains(err.Error(), "42.2") {
			t.Fatalf("err = %q, want only unresolved step 42.3", err.Error())
		}
	})

	t.Run("cancels stalled archival retry RPC at remaining grace deadline", func(t *testing.T) {
		oldStub, oldFlags := stub, flags
		t.Cleanup(func() { stub, flags = oldStub, oldFlags })
		flags = &Flags{}

		client := &waitQuerySequenceClient{
			replies: []*protos.QueryJobsInfoReply{
				makeWaitJobReply(42, makeContainerStepInfo(42, 2, protos.JobStatus_Running, 0)),
				makeWaitJobReply(42),
			},
			blockAt: 3,
		}
		stub = client

		start := time.Now()
		_, err := waitForContainerSteps(42, false, 5*time.Millisecond, 5*time.Second, 5*time.Millisecond, 40*time.Millisecond)
		elapsed := time.Since(start)

		var craneErr *util.CraneError
		if !errors.As(err, &craneErr) || craneErr.Code != util.ErrorBackend {
			t.Fatalf("err = %v, want *util.CraneError(ErrorBackend)", err)
		}
		if !strings.Contains(err.Error(), "42.2") {
			t.Fatalf("err = %q, want unresolved step 42.2", err.Error())
		}
		if elapsed > 500*time.Millisecond {
			t.Fatalf("stalled archival retry took %v, expected cancellation near 40ms grace deadline", elapsed)
		}
	})

	t.Run("cancels stalled regular poll RPC at query timeout", func(t *testing.T) {
		oldStub, oldFlags := stub, flags
		t.Cleanup(func() { stub, flags = oldStub, oldFlags })
		flags = &Flags{}

		client := &waitQuerySequenceClient{
			blockAt: 1,
		}
		stub = client

		start := time.Now()
		_, err := waitForContainerSteps(42, false, 5*time.Millisecond, 30*time.Millisecond, 5*time.Millisecond, 200*time.Millisecond)
		elapsed := time.Since(start)

		var craneErr *util.CraneError
		if !errors.As(err, &craneErr) || craneErr.Code != util.ErrorNetwork || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("err = %v, want *util.CraneError(ErrorNetwork) wrapping context.DeadlineExceeded", err)
		}
		if elapsed > 500*time.Millisecond {
			t.Fatalf("stalled poll took %v, expected cancellation near 30ms query timeout", elapsed)
		}
	})
}

func TestWaitForContainerStepsExternalJobLifecycle(t *testing.T) {
	t.Run("waits across Pending, Suspended, Running (even when current steps are terminal), and transient job archival gap", func(t *testing.T) {
		oldStub, oldFlags := stub, flags
		t.Cleanup(func() { stub, flags = oldStub, oldFlags })
		flags = &Flags{}

		client := &waitQuerySequenceClient{
			replies: []*protos.QueryJobsInfoReply{
				makeWaitJobReplyWithStatus(55, protos.JobStatus_Pending),
				makeWaitJobReplyWithStatus(55, protos.JobStatus_Suspended,
					makeContainerStepInfo(55, 1, protos.JobStatus_Suspended, 0),
				),
				makeWaitJobReplyWithStatus(55, protos.JobStatus_Running,
					makeContainerStepInfo(55, 1, protos.JobStatus_Running, 0),
				),
				// Parent job is still Running even though all currently observed
				// container steps are terminal; external wait must keep waiting.
				makeWaitJobReplyWithStatus(55, protos.JobStatus_Running,
					makeContainerStepInfo(55, 1, protos.JobStatus_Completed, 0),
				),
				// Simulate job leaving RAM before ProcessFinalJobs_ commits has_job_info=true.
				makeEmptyWaitJobReply(),
				makeWaitJobReplyWithStatus(55, protos.JobStatus_Failed,
					makeContainerStepInfo(55, 1, protos.JobStatus_Completed, 0),
					makeContainerStepInfo(55, 2, protos.JobStatus_Failed, 9),
				),
			},
		}
		stub = client

		result, err := waitForContainerSteps(55, true, 5*time.Millisecond, time.Second, 5*time.Millisecond, 200*time.Millisecond)
		if err != nil {
			t.Fatalf("waitForContainerSteps error: %v", err)
		}
		if len(client.requests) != 6 {
			t.Fatalf("query count = %d, want 6", len(client.requests))
		}
		want := waitResult{
			JobId: 55,
			Steps: []waitStepStatus{
				{StepId: 1, Status: "Completed", ExitCode: 0},
				{StepId: 2, Status: "Failed", ExitCode: 9},
			},
		}
		if !reflect.DeepEqual(result, want) {
			t.Fatalf("result = %+v, want %+v", result, want)
		}
	})

	t.Run("fails immediately when external job was never found", func(t *testing.T) {
		oldStub, oldFlags := stub, flags
		t.Cleanup(func() { stub, flags = oldStub, oldFlags })
		flags = &Flags{}

		client := &waitQuerySequenceClient{
			replies: []*protos.QueryJobsInfoReply{makeEmptyWaitJobReply()},
		}
		stub = client

		_, err := waitForContainerSteps(999, true, 5*time.Millisecond, time.Second, 5*time.Millisecond, 200*time.Millisecond)
		var craneErr *util.CraneError
		if !errors.As(err, &craneErr) || craneErr.Code != util.ErrorBackend || !strings.Contains(err.Error(), "container job 999 not found") {
			t.Fatalf("err = %v, want ErrorBackend container job 999 not found", err)
		}
		if len(client.requests) != 1 {
			t.Fatalf("query count = %d, want 1 (no archival retry when job was never observed)", len(client.requests))
		}
	})

	t.Run("returns backend timeout error when observed external job stays missing during archival", func(t *testing.T) {
		oldStub, oldFlags := stub, flags
		t.Cleanup(func() { stub, flags = oldStub, oldFlags })
		flags = &Flags{}

		client := &waitQuerySequenceClient{
			replies: []*protos.QueryJobsInfoReply{
				makeWaitJobReplyWithStatus(55, protos.JobStatus_Running,
					makeContainerStepInfo(55, 1, protos.JobStatus_Running, 0),
				),
				makeEmptyWaitJobReply(),
			},
		}
		stub = client

		_, err := waitForContainerSteps(55, true, 5*time.Millisecond, time.Second, 5*time.Millisecond, 25*time.Millisecond)
		var craneErr *util.CraneError
		if !errors.As(err, &craneErr) || craneErr.Code != util.ErrorBackend || !strings.Contains(err.Error(), "container job 55") {
			t.Fatalf("err = %v, want ErrorBackend mentioning container job 55", err)
		}
	})

	t.Run("cancels stalled job archival retry at grace deadline and reports container job ID", func(t *testing.T) {
		oldStub, oldFlags := stub, flags
		t.Cleanup(func() { stub, flags = oldStub, oldFlags })
		flags = &Flags{}

		client := &waitQuerySequenceClient{
			replies: []*protos.QueryJobsInfoReply{
				makeWaitJobReplyWithStatus(55, protos.JobStatus_Running,
					makeContainerStepInfo(55, 1, protos.JobStatus_Running, 0),
				),
				makeEmptyWaitJobReply(),
			},
			blockAt: 3,
		}
		stub = client

		start := time.Now()
		_, err := waitForContainerSteps(55, true, 5*time.Millisecond, 5*time.Second, 5*time.Millisecond, 40*time.Millisecond)
		elapsed := time.Since(start)

		var craneErr *util.CraneError
		if !errors.As(err, &craneErr) || craneErr.Code != util.ErrorBackend || !strings.Contains(err.Error(), "container job 55") {
			t.Fatalf("err = %v, want ErrorBackend mentioning container job 55", err)
		}
		if elapsed > 500*time.Millisecond {
			t.Fatalf("stalled job archival retry took %v, expected cancellation near 40ms grace deadline", elapsed)
		}
	})

	t.Run("resets observed steps when external container job requeues to a newer attempt", func(t *testing.T) {
		oldStub, oldFlags := stub, flags
		t.Cleanup(func() { stub, flags = oldStub, oldFlags })
		flags = &Flags{}

		client := &waitQuerySequenceClient{
			replies: []*protos.QueryJobsInfoReply{
				makeWaitJobReplyWithRequeue(55, protos.JobStatus_Running, 0,
					makeContainerStepInfo(55, 1, protos.JobStatus_Completed, 0),
					makeContainerStepInfo(55, 2, protos.JobStatus_Running, 0),
				),
				// Requeued attempt 1 resets step IDs and completes with only step 1.
				makeWaitJobReplyWithRequeue(55, protos.JobStatus_Completed, 1,
					makeContainerStepInfo(55, 1, protos.JobStatus_Completed, 0),
				),
			},
		}
		stub = client

		result, err := waitForContainerSteps(55, true, 5*time.Millisecond, time.Second, 5*time.Millisecond, 50*time.Millisecond)
		if err != nil {
			t.Fatalf("waitForContainerSteps error: %v", err)
		}
		if len(client.requests) != 2 {
			t.Fatalf("query count = %d, want 2", len(client.requests))
		}
		want := waitResult{
			JobId: 55,
			Steps: []waitStepStatus{
				{StepId: 1, Status: "Completed", ExitCode: 0},
			},
		}
		if !reflect.DeepEqual(result, want) {
			t.Fatalf("result = %+v, want %+v", result, want)
		}
	})

	t.Run("retries through stale archived lower requeue_count until newer attempt is archived", func(t *testing.T) {
		oldStub, oldFlags := stub, flags
		t.Cleanup(func() { stub, flags = oldStub, oldFlags })
		flags = &Flags{}

		client := &waitQuerySequenceClient{
			replies: []*protos.QueryJobsInfoReply{
				makeWaitJobReplyWithRequeue(55, protos.JobStatus_Running, 1,
					makeContainerStepInfo(55, 1, protos.JobStatus_Running, 0),
				),
				// Simulate attempt 1 leaving RAM before archival commits: MongoDB fallback returns stale attempt 0.
				makeWaitJobReplyWithRequeue(55, protos.JobStatus_Failed, 0,
					makeContainerStepInfo(55, 1, protos.JobStatus_Failed, 99),
				),
				// Next retry observes archived attempt 1.
				makeWaitJobReplyWithRequeue(55, protos.JobStatus_Completed, 1,
					makeContainerStepInfo(55, 1, protos.JobStatus_Completed, 0),
				),
			},
		}
		stub = client

		result, err := waitForContainerSteps(55, true, 5*time.Millisecond, time.Second, 5*time.Millisecond, 200*time.Millisecond)
		if err != nil {
			t.Fatalf("waitForContainerSteps error: %v", err)
		}
		if len(client.requests) != 3 {
			t.Fatalf("query count = %d, want 3", len(client.requests))
		}
		want := waitResult{
			JobId: 55,
			Steps: []waitStepStatus{
				{StepId: 1, Status: "Completed", ExitCode: 0},
			},
		}
		if !reflect.DeepEqual(result, want) {
			t.Fatalf("result = %+v, want %+v", result, want)
		}
	})

	t.Run("times out with backend error if stale lower requeue_count persists past archival grace", func(t *testing.T) {
		oldStub, oldFlags := stub, flags
		t.Cleanup(func() { stub, flags = oldStub, oldFlags })
		flags = &Flags{}

		client := &waitQuerySequenceClient{
			replies: []*protos.QueryJobsInfoReply{
				makeWaitJobReplyWithRequeue(55, protos.JobStatus_Running, 1,
					makeContainerStepInfo(55, 1, protos.JobStatus_Running, 0),
				),
				makeWaitJobReplyWithRequeue(55, protos.JobStatus_Failed, 0,
					makeContainerStepInfo(55, 1, protos.JobStatus_Failed, 99),
				),
			},
		}
		stub = client

		_, err := waitForContainerSteps(55, true, 5*time.Millisecond, time.Second, 5*time.Millisecond, 25*time.Millisecond)
		var craneErr *util.CraneError
		if !errors.As(err, &craneErr) || craneErr.Code != util.ErrorBackend || !strings.Contains(err.Error(), "container job 55") {
			t.Fatalf("err = %v, want ErrorBackend mentioning container job 55", err)
		}
	})
}

func TestWaitExecutePrintsStatusesAndExitCodesAndExitsZero(t *testing.T) {
	setupJob := func(t *testing.T, jobID uint32, craneJobIDEnv string, jobStatus protos.JobStatus, steps ...*protos.StepInfo) {
		t.Helper()
		oldStub, oldFlags := stub, flags
		t.Cleanup(func() { stub, flags = oldStub, oldFlags })
		flags = &Flags{Wait: WaitFlags{Interval: minWaitIntervalSeconds}}
		if craneJobIDEnv == "" {
			unsetEnvForTest(t, "CRANE_JOB_ID")
		} else {
			t.Setenv("CRANE_JOB_ID", craneJobIDEnv)
		}
		stub = &waitQuerySequenceClient{
			replies: []*protos.QueryJobsInfoReply{makeWaitJobReplyWithStatus(jobID, jobStatus, steps...)},
		}
	}

	sampleSteps := []*protos.StepInfo{
		makeContainerStepInfo(42, 3, protos.JobStatus_Failed, 7),
		makeContainerStepInfo(42, 2, protos.JobStatus_Completed, 0),
		makeContainerStepInfo(42, 4, protos.JobStatus_OutOfMemory, 265),
		makeContainerStepInfo(42, 5, protos.JobStatus_Failed, 324),
	}

	t.Run("text mode prints table with status and exit code", func(t *testing.T) {
		setupJob(t, 42, "42", protos.JobStatus_Running, sampleSteps...)
		out, err := testutil.CaptureStdout(t, func() error {
			return waitExecute(&cobra.Command{}, nil)
		})
		if err != nil {
			t.Fatalf("waitExecute returned error on failed steps: %v", err)
		}

		lines := strings.Split(strings.TrimSpace(out), "\n")
		if len(lines) != 5 {
			t.Fatalf("expected 5 lines (header + 4 steps), got %d:\n%s", len(lines), out)
		}
		if got := strings.Fields(lines[0]); !reflect.DeepEqual(got, []string{"CONTAINER", "STATUS", "EXITCODE"}) {
			t.Fatalf("header = %v, want [CONTAINER STATUS EXITCODE]", got)
		}
		wantRows := [][]string{
			{"42.2", "COMPLETED", "0:0"},
			{"42.3", "FAILED", "7:0"},
			{"42.4", "OUTOFMEMORY", "0:9"},
			{"42.5", "FAILED", "0:68"},
		}
		for i, wantRow := range wantRows {
			if got := strings.Fields(lines[i+1]); !reflect.DeepEqual(got, wantRow) {
				t.Fatalf("row %d = %v, want %v (full output:\n%s)", i+1, got, wantRow, out)
			}
		}
	})

	t.Run("json mode includes step status strings and explicit exit_code", func(t *testing.T) {
		setupJob(t, 42, "42", protos.JobStatus_Running, sampleSteps...)
		flags.Global.Json = true
		out, err := testutil.CaptureStdout(t, func() error {
			return waitExecute(&cobra.Command{}, nil)
		})
		if err != nil {
			t.Fatalf("waitExecute --json returned error on failed steps: %v", err)
		}

		// Verify explicit exit_code:0 is emitted and not omitted.
		if !strings.Contains(out, `"exit_code":0`) {
			t.Fatalf("json output omitted explicit zero exit_code: %s", out)
		}

		var parsed struct {
			Action string     `json:"action"`
			Data   waitResult `json:"data"`
		}
		if err := json.Unmarshal([]byte(out), &parsed); err != nil {
			t.Fatalf("invalid json output %q: %v", out, err)
		}
		if parsed.Action != "wait" {
			t.Fatalf("action = %q, want wait", parsed.Action)
		}
		want := waitResult{
			JobId: 42,
			Steps: []waitStepStatus{
				{StepId: 2, Status: "Completed", ExitCode: 0},
				{StepId: 3, Status: "Failed", ExitCode: 7},
				{StepId: 4, Status: "OutOfMemory", ExitCode: 265},
				{StepId: 5, Status: "Failed", ExitCode: 324},
			},
		}
		if !reflect.DeepEqual(parsed.Data, want) {
			t.Fatalf("data = %+v, want %+v", parsed.Data, want)
		}
	})

	t.Run("explicit JOBID works outside job without CRANE_JOB_ID", func(t *testing.T) {
		setupJob(t, 88, "", protos.JobStatus_Failed,
			makeContainerStepInfo(88, 1, protos.JobStatus_Failed, 13),
		)
		out, err := testutil.CaptureStdout(t, func() error {
			return waitExecute(&cobra.Command{}, []string{"88"})
		})
		if err != nil {
			t.Fatalf("waitExecute(88) returned error: %v", err)
		}
		lines := strings.Split(strings.TrimSpace(out), "\n")
		if len(lines) != 2 {
			t.Fatalf("expected 2 lines (header + 1 step), got %d:\n%s", len(lines), out)
		}
		if got := strings.Fields(lines[1]); !reflect.DeepEqual(got, []string{"88.1", "FAILED", "13:0"}) {
			t.Fatalf("row 1 = %v, want [88.1 FAILED 13:0]", got)
		}
	})

	t.Run("text mode with no container steps prints summary line", func(t *testing.T) {
		setupJob(t, 42, "42", protos.JobStatus_Running)
		out, err := testutil.CaptureStdout(t, func() error {
			return waitExecute(&cobra.Command{}, nil)
		})
		if err != nil {
			t.Fatalf("waitExecute error: %v", err)
		}
		if got := strings.TrimSpace(out); got != "All container steps in job 42 have finished." {
			t.Fatalf("output = %q, want summary line", got)
		}
	})
}
