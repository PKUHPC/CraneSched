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
	"math"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"google.golang.org/grpc"
)

func checkContainerStepsDone(jobId uint32) (bool, waitResult, error) {
	done, _, result, err := checkContainerStepsDoneContext(context.Background(), jobId, false, 0)
	return done, result, err
}

type waitQuerySequenceClient struct {
	protos.CraneCtldClient
	requests       []*protos.QueryJobsInfoRequest
	replies        []*protos.QueryJobsInfoReply
	blockAt        int // 1-based call index that blocks until ctx.Done()
	blockEntered   bool
	blockCancelled bool
}

func (c *waitQuerySequenceClient) QueryJobsInfo(ctx context.Context, request *protos.QueryJobsInfoRequest, _ ...grpc.CallOption) (*protos.QueryJobsInfoReply, error) {
	if request.Uid == nil {
		panic("missing caller UID")
	}
	c.requests = append(c.requests, request)
	callIdx := len(c.requests)
	if c.blockAt > 0 && callIdx == c.blockAt {
		c.blockEntered = true
		if _, hasDeadline := ctx.Deadline(); !hasDeadline {
			return nil, errors.New("expected query context with deadline")
		}
		select {
		case <-ctx.Done():
			c.blockCancelled = true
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

func installWaitTestClient(t *testing.T, replies []*protos.QueryJobsInfoReply, blockAt int) *waitQuerySequenceClient {
	t.Helper()
	oldStub := stub
	t.Cleanup(func() { stub = oldStub })
	client := &waitQuerySequenceClient{
		replies: replies,
		blockAt: blockAt,
	}
	stub = client
	return client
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
	for _, tc := range []struct {
		name           string
		env            string
		unsetEnv       bool
		args           []string
		wantJobID      uint32
		wantWaitForJob bool
	}{
		{"no args inside job targets current job without waiting on parent terminal status", "42", false, nil, 42, false},
		{"explicit JOBID matching current CRANE_JOB_ID avoids self-deadlock", "42", false, []string{"42"}, 42, false},
		{"explicit JOBID different from CRANE_JOB_ID waits for external job terminal status", "42", false, []string{"99"}, 99, true},
		{"explicit JOBID outside job waits for external job terminal status", "", true, []string{"77"}, 77, true},
		{"explicit JOBID succeeds even if CRANE_JOB_ID is invalid", "bogus", false, []string{"77"}, 77, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.unsetEnv {
				unsetEnvForTest(t, "CRANE_JOB_ID")
			} else {
				t.Setenv("CRANE_JOB_ID", tc.env)
			}
			jobID, waitForJob, err := resolveWaitTarget(tc.args)
			if err != nil || jobID != tc.wantJobID || waitForJob != tc.wantWaitForJob {
				t.Fatalf("resolveWaitTarget(%v) = (%d, %v, %v), want (%d, %v, nil)",
					tc.args, jobID, waitForJob, err, tc.wantJobID, tc.wantWaitForJob)
			}
		})
	}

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
	client := installWaitTestClient(t, []*protos.QueryJobsInfoReply{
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
	}, 0)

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
		client := installWaitTestClient(t, []*protos.QueryJobsInfoReply{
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
		}, 0)

		result, err := waitForContainerSteps(42, false, 0, 5*time.Millisecond, time.Second, 5*time.Millisecond, 200*time.Millisecond)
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

	for _, tc := range []struct {
		name         string
		replies      []*protos.QueryJobsInfoReply
		wantStepRef  string
		forbidRef    string
		checkMinReqs bool
	}{
		{
			name: "returns backend error after grace timeout when observed step stays missing",
			replies: []*protos.QueryJobsInfoReply{
				makeWaitJobReply(42, makeContainerStepInfo(42, 2, protos.JobStatus_Running, 0)),
				makeWaitJobReply(42),
			},
			wantStepRef:  "42.2",
			checkMinReqs: true,
		},
		{
			name: "returns backend error after grace timeout when partial observed steps stay missing",
			replies: []*protos.QueryJobsInfoReply{
				makeWaitJobReply(42,
					makeContainerStepInfo(42, 2, protos.JobStatus_Completed, 0),
					makeContainerStepInfo(42, 3, protos.JobStatus_Running, 0),
				),
				makeWaitJobReply(42,
					makeContainerStepInfo(42, 2, protos.JobStatus_Completed, 0),
				),
			},
			wantStepRef: "42.3",
			forbidRef:   "42.2",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := installWaitTestClient(t, tc.replies, 0)

			_, err := waitForContainerSteps(42, false, 0, 5*time.Millisecond, time.Second, 5*time.Millisecond, 25*time.Millisecond)
			var craneErr *util.CraneError
			if !errors.As(err, &craneErr) || craneErr.Code != util.ErrorBackend {
				t.Fatalf("err = %v, want *util.CraneError(ErrorBackend)", err)
			}
			if !strings.Contains(err.Error(), tc.wantStepRef) || (tc.forbidRef != "" && strings.Contains(err.Error(), tc.forbidRef)) {
				t.Fatalf("err = %q, want unresolved %s (without %q)", err.Error(), tc.wantStepRef, tc.forbidRef)
			}
			if tc.checkMinReqs && len(client.requests) < 2 {
				t.Fatalf("expected initial observation and missing-step query before failing, got %d requests", len(client.requests))
			}
		})
	}

	t.Run("cancels stalled archival retry RPC at remaining grace deadline", func(t *testing.T) {
		client := installWaitTestClient(t, []*protos.QueryJobsInfoReply{
			makeWaitJobReply(42, makeContainerStepInfo(42, 2, protos.JobStatus_Running, 0)),
			makeWaitJobReply(42),
		}, 3)

		start := time.Now()
		_, err := waitForContainerSteps(42, false, 0, 5*time.Millisecond, 5*time.Second, 5*time.Millisecond, 150*time.Millisecond)
		elapsed := time.Since(start)

		var craneErr *util.CraneError
		if !errors.As(err, &craneErr) || craneErr.Code != util.ErrorBackend {
			t.Fatalf("err = %v, want *util.CraneError(ErrorBackend)", err)
		}
		if !strings.Contains(err.Error(), "42.2") {
			t.Fatalf("err = %q, want unresolved step 42.2", err.Error())
		}
		if elapsed > 600*time.Millisecond {
			t.Fatalf("stalled archival retry took %v, expected cancellation near 150ms grace deadline", elapsed)
		}
		if len(client.requests) != 3 || !client.blockEntered || !client.blockCancelled {
			t.Fatalf("requests=%d entered=%v cancelled=%v, want blocked third query cancelled at grace deadline",
				len(client.requests), client.blockEntered, client.blockCancelled)
		}
	})

	t.Run("cancels stalled regular poll RPC at query timeout", func(t *testing.T) {
		client := installWaitTestClient(t, nil, 1)

		start := time.Now()
		_, err := waitForContainerSteps(42, false, 0, 5*time.Millisecond, 30*time.Millisecond, 5*time.Millisecond, 200*time.Millisecond)
		elapsed := time.Since(start)

		var craneErr *util.CraneError
		if !errors.As(err, &craneErr) || craneErr.Code != util.ErrorNetwork || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("err = %v, want *util.CraneError(ErrorNetwork) wrapping context.DeadlineExceeded", err)
		}
		if elapsed > 500*time.Millisecond {
			t.Fatalf("stalled poll took %v, expected cancellation near 30ms query timeout", elapsed)
		}
		if len(client.requests) != 1 || !client.blockEntered || !client.blockCancelled {
			t.Fatalf("requests=%d entered=%v cancelled=%v, want blocked first query cancelled at query timeout",
				len(client.requests), client.blockEntered, client.blockCancelled)
		}
	})
}

func TestWaitForContainerStepsExternalJobLifecycle(t *testing.T) {
	t.Run("waits across Pending, Suspended, Running (even when current steps are terminal), and transient job archival gap", func(t *testing.T) {
		client := installWaitTestClient(t, []*protos.QueryJobsInfoReply{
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
		}, 0)

		result, err := waitForContainerSteps(55, true, 0, 5*time.Millisecond, time.Second, 5*time.Millisecond, 200*time.Millisecond)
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
		client := installWaitTestClient(t, []*protos.QueryJobsInfoReply{makeEmptyWaitJobReply()}, 0)

		_, err := waitForContainerSteps(999, true, 0, 5*time.Millisecond, time.Second, 5*time.Millisecond, 200*time.Millisecond)
		var craneErr *util.CraneError
		if !errors.As(err, &craneErr) || craneErr.Code != util.ErrorBackend || !strings.Contains(err.Error(), "container job 999 not found") {
			t.Fatalf("err = %v, want ErrorBackend container job 999 not found", err)
		}
		if len(client.requests) != 1 {
			t.Fatalf("query count = %d, want 1 (no archival retry when job was never observed)", len(client.requests))
		}
	})

	missingJobReplies := []*protos.QueryJobsInfoReply{
		makeWaitJobReplyWithStatus(55, protos.JobStatus_Running,
			makeContainerStepInfo(55, 1, protos.JobStatus_Running, 0),
		),
		makeEmptyWaitJobReply(),
	}

	t.Run("returns backend timeout error when observed external job stays missing during archival", func(t *testing.T) {
		installWaitTestClient(t, missingJobReplies, 0)

		_, err := waitForContainerSteps(55, true, 0, 5*time.Millisecond, time.Second, 5*time.Millisecond, 25*time.Millisecond)
		var craneErr *util.CraneError
		if !errors.As(err, &craneErr) || craneErr.Code != util.ErrorBackend || !strings.Contains(err.Error(), "container job 55") {
			t.Fatalf("err = %v, want ErrorBackend mentioning container job 55", err)
		}
	})

	t.Run("cancels stalled job archival retry at grace deadline and reports container job ID", func(t *testing.T) {
		client := installWaitTestClient(t, missingJobReplies, 3)

		start := time.Now()
		_, err := waitForContainerSteps(55, true, 0, 5*time.Millisecond, 5*time.Second, 5*time.Millisecond, 150*time.Millisecond)
		elapsed := time.Since(start)

		var craneErr *util.CraneError
		if !errors.As(err, &craneErr) || craneErr.Code != util.ErrorBackend || !strings.Contains(err.Error(), "container job 55") {
			t.Fatalf("err = %v, want ErrorBackend mentioning container job 55", err)
		}
		if elapsed > 600*time.Millisecond {
			t.Fatalf("stalled job archival retry took %v, expected cancellation near 150ms grace deadline", elapsed)
		}
		if len(client.requests) != 3 || !client.blockEntered || !client.blockCancelled {
			t.Fatalf("requests=%d entered=%v cancelled=%v, want blocked third query cancelled at grace deadline",
				len(client.requests), client.blockEntered, client.blockCancelled)
		}
	})

	t.Run("resets observed steps when external container job requeues to a newer attempt", func(t *testing.T) {
		client := installWaitTestClient(t, []*protos.QueryJobsInfoReply{
			makeWaitJobReplyWithRequeue(55, protos.JobStatus_Running, 0,
				makeContainerStepInfo(55, 1, protos.JobStatus_Completed, 0),
				makeContainerStepInfo(55, 2, protos.JobStatus_Running, 0),
			),
			// Requeued attempt 1 resets step IDs and completes with only step 1.
			makeWaitJobReplyWithRequeue(55, protos.JobStatus_Completed, 1,
				makeContainerStepInfo(55, 1, protos.JobStatus_Completed, 0),
			),
		}, 0)

		result, err := waitForContainerSteps(55, true, 0, 5*time.Millisecond, time.Second, 5*time.Millisecond, 50*time.Millisecond)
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

	staleAttemptPrefix := []*protos.QueryJobsInfoReply{
		makeWaitJobReplyWithRequeue(55, protos.JobStatus_Running, 1,
			makeContainerStepInfo(55, 1, protos.JobStatus_Running, 0),
		),
		// Simulate attempt 1 leaving RAM before archival commits: MongoDB fallback returns stale attempt 0.
		makeWaitJobReplyWithRequeue(55, protos.JobStatus_Failed, 0,
			makeContainerStepInfo(55, 1, protos.JobStatus_Failed, 99),
		),
	}

	t.Run("retries through stale archived lower requeue_count until newer attempt is archived", func(t *testing.T) {
		replies := append(append([]*protos.QueryJobsInfoReply(nil), staleAttemptPrefix...),
			makeWaitJobReplyWithRequeue(55, protos.JobStatus_Completed, 1,
				makeContainerStepInfo(55, 1, protos.JobStatus_Completed, 0),
			),
		)
		client := installWaitTestClient(t, replies, 0)

		result, err := waitForContainerSteps(55, true, 0, 5*time.Millisecond, time.Second, 5*time.Millisecond, 200*time.Millisecond)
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
		installWaitTestClient(t, staleAttemptPrefix, 0)

		_, err := waitForContainerSteps(55, true, 0, 5*time.Millisecond, time.Second, 5*time.Millisecond, 25*time.Millisecond)
		var craneErr *util.CraneError
		if !errors.As(err, &craneErr) || craneErr.Code != util.ErrorBackend || !strings.Contains(err.Error(), "container job 55") {
			t.Fatalf("err = %v, want ErrorBackend mentioning container job 55", err)
		}
	})
}

func TestWaitExecutePrintsStatusesAndExitCodesAndExitsZero(t *testing.T) {
	setupJob := func(t *testing.T, jobID uint32, craneJobIDEnv string, jobStatus protos.JobStatus, steps ...*protos.StepInfo) {
		t.Helper()
		oldFlags := flags
		t.Cleanup(func() { flags = oldFlags })
		flags = &Flags{Wait: WaitFlags{Interval: minWaitIntervalSeconds}}
		unsetEnvForTest(t, "CRANE_STEP_ID")
		if craneJobIDEnv == "" {
			unsetEnvForTest(t, "CRANE_JOB_ID")
		} else {
			t.Setenv("CRANE_JOB_ID", craneJobIDEnv)
		}
		installWaitTestClient(t, []*protos.QueryJobsInfoReply{
			makeWaitJobReplyWithStatus(jobID, jobStatus, steps...),
		}, 0)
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

func TestParseWaitIntervalBounds(t *testing.T) {
	for _, seconds := range []int{-1, 0, minWaitIntervalSeconds - 1} {
		if _, err := parseWaitInterval(seconds); err == nil {
			t.Fatalf("parseWaitInterval(%d) succeeded, want lower-bound error", seconds)
		} else {
			var craneErr *util.CraneError
			if !errors.As(err, &craneErr) || craneErr.Code != util.ErrorCmdArg || !strings.Contains(err.Error(), "at least") {
				t.Fatalf("parseWaitInterval(%d) err = %v, want ErrorCmdArg mentioning at least", seconds, err)
			}
		}
	}

	for _, seconds := range []int{minWaitIntervalSeconds, defaultWaitIntervalSeconds} {
		got, err := parseWaitInterval(seconds)
		if err != nil || got != time.Duration(seconds)*time.Second {
			t.Fatalf("parseWaitInterval(%d) = (%v, %v), want (%v, nil)", seconds, got, err, time.Duration(seconds)*time.Second)
		}
	}

	if int64(math.MaxInt) > maxWaitIntervalSeconds {
		maxAllowed := int(maxWaitIntervalSeconds)
		got, err := parseWaitInterval(maxAllowed)
		if err != nil || got <= 0 || got != time.Duration(maxAllowed)*time.Second {
			t.Fatalf("parseWaitInterval(%d) = (%v, %v), want positive duration", maxAllowed, got, err)
		}

		for _, seconds := range []int{maxAllowed + 1, math.MaxInt} {
			_, err := parseWaitInterval(seconds)
			var craneErr *util.CraneError
			if !errors.As(err, &craneErr) || craneErr.Code != util.ErrorCmdArg || !strings.Contains(err.Error(), "at most") {
				t.Fatalf("parseWaitInterval(%d) err = %v, want ErrorCmdArg mentioning at most", seconds, err)
			}
		}
	}
}

func TestWaitRejectsSelfContainerStepAndAllowsHostBatchOrExternalWait(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
	}{
		{name: "explicit current JOBID from inside container step", args: []string{"42"}},
		{name: "no-arg wait from inside container step", args: nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			oldFlags := flags
			t.Cleanup(func() { flags = oldFlags })
			flags = &Flags{Wait: WaitFlags{Interval: minWaitIntervalSeconds}}
			t.Setenv("CRANE_JOB_ID", "42")
			t.Setenv("CRANE_STEP_ID", "2")

			client := installWaitTestClient(t, []*protos.QueryJobsInfoReply{
				makeWaitJobReply(42,
					makeContainerStepInfo(42, 2, protos.JobStatus_Running, 0),
					makeContainerStepInfo(42, 3, protos.JobStatus_Running, 0),
				),
			}, 0)

			err := waitExecute(&cobra.Command{}, tc.args)
			var craneErr *util.CraneError
			if !errors.As(err, &craneErr) || craneErr.Code != util.ErrorCmdArg || !strings.Contains(err.Error(), "42.2") {
				t.Fatalf("waitExecute(%v) err = %v, want ErrorCmdArg mentioning 42.2", tc.args, err)
			}
			if len(client.requests) != 1 {
				t.Fatalf("query count = %d, want 1 (must fail immediately without self-deadlock)", len(client.requests))
			}
		})
	}

	t.Run("host batch script step (no ContainerMeta) continues waiting for sibling container step", func(t *testing.T) {
		client := installWaitTestClient(t, []*protos.QueryJobsInfoReply{
			makeWaitJobReply(42,
				&protos.StepInfo{
					JobId:           42,
					StepId:          1,
					Type:            protos.JobType_Container,
					Status:          protos.JobStatus_Running,
					QueryVisibility: protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
				},
				makeContainerStepInfo(42, 2, protos.JobStatus_Running, 0),
			),
			makeWaitJobReply(42,
				&protos.StepInfo{
					JobId:           42,
					StepId:          1,
					Type:            protos.JobType_Container,
					Status:          protos.JobStatus_Running,
					QueryVisibility: protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
				},
				makeContainerStepInfo(42, 2, protos.JobStatus_Completed, 0),
			),
		}, 0)

		result, err := waitForContainerSteps(42, false, 1, 5*time.Millisecond, time.Second, 5*time.Millisecond, 50*time.Millisecond)
		if err != nil {
			t.Fatalf("waitForContainerSteps error: %v", err)
		}
		if len(client.requests) != 2 {
			t.Fatalf("query count = %d, want 2", len(client.requests))
		}
		want := waitResult{
			JobId: 42,
			Steps: []waitStepStatus{{StepId: 2, Status: "Completed", ExitCode: 0}},
		}
		if !reflect.DeepEqual(result, want) {
			t.Fatalf("result = %+v, want %+v", result, want)
		}
	})

	t.Run("external JOBID wait from inside container step is allowed even with matching step number", func(t *testing.T) {
		oldFlags := flags
		t.Cleanup(func() { flags = oldFlags })
		flags = &Flags{Wait: WaitFlags{Interval: minWaitIntervalSeconds}}
		t.Setenv("CRANE_JOB_ID", "42")
		t.Setenv("CRANE_STEP_ID", "2")

		installWaitTestClient(t, []*protos.QueryJobsInfoReply{
			makeWaitJobReplyWithStatus(99, protos.JobStatus_Completed,
				makeContainerStepInfo(99, 2, protos.JobStatus_Completed, 0),
			),
		}, 0)

		out, err := testutil.CaptureStdout(t, func() error {
			return waitExecute(&cobra.Command{}, []string{"99"})
		})
		if err != nil {
			t.Fatalf("waitExecute(99) error: %v", err)
		}
		if !strings.Contains(out, "99.2") {
			t.Fatalf("output = %q, want 99.2", out)
		}
	})
}
