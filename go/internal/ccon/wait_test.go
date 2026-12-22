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
	return &protos.QueryJobsInfoReply{
		Ok: true,
		JobInfoList: []*protos.JobInfo{{
			JobId:           jobID,
			Type:            protos.JobType_Container,
			QueryVisibility: protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
			StepInfoList:    steps,
		}},
	}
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

		result, err := waitForContainerSteps(42, 5*time.Millisecond, time.Second, 5*time.Millisecond, 200*time.Millisecond)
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

		_, err := waitForContainerSteps(42, 5*time.Millisecond, time.Second, 5*time.Millisecond, 25*time.Millisecond)
		var craneErr *util.CraneError
		if !errors.As(err, &craneErr) || craneErr.Code != util.ErrorBackend {
			t.Fatalf("err = %v, want *util.CraneError(ErrorBackend)", err)
		}
		if !strings.Contains(err.Error(), "42.2") {
			t.Fatalf("err = %q, want unresolved step 42.2", err.Error())
		}
		if len(client.requests) < 3 {
			t.Fatalf("expected archival grace retries before failing, got %d requests", len(client.requests))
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

		_, err := waitForContainerSteps(42, 5*time.Millisecond, time.Second, 5*time.Millisecond, 25*time.Millisecond)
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
		_, err := waitForContainerSteps(42, 5*time.Millisecond, 5*time.Second, 5*time.Millisecond, 40*time.Millisecond)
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
		_, err := waitForContainerSteps(42, 5*time.Millisecond, 30*time.Millisecond, 5*time.Millisecond, 200*time.Millisecond)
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

func TestWaitExecutePrintsStatusesAndExitCodesAndExitsZero(t *testing.T) {
	setupJob := func(t *testing.T, steps ...*protos.StepInfo) {
		t.Helper()
		oldStub, oldFlags := stub, flags
		t.Cleanup(func() { stub, flags = oldStub, oldFlags })
		flags = &Flags{Wait: WaitFlags{Interval: minWaitIntervalSeconds}}
		t.Setenv("CRANE_JOB_ID", "42")
		stub = &waitQuerySequenceClient{
			replies: []*protos.QueryJobsInfoReply{makeWaitJobReply(42, steps...)},
		}
	}

	sampleSteps := []*protos.StepInfo{
		makeContainerStepInfo(42, 3, protos.JobStatus_Failed, 7),
		makeContainerStepInfo(42, 2, protos.JobStatus_Completed, 0),
		makeContainerStepInfo(42, 4, protos.JobStatus_OutOfMemory, 265),
		makeContainerStepInfo(42, 5, protos.JobStatus_Failed, 324),
	}

	t.Run("text mode prints table with status and exit code", func(t *testing.T) {
		setupJob(t, sampleSteps...)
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
		setupJob(t, sampleSteps...)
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

	t.Run("text mode with no container steps prints summary line", func(t *testing.T) {
		setupJob(t)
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
