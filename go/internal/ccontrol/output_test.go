package ccontrol

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"github.com/PKUHPC/CraneSched/go/internal/testutil"
	"github.com/PKUHPC/CraneSched/go/internal/util"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func makeTestJob(id, uid, gid uint32, account string) *protos.JobInfo {
	return &protos.JobInfo{
		JobId:           id,
		Name:            fmt.Sprintf("job-%d", id),
		Uid:             uid,
		Gid:             gid,
		Account:         account,
		TimeLimit:       durationpb.New(time.Hour),
		Partition:       "CPU",
		SubmitHostname:  "login1",
		QueryVisibility: protos.QueryVisibility_QUERY_VISIBILITY_PUBLIC,
	}
}

func withDisplayLookups(t *testing.T, users map[uint32]string, groups map[uint32]string) {
	t.Helper()
	oldUserLookup, oldGroupLookup := lookupUserDisplayName, lookupGroupDisplayName
	t.Cleanup(func() {
		lookupUserDisplayName = oldUserLookup
		lookupGroupDisplayName = oldGroupLookup
	})
	lookupUserDisplayName = func(uid uint32) string {
		if name, ok := users[uid]; ok {
			return name
		}
		return strconv.FormatUint(uint64(uid), 10)
	}
	lookupGroupDisplayName = func(gid uint32) string {
		if name, ok := groups[gid]; ok {
			return name
		}
		return strconv.FormatUint(uint64(gid), 10)
	}
}

func TestPrintJobDetailsIdentityFallback(t *testing.T) {
	cases := []struct {
		name     string
		users    map[uint32]string
		groups   map[uint32]string
		wantLine string
	}{
		{
			name:     "both resolved",
			users:    map[uint32]string{69991: "2406396217"},
			groups:   map[uint32]string{70776: "hpcgroup"},
			wantLine: "\tUser=2406396217(69991) GroupId=hpcgroup(70776) Account=acct1\n",
		},
		{
			name:     "user resolved and group missing",
			users:    map[uint32]string{69991: "2406396217"},
			groups:   map[uint32]string{},
			wantLine: "\tUser=2406396217(69991) GroupId=70776(70776) Account=acct1\n",
		},
		{
			name:     "user missing and group resolved",
			users:    map[uint32]string{},
			groups:   map[uint32]string{70776: "hpcgroup"},
			wantLine: "\tUser=69991(69991) GroupId=hpcgroup(70776) Account=acct1\n",
		},
		{
			name:     "both missing",
			users:    map[uint32]string{},
			groups:   map[uint32]string{},
			wantLine: "\tUser=69991(69991) GroupId=70776(70776) Account=acct1\n",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			withDisplayLookups(t, tc.users, tc.groups)
			job := makeTestJob(101, 69991, 70776, "acct1")
			output, err := testutil.CaptureStdout(t, func() error { return printJobDetails(job) })
			if err != nil {
				t.Fatalf("printJobDetails() error = %v", err)
			}
			if !strings.Contains(output, tc.wantLine) {
				t.Fatalf("output missing %q:\n%s", tc.wantLine, output)
			}
			if !strings.Contains(output, "\tSubmitNode=login1\n") {
				t.Fatalf("output truncated before SubmitNode:\n%s", output)
			}
		})
	}
}

func TestPrintJobDetailsRealUnknownIDsFallback(t *testing.T) {
	const unknownID = ^uint32(0)
	job := makeTestJob(102, unknownID, unknownID, "acct1")
	output, err := testutil.CaptureStdout(t, func() error { return printJobDetails(job) })
	if err != nil {
		t.Fatalf("printJobDetails() error = %v", err)
	}
	want := fmt.Sprintf("\tUser=%d(%d) GroupId=%d(%d) Account=acct1\n", unknownID, unknownID, unknownID, unknownID)
	if !strings.Contains(output, want) {
		t.Fatalf("output missing %q:\n%s", want, output)
	}
}

func TestShowJobsContinuesAcrossUnresolvedIdentityAndPreservesQueryErrors(t *testing.T) {
	oldStub, oldJSON := stub, FlagJson
	t.Cleanup(func() { stub, FlagJson = oldStub, oldJSON })
	FlagJson = false

	withDisplayLookups(t, map[uint32]string{69991: "2406396217"}, map[uint32]string{70614: "2406396217"})

	stub = privacyQueryClient{
		reply: &protos.QueryJobsInfoReply{
			Ok: true,
			JobInfoList: []*protos.JobInfo{
				makeTestJob(1, 69991, 70776, "acct1"),
				makeTestJob(2, 69991, 70614, "acct2"),
			},
		},
	}

	output, err := testutil.CaptureStdout(t, func() error { return ShowJobs("", true) })
	if err != nil {
		t.Fatalf("ShowJobs() error = %v", err)
	}
	for _, want := range []string{
		"JobId=1 JobName=job-1\n",
		"\tUser=2406396217(69991) GroupId=70776(70776) Account=acct1\n",
		"JobId=2 JobName=job-2\n",
		"\tUser=2406396217(69991) GroupId=2406396217(70614) Account=acct2\n",
	} {
		if !strings.Contains(output, want) {
			t.Fatalf("output missing %q:\n%s", want, output)
		}
	}

	t.Run("gRPC permission or RPC errors still fail", func(t *testing.T) {
		stub = privacyQueryClient{err: status.Error(codes.PermissionDenied, "permission denied")}
		err := ShowJobs("", true)
		if craneErr, ok := errors.AsType[*util.CraneError](err); !ok || craneErr.Code == 0 {
			t.Fatalf("expected non-zero CraneError, got %v", err)
		}
	})

	t.Run("backend rejection still fails", func(t *testing.T) {
		stub = privacyQueryClient{reply: &protos.QueryJobsInfoReply{Ok: false}}
		err := ShowJobs("", true)
		if craneErr, ok := errors.AsType[*util.CraneError](err); !ok || craneErr.Code == 0 {
			t.Fatalf("expected non-zero CraneError, got %v", err)
		}
	})
}

func TestReservationFlexQueryFormats(t *testing.T) {
	reservation := &protos.ReservationInfo{
		ReservationName: "class", Flex: true,
		StartTime: timestamppb.New(time.Unix(100, 0)), Duration: durationpb.New(time.Hour),
		ResTotal: &protos.ResourceView{}, ResAvail: &protos.ResourceView{}, ResAlloc: &protos.ResourceView{},
	}
	text := formatReservationDetails(reservation)
	if !strings.Contains(text, "Flex=true") || !strings.Contains(text, "State=EXPIRED") {
		t.Fatalf("unexpected reservation text: %s", text)
	}
	native, err := protojson.Marshal(reservation)
	if err != nil || !strings.Contains(string(native), `"flex":true`) {
		t.Fatalf("native JSON=%s err=%v", native, err)
	}
}

type capturingJobQueryClient struct {
	protos.CraneCtldClient
	lastReq *protos.QueryJobsInfoRequest
	reply   *protos.QueryJobsInfoReply
	err     error
}

func (c *capturingJobQueryClient) QueryJobsInfo(_ context.Context, request *protos.QueryJobsInfoRequest, _ ...grpc.CallOption) (*protos.QueryJobsInfoReply, error) {
	c.lastReq = request
	return c.reply, c.err
}

func TestShowJobsIncludesCompletedHistoryOnlyForExplicitIDsAndDisplaysReason(t *testing.T) {
	oldStub, oldJSON := stub, FlagJson
	t.Cleanup(func() { stub, FlagJson = oldStub, oldJSON })
	withDisplayLookups(t, map[uint32]string{1000: "alice"}, map[uint32]string{1000: "users"})

	const reason = "Failed to pull container image 'registry.example/missing:v1': image or tag not found"
	failedJob := &protos.JobInfo{
		JobId:                     42,
		Name:                      "container-job",
		Uid:                       1000,
		Gid:                       1000,
		Account:                   "acct1",
		Partition:                 "CPU",
		Status:                    protos.JobStatus_Failed,
		ExitCode:                  323,
		StateReason:               reason,
		PendingReasonOrCranedList: &protos.JobInfo_CranedList{CranedList: "crnd1"},
		ExecutionNode:             []string{"crnd1"},
		TimeLimit:                 durationpb.New(time.Hour),
		SubmitTime:                timestamppb.New(time.Unix(1_700_000_000, 0)),
		StartTime:                 timestamppb.New(time.Unix(1_700_000_001, 0)),
		EndTime:                   timestamppb.New(time.Unix(1_700_000_003, 0)),
		ElapsedTime:               durationpb.New(2 * time.Second),
		SubmitHostname:            "login1",
		QueryVisibility:           protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
	}

	client := &capturingJobQueryClient{
		reply: &protos.QueryJobsInfoReply{Ok: true, JobInfoList: []*protos.JobInfo{failedJob}},
	}
	stub = client
	FlagJson = false

	// Explicit job ID must request completed/failed history and display Reason.
	out, err := testutil.CaptureStdout(t, func() error { return ShowJobs("42", false) })
	if err != nil {
		t.Fatalf("ShowJobs(42) error = %v", err)
	}
	if client.lastReq == nil || !client.lastReq.OptionIncludeCompletedJobs {
		t.Fatalf("expected OptionIncludeCompletedJobs=true for explicit ID, got %+v", client.lastReq)
	}
	for _, want := range []string{"JobState=Failed", "RunTime=00:00:02", "\tReason=" + reason + "\n", "NodeList=crnd1"} {
		if !strings.Contains(out, want) {
			t.Fatalf("output missing %q:\n%s", want, out)
		}
	}

	// JSON output preserves state_reason for owner/admin.
	FlagJson = true
	jsonOut, err := testutil.CaptureStdout(t, func() error { return ShowJobs("42", false) })
	if err != nil {
		t.Fatalf("ShowJobs(42, --json) error = %v", err)
	}
	var decoded struct {
		JobInfoList []struct {
			StateReason string `json:"state_reason"`
		} `json:"job_info_list"`
	}
	if err := json.Unmarshal([]byte(jsonOut), &decoded); err != nil {
		t.Fatalf("invalid JSON %q: %v", jsonOut, err)
	}
	if len(decoded.JobInfoList) != 1 || decoded.JobInfoList[0].StateReason != reason {
		t.Fatalf("JSON output missing state_reason=%q:\n%s", reason, jsonOut)
	}
	FlagJson = false

	// Querying all jobs keeps OptionIncludeCompletedJobs=false (active queue only).
	client.reply = &protos.QueryJobsInfoReply{Ok: true}
	out, err = testutil.CaptureStdout(t, func() error { return ShowJobs("", true) })
	if err != nil {
		t.Fatalf("ShowJobs(all) error = %v", err)
	}
	if client.lastReq == nil || client.lastReq.OptionIncludeCompletedJobs {
		t.Fatalf("expected OptionIncludeCompletedJobs=false for queryAll, got %+v", client.lastReq)
	}
	if !strings.Contains(out, "No job is running.") {
		t.Fatalf("unexpected empty queryAll output:\n%s", out)
	}
}

func TestPrintJobDetailsReasonVisibilityAndNormalRecords(t *testing.T) {
	withDisplayLookups(t, map[uint32]string{1000: "alice"}, map[uint32]string{1000: "users"})

	// Pending job shows public pending reason.
	pending := makeTestJob(10, 1000, 1000, "acct1")
	pending.Status = protos.JobStatus_Pending
	pending.PendingReasonOrCranedList = &protos.JobInfo_PendingReason{PendingReason: "Priority"}
	out, err := testutil.CaptureStdout(t, func() error { return printJobDetails(pending) })
	if err != nil || !strings.Contains(out, "\tReason=Priority\n") {
		t.Fatalf("pending output=%q err=%v", out, err)
	}

	// Failed job with public visibility must not leak private StateReason.
	publicFailed := makeTestJob(11, 1000, 1000, "acct1")
	publicFailed.Status = protos.JobStatus_Failed
	publicFailed.StateReason = "Failed to open output file '/home/alice/secret/out': No such file or directory"
	publicFailed.QueryVisibility = protos.QueryVisibility_QUERY_VISIBILITY_PUBLIC
	out, err = testutil.CaptureStdout(t, func() error { return printJobDetails(publicFailed) })
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out, "Reason=") || strings.Contains(out, "/home/alice/secret") {
		t.Fatalf("public failed job leaked reason:\n%s", out)
	}

	// Completed or legacy failed job without reason omits Reason line.
	completed := makeTestJob(12, 1000, 1000, "acct1")
	completed.Status = protos.JobStatus_Completed
	completed.StateReason = "stale-reason"
	completed.QueryVisibility = protos.QueryVisibility_QUERY_VISIBILITY_DETAILS
	out, err = testutil.CaptureStdout(t, func() error { return printJobDetails(completed) })
	if err != nil || strings.Contains(out, "Reason=") {
		t.Fatalf("completed job printed unexpected Reason:\n%s err=%v", out, err)
	}

	legacyFailed := makeTestJob(13, 1000, 1000, "acct1")
	legacyFailed.Status = protos.JobStatus_Failed
	legacyFailed.QueryVisibility = protos.QueryVisibility_QUERY_VISIBILITY_DETAILS
	out, err = testutil.CaptureStdout(t, func() error { return printJobDetails(legacyFailed) })
	if err != nil || strings.Contains(out, "Reason=") {
		t.Fatalf("legacy failed job printed unexpected Reason:\n%s err=%v", out, err)
	}
}

func TestPrintJobDetailsCommonStepReasonsPreserveParentStateAndVisibility(t *testing.T) {
	withDisplayLookups(t, map[uint32]string{1000: "alice"}, map[uint32]string{1000: "users"})

	// Running parent job with failed common steps shows sorted visible step
	// reasons while preserving JobState=Running and omitting public/completed
	// or primary step duplicates.
	runningJob := makeTestJob(42, 1000, 1000, "acct1")
	runningJob.Status = protos.JobStatus_Running
	runningJob.QueryVisibility = protos.QueryVisibility_QUERY_VISIBILITY_DETAILS
	runningJob.StepInfoList = []*protos.StepInfo{
		{
			StepId:          0,
			StepType:        protos.StepType_PRIMARY,
			Status:          protos.JobStatus_Running,
			StateReason:     "ignored-primary",
			QueryVisibility: protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
		},
		{
			StepId:          3,
			StepType:        protos.StepType_COMMON,
			Status:          protos.JobStatus_Failed,
			StateReason:     "Failed to open output file '/tmp/missing/out': No such file or directory",
			QueryVisibility: protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
		},
		{
			StepId:          1,
			StepType:        protos.StepType_COMMON,
			Status:          protos.JobStatus_Failed,
			StateReason:     "Failed to pull container image 'example/missing:v1': image or tag not found",
			QueryVisibility: protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
		},
		{
			StepId:          2,
			StepType:        protos.StepType_COMMON,
			Status:          protos.JobStatus_Completed,
			StateReason:     "stale-completed-reason",
			QueryVisibility: protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
		},
		{
			StepId:          4,
			StepType:        protos.StepType_COMMON,
			Status:          protos.JobStatus_Failed,
			StateReason:     "restricted-step-reason",
			QueryVisibility: protos.QueryVisibility_QUERY_VISIBILITY_PUBLIC,
		},
	}

	out, err := testutil.CaptureStdout(t, func() error { return printJobDetails(runningJob) })
	if err != nil {
		t.Fatalf("printJobDetails() error = %v", err)
	}
	if !strings.Contains(out, "\tJobState=Running ") {
		t.Fatalf("parent JobState changed:\n%s", out)
	}
	if strings.Contains(out, "\tReason=") {
		t.Fatalf("unexpected job-level Reason on running parent:\n%s", out)
	}
	line1 := "\tStepReason=42.1(Failed): Failed to pull container image 'example/missing:v1': image or tag not found\n"
	line3 := "\tStepReason=42.3(Failed): Failed to open output file '/tmp/missing/out': No such file or directory\n"
	idx1 := strings.Index(out, line1)
	idx3 := strings.Index(out, line3)
	if idx1 < 0 || idx3 < 0 || idx1 > idx3 {
		t.Fatalf("expected sorted common step reasons, got:\n%s", out)
	}
	for _, forbidden := range []string{"ignored-primary", "stale-completed-reason", "restricted-step-reason"} {
		if strings.Contains(out, forbidden) {
			t.Fatalf("unexpected %q in output:\n%s", forbidden, out)
		}
	}

	// Completed parent job keeps JobState=Completed while displaying visible
	// failed common step reasons.
	completedParent := makeTestJob(43, 1000, 1000, "acct1")
	completedParent.Status = protos.JobStatus_Completed
	completedParent.QueryVisibility = protos.QueryVisibility_QUERY_VISIBILITY_DETAILS
	completedParent.StepInfoList = []*protos.StepInfo{
		{
			StepId:          1,
			StepType:        protos.StepType_COMMON,
			Status:          protos.JobStatus_Failed,
			StateReason:     "Failed to start container: container executable not found",
			QueryVisibility: protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
		},
	}
	out, err = testutil.CaptureStdout(t, func() error { return printJobDetails(completedParent) })
	if err != nil {
		t.Fatalf("printJobDetails(completedParent) error = %v", err)
	}
	if !strings.Contains(out, "\tJobState=Completed ") ||
		strings.Contains(out, "\tReason=") ||
		!strings.Contains(out, "\tStepReason=43.1(Failed): Failed to start container: container executable not found\n") {
		t.Fatalf("unexpected completedParent output:\n%s", out)
	}

	// Failed parent job with failed primary step prints job-level Reason once
	// without duplicating primary step as StepReason.
	failedPrimary := makeTestJob(44, 1000, 1000, "acct1")
	failedPrimary.Status = protos.JobStatus_Failed
	failedPrimary.StateReason = "Failed to change working directory '/missing': No such file or directory"
	failedPrimary.QueryVisibility = protos.QueryVisibility_QUERY_VISIBILITY_DETAILS
	failedPrimary.StepInfoList = []*protos.StepInfo{
		{
			StepId:          0,
			StepType:        protos.StepType_PRIMARY,
			Status:          protos.JobStatus_Failed,
			StateReason:     failedPrimary.StateReason,
			QueryVisibility: protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
		},
	}
	out, err = testutil.CaptureStdout(t, func() error { return printJobDetails(failedPrimary) })
	if err != nil {
		t.Fatalf("printJobDetails(failedPrimary) error = %v", err)
	}
	if !strings.Contains(out, "\tReason="+failedPrimary.StateReason+"\n") || strings.Contains(out, "\tStepReason=") {
		t.Fatalf("unexpected failedPrimary output:\n%s", out)
	}
}
