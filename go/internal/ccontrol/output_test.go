package ccontrol

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"github.com/PKUHPC/CraneSched/go/internal/testutil"
	"github.com/PKUHPC/CraneSched/go/internal/util"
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
