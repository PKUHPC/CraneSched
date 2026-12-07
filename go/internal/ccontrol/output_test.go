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

func withOutputMode(t *testing.T, mode util.OutputMode) {
	t.Helper()
	prev := util.OutputModeNative
	if util.IsSlurmOutputMode() {
		prev = util.OutputModeSlurm
	}
	util.SetOutputMode(mode)
	t.Cleanup(func() {
		util.SetOutputMode(prev)
	})
}

func makeTestNode(hostname string) *protos.CranedInfo {
	return &protos.CranedInfo{
		Hostname:       hostname,
		NodeHostname:   hostname + ".local",
		NodeAddr:       "10.0.0.1",
		ResourceState:  protos.CranedResourceState_CRANE_IDLE,
		ControlState:   protos.CranedControlState_CRANE_NONE,
		PowerState:     protos.CranedPowerState_CRANE_POWER_IDLE,
		ResTotal:       &protos.ResourceInNodeV3{CpuCount: 4, MemoryBytes: 8 * 1024 * 1024 * 1024},
		ResAlloc:       &protos.ResourceInNodeV3{},
		ResAvail:       &protos.ResourceInNodeV3{CpuCount: 4, MemoryBytes: 8 * 1024 * 1024 * 1024},
		PartitionNames: []string{"CPU"},
	}
}

func TestPrintNodeDetailsDrainReasonDisplay(t *testing.T) {
	reasonTime := time.Date(2026, 12, 7, 1, 2, 3, 0, time.UTC)
	reasonTimeStr := reasonTime.In(time.Local).Format("2006-01-02 15:04:05")
	outageTime := time.Date(2026, 12, 7, 2, 3, 4, 0, time.UTC)
	outageTimeStr := outageTime.In(time.Local).Format("2006-01-02 15:04:05")
	rootUID := uint32(0)
	aliceUID := uint32(1000)
	unknownUID := uint32(69991)

	cases := []struct {
		name           string
		mode           util.OutputMode
		setup          func(node *protos.CranedInfo)
		wantLines      []string
		unwantedSubstr []string
	}{
		{
			name:           "native healthy node omits reason and outage lines",
			mode:           util.OutputModeNative,
			setup:          func(node *protos.CranedInfo) {},
			unwantedSubstr: []string{"Reason=", "Outage="},
		},
		{
			name: "native admin drain shows reason resolved operator and time",
			mode: util.OutputModeNative,
			setup: func(node *protos.CranedInfo) {
				node.ControlState = protos.CranedControlState_CRANE_DRAIN
				node.StateReason = "hardware maintenance"
				node.StateReasonUid = &aliceUID
				node.StateReasonTime = timestamppb.New(reasonTime)
			},
			wantLines:      []string{fmt.Sprintf("\tReason=hardware maintenance [alice(1000)@%s]\n", reasonTimeStr)},
			unwantedSubstr: []string{"Outage="},
		},
		{
			name: "native admin drain falls back to numeric uid when unresolved",
			mode: util.OutputModeNative,
			setup: func(node *protos.CranedInfo) {
				node.ControlState = protos.CranedControlState_CRANE_DRAIN
				node.StateReason = "disk check"
				node.StateReasonUid = &unknownUID
				node.StateReasonTime = timestamppb.New(reasonTime)
			},
			wantLines: []string{fmt.Sprintf("\tReason=disk check [69991@%s]\n", reasonTimeStr)},
		},
		{
			name: "native craned auto drain omits missing operator and keeps timestamp",
			mode: util.OutputModeNative,
			setup: func(node *protos.CranedInfo) {
				node.ControlState = protos.CranedControlState_CRANE_DRAIN
				node.StateReason = "Epilog failed (exit 7)"
				node.StateReasonTime = timestamppb.New(reasonTime)
			},
			wantLines: []string{fmt.Sprintf("\tReason=Epilog failed (exit 7) [%s]\n", reasonTimeStr)},
		},
		{
			name: "native reason with operator and unset epoch timestamp omits time",
			mode: util.OutputModeNative,
			setup: func(node *protos.CranedInfo) {
				node.ControlState = protos.CranedControlState_CRANE_DRAIN
				node.StateReason = "manual drain"
				node.StateReasonUid = &rootUID
				node.StateReasonTime = timestamppb.New(time.Unix(0, 0))
			},
			wantLines: []string{"\tReason=manual drain [root(0)]\n"},
		},
		{
			name: "native reason with invalid timestamp omits time",
			mode: util.OutputModeNative,
			setup: func(node *protos.CranedInfo) {
				node.ControlState = protos.CranedControlState_CRANE_DRAIN
				node.StateReason = "corrupt time drain"
				node.StateReasonUid = &aliceUID
				node.StateReasonTime = &timestamppb.Timestamp{Nanos: -1}
			},
			wantLines: []string{"\tReason=corrupt time drain [alice(1000)]\n"},
		},
		{
			name: "native reason with max timestamp sentinel omits time",
			mode: util.OutputModeNative,
			setup: func(node *protos.CranedInfo) {
				node.ControlState = protos.CranedControlState_CRANE_DRAIN
				node.StateReason = "sentinel drain"
				node.StateReasonUid = &aliceUID
				node.StateReasonTime = &timestamppb.Timestamp{Seconds: util.MaxJobTimeStamp}
			},
			wantLines:      []string{"\tReason=sentinel drain [alice(1000)]\n"},
			unwantedSubstr: []string{"9999-12-31"},
		},
		{
			name: "native reason without operator or time prints plain reason",
			mode: util.OutputModeNative,
			setup: func(node *protos.CranedInfo) {
				node.ControlState = protos.CranedControlState_CRANE_DRAIN
				node.StateReason = "legacy drain"
			},
			wantLines: []string{"\tReason=legacy drain\n"},
		},
		{
			name: "native standalone down node outage renders not responding",
			mode: util.OutputModeNative,
			setup: func(node *protos.CranedInfo) {
				node.ResourceState = protos.CranedResourceState_CRANE_DOWN
				node.Outage = &protos.NodeOutage{Uid: rootUID, Time: timestamppb.New(outageTime)}
			},
			wantLines:      []string{fmt.Sprintf("\tReason=Not responding [root(0)@%s]\n", outageTimeStr)},
			unwantedSubstr: []string{"Outage="},
		},
		{
			name: "native admin drain followed by outage preserves drain metadata and annotates outage separately",
			mode: util.OutputModeNative,
			setup: func(node *protos.CranedInfo) {
				node.ResourceState = protos.CranedResourceState_CRANE_DOWN
				node.ControlState = protos.CranedControlState_CRANE_DRAIN
				node.Responding = false
				node.StateReason = "hardware maintenance"
				node.StateReasonUid = &aliceUID
				node.StateReasonTime = timestamppb.New(reasonTime)
				node.Outage = &protos.NodeOutage{Uid: rootUID, Time: timestamppb.New(outageTime)}
			},
			wantLines: []string{
				fmt.Sprintf("\tReason=hardware maintenance [alice(1000)@%s]\n", reasonTimeStr),
				fmt.Sprintf("\tOutage=Not responding [root(0)@%s]\n", outageTimeStr),
			},
			unwantedSubstr: []string{"hardware maintenance : Not responding"},
		},
		{
			name: "native admin drain followed by outage and reconnect keeps real drain operator and separate outage",
			mode: util.OutputModeNative,
			setup: func(node *protos.CranedInfo) {
				node.ResourceState = protos.CranedResourceState_CRANE_IDLE
				node.ControlState = protos.CranedControlState_CRANE_DRAIN
				node.Responding = true
				node.StateReason = "hardware maintenance"
				node.StateReasonUid = &aliceUID
				node.StateReasonTime = timestamppb.New(reasonTime)
				node.Outage = &protos.NodeOutage{Uid: rootUID, Time: timestamppb.New(outageTime)}
			},
			wantLines: []string{
				"State=idle(drain)[power_idle]",
				fmt.Sprintf("\tReason=hardware maintenance [alice(1000)@%s]\n", reasonTimeStr),
				fmt.Sprintf("\tOutage=Not responding [root(0)@%s]\n", outageTimeStr),
			},
			unwantedSubstr: []string{"hardware maintenance : Not responding"},
		},
		{
			name: "native auto drain missing uid with outage omits operator on reason and keeps outage event",
			mode: util.OutputModeNative,
			setup: func(node *protos.CranedInfo) {
				node.ResourceState = protos.CranedResourceState_CRANE_DOWN
				node.ControlState = protos.CranedControlState_CRANE_DRAIN
				node.StateReason = "Epilog failed (exit 7)"
				node.StateReasonTime = timestamppb.New(reasonTime)
				node.Outage = &protos.NodeOutage{Uid: rootUID, Time: timestamppb.New(outageTime)}
			},
			wantLines: []string{
				fmt.Sprintf("\tReason=Epilog failed (exit 7) [%s]\n", reasonTimeStr),
				fmt.Sprintf("\tOutage=Not responding [root(0)@%s]\n", outageTimeStr),
			},
		},
		{
			name: "slurm compat mode preserves merged drain and outage semantics",
			mode: util.OutputModeSlurm,
			setup: func(node *protos.CranedInfo) {
				node.ResourceState = protos.CranedResourceState_CRANE_DOWN
				node.ControlState = protos.CranedControlState_CRANE_DRAIN
				node.StateReason = "hardware maintenance"
				node.StateReasonUid = &aliceUID
				node.StateReasonTime = timestamppb.New(reasonTime)
				node.Outage = &protos.NodeOutage{Uid: rootUID, Time: timestamppb.New(outageTime)}
			},
			wantLines:      []string{fmt.Sprintf("\tReason=hardware maintenance : Not responding [root(0)@%s]\n", outageTimeStr)},
			unwantedSubstr: []string{"Outage="},
		},
		{
			name: "slurm compat mode degrades sentinel outage timestamp cleanly",
			mode: util.OutputModeSlurm,
			setup: func(node *protos.CranedInfo) {
				node.ResourceState = protos.CranedResourceState_CRANE_IDLE
				node.ControlState = protos.CranedControlState_CRANE_DRAIN
				node.Responding = true
				node.StateReason = "hardware maintenance"
				node.StateReasonUid = &aliceUID
				node.StateReasonTime = timestamppb.New(reasonTime)
				node.Outage = &protos.NodeOutage{Uid: rootUID, Time: &timestamppb.Timestamp{Seconds: util.MaxJobTimeStamp}}
			},
			wantLines:      []string{"\tReason=hardware maintenance : Not responding [root(0)]\n"},
			unwantedSubstr: []string{"9999-12-31", "Outage="},
		},
		{
			name: "native admin drain with empty reason still shows known operator and time",
			mode: util.OutputModeNative,
			setup: func(node *protos.CranedInfo) {
				node.ControlState = protos.CranedControlState_CRANE_DRAIN
				node.StateReason = ""
				node.StateReasonUid = &aliceUID
				node.StateReasonTime = timestamppb.New(reasonTime)
			},
			wantLines:      []string{fmt.Sprintf("\tReason=[alice(1000)@%s]\n", reasonTimeStr)},
			unwantedSubstr: []string{"Outage=", "\tReason= ["},
		},
		{
			name: "native admin drain with empty reason and outage keeps both drain metadata and separate outage",
			mode: util.OutputModeNative,
			setup: func(node *protos.CranedInfo) {
				node.ResourceState = protos.CranedResourceState_CRANE_DOWN
				node.ControlState = protos.CranedControlState_CRANE_DRAIN
				node.Responding = false
				node.StateReason = ""
				node.StateReasonUid = &aliceUID
				node.StateReasonTime = timestamppb.New(reasonTime)
				node.Outage = &protos.NodeOutage{Uid: rootUID, Time: timestamppb.New(outageTime)}
			},
			wantLines: []string{
				fmt.Sprintf("\tReason=[alice(1000)@%s]\n", reasonTimeStr),
				fmt.Sprintf("\tOutage=Not responding [root(0)@%s]\n", outageTimeStr),
			},
			unwantedSubstr: []string{"\tReason=Not responding", "\tReason= ["},
		},
		{
			name: "native admin drain with empty reason and outage after reconnect keeps drain metadata and separate outage",
			mode: util.OutputModeNative,
			setup: func(node *protos.CranedInfo) {
				node.ResourceState = protos.CranedResourceState_CRANE_IDLE
				node.ControlState = protos.CranedControlState_CRANE_DRAIN
				node.Responding = true
				node.StateReason = ""
				node.StateReasonUid = &aliceUID
				node.StateReasonTime = timestamppb.New(reasonTime)
				node.Outage = &protos.NodeOutage{Uid: rootUID, Time: timestamppb.New(outageTime)}
			},
			wantLines: []string{
				"State=idle(drain)[power_idle]",
				fmt.Sprintf("\tReason=[alice(1000)@%s]\n", reasonTimeStr),
				fmt.Sprintf("\tOutage=Not responding [root(0)@%s]\n", outageTimeStr),
			},
			unwantedSubstr: []string{"\tReason=Not responding", "\tReason= ["},
		},
		{
			name: "native admin drain with empty reason and invalid time still shows operator",
			mode: util.OutputModeNative,
			setup: func(node *protos.CranedInfo) {
				node.ControlState = protos.CranedControlState_CRANE_DRAIN
				node.StateReason = ""
				node.StateReasonUid = &aliceUID
				node.StateReasonTime = &timestamppb.Timestamp{Nanos: -1}
			},
			wantLines:      []string{"\tReason=[alice(1000)]\n"},
			unwantedSubstr: []string{"Outage="},
		},
		{
			name: "native healthy node with sentinel unset reason time still omits reason lines",
			mode: util.OutputModeNative,
			setup: func(node *protos.CranedInfo) {
				node.StateReason = ""
				node.StateReasonTime = &timestamppb.Timestamp{Seconds: util.MaxJobTimeStamp}
			},
			unwantedSubstr: []string{"Reason=", "Outage=", "9999-12-31"},
		},
		{
			name: "slurm compat mode keeps current display for empty admin drain reason with and without outage",
			mode: util.OutputModeSlurm,
			setup: func(node *protos.CranedInfo) {
				node.ResourceState = protos.CranedResourceState_CRANE_DOWN
				node.ControlState = protos.CranedControlState_CRANE_DRAIN
				node.StateReason = ""
				node.StateReasonUid = &aliceUID
				node.StateReasonTime = timestamppb.New(reasonTime)
				node.Outage = &protos.NodeOutage{Uid: rootUID, Time: timestamppb.New(outageTime)}
			},
			wantLines:      []string{fmt.Sprintf("\tReason=Not responding [root(0)@%s]\n", outageTimeStr)},
			unwantedSubstr: []string{"Outage=", "alice"},
		},
		{
			name: "slurm compat mode keeps omitting empty reason when no outage",
			mode: util.OutputModeSlurm,
			setup: func(node *protos.CranedInfo) {
				node.ControlState = protos.CranedControlState_CRANE_DRAIN
				node.StateReason = ""
				node.StateReasonUid = &aliceUID
				node.StateReasonTime = timestamppb.New(reasonTime)
			},
			unwantedSubstr: []string{"Reason=", "Outage="},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			withOutputMode(t, tc.mode)
			withDisplayLookups(t, map[uint32]string{0: "root", 1000: "alice"}, nil)
			node := makeTestNode("crnd1")
			tc.setup(node)

			output, err := testutil.CaptureStdout(t, func() error {
				printNodeDetails(node)
				return nil
			})
			if err != nil {
				t.Fatalf("printNodeDetails() error = %v", err)
			}
			for _, want := range tc.wantLines {
				if !strings.Contains(output, want) {
					t.Fatalf("output missing %q:\n%s", want, output)
				}
			}
			for _, unwanted := range tc.unwantedSubstr {
				if strings.Contains(output, unwanted) {
					t.Fatalf("output unexpectedly contained %q:\n%s", unwanted, output)
				}
			}
		})
	}
}
