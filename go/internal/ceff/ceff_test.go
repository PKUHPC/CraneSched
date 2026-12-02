package ceff

import (
	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"github.com/PKUHPC/CraneSched/go/internal/testutil"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"
)

func withCeffDisplayLookups(t *testing.T, users map[uint32]string, groups map[uint32]string) {
	t.Helper()
	oldUserLookup, oldGroupLookup := lookupUserDisplayName, lookupGroupDisplayName
	oldFirstCall := isFirstCall
	t.Cleanup(func() {
		lookupUserDisplayName = oldUserLookup
		lookupGroupDisplayName = oldGroupLookup
		isFirstCall = oldFirstCall
	})
	isFirstCall = true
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

func makeCeffTestJob(uid, gid uint32) *protos.JobInfo {
	start := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	end := start.Add(30 * time.Second)
	return &protos.JobInfo{
		JobId:     123,
		Uid:       uid,
		Gid:       gid,
		Qos:       "normal",
		Account:   "acct1",
		Status:    protos.JobStatus_Completed,
		NodeNum:   1,
		StartTime: timestamppb.New(start),
		EndTime:   timestamppb.New(end),
		AllocatedResView: &protos.ResourceView{
			CpuCount:    2,
			MemoryBytes: 1024 * 1024,
		},
		ReqTotalResView: &protos.ResourceView{
			CpuCount:    2,
			MemoryBytes: 1024 * 1024,
		},
	}
}

func makeCeffRecords(jobID int64) []*ResourceUsageRecord {
	return []*ResourceUsageRecord{{
		JobID:       jobID,
		CPUUsage:    1_000_000_000,
		MemoryUsage: 1024 * 1024,
	}}
}

func TestPrintJobInfoFallbackOnMissingNames(t *testing.T) {
	withCeffDisplayLookups(t, map[uint32]string{69991: "2406396217"}, map[uint32]string{})

	job := makeCeffTestJob(69991, 70776)
	output, err := testutil.CaptureStdout(t, func() error { return PrintJobInfo(job, makeCeffRecords(123)) })
	if err != nil {
		t.Fatalf("PrintJobInfo() error = %v", err)
	}
	if !strings.Contains(output, "User/Group: 2406396217(69991)/70776(70776)\n") {
		t.Fatalf("unexpected output:\n%s", output)
	}
}

func TestPrintJobInfoInJsonFallbackOnMissingNames(t *testing.T) {
	withCeffDisplayLookups(t, map[uint32]string{}, map[uint32]string{70614: "2406396217"})

	job := makeCeffTestJob(69991, 70614)
	got, err := PrintJobInfoInJson(job, makeCeffRecords(123))
	if err != nil {
		t.Fatalf("PrintJobInfoInJson() error = %v", err)
	}
	if got.UserName != "69991" || got.UID != 69991 {
		t.Fatalf("UserName/UID = %q/%d, want 69991/69991", got.UserName, got.UID)
	}
	if got.GroupName != "2406396217" || got.GID != 70614 {
		t.Fatalf("GroupName/GID = %q/%d, want 2406396217/70614", got.GroupName, got.GID)
	}
}

func TestPrintJobInfoRealUnknownIDsFallback(t *testing.T) {
	oldFirstCall := isFirstCall
	t.Cleanup(func() { isFirstCall = oldFirstCall })
	isFirstCall = true

	const unknownID = ^uint32(0)
	job := makeCeffTestJob(unknownID, unknownID)
	output, err := testutil.CaptureStdout(t, func() error { return PrintJobInfo(job, makeCeffRecords(123)) })
	if err != nil {
		t.Fatalf("PrintJobInfo() error = %v", err)
	}
	want := "User/Group: " + strconv.FormatUint(uint64(unknownID), 10) + "(" + strconv.FormatUint(uint64(unknownID), 10) + ")/" + strconv.FormatUint(uint64(unknownID), 10) + "(" + strconv.FormatUint(uint64(unknownID), 10) + ")\n"
	if !strings.Contains(output, want) {
		t.Fatalf("unexpected output:\n%s", output)
	}
}
