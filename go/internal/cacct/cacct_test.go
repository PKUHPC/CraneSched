package cacct

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"github.com/PKUHPC/CraneSched/go/internal/util"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func testTimestamp(seconds int64) *timestamppb.Timestamp {
	return timestamppb.New(time.Unix(seconds, 0))
}

func testAccountingItem(step bool, status protos.JobStatus, start, end int64,
	elapsed *durationpb.Duration) *JobOrStep {
	if step {
		return &JobOrStep{isStep: true, stepInfo: &protos.StepInfo{
			Status: status, StartTime: testTimestamp(start),
			EndTime: testTimestamp(end), ElapsedTime: elapsed,
		}}
	}
	return &JobOrStep{job: &protos.JobInfo{
		Status: status, StartTime: testTimestamp(start),
		EndTime: testTimestamp(end), ElapsedTime: elapsed,
	}}
}

func TestTerminalAccountingTimes(t *testing.T) {
	const start = int64(1_700_000_000)
	statuses := []protos.JobStatus{
		protos.JobStatus_Completed,
		protos.JobStatus_Failed,
		protos.JobStatus_Cancelled,
		protos.JobStatus_ExceedTimeLimit,
		protos.JobStatus_OutOfMemory,
		protos.JobStatus_Deadline,
	}
	for _, status := range statuses {
		for _, step := range []bool{false, true} {
			item := testAccountingItem(step, status, start, start+5, nil)
			if got := ProcessElapsedTime(item); got != "00:00:05" {
				t.Errorf("status=%v step=%v elapsed=%q", status, step, got)
			}
			if got := ProcessEndTime(item); got == "unknown" {
				t.Errorf("status=%v step=%v end time is unknown", status, step)
			}
		}
	}
}

func TestTerminalAccountingAllowsZeroAndPrefersBackendElapsed(t *testing.T) {
	const start = int64(1_700_000_000)
	for _, step := range []bool{false, true} {
		item := testAccountingItem(step, protos.JobStatus_Cancelled, start, start,
			durationpb.New(0))
		if got := ProcessElapsedTime(item); got != "00:00:00" {
			t.Errorf("step=%v zero elapsed=%q", step, got)
		}
		if got := ProcessEndTime(item); got == "unknown" {
			t.Errorf("step=%v zero-duration end time is unknown", step)
		}
	}

	item := testAccountingItem(false, protos.JobStatus_Failed, start, start+5,
		durationpb.New(7*time.Second))
	if got := ProcessElapsedTime(item); got != "00:00:07" {
		t.Fatalf("backend elapsed=%q", got)
	}
}

func TestTerminalAccountingRejectsInvalidTimes(t *testing.T) {
	const start = int64(1_700_000_000)
	tests := []struct {
		name string
		item *JobOrStep
	}{
		{
			name: "reverse",
			item: testAccountingItem(false, protos.JobStatus_Failed,
				start+5, start, durationpb.New(5*time.Second)),
		},
		{
			name: "missing both",
			item: &JobOrStep{job: &protos.JobInfo{
				Status: protos.JobStatus_Completed,
			}},
		},
		{
			name: "missing end",
			item: &JobOrStep{job: &protos.JobInfo{
				Status: protos.JobStatus_Completed, StartTime: testTimestamp(start),
			}},
		},
		{
			name: "missing start",
			item: &JobOrStep{job: &protos.JobInfo{
				Status: protos.JobStatus_Completed, EndTime: testTimestamp(start + 5),
			}},
		},
		{
			name: "invalid timestamp",
			item: &JobOrStep{job: &protos.JobInfo{
				Status:    protos.JobStatus_Completed,
				StartTime: &timestamppb.Timestamp{Seconds: start, Nanos: int32(time.Second)},
				EndTime:   testTimestamp(start + 5),
			}},
		},
		{
			name: "invalid elapsed",
			item: testAccountingItem(false, protos.JobStatus_Failed,
				start, start+5, &durationpb.Duration{Seconds: 1, Nanos: -1}),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := ProcessElapsedTime(test.item); got != "unknown" {
				t.Errorf("elapsed=%q", got)
			}
			if test.name != "invalid elapsed" {
				if got := ProcessEndTime(test.item); got != "unknown" {
					t.Errorf("end time=%q", got)
				}
			}
		})
	}
}

func TestAccountingNonTerminalBehavior(t *testing.T) {
	const start = int64(1_700_000_000)
	running := testAccountingItem(false, protos.JobStatus_Running, start,
		start+10, durationpb.New(3*time.Second))
	if got := ProcessElapsedTime(running); got != "00:00:03" {
		t.Fatalf("running elapsed=%q", got)
	}
	if got := ProcessEndTime(running); got != "unknown" {
		t.Fatalf("running end time=%q", got)
	}

	pending := testAccountingItem(false, protos.JobStatus_Pending, start,
		start+10, nil)
	if got := ProcessElapsedTime(pending); got != "" {
		t.Fatalf("pending elapsed=%q", got)
	}
	if got := ProcessEndTime(pending); got != "unknown" {
		t.Fatalf("pending end time=%q", got)
	}
}

const (
	testLongJobName = "very_long_training_job_name_over_thirty_chars"
	testLongComment = "a very long comment exceeding thirty characters for truncation check"
)

func resetCacctOutputFlags(t *testing.T) {
	t.Helper()
	origFull := FlagFull
	origFormat := FlagFormat
	origNoHeader := FlagNoHeader
	origJson := FlagJson
	origDeadline := FlagDeadlineTime
	origStart := FlagFilterStartTime
	origEnd := FlagFilterEndTime
	origSubmit := FlagFilterSubmitTime
	origExplicit := flagFormatExplicit
	origSlurm := util.IsSlurmOutputMode()

	FlagFull = false
	FlagFormat = ""
	FlagNoHeader = false
	FlagJson = false
	FlagDeadlineTime = false
	FlagFilterStartTime = ""
	FlagFilterEndTime = ""
	FlagFilterSubmitTime = ""
	flagFormatExplicit = false
	util.SetOutputMode(util.OutputModeNative)

	t.Cleanup(func() {
		FlagFull = origFull
		FlagFormat = origFormat
		FlagNoHeader = origNoHeader
		FlagJson = origJson
		FlagDeadlineTime = origDeadline
		FlagFilterStartTime = origStart
		FlagFilterEndTime = origEnd
		FlagFilterSubmitTime = origSubmit
		flagFormatExplicit = origExplicit
		if origSlurm {
			util.SetOutputMode(util.OutputModeSlurm)
		} else {
			util.SetOutputMode(util.OutputModeNative)
		}
	})
}

func sampleAccountingReply() *protos.QueryJobsInfoReply {
	const start = int64(1_700_000_000)
	return &protos.QueryJobsInfoReply{
		Ok: true,
		JobInfoList: []*protos.JobInfo{
			{
				JobId:           4930,
				Name:            testLongJobName,
				Username:        "alice",
				Partition:       "gpu-a100",
				Account:         "ml",
				NodeNum:         1,
				Status:          protos.JobStatus_Failed,
				ExitCode:        1,
				Qos:             "normal",
				Priority:        100,
				TimeLimit:       durationpb.New(10 * time.Minute),
				StartTime:       testTimestamp(start),
				EndTime:         testTimestamp(start + 15),
				SubmitTime:      testTimestamp(start - 5),
				DeadlineTime:    testTimestamp(start + 3600),
				ElapsedTime:     durationpb.New(15 * time.Second),
				ReqTotalResView: &protos.ResourceView{CpuCount: 4, MemoryBytes: 1024 * 1024 * 1024},
				AllocatedResView: &protos.ResourceView{
					CpuCount:    4,
					MemoryBytes: 1024 * 1024 * 1024,
				},
				PendingReasonOrCranedList: &protos.JobInfo_CranedList{CranedList: "cn001"},
				ExtraAttr:                 fmt.Sprintf(`{"comment":%q}`, testLongComment),
				QueryVisibility:           protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
				StepInfoList: []*protos.StepInfo{
					{
						JobId:           4930,
						StepId:          1,
						StepType:        protos.StepType_PRIMARY,
						Name:            "primary_step",
						NodeNum:         1,
						Status:          protos.JobStatus_Failed,
						ExitCode:        1,
						TimeLimit:       durationpb.New(10 * time.Minute),
						StartTime:       testTimestamp(start),
						EndTime:         testTimestamp(start + 15),
						SubmitTime:      testTimestamp(start - 5),
						ElapsedTime:     durationpb.New(15 * time.Second),
						ReqTotalResView: &protos.ResourceView{CpuCount: 4, MemoryBytes: 1024 * 1024 * 1024},
						AllocatedResView: &protos.ResourceView{
							CpuCount:    4,
							MemoryBytes: 1024 * 1024 * 1024,
						},
						CranedList:      "cn001",
						QueryVisibility: protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
					},
				},
			},
		},
	}
}

func TestWriteQueryReplyDefaultFullAndFormatModes(t *testing.T) {
	reply := sampleAccountingReply()

	t.Run("default truncates long cell and renders default columns", func(t *testing.T) {
		resetCacctOutputFlags(t)
		var stdout, stderr bytes.Buffer
		if err := writeQueryReply(reply, &stdout, &stderr, false); err != nil {
			t.Fatalf("writeQueryReply failed: %v", err)
		}
		lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
		if len(lines) != 3 {
			t.Fatalf("got %d lines, want 3:\n%s", len(lines), stdout.String())
		}
		headerFields := strings.Fields(lines[0])
		wantHeader := []string{"JOBID", "ARRAYJOBID", "JOBNAME", "PARTITION", "ACCOUNT", "ALLOCCPUS", "STATE", "EXITCODE"}
		if !slices.Equal(headerFields, wantHeader) {
			t.Fatalf("header = %v, want %v", headerFields, wantHeader)
		}
		if !strings.Contains(lines[1], testLongJobName[:30]+"...") {
			t.Fatalf("expected default output to truncate long job name, got: %q", lines[1])
		}
	})

	t.Run("default appends deadline column when --deadline set", func(t *testing.T) {
		resetCacctOutputFlags(t)
		FlagDeadlineTime = true
		var stdout, stderr bytes.Buffer
		if err := writeQueryReply(reply, &stdout, &stderr, false); err != nil {
			t.Fatalf("writeQueryReply failed: %v", err)
		}
		headerFields := strings.Fields(strings.Split(strings.TrimSpace(stdout.String()), "\n")[0])
		if headerFields[len(headerFields)-1] != "DEADLINE" {
			t.Fatalf("header = %v, want trailing DEADLINE", headerFields)
		}
	})

	t.Run("full alone shows all columns without truncation", func(t *testing.T) {
		resetCacctOutputFlags(t)
		FlagFull = true
		var stdout, stderr bytes.Buffer
		if err := writeQueryReply(reply, &stdout, &stderr, false); err != nil {
			t.Fatalf("writeQueryReply failed: %v", err)
		}
		out := stdout.String()
		lines := strings.Split(strings.TrimSpace(out), "\n")
		headerFields := strings.Fields(lines[0])
		if len(headerFields) != 24 {
			t.Fatalf("full header has %d columns, want 24: %v", len(headerFields), headerFields)
		}
		if !slices.Contains(headerFields, "CRANEDLIST") {
			t.Fatalf("expected CRANEDLIST in Crane mode full header: %v", headerFields)
		}
		if !strings.Contains(lines[1], testLongJobName) || strings.Contains(lines[1], testLongJobName[:30]+"...") {
			t.Fatalf("expected untruncated job name in full output, got: %q", lines[1])
		}
	})

	t.Run("full alone in Slurm output mode uses NodeList header", func(t *testing.T) {
		resetCacctOutputFlags(t)
		FlagFull = true
		util.SetOutputMode(util.OutputModeSlurm)
		var stdout, stderr bytes.Buffer
		if err := writeQueryReply(reply, &stdout, &stderr, false); err != nil {
			t.Fatalf("writeQueryReply failed: %v", err)
		}
		headerFields := strings.Fields(strings.Split(strings.TrimSpace(stdout.String()), "\n")[0])
		if !slices.Contains(headerFields, "NODELIST") || slices.Contains(headerFields, "CRANEDLIST") {
			t.Fatalf("expected NODELIST in Slurm mode full header: %v", headerFields)
		}
	})

	t.Run("full and format honors custom columns without 30-char truncation", func(t *testing.T) {
		resetCacctOutputFlags(t)
		FlagFormat = "%j %n %k %t %e %P %a"
		var onlyFormatOut, onlyFormatErr bytes.Buffer
		if err := writeQueryReply(reply, &onlyFormatOut, &onlyFormatErr, true); err != nil {
			t.Fatalf("format-only writeQueryReply failed: %v", err)
		}

		FlagFull = true
		FlagDeadlineTime = true
		var combinedOut, combinedErr bytes.Buffer
		if err := writeQueryReply(reply, &combinedOut, &combinedErr, true); err != nil {
			t.Fatalf("full+format writeQueryReply failed: %v", err)
		}

		if combinedOut.String() != onlyFormatOut.String() {
			t.Fatalf("-F -o output differs from -o output:\n-F -o:\n%s\n-o:\n%s",
				combinedOut.String(), onlyFormatOut.String())
		}
		lines := strings.Split(strings.TrimSpace(combinedOut.String()), "\n")
		headerFields := strings.Fields(lines[0])
		wantHeader := []string{"JOBID", "JOBNAME", "COMMENT", "STATE", "EXITCODE", "PARTITION", "ACCOUNT"}
		if !slices.Equal(headerFields, wantHeader) {
			t.Fatalf("header = %v, want %v", headerFields, wantHeader)
		}
		if !strings.Contains(lines[1], testLongJobName) {
			t.Fatalf("expected untruncated job name in -F -o output: %q", lines[1])
		}
		if !strings.Contains(lines[1], testLongComment) {
			t.Fatalf("expected untruncated comment in -F -o output: %q", lines[1])
		}
	})

	t.Run("full and format respects noheader", func(t *testing.T) {
		resetCacctOutputFlags(t)
		FlagFull = true
		FlagNoHeader = true
		FlagFormat = "%j %t"
		var stdout, stderr bytes.Buffer
		if err := writeQueryReply(reply, &stdout, &stderr, true); err != nil {
			t.Fatalf("writeQueryReply failed: %v", err)
		}
		lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
		if len(lines) != 2 {
			t.Fatalf("got %d lines, want 2 (no header):\n%s", len(lines), stdout.String())
		}
		if strings.Contains(stdout.String(), "JOBID") {
			t.Fatalf("unexpected header in -N output:\n%s", stdout.String())
		}
	})

	t.Run("standalone empty format restores default columns and truncation", func(t *testing.T) {
		resetCacctOutputFlags(t)
		var defaultOut, defaultErr bytes.Buffer
		if err := writeQueryReply(reply, &defaultOut, &defaultErr, false); err != nil {
			t.Fatalf("default writeQueryReply failed: %v", err)
		}

		resetCacctOutputFlags(t)
		var emptyOut, emptyErr bytes.Buffer
		if err := writeQueryReply(reply, &emptyOut, &emptyErr, true); err != nil {
			t.Fatalf("standalone empty format failed: %v", err)
		}
		if emptyOut.String() != defaultOut.String() {
			t.Fatalf("standalone -o '' differs from default:\n-o '':\n%s\ndefault:\n%s",
				emptyOut.String(), defaultOut.String())
		}

		resetCacctOutputFlags(t)
		FlagDeadlineTime = true
		var deadlineDefaultOut, deadlineDefaultErr bytes.Buffer
		if err := writeQueryReply(reply, &deadlineDefaultOut, &deadlineDefaultErr, false); err != nil {
			t.Fatalf("default --deadline failed: %v", err)
		}

		resetCacctOutputFlags(t)
		FlagDeadlineTime = true
		var deadlineEmptyOut, deadlineEmptyErr bytes.Buffer
		if err := writeQueryReply(reply, &deadlineEmptyOut, &deadlineEmptyErr, true); err != nil {
			t.Fatalf("standalone -o '' --deadline failed: %v", err)
		}
		if deadlineEmptyOut.String() != deadlineDefaultOut.String() {
			t.Fatalf("standalone -o '' --deadline differs from default --deadline:\n-o '':\n%s\ndefault:\n%s",
				deadlineEmptyOut.String(), deadlineDefaultOut.String())
		}
	})

	t.Run("full and explicit width treats width as minimum without truncating", func(t *testing.T) {
		mixedReply := sampleAccountingReply()
		mixedReply.JobInfoList = append(mixedReply.JobInfoList, &protos.JobInfo{
			JobId:                     4929,
			Name:                      "ok",
			Username:                  "bob",
			Partition:                 "cpu",
			Account:                   "ml",
			NodeNum:                   1,
			Status:                    protos.JobStatus_Running,
			ExitCode:                  0,
			PendingReasonOrCranedList: &protos.JobInfo_CranedList{CranedList: "cn002"},
			QueryVisibility:           protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
		})

		t.Run("left-aligned width preserves header and cells and pads shorter columns", func(t *testing.T) {
			resetCacctOutputFlags(t)
			FlagFull = true
			FlagFormat = "%10j %5n %t"
			var stdout, stderr bytes.Buffer
			if err := writeQueryReply(mixedReply, &stdout, &stderr, true); err != nil {
				t.Fatalf("writeQueryReply failed: %v", err)
			}
			lines := strings.Split(strings.TrimSuffix(stdout.String(), "\n"), "\n")
			if len(lines) != 4 {
				t.Fatalf("got %d lines, want 4:\n%s", len(lines), stdout.String())
			}
			wantColWidth := len(testLongJobName)
			wantHeaderPrefix := "JOBID      " + "JOBNAME" + strings.Repeat(" ", wantColWidth-len("JOBNAME")) + " STATE"
			if !strings.HasPrefix(lines[0], wantHeaderPrefix) {
				t.Fatalf("header = %q, want prefix %q", lines[0], wantHeaderPrefix)
			}
			wantLongRow := "4930       " + testLongJobName + " Failed"
			if strings.TrimRight(lines[1], " ") != wantLongRow {
				t.Fatalf("long row = %q, want %q", lines[1], wantLongRow)
			}
			wantShortRow := "4929       " + "ok" + strings.Repeat(" ", wantColWidth-len("ok")) + " Running"
			if strings.TrimRight(lines[3], " ") != wantShortRow {
				t.Fatalf("short row = %q, want %q", lines[3], wantShortRow)
			}
		})

		t.Run("right-aligned width preserves header and right-aligns long and short values", func(t *testing.T) {
			resetCacctOutputFlags(t)
			FlagFull = true
			FlagFormat = "%.10j %.5n"
			var stdout, stderr bytes.Buffer
			if err := writeQueryReply(mixedReply, &stdout, &stderr, true); err != nil {
				t.Fatalf("writeQueryReply failed: %v", err)
			}
			lines := strings.Split(strings.TrimSuffix(stdout.String(), "\n"), "\n")
			if len(lines) != 4 {
				t.Fatalf("got %d lines, want 4:\n%s", len(lines), stdout.String())
			}
			wantColWidth := len(testLongJobName)
			wantHeader := "     JOBID " + strings.Repeat(" ", wantColWidth-len("JOBNAME")) + "JOBNAME"
			if strings.TrimRight(lines[0], " ") != wantHeader {
				t.Fatalf("header = %q, want %q", lines[0], wantHeader)
			}
			wantLongRow := "      4930 " + testLongJobName
			if lines[1] != wantLongRow {
				t.Fatalf("long row = %q, want %q", lines[1], wantLongRow)
			}
			wantStepRow := "    4930.1 " + strings.Repeat(" ", wantColWidth-len("primary_step")) + "primary_step"
			if lines[2] != wantStepRow {
				t.Fatalf("step row = %q, want %q", lines[2], wantStepRow)
			}
			wantShortRow := "      4929 " + strings.Repeat(" ", wantColWidth-len("ok")) + "ok"
			if lines[3] != wantShortRow {
				t.Fatalf("short row = %q, want %q", lines[3], wantShortRow)
			}
		})

		t.Run("noheader with short values honors minimum width without hidden header inflation", func(t *testing.T) {
			resetCacctOutputFlags(t)
			FlagFull = true
			FlagNoHeader = true
			FlagFormat = "%.5n"
			shortOnly := &protos.QueryJobsInfoReply{
				Ok: true,
				JobInfoList: []*protos.JobInfo{
					{JobId: 4929, Name: "ok", Status: protos.JobStatus_Running},
				},
			}
			var stdout, stderr bytes.Buffer
			if err := writeQueryReply(shortOnly, &stdout, &stderr, true); err != nil {
				t.Fatalf("writeQueryReply failed: %v", err)
			}
			if got := strings.TrimSuffix(stdout.String(), "\n"); got != "   ok" {
				t.Fatalf("noheader right-aligned short row = %q, want %q", got, "   ok")
			}
		})

		t.Run("empty reply keeps full header with explicit width", func(t *testing.T) {
			resetCacctOutputFlags(t)
			FlagFull = true
			FlagFormat = "%.5n"
			var stdout, stderr bytes.Buffer
			if err := writeQueryReply(&protos.QueryJobsInfoReply{Ok: true}, &stdout, &stderr, true); err != nil {
				t.Fatalf("writeQueryReply failed: %v", err)
			}
			if got := strings.TrimSpace(stdout.String()); got != "JOBNAME" {
				t.Fatalf("empty reply header = %q, want %q", got, "JOBNAME")
			}
		})

		t.Run("multiline comments preserve content, min width, and alignment", func(t *testing.T) {
			makeReply := func(jobs ...*protos.JobInfo) *protos.QueryJobsInfoReply {
				return &protos.QueryJobsInfoReply{Ok: true, JobInfoList: jobs}
			}
			jobWithComment := func(id uint32, account, comment string, status protos.JobStatus) *protos.JobInfo {
				return &protos.JobInfo{
					JobId:           id,
					Name:            "ml",
					Account:         account,
					Status:          status,
					ExtraAttr:       fmt.Sprintf(`{"comment":%q}`, comment),
					QueryVisibility: protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
				}
			}

			tests := []struct {
				name     string
				format   string
				noHeader bool
				reply    *protos.QueryJobsInfoReply
				want     string
			}{
				{
					name:     "single column noheader right-aligned",
					format:   "%.8k",
					noHeader: true,
					reply:    makeReply(jobWithComment(4930, "ml", "alpha\nb", protos.JobStatus_Failed)),
					want:     "   alpha\n       b\n",
				},
				{
					name:     "single column noheader left-aligned",
					format:   "%8k",
					noHeader: true,
					reply:    makeReply(jobWithComment(4930, "ml", "alpha\nb", protos.JobStatus_Failed)),
					want:     "alpha   \nb       \n",
				},
				{
					name:     "single column with header expands to header width when min smaller",
					format:   "%.5k",
					noHeader: false,
					reply:    makeReply(jobWithComment(4930, "ml", "alpha\nb", protos.JobStatus_Failed)),
					want:     "COMMENT \n  alpha\n      b\n",
				},
				{
					name:     "single column noheader honors min width without header inflation",
					format:   "%.5k",
					noHeader: true,
					reply:    makeReply(jobWithComment(4930, "ml", "alpha\nb", protos.JobStatus_Failed)),
					want:     "alpha\n    b\n",
				},
				{
					name:     "unicode wide chars and middle empty line right-aligned noheader",
					format:   "%.8k",
					noHeader: true,
					reply:    makeReply(jobWithComment(4930, "ml", "训练甲\n\nb", protos.JobStatus_Failed)),
					want:     "  训练甲\n        \n       b\n",
				},
				{
					name:     "unicode wide chars and middle empty line left-aligned noheader",
					format:   "%8k",
					noHeader: true,
					reply:    makeReply(jobWithComment(4930, "ml", "训练甲\n\nb", protos.JobStatus_Failed)),
					want:     "训练甲  \n        \nb       \n",
				},
				{
					name:     "unicode wide line wider than min width expands right-aligned column",
					format:   "%.5k",
					noHeader: true,
					reply:    makeReply(jobWithComment(4930, "ml", "训练甲\nb", protos.JobStatus_Failed)),
					want:     "训练甲\n     b\n",
				},
				{
					name:     "leading and trailing empty lines preserved and padded",
					format:   "%.6k",
					noHeader: true,
					reply:    makeReply(jobWithComment(4930, "ml", "\nab\n", protos.JobStatus_Failed)),
					want:     "      \n    ab\n      \n",
				},
				{
					name:     "multi-column right-aligned comment keeps alignment across columns with header",
					format:   "%j %.8k %t",
					noHeader: false,
					reply: makeReply(
						jobWithComment(4930, "ml", "alpha\n\nb", protos.JobStatus_Failed),
						jobWithComment(4929, "ml", "ok", protos.JobStatus_Running),
					),
					want: "" +
						"JOBID  COMMENT STATE   \n" +
						"4930     alpha Failed \n" +
						"                      \n" +
						"             b        \n" +
						"4929        ok Running\n",
				},
				{
					name:     "multi-column left-aligned unicode comment with explicit widths and noheader",
					format:   "%6j %8k %.6t",
					noHeader: true,
					reply:    makeReply(jobWithComment(4930, "ml", "训练甲\n\nb", protos.JobStatus_Failed)),
					want: "" +
						"4930   训练甲   Failed\n" +
						"                      \n" +
						"       b              \n",
				},
				{
					name:     "multi-column natural width comment stays aligned without separator drift",
					format:   "%j %k %t",
					noHeader: false,
					reply: makeReply(
						jobWithComment(4930, "ml", "训练甲\n\nb", protos.JobStatus_Failed),
						jobWithComment(4929, "ml", "ok", protos.JobStatus_Running),
					),
					want: "" +
						"JOBID COMMENT STATE   \n" +
						"4930  训练甲  Failed \n" +
						"                     \n" +
						"      b              \n" +
						"4929  ok      Running\n",
				},
				{
					name:     "multi-column empty leading column and single-char separator keep alignment without header",
					format:   "%a|%.8k|%t",
					noHeader: true,
					reply:    makeReply(jobWithComment(4930, "", "alpha\nb", protos.JobStatus_Failed)),
					want: "" +
						"|   alpha|Failed\n" +
						"        b       \n",
				},
			}

			for _, tc := range tests {
				t.Run(tc.name, func(t *testing.T) {
					resetCacctOutputFlags(t)
					FlagFull = true
					FlagNoHeader = tc.noHeader
					FlagFormat = tc.format
					var stdout, stderr bytes.Buffer
					if err := writeQueryReply(tc.reply, &stdout, &stderr, true); err != nil {
						t.Fatalf("writeQueryReply failed: %v", err)
					}
					if stdout.String() != tc.want {
						t.Fatalf("output mismatch:\ngot:\n%q\nwant:\n%q", stdout.String(), tc.want)
					}
				})
			}
		})
	})

	t.Run("standalone explicit width keeps baseline truncation behavior", func(t *testing.T) {
		for _, format := range []string{"%5n", "%.5n"} {
			t.Run(format, func(t *testing.T) {
				resetCacctOutputFlags(t)
				FlagFormat = format
				var stdout, stderr bytes.Buffer
				if err := writeQueryReply(reply, &stdout, &stderr, true); err != nil {
					t.Fatalf("writeQueryReply failed: %v", err)
				}
				lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
				if len(lines) != 3 {
					t.Fatalf("got %d lines, want 3:\n%s", len(lines), stdout.String())
				}
				if strings.TrimSpace(lines[0]) != "JOBNA" || strings.TrimSpace(lines[1]) != "very_" {
					t.Fatalf("standalone -o %q = %q, want truncated JOBNA / very_", format, lines)
				}
			})
		}
	})

	t.Run("invalid non-empty formats and combined empty format return ErrorInvalidFormat", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			full     bool
			format   string
			explicit bool
		}{
			{name: "standalone unknown specifier", full: false, format: "%INVALID", explicit: true},
			{name: "standalone no specifier", full: false, format: "plain", explicit: true},
			{name: "combined unknown specifier", full: true, format: "%INVALID", explicit: true},
			{name: "combined no specifier", full: true, format: "plain", explicit: true},
			{name: "combined explicit empty", full: true, format: "", explicit: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				resetCacctOutputFlags(t)
				FlagFull = tc.full
				FlagFormat = tc.format
				var stdout, stderr bytes.Buffer
				err := writeQueryReply(reply, &stdout, &stderr, tc.explicit)
				if err == nil {
					t.Fatalf("expected error for full=%v format=%q, got output:\n%s", tc.full, tc.format, stdout.String())
				}
				var craneErr *util.CraneError
				if !errors.As(err, &craneErr) || craneErr.Code != util.ErrorInvalidFormat {
					t.Fatalf("err = %v, want CraneError(ErrorInvalidFormat)", err)
				}
			})
		}
	})

	t.Run("json preserves raw Crane and Slurm formats and reports has_more", func(t *testing.T) {
		jsonReply := sampleAccountingReply()
		jsonReply.HasMore = true

		resetCacctOutputFlags(t)
		FlagJson = true
		FlagFull = true
		FlagFormat = "%j %t"
		var craneOut, craneErr bytes.Buffer
		if err := writeQueryReply(jsonReply, &craneOut, &craneErr, true); err != nil {
			t.Fatalf("Crane JSON failed: %v", err)
		}
		var cranePayload map[string]any
		if err := json.Unmarshal(craneOut.Bytes(), &cranePayload); err != nil {
			t.Fatalf("invalid Crane JSON: %v\n%s", err, craneOut.String())
		}
		if !strings.Contains(craneOut.String(), `"craned_list"`) {
			t.Fatalf("expected craned_list in Crane JSON:\n%s", craneOut.String())
		}
		if !strings.Contains(craneErr.String(), "Query returned 1 jobs") {
			t.Fatalf("expected has_more warning on stderr, got: %q", craneErr.String())
		}

		util.SetOutputMode(util.OutputModeSlurm)
		var slurmOut, slurmErr bytes.Buffer
		if err := writeQueryReply(jsonReply, &slurmOut, &slurmErr, true); err != nil {
			t.Fatalf("Slurm JSON failed: %v", err)
		}
		if !strings.Contains(slurmOut.String(), `"node_list"`) || strings.Contains(slurmOut.String(), `"craned_list"`) {
			t.Fatalf("expected node_list without craned_list in Slurm JSON:\n%s", slurmOut.String())
		}
	})
}

func TestCacctCLIFullAndFormatCombinations(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	const start = int64(1_700_000_000)
	reply := sampleAccountingReply()
	reply.JobInfoList = append(reply.JobInfoList, &protos.JobInfo{
		JobId:                     4929,
		Name:                      "ok",
		Username:                  "bob",
		Partition:                 "cpu",
		Account:                   "ml",
		NodeNum:                   1,
		Status:                    protos.JobStatus_Running,
		ExitCode:                  0,
		Qos:                       "normal",
		Priority:                  100,
		TimeLimit:                 durationpb.New(10 * time.Minute),
		StartTime:                 testTimestamp(start),
		EndTime:                   testTimestamp(start + 15),
		SubmitTime:                testTimestamp(start - 5),
		DeadlineTime:              testTimestamp(start + 3600),
		ElapsedTime:               durationpb.New(15 * time.Second),
		ReqTotalResView:           &protos.ResourceView{CpuCount: 2, MemoryBytes: 1024 * 1024 * 1024},
		AllocatedResView:          &protos.ResourceView{CpuCount: 2, MemoryBytes: 1024 * 1024 * 1024},
		PendingReasonOrCranedList: &protos.JobInfo_CranedList{CranedList: "cn002"},
		QueryVisibility:           protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
	})
	multilineReply := &protos.QueryJobsInfoReply{
		Ok: true,
		JobInfoList: []*protos.JobInfo{
			{
				JobId:           5100,
				Name:            "multiline",
				Account:         "ml",
				Status:          protos.JobStatus_Failed,
				ExtraAttr:       fmt.Sprintf(`{"comment":%q}`, "训练甲\n\nb"),
				QueryVisibility: protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
			},
			{
				JobId:           5099,
				Name:            "multiline",
				Account:         "ml",
				Status:          protos.JobStatus_Running,
				ExtraAttr:       fmt.Sprintf(`{"comment":%q}`, "ok"),
				QueryVisibility: protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
			},
		},
	}
	server := grpc.NewServer()
	protos.RegisterCraneCtldServer(server, &mockAccountingServer{
		reply: reply,
		repliesByName: map[string]*protos.QueryJobsInfoReply{
			"multiline": multilineReply,
		},
	})
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		if err := <-serveDone; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("serve mock ctld: %v", err)
		}
	})

	host, port, err := net.SplitHostPort(listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	configPath := filepath.Join(t.TempDir(), "config.yaml")
	config := fmt.Sprintf("ControlMachine: %q\nCraneCtldListenPort: %q\nCraneCtldForInternalListenPort: %q\n", host, port, port)
	if err := os.WriteFile(configPath, []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}

	runCLI := func(t *testing.T, cliArgs ...string) (string, string, int) {
		t.Helper()
		args := []string{"-test.run=^TestCacctCLICommandProcess$", "--", "cacct", "--config", configPath}
		args = append(args, cliArgs...)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, executable, args...)
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		err := cmd.Run()
		if err == nil {
			return stdout.String(), stderr.String(), 0
		}
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			return stdout.String(), stderr.String(), exitErr.ExitCode()
		}
		t.Fatalf("exec cacct %v failed unexpectedly: %v", cliArgs, err)
		return "", "", -1
	}

	t.Run("full and format matches doc example and avoids truncation", func(t *testing.T) {
		out, stderr, code := runCLI(t, "-j", "4930", "-F", "-o", "%j %t %e %P %a")
		if code != 0 {
			t.Fatalf("cacct -F -o exit=%d stderr=%q\n%s", code, stderr, out)
		}
		lines := strings.Split(strings.TrimSpace(out), "\n")
		if len(lines) != 4 {
			t.Fatalf("got %d lines, want 4:\n%s", len(lines), out)
		}
		header := strings.Fields(lines[0])
		wantHeader := []string{"JOBID", "STATE", "EXITCODE", "PARTITION", "ACCOUNT"}
		if !slices.Equal(header, wantHeader) {
			t.Fatalf("header = %v, want %v", header, wantHeader)
		}
		jobFields := strings.Fields(lines[1])
		wantJob := []string{"4930", "Failed", "1:0", "gpu-a100", "ml"}
		if !slices.Equal(jobFields, wantJob) {
			t.Fatalf("job row = %v, want %v", jobFields, wantJob)
		}

		longOut, stderr, code := runCLI(t, "-F", "-o", "%j %n")
		if code != 0 {
			t.Fatalf("cacct -F -o %%j %%n exit=%d stderr=%q\n%s", code, stderr, longOut)
		}
		if !strings.Contains(longOut, testLongJobName) {
			t.Fatalf("expected untruncated job name in -F -o output:\n%s", longOut)
		}

		revOut, stderr, code := runCLI(t, "--format=%j %n", "--full")
		if code != 0 {
			t.Fatalf("cacct --format=%%j %%n --full exit=%d stderr=%q\n%s", code, stderr, revOut)
		}
		if revOut != longOut {
			t.Fatalf("reversed flag order output differs:\nreversed:\n%s\nforward:\n%s", revOut, longOut)
		}
	})

	t.Run("full with explicit width preserves full headers and cells with left and right alignment", func(t *testing.T) {
		wantColWidth := len(testLongJobName)

		leftOut, stderr, code := runCLI(t, "-F", "-o", "%10j %5n")
		if code != 0 {
			t.Fatalf("cacct -F -o %%10j %%5n exit=%d stderr=%q\n%s", code, stderr, leftOut)
		}
		leftLines := strings.Split(strings.TrimSuffix(leftOut, "\n"), "\n")
		if len(leftLines) != 4 {
			t.Fatalf("got %d lines, want 4:\n%s", len(leftLines), leftOut)
		}
		if !strings.HasPrefix(leftLines[0], "JOBID      JOBNAME") {
			t.Fatalf("left-aligned header = %q, want JOBID padded to 10 + full JOBNAME", leftLines[0])
		}
		if leftLines[1] != "4930       "+testLongJobName {
			t.Fatalf("left-aligned long row = %q", leftLines[1])
		}
		if leftLines[3] != "4929       "+"ok"+strings.Repeat(" ", wantColWidth-len("ok")) {
			t.Fatalf("left-aligned short row = %q", leftLines[3])
		}

		rightOut, stderr, code := runCLI(t, "-F", "-o", "%.10j %.5n")
		if code != 0 {
			t.Fatalf("cacct -F -o %%.10j %%.5n exit=%d stderr=%q\n%s", code, stderr, rightOut)
		}
		rightLines := strings.Split(strings.TrimSuffix(rightOut, "\n"), "\n")
		if len(rightLines) != 4 {
			t.Fatalf("got %d lines, want 4:\n%s", len(rightLines), rightOut)
		}
		wantRightHeader := "     JOBID " + strings.Repeat(" ", wantColWidth-len("JOBNAME")) + "JOBNAME"
		if strings.TrimRight(rightLines[0], " ") != wantRightHeader {
			t.Fatalf("right-aligned header = %q, want %q", rightLines[0], wantRightHeader)
		}
		if rightLines[1] != "      4930 "+testLongJobName {
			t.Fatalf("right-aligned long row = %q", rightLines[1])
		}
		if rightLines[3] != "      4929 "+strings.Repeat(" ", wantColWidth-len("ok"))+"ok" {
			t.Fatalf("right-aligned short row = %q", rightLines[3])
		}

		standaloneOut, stderr, code := runCLI(t, "-o", "%5n")
		if code != 0 {
			t.Fatalf("standalone cacct -o %%5n exit=%d stderr=%q\n%s", code, stderr, standaloneOut)
		}
		standaloneLines := strings.Split(strings.TrimSpace(standaloneOut), "\n")
		if strings.TrimSpace(standaloneLines[0]) != "JOBNA" || strings.TrimSpace(standaloneLines[1]) != "very_" {
			t.Fatalf("standalone -o %%5n should keep baseline truncation, got:\n%s", standaloneOut)
		}
	})

	t.Run("full with multiline comments preserves unicode width, empty lines, and multi-column alignment", func(t *testing.T) {
		out, stderr, code := runCLI(t, "--name", "multiline", "-NF", "-o", "%.8k")
		if code != 0 || stderr != "" {
			t.Fatalf("cacct -NF -o %%.8k exit=%d stderr=%q\n%s", code, stderr, out)
		}
		wantSingleRight := "  训练甲\n        \n       b\n      ok\n"
		if out != wantSingleRight {
			t.Fatalf("single right-aligned multiline mismatch:\ngot:  %q\nwant: %q", out, wantSingleRight)
		}

		out, stderr, code = runCLI(t, "--name", "multiline", "-NF", "-o", "%8k")
		if code != 0 || stderr != "" {
			t.Fatalf("cacct -NF -o %%8k exit=%d stderr=%q\n%s", code, stderr, out)
		}
		wantSingleLeft := "训练甲  \n        \nb       \nok      \n"
		if out != wantSingleLeft {
			t.Fatalf("single left-aligned multiline mismatch:\ngot:  %q\nwant: %q", out, wantSingleLeft)
		}

		out, stderr, code = runCLI(t, "--name", "multiline", "-F", "-o", "%j %.8k %t")
		if code != 0 || stderr != "" {
			t.Fatalf("cacct -F -o %%j %%.8k %%t exit=%d stderr=%q\n%s", code, stderr, out)
		}
		wantMulti := "" +
			"JOBID  COMMENT STATE   \n" +
			"5100    训练甲 Failed \n" +
			"                      \n" +
			"             b        \n" +
			"5099        ok Running\n"
		if out != wantMulti {
			t.Fatalf("multi-column multiline mismatch:\ngot:  %q\nwant: %q", out, wantMulti)
		}
	})

	t.Run("standalone empty format matches default output and exits 0", func(t *testing.T) {
		defOut, defErr, defCode := runCLI(t)
		if defCode != 0 || defErr != "" {
			t.Fatalf("default cacct exit=%d stderr=%q\n%s", defCode, defErr, defOut)
		}
		for _, flagArgs := range [][]string{
			{"-o", ""},
			{"--format="},
		} {
			out, stderr, code := runCLI(t, flagArgs...)
			if code != 0 || stderr != "" {
				t.Fatalf("cacct %v exit=%d stderr=%q\n%s", flagArgs, code, stderr, out)
			}
			if out != defOut {
				t.Fatalf("cacct %v output differs from default:\ngot:\n%s\nwant:\n%s", flagArgs, out, defOut)
			}
		}
	})

	t.Run("combined empty format and invalid non-empty formats exit with ErrorInvalidFormat", func(t *testing.T) {
		for _, flagArgs := range [][]string{
			{"-o", "invalid"},
			{"-o", "%INVALID"},
			{"-F", "-o", "invalid"},
			{"-F", "-o", "%INVALID"},
			{"-F", "-o", ""},
			{"-F", "--format="},
			{"--format=", "--full"},
		} {
			out, stderr, code := runCLI(t, flagArgs...)
			if code != util.ErrorInvalidFormat {
				t.Fatalf("cacct %v exit=%d, want %d (stdout=%q stderr=%q)",
					flagArgs, code, util.ErrorInvalidFormat, out, stderr)
			}
			if out != "" {
				t.Fatalf("cacct %v unexpected stdout: %q", flagArgs, out)
			}
			if !strings.Contains(stderr, "Invalid format specifier") {
				t.Fatalf("cacct %v stderr = %q, want Invalid format specifier", flagArgs, stderr)
			}
		}
	})

	t.Run("default, standalone -F, and --json keep existing behavior", func(t *testing.T) {
		defOut, stderr, code := runCLI(t)
		if code != 0 {
			t.Fatalf("default cacct exit=%d stderr=%q\n%s", code, stderr, defOut)
		}
		if !strings.Contains(defOut, testLongJobName[:30]+"...") {
			t.Fatalf("expected default output truncation:\n%s", defOut)
		}

		fullOut, stderr, code := runCLI(t, "-F")
		if code != 0 {
			t.Fatalf("cacct -F exit=%d stderr=%q\n%s", code, stderr, fullOut)
		}
		if !strings.Contains(fullOut, "CRANEDLIST") || !strings.Contains(fullOut, testLongJobName) {
			t.Fatalf("unexpected cacct -F output:\n%s", fullOut)
		}

		jsonOnlyOut, stderr, code := runCLI(t, "--json")
		if code != 0 {
			t.Fatalf("cacct --json exit=%d stderr=%q\n%s", code, stderr, jsonOnlyOut)
		}
		jsonCombinedOut, stderr, code := runCLI(t, "--json", "-F", "-o", "invalid")
		if code != 0 {
			t.Fatalf("cacct --json -F -o invalid exit=%d stderr=%q\n%s", code, stderr, jsonCombinedOut)
		}
		if !strings.Contains(jsonCombinedOut, `"job_info_list"`) || !strings.Contains(jsonCombinedOut, `"craned_list"`) {
			t.Fatalf("unexpected cacct --json output:\n%s", jsonCombinedOut)
		}
		var payloadOnly, payloadCombined map[string]any
		if err := json.Unmarshal([]byte(jsonOnlyOut), &payloadOnly); err != nil {
			t.Fatalf("invalid standalone json: %v", err)
		}
		if err := json.Unmarshal([]byte(jsonCombinedOut), &payloadCombined); err != nil {
			t.Fatalf("invalid combined json: %v", err)
		}
		normOnly, _ := json.Marshal(payloadOnly)
		normCombined, _ := json.Marshal(payloadCombined)
		if !bytes.Equal(normOnly, normCombined) {
			t.Fatalf("combined JSON differs from standalone JSON:\nstandalone:\n%s\ncombined:\n%s",
				normOnly, normCombined)
		}
	})
}

func TestCacctCLICommandProcess(t *testing.T) {
	separator := slices.Index(os.Args, "--")
	if separator < 0 {
		return
	}
	os.Args = os.Args[separator+1:]
	ParseCmdArgs()
}

type mockAccountingServer struct {
	protos.UnimplementedCraneCtldServer
	reply         *protos.QueryJobsInfoReply
	repliesByName map[string]*protos.QueryJobsInfoReply
}

func (s *mockAccountingServer) QueryJobsInfo(_ context.Context, req *protos.QueryJobsInfoRequest) (*protos.QueryJobsInfoReply, error) {
	if len(req.GetFilterJobNames()) == 1 {
		if r, ok := s.repliesByName[req.GetFilterJobNames()[0]]; ok {
			return r, nil
		}
	}
	return s.reply, nil
}
