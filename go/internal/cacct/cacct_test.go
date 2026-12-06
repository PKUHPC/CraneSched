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

	t.Run("full with invalid or explicit empty format returns ErrorInvalidFormat", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			format   string
			explicit bool
		}{
			{name: "unknown specifier", format: "%INVALID", explicit: true},
			{name: "no specifier", format: "plain", explicit: true},
			{name: "explicit empty", format: "", explicit: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				resetCacctOutputFlags(t)
				FlagFull = true
				FlagFormat = tc.format
				var stdout, stderr bytes.Buffer
				err := writeQueryReply(reply, &stdout, &stderr, tc.explicit)
				if err == nil {
					t.Fatalf("expected error for -F -o %q, got output:\n%s", tc.format, stdout.String())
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
	server := grpc.NewServer()
	protos.RegisterCraneCtldServer(server, &mockAccountingServer{reply: sampleAccountingReply()})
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

	runCLI := func(t *testing.T, cliArgs ...string) (string, error) {
		t.Helper()
		args := []string{"-test.run=^TestCacctCLICommandProcess$", "--", "cacct", "--config", configPath}
		args = append(args, cliArgs...)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, executable, args...)
		out, err := cmd.CombinedOutput()
		return string(out), err
	}

	t.Run("full and format matches doc example and avoids truncation", func(t *testing.T) {
		out, err := runCLI(t, "-j", "4930", "-F", "-o", "%j %t %e %P %a")
		if err != nil {
			t.Fatalf("cacct -F -o failed: %v\n%s", err, out)
		}
		lines := strings.Split(strings.TrimSpace(out), "\n")
		if len(lines) != 3 {
			t.Fatalf("got %d lines, want 3:\n%s", len(lines), out)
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

		longOut, err := runCLI(t, "-F", "-o", "%j %n")
		if err != nil {
			t.Fatalf("cacct -F -o %%j %%n failed: %v\n%s", err, longOut)
		}
		if !strings.Contains(longOut, testLongJobName) {
			t.Fatalf("expected untruncated job name in -F -o output:\n%s", longOut)
		}
	})

	t.Run("full and invalid or empty format fails cleanly", func(t *testing.T) {
		for _, flagArgs := range [][]string{
			{"-F", "-o", "%INVALID"},
			{"-F", "-o", ""},
			{"-o", ""},
		} {
			out, err := runCLI(t, flagArgs...)
			if err == nil {
				t.Fatalf("expected cacct %v to fail, got:\n%s", flagArgs, out)
			}
			if !strings.Contains(out, "Invalid format specifier") {
				t.Fatalf("expected invalid format error for %v, got:\n%s", flagArgs, out)
			}
		}
	})

	t.Run("default, standalone -F, and --json keep existing behavior", func(t *testing.T) {
		defOut, err := runCLI(t)
		if err != nil {
			t.Fatalf("default cacct failed: %v\n%s", err, defOut)
		}
		if !strings.Contains(defOut, testLongJobName[:30]+"...") {
			t.Fatalf("expected default output truncation:\n%s", defOut)
		}

		fullOut, err := runCLI(t, "-F")
		if err != nil {
			t.Fatalf("cacct -F failed: %v\n%s", err, fullOut)
		}
		if !strings.Contains(fullOut, "CRANEDLIST") || !strings.Contains(fullOut, testLongJobName) {
			t.Fatalf("unexpected cacct -F output:\n%s", fullOut)
		}

		jsonOut, err := runCLI(t, "--json", "-F", "-o", "%j %t")
		if err != nil {
			t.Fatalf("cacct --json failed: %v\n%s", err, jsonOut)
		}
		if !strings.Contains(jsonOut, `"job_info_list"`) || !strings.Contains(jsonOut, `"craned_list"`) {
			t.Fatalf("unexpected cacct --json output:\n%s", jsonOut)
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
	reply *protos.QueryJobsInfoReply
}

func (s *mockAccountingServer) QueryJobsInfo(_ context.Context, _ *protos.QueryJobsInfoRequest) (*protos.QueryJobsInfoReply, error) {
	return s.reply, nil
}
