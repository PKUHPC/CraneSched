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

func TestProcessTimeLimitStepInheritanceAndBoundaries(t *testing.T) {
	dur := durationpb.New
	multiDay := 26*time.Hour + 3*time.Minute + 4*time.Second
	invalidNano := &durationpb.Duration{Seconds: 60, Nanos: -1}
	aboveSentinel := &durationpb.Duration{Seconds: util.MaxJobTimeLimit + 1}
	jobItem := func(l *durationpb.Duration) *JobOrStep { return &JobOrStep{job: &protos.JobInfo{TimeLimit: l}} }
	stepItem := func(st protos.StepType, jl, sl *durationpb.Duration) *JobOrStep {
		return &JobOrStep{isStep: true, job: &protos.JobInfo{TimeLimit: jl}, stepInfo: &protos.StepInfo{StepType: st, TimeLimit: sl}}
	}

	for _, tc := range []struct {
		name string
		item *JobOrStep
		want string
	}{
		{"job finite", jobItem(dur(10 * time.Minute)), "00:10:00"},
		{"job multi-day", jobItem(dur(multiDay)), "1-02:03:04"},
		{"job max-1", jobItem(&durationpb.Duration{Seconds: util.MaxJobTimeLimit - 1}), "3652499-23:59:59"},
		{"job sentinel", jobItem(util.InvalidDuration()), "unlimited"},
		{"job >sentinel", jobItem(aboveSentinel), "unlimited"},
		{"job nil", jobItem(nil), "unlimited"},
		{"job explicit zero", jobItem(dur(0)), "00:00:00"},
		{"job negative", jobItem(dur(-time.Second)), "unlimited"},
		{"job invalid proto", jobItem(invalidNano), "unlimited"},
		{"common nil inherits", stepItem(protos.StepType_COMMON, dur(10*time.Minute), nil), "00:10:00"},
		{"common sentinel inherits", stepItem(protos.StepType_COMMON, dur(10*time.Minute), util.InvalidDuration()), "00:10:00"},
		{"common >sentinel inherits multi-day", stepItem(protos.StepType_COMMON, dur(multiDay), aboveSentinel), "1-02:03:04"},
		{"common explicit shorter", stepItem(protos.StepType_COMMON, dur(20*time.Minute), dur(3*time.Minute)), "00:03:00"},
		{"common explicit longer", stepItem(protos.StepType_COMMON, dur(10*time.Minute), dur(15*time.Minute)), "00:15:00"},
		{"common explicit under sentinel parent", stepItem(protos.StepType_COMMON, util.InvalidDuration(), dur(3*time.Minute)), "00:03:00"},
		{"common explicit under nil parent", stepItem(protos.StepType_COMMON, nil, dur(3*time.Minute)), "00:03:00"},
		{"common explicit zero", stepItem(protos.StepType_COMMON, dur(20*time.Minute), dur(0)), "00:00:00"},
		{"common nil inherits zero parent", stepItem(protos.StepType_COMMON, dur(0), nil), "00:00:00"},
		{"common sentinel inherits zero parent", stepItem(protos.StepType_COMMON, dur(0), util.InvalidDuration()), "00:00:00"},
		{"common negative falls back", stepItem(protos.StepType_COMMON, dur(10*time.Minute), dur(-time.Second)), "00:10:00"},
		{"common invalid proto falls back", stepItem(protos.StepType_COMMON, dur(10*time.Minute), invalidNano), "00:10:00"},
		{"legacy unset type keeps explicit", stepItem(protos.StepType_INVALID, dur(20*time.Minute), dur(3*time.Minute)), "00:03:00"},
		{"legacy unset type inherits nil", stepItem(protos.StepType_INVALID, dur(20*time.Minute), nil), "00:20:00"},
		{"nil item", nil, "unlimited"},
		{"nil stepInfo falls back", &JobOrStep{isStep: true, job: &protos.JobInfo{TimeLimit: dur(10 * time.Minute)}}, "00:10:00"},
		{"step nil parent and limit", &JobOrStep{isStep: true, stepInfo: &protos.StepInfo{}}, "unlimited"},
		{"job row nil job", &JobOrStep{}, "unlimited"},
	} {
		if got := ProcessTimeLimit(tc.item); got != tc.want {
			t.Errorf("%s: got %q, want %q", tc.name, got, tc.want)
		}
	}

	// DAEMON and PRIMARY steps always follow parent configured limit over stale creation values.
	for _, st := range []protos.StepType{protos.StepType_DAEMON, protos.StepType_PRIMARY} {
		for _, tc := range []struct {
			name string
			job  *protos.JobInfo
			sl   *durationpb.Duration
			want string
		}{
			{"lengthened", &protos.JobInfo{TimeLimit: dur(20 * time.Minute)}, dur(10 * time.Minute), "00:20:00"},
			{"shortened", &protos.JobInfo{TimeLimit: dur(5 * time.Minute)}, dur(20 * time.Minute), "00:05:00"},
			{"zero", &protos.JobInfo{TimeLimit: dur(0)}, dur(10 * time.Minute), "00:00:00"},
			{"sentinel", &protos.JobInfo{TimeLimit: util.InvalidDuration()}, dur(10 * time.Minute), "unlimited"},
			{"nil limit", &protos.JobInfo{TimeLimit: nil}, dur(10 * time.Minute), "unlimited"},
			{"nil job", nil, dur(10 * time.Minute), "unlimited"},
		} {
			item := &JobOrStep{isStep: true, job: tc.job, stepInfo: &protos.StepInfo{StepType: st, TimeLimit: tc.sl}}
			if got := ProcessTimeLimit(item); got != tc.want {
				t.Errorf("%v/%s: got %q, want %q", st, tc.name, got, tc.want)
			}
		}
	}

	// Non-finite parent and step combinations render unlimited.
	for _, jl := range []*durationpb.Duration{util.InvalidDuration(), nil} {
		for _, sl := range []*durationpb.Duration{util.InvalidDuration(), nil} {
			if got := ProcessTimeLimit(stepItem(protos.StepType_COMMON, jl, sl)); got != "unlimited" {
				t.Errorf("job=%v step=%v: got %q, want unlimited", jl, sl, got)
			}
		}
	}
}

const (
	testLongJobName = "very_long_training_job_name_over_thirty_chars"
	testLongComment = "a very long comment exceeding thirty characters for truncation check"
)

func sampleAccountingReply() *protos.QueryJobsInfoReply {
	const start = int64(1_700_000_000)
	res := &protos.ResourceView{CpuCount: 4, MemoryBytes: 1024 * 1024 * 1024}
	mkJob := func(id uint32, name, user, part, node string, status protos.JobStatus, exit uint32, extra string, steps ...*protos.StepInfo) *protos.JobInfo {
		return &protos.JobInfo{
			JobId: id, Name: name, Username: user, Partition: part, Account: "ml", NodeNum: 1,
			Status: status, ExitCode: exit, Qos: "normal", Priority: 100, TimeLimit: durationpb.New(10 * time.Minute),
			StartTime: testTimestamp(start), EndTime: testTimestamp(start + 15), SubmitTime: testTimestamp(start - 5),
			DeadlineTime: testTimestamp(start + 3600), ElapsedTime: durationpb.New(15 * time.Second),
			ReqTotalResView: res, AllocatedResView: res, ExtraAttr: extra,
			PendingReasonOrCranedList: &protos.JobInfo_CranedList{CranedList: node},
			QueryVisibility:           protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
			StepInfoList:              steps,
		}
	}
	return &protos.QueryJobsInfoReply{
		Ok: true,
		JobInfoList: []*protos.JobInfo{
			mkJob(4930, testLongJobName, "alice", "gpu-a100", "cn001", protos.JobStatus_Failed, 1, fmt.Sprintf(`{"comment":%q}`, testLongComment),
				&protos.StepInfo{
					JobId: 4930, StepId: 1, StepType: protos.StepType_PRIMARY, Name: "primary_step", NodeNum: 1,
					Status: protos.JobStatus_Failed, ExitCode: 1, TimeLimit: durationpb.New(10 * time.Minute),
					StartTime: testTimestamp(start), EndTime: testTimestamp(start + 15), SubmitTime: testTimestamp(start - 5),
					ElapsedTime: durationpb.New(15 * time.Second), ReqTotalResView: res, AllocatedResView: res,
					CranedList: "cn001", QueryVisibility: protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
				}),
			mkJob(4929, "ok", "bob", "cpu", "cn002", protos.JobStatus_Running, 0, ""),
		},
	}
}

func sampleTimeLimitInheritanceReply() *protos.QueryJobsInfoReply {
	const start = int64(1_700_000_000)
	res := &protos.ResourceView{CpuCount: 2, MemoryBytes: 1024 * 1024 * 1024}
	stale := durationpb.New(10 * time.Minute)
	multiDay := 25*time.Hour + 2*time.Minute + 3*time.Second
	step := func(jobID, stepID uint32, st protos.StepType, status protos.JobStatus, node string, limit *durationpb.Duration) *protos.StepInfo {
		return &protos.StepInfo{
			JobId: jobID, StepId: stepID, StepType: st, Name: fmt.Sprintf("s%d", stepID), NodeNum: 1,
			Status: status, TimeLimit: limit, StartTime: testTimestamp(start), SubmitTime: testTimestamp(start),
			ElapsedTime: durationpb.New(10 * time.Second), ReqTotalResView: res, AllocatedResView: res,
			CranedList: node, QueryVisibility: protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
		}
	}
	job := func(id uint32, status protos.JobStatus, node string, limit *durationpb.Duration, steps ...*protos.StepInfo) *protos.JobInfo {
		return &protos.JobInfo{
			JobId: id, Name: "timelimit", Username: "u", Partition: "cpu", Account: "ml", NodeNum: 1,
			Status: status, Qos: "normal", Priority: 100, TimeLimit: limit,
			StartTime: testTimestamp(start), SubmitTime: testTimestamp(start - 5),
			ElapsedTime: durationpb.New(15 * time.Second), ReqTotalResView: res, AllocatedResView: res,
			PendingReasonOrCranedList: &protos.JobInfo_CranedList{CranedList: node},
			QueryVisibility:           protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
			StepInfoList:              steps,
		}
	}
	return &protos.QueryJobsInfoReply{
		Ok: true,
		JobInfoList: []*protos.JobInfo{
			job(6003, protos.JobStatus_Running, "cn001", durationpb.New(20*time.Minute),
				step(6003, 0, protos.StepType_DAEMON, protos.JobStatus_Running, "cn001", stale),
				step(6003, 1, protos.StepType_PRIMARY, protos.JobStatus_Running, "cn001", stale),
				step(6003, 2, protos.StepType_COMMON, protos.JobStatus_Running, "cn001", util.InvalidDuration()),
				step(6003, 3, protos.StepType_COMMON, protos.JobStatus_Running, "cn001", durationpb.New(3*time.Minute)),
				step(6003, 4, protos.StepType_COMMON, protos.JobStatus_Running, "cn001", durationpb.New(0)),
			),
			job(6002, protos.JobStatus_Completed, "cn002", durationpb.New(multiDay),
				step(6002, 0, protos.StepType_DAEMON, protos.JobStatus_Completed, "cn002", stale),
				step(6002, 1, protos.StepType_PRIMARY, protos.JobStatus_Completed, "cn002", stale),
				step(6002, 2, protos.StepType_COMMON, protos.JobStatus_Completed, "cn002", nil),
				step(6002, 3, protos.StepType_COMMON, protos.JobStatus_Completed, "cn002", durationpb.New(3*time.Minute)),
				step(6002, 4, protos.StepType_COMMON, protos.JobStatus_Completed, "cn002", durationpb.New(0)),
			),
			job(6001, protos.JobStatus_Failed, "cn003", util.InvalidDuration(),
				step(6001, 0, protos.StepType_DAEMON, protos.JobStatus_Failed, "cn003", stale),
				step(6001, 1, protos.StepType_PRIMARY, protos.JobStatus_Failed, "cn003", stale),
				step(6001, 2, protos.StepType_COMMON, protos.JobStatus_Failed, "cn003", util.InvalidDuration()),
				step(6001, 3, protos.StepType_COMMON, protos.JobStatus_Completed, "cn003", durationpb.New(5*time.Minute)),
			),
			job(6000, protos.JobStatus_Completed, "cn004", nil,
				step(6000, 0, protos.StepType_DAEMON, protos.JobStatus_Completed, "cn004", stale),
				step(6000, 1, protos.StepType_COMMON, protos.JobStatus_Completed, "cn004", nil),
				step(6000, 2, protos.StepType_COMMON, protos.JobStatus_Completed, "cn004", durationpb.New(2*time.Minute)),
			),
		},
	}
}

func expectedTimeLimitTable() (map[string]string, map[string]string) {
	limits := map[string]string{
		"6003": "00:20:00", "6003.0": "00:20:00", "6003.1": "00:20:00", "6003.2": "00:20:00", "6003.3": "00:03:00", "6003.4": "00:00:00",
		"6002": "1-01:02:03", "6002.0": "1-01:02:03", "6002.1": "1-01:02:03", "6002.2": "1-01:02:03", "6002.3": "00:03:00", "6002.4": "00:00:00",
		"6001": "unlimited", "6001.0": "unlimited", "6001.1": "unlimited", "6001.2": "unlimited", "6001.3": "00:05:00",
		"6000": "unlimited", "6000.0": "unlimited", "6000.1": "unlimited", "6000.2": "00:02:00",
	}
	states := map[string]string{
		"6003": "Running", "6003.0": "Running", "6003.1": "Running", "6003.2": "Running", "6003.3": "Running", "6003.4": "Running",
		"6002": "Completed", "6002.0": "Completed", "6002.1": "Completed", "6002.2": "Completed", "6002.3": "Completed", "6002.4": "Completed",
		"6001": "Failed", "6001.0": "Failed", "6001.1": "Failed", "6001.2": "Failed", "6001.3": "Completed",
		"6000": "Completed", "6000.0": "Completed", "6000.1": "Completed", "6000.2": "Completed",
	}
	return limits, states
}

type expectedJSONDuration struct {
	present bool
	value   string
}

type expectedJobTimeLimitJSON struct {
	limit expectedJSONDuration
	steps map[uint32]expectedJSONDuration
}

func expectedRawTimeLimitJSON() map[uint32]expectedJobTimeLimitJSON {
	const sentinel = "315576000000s"
	p := func(v string) expectedJSONDuration { return expectedJSONDuration{present: true, value: v} }
	omitted := expectedJSONDuration{}
	return map[uint32]expectedJobTimeLimitJSON{
		6003: {limit: p("1200s"), steps: map[uint32]expectedJSONDuration{0: p("600s"), 1: p("600s"), 2: p(sentinel), 3: p("180s"), 4: p("0s")}},
		6002: {limit: p("90123s"), steps: map[uint32]expectedJSONDuration{0: p("600s"), 1: p("600s"), 2: omitted, 3: p("180s"), 4: p("0s")}},
		6001: {limit: p(sentinel), steps: map[uint32]expectedJSONDuration{0: p("600s"), 1: p("600s"), 2: p(sentinel), 3: p("300s")}},
		6000: {limit: omitted, steps: map[uint32]expectedJSONDuration{0: p("600s"), 1: omitted, 2: p("120s")}},
	}
}

func assertTimeLimitOutput(t *testing.T, output string, fullTable bool, wantHeader []string, wantLimits, wantStates map[string]string) {
	t.Helper()
	lines := strings.Split(strings.TrimSuffix(output, "\n"), "\n")
	start, tlStart, nextStart := 0, 0, 0
	if fullTable {
		tlStart, nextStart = strings.Index(lines[0], "TIMELIMIT"), strings.Index(lines[0], "STARTTIME")
		if len(lines) < 2 || tlStart < 0 || nextStart <= tlStart {
			t.Fatalf("could not locate TIMELIMIT column:\n%s", output)
		}
		start = 1
	} else if wantHeader != nil {
		if len(lines) < 2 || !slices.Equal(strings.Fields(lines[0]), wantHeader) {
			t.Fatalf("header = %q, want %v", lines[0], wantHeader)
		}
		start = 1
	}
	seen := make(map[string]bool, len(wantLimits))
	for _, line := range lines[start:] {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		id := fields[0]
		wantLimit, ok := wantLimits[id]
		if !ok || seen[id] {
			t.Fatalf("unexpected/duplicate row %s:\n%s", id, output)
		}
		seen[id] = true
		switch {
		case fullTable:
			if len(line) < nextStart || strings.TrimSpace(line[tlStart:nextStart]) != wantLimit {
				t.Errorf("-F row %s = %q, want %q", id, line, wantLimit)
			}
		case wantStates != nil:
			if len(fields) != 3 || fields[1] != wantStates[id] || fields[2] != wantLimit {
				t.Errorf("row %s = %v, want (%q, %q)", id, fields, wantStates[id], wantLimit)
			}
		default:
			if len(fields) != 2 || fields[1] != wantLimit {
				t.Errorf("row %s = %v, want %q", id, fields, wantLimit)
			}
		}
	}
	if len(seen) != len(wantLimits) {
		t.Fatalf("saw %d unique rows, want %d:\n%s", len(seen), len(wantLimits), output)
	}
}

// assertRawTimeLimitJSON verifies complete job/step key sets, explicit job_id/step_id
// presence (rejecting omitted step_id instead of decoding it as daemon step 0),
// omitted time_limit vs explicit JSON null, and the expected node-list field name.
func assertRawTimeLimitJSON(t *testing.T, jsonOutput, wantNodeKey, forbidNodeKey string, want map[uint32]expectedJobTimeLimitJSON) {
	t.Helper()
	var root map[string]json.RawMessage
	if err := json.Unmarshal([]byte(jsonOutput), &root); err != nil {
		t.Fatalf("invalid JSON: %v\n%s", err, jsonOutput)
	}
	var jobs []map[string]json.RawMessage
	if err := json.Unmarshal(root["job_info_list"], &jobs); err != nil {
		t.Fatalf("invalid job_info_list: %v\n%s", err, jsonOutput)
	}
	requireID := func(obj map[string]json.RawMessage, key, label string) uint32 {
		t.Helper()
		raw, ok := obj[key]
		var v uint32
		if !ok || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) || json.Unmarshal(raw, &v) != nil {
			t.Fatalf("%s missing/invalid %q (%s) in JSON:\n%s", label, key, raw, jsonOutput)
		}
		return v
	}
	checkObj := func(obj map[string]json.RawMessage, exp expectedJSONDuration, label string) {
		t.Helper()
		rawNode, ok := obj[wantNodeKey]
		var node string
		if !ok || bytes.Equal(bytes.TrimSpace(rawNode), []byte("null")) || json.Unmarshal(rawNode, &node) != nil || node == "" {
			t.Fatalf("%s missing/invalid %q (%s):\n%s", label, wantNodeKey, rawNode, jsonOutput)
		}
		if _, bad := obj[forbidNodeKey]; bad {
			t.Fatalf("%s unexpectedly contained %q:\n%s", label, forbidNodeKey, jsonOutput)
		}
		raw, ok := obj["time_limit"]
		if !exp.present {
			if ok {
				t.Fatalf("%s time_limit = %s, want omitted", label, raw)
			}
			return
		}
		var got string
		if !ok || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) || json.Unmarshal(raw, &got) != nil || got != exp.value {
			t.Fatalf("%s time_limit = %s, want %q", label, raw, exp.value)
		}
	}

	seenJobs := make(map[uint32]bool, len(jobs))
	for i, jobObj := range jobs {
		jobID := requireID(jobObj, "job_id", fmt.Sprintf("job[%d]", i))
		wantJob, ok := want[jobID]
		if !ok || seenJobs[jobID] {
			t.Fatalf("unexpected/duplicate job_id %d in JSON:\n%s", jobID, jsonOutput)
		}
		seenJobs[jobID] = true
		checkObj(jobObj, wantJob.limit, fmt.Sprintf("job %d", jobID))

		var steps []map[string]json.RawMessage
		if err := json.Unmarshal(jobObj["step_info_list"], &steps); err != nil {
			t.Fatalf("job %d invalid step_info_list: %v", jobID, err)
		}
		seenSteps := make(map[uint32]bool, len(steps))
		for j, stepObj := range steps {
			if stepJobID := requireID(stepObj, "job_id", fmt.Sprintf("job %d step[%d]", jobID, j)); stepJobID != jobID {
				t.Fatalf("job %d step[%d] job_id = %d, want %d:\n%s", jobID, j, stepJobID, jobID, jsonOutput)
			}
			stepID := requireID(stepObj, "step_id", fmt.Sprintf("job %d step[%d]", jobID, j))
			wantStep, ok := wantJob.steps[stepID]
			if !ok || seenSteps[stepID] {
				t.Fatalf("unexpected/duplicate step %d.%d in JSON:\n%s", jobID, stepID, jsonOutput)
			}
			seenSteps[stepID] = true
			checkObj(stepObj, wantStep, fmt.Sprintf("step %d.%d", jobID, stepID))
		}
		if len(seenSteps) != len(wantJob.steps) {
			t.Fatalf("job %d JSON steps = %d, want %d:\n%s", jobID, len(seenSteps), len(wantJob.steps), jsonOutput)
		}
	}
	if len(seenJobs) != len(want) {
		t.Fatalf("JSON jobs = %d, want %d:\n%s", len(seenJobs), len(want), jsonOutput)
	}
}

func resetCacctOutputFlags(t *testing.T) {
	t.Helper()
	origFull, origFormat, origNoHeader, origJson := FlagFull, FlagFormat, FlagNoHeader, FlagJson
	origDeadline, origStart, origEnd, origSubmit := FlagDeadlineTime, FlagFilterStartTime, FlagFilterEndTime, FlagFilterSubmitTime
	origExplicit, origSlurm := flagFormatExplicit, util.IsSlurmOutputMode()
	FlagFull, FlagFormat, FlagNoHeader, FlagJson = false, "", false, false
	FlagDeadlineTime, FlagFilterStartTime, FlagFilterEndTime, FlagFilterSubmitTime = false, "", "", ""
	flagFormatExplicit = false
	util.SetOutputMode(util.OutputModeNative)
	t.Cleanup(func() {
		FlagFull, FlagFormat, FlagNoHeader, FlagJson = origFull, origFormat, origNoHeader, origJson
		FlagDeadlineTime, FlagFilterStartTime, FlagFilterEndTime, FlagFilterSubmitTime = origDeadline, origStart, origEnd, origSubmit
		flagFormatExplicit = origExplicit
		if origSlurm {
			util.SetOutputMode(util.OutputModeSlurm)
		} else {
			util.SetOutputMode(util.OutputModeNative)
		}
	})
}

func renderQueryReply(t *testing.T, reply *protos.QueryJobsInfoReply, formatExplicit bool) (string, string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	if err := writeQueryReply(reply, &stdout, &stderr, formatExplicit); err != nil {
		t.Fatalf("writeQueryReply failed: %v", err)
	}
	return stdout.String(), stderr.String()
}

func TestWriteQueryReplyDefaultFullAndFormatModes(t *testing.T) {
	reply := sampleAccountingReply()

	t.Run("default, standalone -F, -F -o, -N, and standalone empty format", func(t *testing.T) {
		// Default 8-column truncation and --deadline optional column.
		resetCacctOutputFlags(t)
		defOut, _ := renderQueryReply(t, reply, false)
		lines := strings.Split(strings.TrimSpace(defOut), "\n")
		wantDefault := []string{"JOBID", "ARRAYJOBID", "JOBNAME", "PARTITION", "ACCOUNT", "ALLOCCPUS", "STATE", "EXITCODE"}
		if len(lines) != 4 || !slices.Equal(strings.Fields(lines[0]), wantDefault) || !strings.Contains(lines[1], testLongJobName[:30]+"...") {
			t.Fatalf("unexpected default output:\n%s", defOut)
		}
		if emptyOut, _ := renderQueryReply(t, reply, true); emptyOut != defOut {
			t.Fatalf("standalone -o '' differs from default")
		}
		FlagDeadlineTime = true
		dlOut, _ := renderQueryReply(t, reply, false)
		dlHeader := strings.Fields(strings.Split(strings.TrimSpace(dlOut), "\n")[0])
		if dlHeader[len(dlHeader)-1] != "DEADLINE" {
			t.Fatalf("header = %v, want trailing DEADLINE", dlHeader)
		}
		if dlEmpty, _ := renderQueryReply(t, reply, true); dlEmpty != dlOut {
			t.Fatalf("standalone -o '' --deadline differs from default --deadline")
		}

		// Standalone -F renders 24 untruncated columns with CRANEDLIST (native) or NODELIST (Slurm).
		for _, tc := range []struct {
			mode         util.OutputMode
			want, forbid string
		}{
			{util.OutputModeNative, "CRANEDLIST", "NODELIST"},
			{util.OutputModeSlurm, "NODELIST", "CRANEDLIST"},
		} {
			resetCacctOutputFlags(t)
			FlagFull = true
			util.SetOutputMode(tc.mode)
			out, _ := renderQueryReply(t, reply, false)
			fl := strings.Split(strings.TrimSpace(out), "\n")
			hdr := strings.Fields(fl[0])
			if len(hdr) != 24 || !slices.Contains(hdr, tc.want) || slices.Contains(hdr, tc.forbid) ||
				!strings.Contains(fl[1], testLongJobName) || strings.Contains(fl[1], testLongJobName[:30]+"...") {
				t.Fatalf("unexpected -F output (%v):\n%s", tc.mode, out)
			}
		}

		// Combined -F -o honors custom columns, matches -o without truncation, ignores --deadline, and respects -N.
		resetCacctOutputFlags(t)
		FlagFormat = "%j %n %k %t %e %P %a"
		onlyFmt, _ := renderQueryReply(t, reply, true)
		FlagFull, FlagDeadlineTime = true, true
		combined, _ := renderQueryReply(t, reply, true)
		if combined != onlyFmt {
			t.Fatalf("-F -o differs from -o:\n%s\nvs\n%s", combined, onlyFmt)
		}
		cl := strings.Split(strings.TrimSpace(combined), "\n")
		if !slices.Equal(strings.Fields(cl[0]), []string{"JOBID", "JOBNAME", "COMMENT", "STATE", "EXITCODE", "PARTITION", "ACCOUNT"}) ||
			!strings.Contains(cl[1], testLongJobName) || !strings.Contains(cl[1], testLongComment) {
			t.Fatalf("unexpected -F -o output:\n%s", combined)
		}
		FlagNoHeader, FlagFormat = true, "%j %t"
		if noHdr, _ := renderQueryReply(t, reply, true); len(strings.Split(strings.TrimSpace(noHdr), "\n")) != 3 || strings.Contains(noHdr, "JOBID") {
			t.Fatalf("unexpected -N output:\n%s", noHdr)
		}
	})

	t.Run("-F -o explicit min-width vs standalone -o truncation and invalid formats", func(t *testing.T) {
		w := len(testLongJobName)

		resetCacctOutputFlags(t)
		FlagFull, FlagFormat = true, "%10j %5n %t"
		leftOut, _ := renderQueryReply(t, reply, true)
		leftLines := strings.Split(strings.TrimSuffix(leftOut, "\n"), "\n")
		if !strings.HasPrefix(leftLines[0], "JOBID      JOBNAME"+strings.Repeat(" ", w-len("JOBNAME"))+" STATE") ||
			strings.TrimRight(leftLines[1], " ") != "4930       "+testLongJobName+" Failed" ||
			strings.TrimRight(leftLines[3], " ") != "4929       ok"+strings.Repeat(" ", w-len("ok"))+" Running" {
			t.Fatalf("left-aligned min-width mismatch:\n%s", leftOut)
		}

		resetCacctOutputFlags(t)
		FlagFull, FlagFormat = true, "%.10j %.5n"
		rightOut, _ := renderQueryReply(t, reply, true)
		rightLines := strings.Split(strings.TrimSuffix(rightOut, "\n"), "\n")
		if strings.TrimRight(rightLines[0], " ") != "     JOBID "+strings.Repeat(" ", w-len("JOBNAME"))+"JOBNAME" ||
			rightLines[1] != "      4930 "+testLongJobName ||
			rightLines[2] != "    4930.1 "+strings.Repeat(" ", w-len("primary_step"))+"primary_step" ||
			rightLines[3] != "      4929 "+strings.Repeat(" ", w-len("ok"))+"ok" {
			t.Fatalf("right-aligned min-width mismatch:\n%s", rightOut)
		}

		// No-header short row honors min-width without header inflation; empty reply retains full header.
		resetCacctOutputFlags(t)
		FlagFull, FlagNoHeader, FlagFormat = true, true, "%.5n"
		shortOut, _ := renderQueryReply(t, &protos.QueryJobsInfoReply{Ok: true, JobInfoList: []*protos.JobInfo{{JobId: 4929, Name: "ok", Status: protos.JobStatus_Running}}}, true)
		if strings.TrimSuffix(shortOut, "\n") != "   ok" {
			t.Fatalf("noheader short row = %q, want %q", shortOut, "   ok")
		}
		FlagNoHeader = false
		if emptyOut, _ := renderQueryReply(t, &protos.QueryJobsInfoReply{Ok: true}, true); strings.TrimSpace(emptyOut) != "JOBNAME" {
			t.Fatalf("empty reply header = %q, want JOBNAME", emptyOut)
		}

		// Standalone -o preserves baseline truncation.
		for _, format := range []string{"%5n", "%.5n"} {
			resetCacctOutputFlags(t)
			FlagFormat = format
			out, _ := renderQueryReply(t, reply, true)
			lines := strings.Split(strings.TrimSpace(out), "\n")
			if strings.TrimSpace(lines[0]) != "JOBNA" || strings.TrimSpace(lines[1]) != "very_" {
				t.Fatalf("standalone -o %q = %q, want truncated JOBNA / very_", format, lines)
			}
		}

		// Invalid formats and combined empty format return ErrorInvalidFormat.
		for _, tc := range []struct {
			full   bool
			format string
		}{{false, "%INVALID"}, {false, "plain"}, {true, "%INVALID"}, {true, "plain"}, {true, ""}} {
			resetCacctOutputFlags(t)
			FlagFull, FlagFormat = tc.full, tc.format
			var stdout, stderr bytes.Buffer
			err := writeQueryReply(reply, &stdout, &stderr, true)
			if craneErr, ok := errors.AsType[*util.CraneError](err); !ok || craneErr.Code != util.ErrorInvalidFormat {
				t.Fatalf("full=%v format=%q err=%v, want ErrorInvalidFormat", tc.full, tc.format, err)
			}
		}
	})

	t.Run("-F -o multiline comments preserve unicode width, empty lines, and alignment", func(t *testing.T) {
		mk := func(id uint32, acct, comment string, st protos.JobStatus) *protos.JobInfo {
			return &protos.JobInfo{JobId: id, Name: "ml", Account: acct, Status: st, ExtraAttr: fmt.Sprintf(`{"comment":%q}`, comment), QueryVisibility: protos.QueryVisibility_QUERY_VISIBILITY_DETAILS}
		}
		rep := func(jobs ...*protos.JobInfo) *protos.QueryJobsInfoReply {
			return &protos.QueryJobsInfoReply{Ok: true, JobInfoList: jobs}
		}
		for _, tc := range []struct {
			name, format string
			noHeader     bool
			reply        *protos.QueryJobsInfoReply
			want         string
		}{
			{"header expands narrow min", "%.5k", false, rep(mk(4930, "ml", "alpha\nb", protos.JobStatus_Failed)), "COMMENT \n  alpha\n      b\n"},
			{"noheader honors narrow min", "%.5k", true, rep(mk(4930, "ml", "alpha\nb", protos.JobStatus_Failed)), "alpha\n    b\n"},
			{"unicode right with middle empty", "%.8k", true, rep(mk(4930, "ml", "训练甲\n\nb", protos.JobStatus_Failed)), "  训练甲\n        \n       b\n"},
			{"unicode left with middle empty", "%8k", true, rep(mk(4930, "ml", "训练甲\n\nb", protos.JobStatus_Failed)), "训练甲  \n        \nb       \n"},
			{"unicode wider than min", "%.5k", true, rep(mk(4930, "ml", "训练甲\nb", protos.JobStatus_Failed)), "训练甲\n     b\n"},
			{"leading and trailing empty lines", "%.6k", true, rep(mk(4930, "ml", "\nab\n", protos.JobStatus_Failed)), "      \n    ab\n      \n"},
			{"multi-col right with header", "%j %.8k %t", false, rep(mk(4930, "ml", "alpha\n\nb", protos.JobStatus_Failed), mk(4929, "ml", "ok", protos.JobStatus_Running)), "JOBID  COMMENT STATE   \n4930     alpha Failed \n                      \n             b        \n4929        ok Running\n"},
			{"multi-col unicode left noheader", "%6j %8k %.6t", true, rep(mk(4930, "ml", "训练甲\n\nb", protos.JobStatus_Failed)), "4930   训练甲   Failed\n                      \n       b              \n"},
			{"multi-col natural width", "%j %k %t", false, rep(mk(4930, "ml", "训练甲\n\nb", protos.JobStatus_Failed), mk(4929, "ml", "ok", protos.JobStatus_Running)), "JOBID COMMENT STATE   \n4930  训练甲  Failed \n                     \n      b              \n4929  ok      Running\n"},
			{"empty leading col single-char sep", "%a|%.8k|%t", true, rep(mk(4930, "", "alpha\nb", protos.JobStatus_Failed)), "|   alpha|Failed\n        b       \n"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				resetCacctOutputFlags(t)
				FlagFull, FlagNoHeader, FlagFormat = true, tc.noHeader, tc.format
				if got, _ := renderQueryReply(t, tc.reply, true); got != tc.want {
					t.Fatalf("got:\n%q\nwant:\n%q", got, tc.want)
				}
			})
		}
	})

	t.Run("step time limit inheritance across text entrypoints and strict dual-mode raw JSON", func(t *testing.T) {
		tlReply := sampleTimeLimitInheritanceReply()
		tlReply.HasMore = true
		wantLimits, wantStates := expectedTimeLimitTable()

		resetCacctOutputFlags(t)
		FlagFull = true
		out, stderr := renderQueryReply(t, tlReply, false)
		assertTimeLimitOutput(t, out, true, nil, wantLimits, nil)
		if !strings.Contains(stderr, "Query returned 4 jobs") {
			t.Fatalf("expected has_more warning, got %q", stderr)
		}

		for _, tc := range []struct {
			full, noHeader bool
			format         string
			header         []string
			states         map[string]string
		}{
			{false, false, "%j %t %l", []string{"JOBID", "STATE", "TIMELIMIT"}, wantStates},
			{false, false, "%j %TimeLimit", []string{"JOBID", "TIMELIMIT"}, nil},
			{true, false, "%j %t %l", []string{"JOBID", "STATE", "TIMELIMIT"}, wantStates},
			{true, false, "%j %TimeLimit", []string{"JOBID", "TIMELIMIT"}, nil},
			{true, false, "%8j %.5l", []string{"JOBID", "TIMELIMIT"}, nil},
			{true, true, "%j %l", nil, nil},
		} {
			resetCacctOutputFlags(t)
			FlagFull, FlagNoHeader, FlagFormat = tc.full, tc.noHeader, tc.format
			out, _ := renderQueryReply(t, tlReply, true)
			if tc.noHeader && (strings.Contains(out, "JOBID") || strings.Contains(out, "TIMELIMIT")) {
				t.Fatalf("-NF unexpectedly printed header:\n%s", out)
			}
			assertTimeLimitOutput(t, out, false, tc.header, wantLimits, tc.states)
		}

		// Standalone -o narrow width retains truncation on inherited values; default table omits TIMELIMIT.
		resetCacctOutputFlags(t)
		FlagFormat = "%j %.5l"
		truncOut, _ := renderQueryReply(t, tlReply, true)
		if !slices.Equal(strings.Fields(strings.Split(truncOut, "\n")[0]), []string{"JOBID", "TIMEL"}) || !strings.Contains(truncOut, "6003.0 00:20") ||
			!strings.Contains(truncOut, "6002.0 1-01:") || !strings.Contains(truncOut, "6001.0 unlim") {
			t.Fatalf("unexpected truncated standalone -o output:\n%s", truncOut)
		}
		resetCacctOutputFlags(t)
		defOut, _ := renderQueryReply(t, tlReply, false)
		if slices.Contains(strings.Fields(strings.Split(strings.TrimSpace(defOut), "\n")[0]), "TIMELIMIT") {
			t.Fatalf("default output unexpectedly included TIMELIMIT")
		}

		// Strict raw JSON checks for Native and Slurm output modes (standalone and combined -F -o) plus has_more warning.
		wantJSON := expectedRawTimeLimitJSON()
		for _, tc := range []struct {
			mode         util.OutputMode
			want, forbid string
		}{
			{util.OutputModeNative, "craned_list", "node_list"},
			{util.OutputModeSlurm, "node_list", "craned_list"},
		} {
			resetCacctOutputFlags(t)
			FlagJson = true
			util.SetOutputMode(tc.mode)
			rawOnly, errOnly := renderQueryReply(t, tlReply, false)
			assertRawTimeLimitJSON(t, rawOnly, tc.want, tc.forbid, wantJSON)
			if !strings.Contains(errOnly, "Query returned 4 jobs") {
				t.Fatalf("expected has_more warning on stderr, got %q", errOnly)
			}
			FlagFull, FlagFormat = true, "%j %l"
			rawComb, _ := renderQueryReply(t, tlReply, true)
			if rawComb != rawOnly {
				t.Fatalf("combined JSON (%v) differs from standalone JSON", tc.mode)
			}
			assertRawTimeLimitJSON(t, rawComb, tc.want, tc.forbid, wantJSON)
		}
	})
}

func TestCacctCLIFullAndFormatCombinations(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	protos.RegisterCraneCtldServer(server, &mockAccountingServer{
		reply:         sampleAccountingReply(),
		repliesByName: map[string]*protos.QueryJobsInfoReply{"timelimit": sampleTimeLimitInheritanceReply()},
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
	if err := os.WriteFile(configPath, fmt.Appendf(nil, "ControlMachine: %q\nCraneCtldListenPort: %q\nCraneCtldForInternalListenPort: %q\n", host, port, port), 0600); err != nil {
		t.Fatal(err)
	}
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}

	runCLI := func(t *testing.T, cliArgs ...string) (string, string, int) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, executable, append([]string{"-test.run=^TestCacctCLICommandProcess$", "--", "cacct", "--config", configPath}, cliArgs...)...)
		cmd.Env = slices.DeleteFunc(os.Environ(), func(kv string) bool {
			key, _, _ := strings.Cut(kv, "=")
			switch strings.ToLower(key) {
			case "http_proxy", "https_proxy", "all_proxy", "no_proxy":
				return true
			default:
				return false
			}
		})
		var stdout, stderr bytes.Buffer
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		err := cmd.Run()
		if err == nil {
			return stdout.String(), stderr.String(), 0
		}
		if exitErr, ok := errors.AsType[*exec.ExitError](err); ok {
			return stdout.String(), stderr.String(), exitErr.ExitCode()
		}
		t.Fatalf("exec cacct %v failed: %v", cliArgs, err)
		return "", "", -1
	}

	t.Run("normal CLI to gRPC workflow for -F, -F -o, inherited step time limits, and raw JSON", func(t *testing.T) {
		wantLimits, wantStates := expectedTimeLimitTable()

		fwdOut, stderr, code := runCLI(t, "-j", "4930", "-F", "-o", "%j %n")
		if code != 0 || stderr != "" || !strings.Contains(fwdOut, testLongJobName) {
			t.Fatalf("cacct -F -o exit=%d stderr=%q\n%s", code, stderr, fwdOut)
		}
		if revOut, stderr, code := runCLI(t, "-j", "4930", "--format=%j %n", "--full"); code != 0 || stderr != "" || revOut != fwdOut {
			t.Fatalf("reversed flag order exit=%d stderr=%q differs", code, stderr)
		}

		fullOut, stderr, code := runCLI(t, "--name", "timelimit", "-F")
		if code != 0 || stderr != "" || !strings.Contains(fullOut, "CRANEDLIST") {
			t.Fatalf("cacct -F exit=%d stderr=%q\n%s", code, stderr, fullOut)
		}
		assertTimeLimitOutput(t, fullOut, true, nil, wantLimits, nil)

		combOut, stderr, code := runCLI(t, "--name", "timelimit", "-F", "-o", "%j %t %l")
		if code != 0 || stderr != "" {
			t.Fatalf("cacct -F -o timelimit exit=%d stderr=%q\n%s", code, stderr, combOut)
		}
		assertTimeLimitOutput(t, combOut, false, []string{"JOBID", "STATE", "TIMELIMIT"}, wantLimits, wantStates)

		wantJSON := expectedRawTimeLimitJSON()
		jsonOnly, stderr, code := runCLI(t, "--name", "timelimit", "--json")
		if code != 0 || stderr != "" {
			t.Fatalf("cacct --json exit=%d stderr=%q\n%s", code, stderr, jsonOnly)
		}
		assertRawTimeLimitJSON(t, jsonOnly, "craned_list", "node_list", wantJSON)
		if jsonComb, stderr, code := runCLI(t, "--name", "timelimit", "--json", "-F", "-o", "invalid"); code != 0 || stderr != "" || jsonComb != jsonOnly {
			t.Fatalf("cacct --json -F -o invalid exit=%d stderr=%q differs from --json", code, stderr)
		}
	})

	t.Run("CLI empty and invalid format exit codes match contract", func(t *testing.T) {
		defOut, defErr, defCode := runCLI(t)
		if defCode != 0 || defErr != "" || !strings.Contains(defOut, testLongJobName[:30]+"...") {
			t.Fatalf("default cacct exit=%d stderr=%q\n%s", defCode, defErr, defOut)
		}
		for _, flagArgs := range [][]string{{"-o", ""}, {"--format="}} {
			if out, stderr, code := runCLI(t, flagArgs...); code != 0 || stderr != "" || out != defOut {
				t.Fatalf("cacct %v exit=%d stderr=%q differs from default", flagArgs, code, stderr)
			}
		}
		for _, flagArgs := range [][]string{{"-F", "-o", ""}, {"--format=", "--full"}, {"-F", "-o", "invalid"}} {
			if out, stderr, code := runCLI(t, flagArgs...); code != util.ErrorInvalidFormat || out != "" || !strings.Contains(stderr, "Invalid format specifier") {
				t.Fatalf("cacct %v exit=%d stdout=%q stderr=%q, want exit %d", flagArgs, code, out, stderr, util.ErrorInvalidFormat)
			}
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
