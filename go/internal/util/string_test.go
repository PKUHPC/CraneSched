package util

import (
	"math"
	"strings"
	"syscall"
	"testing"

	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"google.golang.org/protobuf/proto"
)

func TestMinimumCPUsPerTask(t *testing.T) {
	for _, tc := range []struct {
		cpus  *float64
		valid bool
	}{
		{nil, true},
		{new(-1.0), false},
		{new(0.0), false},
		{new(0.01), false},
		{new(0.019), false},
		{new(0.02), true},
		{new(0.5), true},
		{new(math.NaN()), false},
		{new(math.Inf(1)), false},
	} {
		limit := InvalidDuration()
		job := &protos.JobToCtld{CpusPerTask: tc.cpus, Ntasks: 2, TimeLimit: limit}
		step := &protos.StepToCtld{CpusPerTask: tc.cpus, Ntasks: 2, TimeLimit: limit}
		for kind, err := range map[string]error{"job": CheckJobArgs(job), "step": CheckStepArgs(step)} {
			if tc.valid {
				if err != nil {
					t.Errorf("%s: unexpected error for CPUs per task %v: %v", kind, job.GetCpusPerTask(), err)
				}
			} else if err == nil || !strings.Contains(err.Error(), "--cpus-per-task") || !strings.Contains(err.Error(), "0.02") {
				t.Errorf("%s: expected minimum CPU error for %v, got %v", kind, job.GetCpusPerTask(), err)
			}
		}
	}
}

func TestGresReferenceRequests(t *testing.T) {
	for _, tc := range []struct {
		input, kind string
		count       uint64
	}{
		{"shard", "", 1}, {"shard:4", "", 4}, {"shard:a100", "a100", 1},
		{"shard:a100:4", "a100", 4}, {"shard:abc", "abc", 1},
		{"shard:2080ti", "2080ti", 1}, {"shard:2080ti:1", "2080ti", 1},
		{"shard:1XB", "1XB", 1},
		{"shard:1K", "", 1024}, {"shard:1KiB", "", 1024}, {"shard:1KB", "", 1000},
		{"shard:1m", "", 1 << 20}, {"shard:1GB", "", 1000000000},
		{"shard:1TiB", "", 1 << 40}, {"shard:1P", "", 1 << 50},
		{"shard:2,shard:4", "", 4}, {"shard:4,shard:2", "", 2},
		{"shard:4,shard:0", "", 4}, {"shard:a100:4,shard:a100:2", "a100", 2},
		{"shard:0,shard:a100:1", "a100", 1}, {"shard:a100:0,shard:1", "", 1},
		{"shard:1,shard:a100:0", "", 1}, {"shard:a100:0,shard:a100:1", "a100", 1},
		{"shard:0,shard:a100:0", "", 0}, {"shard:a100:0", "", 0},
		{"shard:0", "", 0}, {"none", "", 0}, {"NoNe", "", 0},
	} {
		t.Run(tc.input, func(t *testing.T) {
			got, err := ParseGres(tc.input)
			if err != nil {
				t.Fatal(err)
			}
			entry := got.GetNameGresMap()["shard"]
			if got == nil || entry.GetTotal() != tc.count || (tc.kind != "" && entry.GetSpecified()[tc.kind] != tc.count) {
				t.Fatalf("got %v, want count=%d kind=%s", got, tc.count, tc.kind)
			}
		})
	}
	for _, input := range []string{"", ":2", "shard:", "shard::2", "shard:a100:", "shard:a100:abc", "shard:-1", "shard:1.5", "shard:+1", "shard:a100:1XB", "shard:18446744073709551616", "shard:18014398509481984K", "shard:2,shard:a100:4", "shard:a100:4,shard:2", "shard:a100:1,shard:1", "shard:1,shard:a100:1", "none,shard:1", "gpu:1,shard:1", "shard:a:18446744073709551615,shard:b:1"} {
		t.Run("invalid/"+input, func(t *testing.T) {
			if got, err := ParseGres(input); err == nil {
				t.Fatalf("accepted %q: %v", input, got)
			}
		})
	}
}

func TestGresRequestWirePresence(t *testing.T) {
	explicitEmpty, err := ParseGres("gpu:a100:0")
	if err != nil {
		t.Fatal(err)
	}
	nonempty, err := ParseGres("gpu:1")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name        string
		request     *protos.StepToCtld
		wantPresent bool
	}{
		{"omitted", &protos.StepToCtld{}, false},
		{"explicit empty", &protos.StepToCtld{GresPerNode: explicitEmpty}, true},
		{"nonempty", &protos.StepToCtld{GresPerNode: nonempty}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wire, err := proto.Marshal(tc.request)
			if err != nil {
				t.Fatal(err)
			}
			decoded := new(protos.StepToCtld)
			if err := proto.Unmarshal(wire, decoded); err != nil {
				t.Fatal(err)
			}
			if (decoded.GresPerNode != nil) != tc.wantPresent {
				t.Fatalf("GresPerNode presence=%t, want %t", decoded.GresPerNode != nil, tc.wantPresent)
			}
		})
	}
}

func TestGresZeroCountsDoNotDetermineTypedForm(t *testing.T) {
	for _, input := range []string{"gpu:1,gpu:a100:0", "gpu:a100:0,gpu:1"} {
		t.Run(input, func(t *testing.T) {
			got, err := ParseGres(input)
			if err != nil {
				t.Fatal(err)
			}
			want := &protos.GresMap{NameGresMap: map[string]*protos.GresCount{
				"gpu": {Total: 1},
			}}
			if !proto.Equal(got, want) {
				t.Fatalf("got %v, want %v", got, want)
			}
		})
	}
	for _, input := range []string{"gpu:0,gpu:a100:1", "gpu:a100:1,gpu:0"} {
		t.Run(input, func(t *testing.T) {
			got, err := ParseGres(input)
			if err != nil {
				t.Fatal(err)
			}
			want := &protos.GresMap{NameGresMap: map[string]*protos.GresCount{
				"gpu": {Total: 1, Specified: map[string]uint64{"a100": 1}},
			}}
			if !proto.Equal(got, want) {
				t.Fatalf("got %v, want %v", got, want)
			}
		})
	}
	zero, err := ParseGres("gpu:a100:0")
	if err != nil || zero == nil || len(zero.NameGresMap) != 0 {
		t.Fatalf("zero request: got (%v, %v), want explicit empty map", zero, err)
	}
	for _, input := range []string{"gpu:1,gpu:a100:1", "gpu:a100:1,gpu:1"} {
		t.Run("invalid/"+input, func(t *testing.T) {
			if got, err := ParseGres(input); err == nil {
				t.Fatalf("accepted %q: %v", input, got)
			}
		})
	}
}

func TestGresReplacedCounts(t *testing.T) {
	for _, tc := range []struct {
		input string
		total uint64
	}{
		{"gpu:a:18446744073709551615,gpu:a:1,gpu:b:1", 2},
		{"gpu:a:18446744073709551615,gpu:b:1,gpu:a:1", 2},
		{"gpu:a:18446744073709551615,gpu:a:1,gpu:b:18446744073709551614", ^uint64(0)},
		{"gpu:a:18446744073709551615,gpu:b:18446744073709551614,gpu:a:1", ^uint64(0)},
	} {
		t.Run(tc.input, func(t *testing.T) {
			got, err := ParseGres(tc.input)
			if err != nil {
				t.Fatal(err)
			}
			want := &protos.GresMap{NameGresMap: map[string]*protos.GresCount{
				"gpu": {Total: tc.total, Specified: map[string]uint64{"a": 1, "b": tc.total - 1}},
			}}
			if !proto.Equal(got, want) {
				t.Fatalf("got %v, want %v", got, want)
			}
			alias, err := ParseGpusPerNodeStr(strings.ReplaceAll(tc.input, "gpu:", ""))
			if err != nil || !proto.Equal(alias, want) {
				t.Fatalf("GPU alias got %v, %v; want %v", alias, err, want)
			}
		})
	}
}

func TestGPURequestCounts(t *testing.T) {
	for _, input := range []string{"gpu:2080ti", "gpu:2080ti:1"} {
		got, err := ParseGres(input)
		if err != nil || got.GetNameGresMap()["gpu"].GetSpecified()["2080ti"] != 1 || got.GetNameGresMap()["gpu"].GetTotal() != 1 {
			t.Fatalf("%s: %v %v", input, got, err)
		}
	}
	for _, tc := range []struct {
		input string
		total uint64
	}{
		{"2080ti:1", 1},
		{"a100:4,a100:2", 2},
		{"a100:2,2080ti:3", 5},
		{"1KiB", 1024},
	} {
		got, err := ParseGpusPerNodeStr(tc.input)
		if err != nil || got.GetNameGresMap()["gpu"].GetTotal() != tc.total {
			t.Fatalf("%s: %v %v", tc.input, got, err)
		}
	}
	for _, input := range []string{"", "-1", "1.5", "18446744073709551616", "18014398509481984K", "a:18446744073709551615,b:1", "a:1XB"} {
		if got, err := ParseGpusPerNodeStr(input); err == nil {
			t.Fatalf("accepted %s: %v", input, got)
		}
	}
}

func TestBuildGresRequest(t *testing.T) {
	empty := &protos.GresMap{NameGresMap: map[string]*protos.GresCount{}}
	gres := &protos.GresMap{NameGresMap: map[string]*protos.GresCount{"fpga": {Total: 2}}}
	gpu := &protos.GresMap{NameGresMap: map[string]*protos.GresCount{
		"gpu": {Total: 3, Specified: map[string]uint64{"2080ti": 3}},
	}}
	combined := &protos.GresMap{NameGresMap: map[string]*protos.GresCount{
		"fpga": {Total: 2},
		"gpu":  {Total: 2, Specified: map[string]uint64{"a100": 2}},
	}}
	for _, tc := range []struct {
		name      string
		gres, gpu *string
		want      *protos.GresMap
		wantErr   string
	}{
		{name: "omitted"},
		{name: "explicit empty", gres: ptr(""), wantErr: "invalid --gres value"},
		{name: "gres", gres: ptr("fpga:2"), want: gres},
		{name: "none", gres: ptr("none"), want: empty},
		{name: "zero", gres: ptr("gpu:0"), want: empty},
		{name: "zero with gpu", gres: ptr("gpu:0"), gpu: ptr("2080ti:3"), want: gpu},
		{name: "none with gpu", gres: ptr("none"), gpu: ptr("2080ti:3"), want: gpu},
		{name: "gpu", gpu: ptr("2080ti:3"), want: gpu},
		{name: "combined", gres: ptr("fpga:2"), gpu: ptr("a100:2"), want: combined},
		{name: "empty gpu", gpu: ptr(""), wantErr: "invalid --gpus-per-node value"},
		{name: "duplicate gpu", gres: ptr("gpu:2"), gpu: ptr("a100:2"), wantErr: "GPU requested both"},
		{name: "shard conflict", gres: ptr("shard:2"), gpu: ptr("a100:2"), wantErr: "gpu and shard"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := BuildGresRequest(tc.gres, tc.gpu)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("got (%v, %v), want error containing %q", got, err, tc.wantErr)
				}
				return
			}
			if err != nil || !proto.Equal(got, tc.want) || (got == nil) != (tc.want == nil) {
				t.Fatalf("got (%v, %v), want %v", got, err, tc.want)
			}
		})
	}
}

func ptr(s string) *string { return &s }

func TestParseSignalParamString(t *testing.T) {
	signals, err := ParseSignalParamString(" sigusr1 , B:17@0, R:34@65535, 64 ")
	if err != nil {
		t.Fatal(err)
	}
	want := []struct {
		number  int32
		seconds uint32
		flag    protos.Signal_SignalFlag
	}{
		{int32(syscall.SIGUSR1), 60, protos.Signal_NONE},
		{17, 0, protos.Signal_BATCH_ONLY},
		{34, 65535, protos.Signal_RESERVATION_OVERLAP},
		{64, 60, protos.Signal_NONE},
	}
	if len(signals) != len(want) {
		t.Fatalf("got %d signals, want %d", len(signals), len(want))
	}
	for i, signal := range signals {
		if signal.SignalNumber != want[i].number || signal.SignalTime != want[i].seconds ||
			signal.SignalFlag != want[i].flag {
			t.Errorf("signal %d = %v, want %+v", i, signal, want[i])
		}
	}
}

func TestParseSignalParamStringRejectsInvalidInput(t *testing.T) {
	for _, tt := range []struct {
		input string
		why   string
	}{
		{"", "empty signal"},
		{"  ", "empty signal"},
		{",USR1", "empty signal"},
		{"USR1, ,TERM", "empty signal"},
		{"USR1,", "empty signal"},
		{"0", "signal number"},
		{"32", "signal number"},
		{"33", "signal number"},
		{"65", "signal number"},
		{"999@3", "signal number"},
		{"4294967306", "signal name or number"}, // Would narrow to 10.
		{"18446744073709551616", "signal name or number"},
		{"BOGUS", "signal name or number"},
		{"USR1@65536", "signal time"},
		{"USR1@4294967296", "signal time"}, // Would narrow to 0.
		{"USR1@18446744073709551616", "signal time"},
		{"USR1@", "signal format"},
		{"USR1@-1", "signal format"},
		{"USR1@1.5", "signal format"},
		{"USR1@1@2", "signal format"},
		{"-10@2", "signal format"},
		{"X:USR1@1", "signal format"},
	} {
		t.Run(tt.input, func(t *testing.T) {
			signals, err := ParseSignalParamString(tt.input)
			if err == nil || !strings.Contains(err.Error(), tt.why) || signals != nil {
				t.Errorf("for %q got (%v, %v), want no signals and an error containing %q", tt.input, signals, err, tt.why)
			}
		})
	}
}

func TestCheckEntityName(t *testing.T) {
	if MaxEntityNameLength != 255 {
		t.Fatalf("MaxEntityNameLength = %d, want 255", MaxEntityNameLength)
	}
	longMigrated := "xscow_" + strings.Repeat("a", 32) // 38 chars
	for _, valid := range []string{"teama", "team_a_1", "0team", longMigrated, strings.Repeat("a", MaxEntityNameLength)} {
		if err := CheckEntityName(valid); err != nil {
			t.Errorf("CheckEntityName(%q) unexpected error: %v", valid, err)
		}
	}

	for _, tc := range []struct {
		name string
		want string
	}{
		{"", "name empty"},
		{"=", "name empty"},
		{"ALL", `name cannot be "ALL"`},
		{strings.Repeat("a", MaxEntityNameLength+1), "name is too long (up to 255)"},
		{"teama-a", "unsupported character '-'"},
		{"zzdash1-zzz", "name can only contain letters, numbers or underscores"},
		{"_leading", "unsupported leading character '_'"},
		{"-leading", "unsupported leading character '-'"},
	} {
		err := CheckEntityName(tc.name)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("CheckEntityName(%q) = %v, want error containing %q", tc.name, err, tc.want)
		}
	}
}

func TestParseTresRejectsNegativeAndNonFiniteValues(t *testing.T) {
	for _, tc := range []struct {
		tres string
		want string
	}{
		{"cpu:-1", `invalid cpu value: "-1"`},
		{"cpu:NaN", `invalid cpu value: "NaN"`},
		{"cpu:-Inf", `invalid cpu value: "-Inf"`},
		{"cpu:Inf", `invalid cpu value: "Inf"`},
		{"mem:-1", `invalid mem value: "-1"`},
		{"gres/gpu:-1", `Error parsing count for gpu`},
	} {
		if _, err := ParseTres(tc.tres); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("ParseTres(%q) = %v, want error containing %q", tc.tres, err, tc.want)
		}
	}
}

func TestParseJobDependencies(t *testing.T) {
	empty, err := ParseJobDependencies("   ")
	if err != nil {
		t.Fatalf("empty dependency returned error: %v", err)
	}
	if len(empty.Deps) != 0 || empty.IsOr {
		t.Fatalf("empty dependency = %+v, want empty non-OR", empty)
	}

	andDeps, err := ParseJobDependencies("afterok:10:11+5,after:12+30s")
	if err != nil {
		t.Fatalf("AND dependency failed: %v", err)
	}
	if andDeps.IsOr || len(andDeps.Deps) != 3 {
		t.Fatalf("AND deps = %+v, want 3 non-OR deps", andDeps)
	}
	if andDeps.Deps[0].JobId != 10 || andDeps.Deps[0].Type != protos.DependencyType_AFTER_OK || andDeps.Deps[0].DelaySeconds != 0 ||
		andDeps.Deps[1].JobId != 11 || andDeps.Deps[1].DelaySeconds != 300 ||
		andDeps.Deps[2].JobId != 12 || andDeps.Deps[2].Type != protos.DependencyType_AFTER || andDeps.Deps[2].DelaySeconds != 30 {
		t.Fatalf("unexpected AND deps: %+v", andDeps.Deps)
	}

	orDeps, err := ParseJobDependencies("afterok:1?afternotok:2")
	if err != nil {
		t.Fatalf("OR dependency failed: %v", err)
	}
	if !orDeps.IsOr || len(orDeps.Deps) != 2 {
		t.Fatalf("OR deps = %+v, want 2 OR deps", orDeps)
	}

	// Preserve existing submit-side parsing and CheckJobArgs error contracts.
	dupJob := &protos.JobToCtld{Ntasks: 1, TimeLimit: InvalidDuration()}
	if err := SetJobDependencies(dupJob, "after:10:10"); err != nil {
		t.Fatalf("SetJobDependencies(after:10:10) returned unexpected error: %v", err)
	}
	if err := CheckJobArgs(dupJob); err == nil || !strings.Contains(err.Error(), "duplicate job 10 in dependencies") {
		t.Fatalf("CheckJobArgs duplicate dep = %v, want duplicate job 10 error", err)
	}

	zeroDep, err := ParseJobDependencies("after:0")
	if err != nil || len(zeroDep.Deps) != 1 || zeroDep.Deps[0].JobId != 0 {
		t.Fatalf("ParseJobDependencies(after:0) = (%+v, %v), want job_id 0", zeroDep, err)
	}

	for _, tc := range []struct {
		input string
		want  string
	}{
		{"afterok:1,afterany:2?after:3", "cannot use both"},
		{"after:-1", "invalid job list format in '-1': should only contain job_id[+delay] separated by ':'"},
		{"after:1.1", "invalid job list format in '1.1': should only contain job_id[+delay] separated by ':'"},
		{"after:10+-10", "invalid job list format in '10+-10': should only contain job_id[+delay] separated by ':'"},
		{"afterok:", "unrecognized dependency string"},
		{"afterok:1+", "invalid delay format"},
		{"after:10+307445734561825861", "duration overflow"},
		{"after:10+153722867280912930m10s", "duration overflow"},
		{"AFTEROK:1", "unrecognized dependency string"},
		{"unknown:1", "unrecognized dependency string"},
	} {
		if _, err := ParseJobDependencies(tc.input); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("ParseJobDependencies(%q) err = %v, want substring %q", tc.input, err, tc.want)
		}
	}

	job := &protos.JobToCtld{}
	if err := SetJobDependencies(job, ""); err == nil {
		t.Errorf("SetJobDependencies with empty string succeeded, want error")
	}
}
