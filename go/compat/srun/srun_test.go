// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package srun

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PKUHPC/CraneSched/go/compat/utils"
	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"github.com/PKUHPC/CraneSched/go/internal/crun"
	"github.com/PKUHPC/CraneSched/go/internal/util"
	"google.golang.org/grpc"
)

func TestSrunOptionTableIntegrityAndUnsupportedSilentAccept(t *testing.T) {
	seenNames := make(map[string]struct{}, len(srunSpecs))
	seenShorts := make(map[byte]string)
	specByName := make(map[string]utils.OptionSpec, len(srunSpecs))

	for _, spec := range srunSpecs {
		if _, dup := seenNames[spec.Name]; dup {
			t.Fatalf("duplicate option name --%s in srunSpecs", spec.Name)
		}
		seenNames[spec.Name] = struct{}{}
		specByName[spec.Name] = spec
		if spec.Short != 0 {
			if prev, dup := seenShorts[spec.Short]; dup {
				t.Fatalf("duplicate short option -%c for --%s and --%s", spec.Short, prev, spec.Name)
			}
			seenShorts[spec.Short] = spec.Name
		}
	}

	now := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	basePlan, err := parseSrun([]string{"hostname"}, nil, "/tmp", now)
	if err != nil {
		t.Fatalf("baseline parseSrun failed: %v", err)
	}

	for name := range srunUnsupportedOptions {
		spec, ok := specByName[name]
		if !ok {
			t.Fatalf("unsupported option --%s missing from srunSpecs", name)
		}
		var cases [][]string
		switch spec.Argument {
		case utils.NoArgument:
			cases = append(cases, []string{"--" + name, "hostname"})
			if spec.Short != 0 {
				cases = append(cases, []string{"-" + string(spec.Short), "hostname"})
			}
		case utils.RequiredArgument:
			cases = append(cases, []string{"--" + name, "val", "hostname"})
			cases = append(cases, []string{"--" + name + "=val", "hostname"})
			if spec.Short != 0 {
				cases = append(cases, []string{"-" + string(spec.Short), "val", "hostname"})
			}
		case utils.OptionalArgument:
			cases = append(cases, []string{"--" + name, "hostname"})
			cases = append(cases, []string{"--" + name + "=val", "hostname"})
			if spec.Short != 0 {
				cases = append(cases, []string{"-" + string(spec.Short), "hostname"})
				cases = append(cases, []string{"-" + string(spec.Short) + "val", "hostname"})
			}
		}

		for _, argv := range cases {
			plan, err := parseSrun(argv, nil, "/tmp", now)
			if err != nil {
				t.Errorf("unsupported option %v failed: %v", argv, err)
				continue
			}
			if plan.earlyExit {
				t.Errorf("unsupported option %v triggered unexpected early exit", argv)
				continue
			}
			if !slices.Equal(plan.commandArgs, []string{"hostname"}) {
				t.Errorf("unsupported option %v commandArgs = %v, want [hostname]", argv, plan.commandArgs)
			}
			wantWarn := name
			if name == "cluster" {
				wantWarn = "clusters"
			}
			hasWarn := slices.ContainsFunc(plan.warnings, func(w string) bool {
				return strings.Contains(w, "--"+wantWarn)
			})
			if !hasWarn {
				t.Errorf("unsupported option %v produced no warning mentioning --%s (got %v)", argv, wantWarn, plan.warnings)
			}
			if !reflect.DeepEqual(plan.opts, basePlan.opts) {
				t.Errorf("unsupported option %v mutated RunOptions:\ngot:  %+v\nwant: %+v", argv, plan.opts, basePlan.opts)
			}
		}
	}
}

func TestSrunUnsupportedOptionsIndependent(t *testing.T) {
	now := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	base, err := parseSrun([]string{"hostname"}, nil, "/tmp", now)
	if err != nil {
		t.Fatalf("baseline parseSrun failed: %v", err)
	}

	// Hand-written independent cases covering flag arities, short forms, aliases,
	// and backend-unavailable options without deriving test cases from production tables.
	for _, tc := range []struct {
		argv     []string
		wantWarn string
	}{
		{[]string{"-O", "hostname"}, "--overcommit"},
		{[]string{"--spread-job", "hostname"}, "--spread-job"},
		{[]string{"-C", "avx512", "hostname"}, "--constraint"},
		{[]string{"--distribution=cyclic", "hostname"}, "--distribution"},
		{[]string{"--cluster=c1", "hostname"}, "--clusters"},
		{[]string{"-M", "c1", "hostname"}, "--clusters"},
		{[]string{"--bcast", "hostname"}, "--bcast"},
		{[]string{"--bcast=/tmp/bin", "hostname"}, "--bcast"},
		{[]string{"-u", "hostname"}, "--unbuffered"},
		{[]string{"--signal=USR1@30", "hostname"}, "--signal"},
		{[]string{"--prolog=/opt/p.sh", "hostname"}, "--prolog"},
	} {
		p, err := parseSrun(tc.argv, nil, "/tmp", now)
		if err != nil {
			t.Errorf("%v failed: %v", tc.argv, err)
			continue
		}
		if !slices.Equal(p.commandArgs, []string{"hostname"}) {
			t.Errorf("%v commandArgs = %v, want [hostname]", tc.argv, p.commandArgs)
		}
		if !slices.ContainsFunc(p.warnings, func(w string) bool { return strings.Contains(w, tc.wantWarn) }) {
			t.Errorf("%v missing warning %q in %v", tc.argv, tc.wantWarn, p.warnings)
		}
		if !reflect.DeepEqual(p.opts, base.opts) {
			t.Errorf("%v mutated RunOptions:\ngot:  %+v\nwant: %+v", tc.argv, p.opts, base.opts)
		}
	}

	// --test-only warns and exits early without launching work, both with and without an executable.
	for _, argv := range [][]string{{"--test-only"}, {"--test-only", "echo", "hi"}} {
		pTestOnly, err := parseSrun(argv, nil, "/tmp", now)
		if err != nil || !pTestOnly.earlyExit || !slices.ContainsFunc(pTestOnly.warnings, func(w string) bool { return strings.Contains(w, "--test-only") }) {
			t.Fatalf("%v: early=%v warns=%v err=%v", argv, pTestOnly.earlyExit, pTestOnly.warnings, err)
		}
	}
}

func TestSrunShortFlagSemanticsAndPosixStop(t *testing.T) {
	now := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)

	// -s is --oversubscribe (not --signal), -r is --relative (not --reservation),
	// -C is --constraint (not --config).
	plan, err := parseSrun([]string{"-s", "-r", "1", "-C", "avx512", "./app", "-s", "--bogus", "-r", "9"}, nil, "/work", now)
	if err != nil {
		t.Fatalf("parseSrun failed: %v", err)
	}
	if !slices.Equal(plan.commandArgs, []string{"./app", "-s", "--bogus", "-r", "9"}) {
		t.Fatalf("commandArgs = %v, want executable and its flags intact", plan.commandArgs)
	}
	if plan.opts.ConfigFilePath != util.DefaultConfigPath {
		t.Errorf("-C modified ConfigFilePath to %q", plan.opts.ConfigFilePath)
	}
	if plan.opts.Reservation != "" {
		t.Errorf("-r modified Reservation to %q", plan.opts.Reservation)
	}
	if len(plan.opts.Signals) != 0 {
		t.Errorf("-s modified Signals to %v", plan.opts.Signals)
	}
	for _, want := range []string{"--oversubscribe", "--relative", "--constraint"} {
		if !slices.ContainsFunc(plan.warnings, func(w string) bool { return strings.Contains(w, want) }) {
			t.Errorf("missing warning for %s in %v", want, plan.warnings)
		}
	}

	// Both -e and --error work without bogus warnings, and "-" normalizes to "all".
	for _, tc := range []struct {
		argv []string
		want string
	}{
		{[]string{"-e", "out.err", "true"}, "out.err"},
		{[]string{"--error=out.err", "true"}, "out.err"},
		{[]string{"--error", "-", "true"}, "all"},
		{[]string{"-o", "-", "-i", "-", "true"}, ""},
	} {
		p, err := parseSrun(tc.argv, nil, "/work", now)
		if err != nil {
			t.Fatalf("%v failed: %v", tc.argv, err)
		}
		if len(p.warnings) != 0 {
			t.Errorf("%v produced unexpected warnings: %v", tc.argv, p.warnings)
		}
		if tc.want != "" && (p.opts.Err != tc.want || !p.opts.ErrSet) {
			t.Errorf("%v: Err=%q ErrSet=%v, want %q", tc.argv, p.opts.Err, p.opts.ErrSet, tc.want)
		}
		if tc.want == "" && (p.opts.Output != "all" || p.opts.Input != "all") {
			t.Errorf("%v: Output=%q Input=%q, want all/all", tc.argv, p.opts.Output, p.opts.Input)
		}
	}

	// --mpi=pmix and -d afterok:10 produce no bogus warnings.
	p, err := parseSrun([]string{"--mpi=pmix", "-d", "afterok:10", "true"}, nil, "/work", now)
	if err != nil {
		t.Fatalf("parseSrun failed: %v", err)
	}
	if len(p.warnings) != 0 {
		t.Fatalf("unexpected warnings for --mpi and -d: %v", p.warnings)
	}
	if p.opts.Mpi != crun.MpiTypePmix {
		t.Errorf("Mpi = %q, want pmix", p.opts.Mpi)
	}
	if p.opts.Dependencies == nil || len(p.opts.Dependencies.Deps) != 1 || p.opts.Dependencies.Deps[0].JobId != 10 {
		t.Errorf("Dependencies = %v, want afterok:10", p.opts.Dependencies)
	}

	// Explicit -- stops flag parsing.
	p, err = parseSrun([]string{"-n", "2", "--", "-n", "99"}, nil, "/work", now)
	if err != nil {
		t.Fatalf("parseSrun -- failed: %v", err)
	}
	if p.opts.Ntasks != 2 || !slices.Equal(p.commandArgs, []string{"-n", "99"}) {
		t.Errorf("Ntasks=%d commandArgs=%v", p.opts.Ntasks, p.commandArgs)
	}
}

func TestSrunFullySupportedOptions(t *testing.T) {
	now := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	hostfile := filepath.Join(t.TempDir(), "hosts.txt")
	if err := os.WriteFile(hostfile, []byte("# comment\nnode[01-02]*2 # inline\nnode02\n"), 0600); err != nil {
		t.Fatal(err)
	}

	argv := []string{
		"-A", "acct1",
		"-b", "now+10minutes",
		"-D", "sub/dir",
		"--comment=hello world",
		"-c", "2",
		"--deadline=2026-12-25T12:00:00",
		"--task-prolog=/opt/tp.sh",
		"--task-epilog=/opt/te.sh",
		"-i", "NONE",
		"-o", "out.%j",
		"--error=err.%j",
		"--open-mode=append",
		"-x", "node09",
		"-H",
		"-J", "myjob",
		"-L", "solver2:1;ansys=2",
		"--mail-type=BEGIN,TIME_LIMIT",
		"--mail-user=alice@example.com",
		"-F", hostfile,
		"-n", "4",
		"--tasks-per-node=2",
		"-p", "compute",
		"-q", "normal",
		"--quit-on-interrupt",
		"--reservation=resv1",
		"-t", "0:05",
		"-vv",
		"--wckey=proj1",
		"--exclusive",
		"--exact",
		"--cpu_bind=v,threads",
		"--export=FOO=bar,KEEP",
		"python3", "train.py", "--lr", "0.01",
	}
	env := []string{"KEEP=yes", "DROP=no", "CRANE_TEST=1", "SLURM_FOO=2", "_SLURM_SPANK_OPTION_tag=ok", "SPANK_TAG=drop"}

	plan, err := parseSrun(argv, env, "/workspace", now)
	if err != nil {
		t.Fatalf("parseSrun failed: %v", err)
	}
	if len(plan.warnings) != 0 {
		t.Fatalf("unexpected warnings: %v", plan.warnings)
	}

	o := plan.opts
	if o.Account != "acct1" || o.Partition != "compute" || o.Qos != "normal" || o.JobName != "myjob" {
		t.Errorf("metadata mismatch: account=%q part=%q qos=%q name=%q", o.Account, o.Partition, o.Qos, o.JobName)
	}
	if o.Cwd != "/workspace/sub/dir" {
		t.Errorf("Cwd = %q, want /workspace/sub/dir", o.Cwd)
	}
	if o.BeginTime == nil || o.BeginTime.AsTime().Unix() != now.Add(10*time.Minute).Unix() {
		t.Errorf("BeginTime = %v, want +10m", o.BeginTime)
	}
	if o.DeadlineTime == nil || o.DeadlineTime.AsTime().Format("2006-01-02T15:04:05") != "2026-12-25T12:00:00" {
		t.Errorf("DeadlineTime = %v", o.DeadlineTime)
	}
	if o.NodesMin != 2 || o.NodesMax != 2 || o.Nodelist != "node01,node02" || o.Excludes != "node09" {
		t.Errorf("nodes mismatch: min=%d max=%d nodelist=%q excludes=%q", o.NodesMin, o.NodesMax, o.Nodelist, o.Excludes)
	}
	if o.Ntasks != 4 || o.NtasksPerNode != 2 || o.CpusPerTask != 2 {
		t.Errorf("task layout mismatch: ntasks=%d tpn=%d cpt=%v", o.Ntasks, o.NtasksPerNode, o.CpusPerTask)
	}
	// Short durations like 0:05 round up to 60s so controller min-time validation accepts them.
	if o.TimeLimit.GetSeconds() != 60 {
		t.Errorf("TimeLimit = %ds, want 60s", o.TimeLimit.GetSeconds())
	}
	if !o.Hold || !o.Exclusive || o.Reservation != "resv1" || o.Wckey == nil || *o.Wckey != "proj1" {
		t.Errorf("hold/excl/resv/wckey mismatch: hold=%v excl=%v resv=%q wckey=%v", o.Hold, o.Exclusive, o.Reservation, o.Wckey)
	}
	if len(o.Licenses) != 2 || o.Licenses[0].Key != "solver2" || o.Licenses[0].Count != 1 || o.Licenses[1].Key != "ansys" || o.Licenses[1].Count != 2 {
		t.Errorf("Licenses = %v", o.Licenses)
	}
	if o.CpuBinding == nil || o.CpuBinding.Mode != protos.CpuBinding_THREADS || !o.CpuBinding.Verbose {
		t.Errorf("CpuBinding = %v", o.CpuBinding)
	}
	if o.IoOpenModeAppend == nil || !*o.IoOpenModeAppend || !o.LocalFileAppend || o.Input != "none" || o.Output != "out.%j" || o.Err != "err.%j" {
		t.Errorf("IO mismatch: ioAppend=%v localAppend=%v in=%q out=%q err=%q", o.IoOpenModeAppend, o.LocalFileAppend, o.Input, o.Output, o.Err)
	}
	if o.TaskProlog != "/opt/tp.sh" || o.TaskEpilog != "/opt/te.sh" {
		t.Errorf("hooks mismatch: tp=%q te=%q", o.TaskProlog, o.TaskEpilog)
	}
	if o.Quiet || !o.QuitOnInterrupt || o.DebugLevel != "trace" {
		t.Errorf("control flags mismatch: quiet=%v quit=%v debug=%q", o.Quiet, o.QuitOnInterrupt, o.DebugLevel)
	}
	if o.PrebuiltEnv["FOO"] != "bar" || o.PrebuiltEnv["KEEP"] != "yes" || o.PrebuiltEnv["CRANE_TEST"] != "1" || o.PrebuiltEnv["SLURM_FOO"] != "2" || o.PrebuiltEnv["_SLURM_SPANK_OPTION_tag"] != "ok" {
		t.Errorf("unexpected exported env: %v", o.PrebuiltEnv)
	}
	if _, leaked := o.PrebuiltEnv["SPANK_TAG"]; leaked {
		t.Errorf("arbitrary SPANK_* should not be exported with --export=FOO=bar,KEEP")
	}
	if _, leaked := o.PrebuiltEnv["DROP"]; leaked {
		t.Errorf("DROP should not be exported with --export=FOO=bar,KEEP")
	}

	// Quiet (-Q) works cleanly on its own (mutually exclusive -Q -v is checked below).
	pQuiet, err := parseSrun([]string{"-Q", "-o", "run.log", "true"}, nil, "/workspace", now)
	if err != nil || !pQuiet.opts.Quiet || pQuiet.opts.Err != "run.log" || pQuiet.opts.LocalFileAppend {
		t.Fatalf("-Q -o run.log: quiet=%v err=%q localAppend=%v parseErr=%v", pQuiet.opts.Quiet, pQuiet.opts.Err, pQuiet.opts.LocalFileAppend, err)
	}
}

func TestSrunPartialSupportConversionsAndFallbacks(t *testing.T) {
	now := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)

	t.Run("node range with and without ntasks and hostlist clamping", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			args        []string
			env         []string
			wantMin     uint32
			wantMax     uint32
			checkNtasks bool
			wantNtasks  uint32
			checkTpn    bool
			wantTpn     uint32
			wantTpnSet  bool
			checkHosts  bool
			wantHosts   string
			wantWarn    int // 1=must warn, -1=must not warn, 0=don't care
		}{
			{"range with ntasks", []string{"-N", "2-4", "-n", "8", "true"}, nil, 2, 4, false, 0, false, 0, false, false, "", -1},
			{"range without ntasks", []string{"-N", "2-4", "true"}, nil, 2, 2, false, 0, false, 0, false, false, "", 1},
			{"hostlist clamps max and bumps min", []string{"-N", "1-4", "-n", "8", "-w", "node01,node02", "true"}, nil, 2, 2, false, 0, false, 0, false, false, "", 1},
			{"range reconciled by hostlist without ntasks", []string{"-N", "1-2", "-w", "node01,node02", "true"}, nil, 2, 2, false, 0, false, 0, false, false, "", -1},
			{"sparse node set", []string{"-N", "1,3", "-n", "3", "true"}, nil, 1, 1, false, 0, false, 0, false, false, "", 1},
			{"contiguous comma set becomes range", []string{"-N", "1,2,3", "-n", "3", "true"}, nil, 1, 3, false, 0, false, 0, false, false, "", -1},
			{"K suffix", []string{"-N", "1K", "true"}, nil, 1024, 1024, false, 0, false, 0, false, false, "", 0},
			{"sparse matches hostlist size", []string{"-N", "1,3", "-w", "n1,n2,n3", "true"}, nil, 3, 3, false, 0, false, 0, false, false, "", -1},
			{"sparse mismatch drops hostlist rather than inventing hole", []string{"-N", "1,3", "-w", "cn1,cn2", "true"}, nil, 3, 3, false, 0, false, 0, false, true, "", 1},
			{"sparse honors ntasks-per-node capacity", []string{"-N", "1,3", "-n", "3", "--ntasks-per-node=1", "true"}, nil, 3, 3, false, 0, false, 0, false, false, "", 1},
			{"sparse hostlist clamps to permitted count", []string{"-N", "1,3", "-w", "cn1,cn2,cn3", "-n", "2", "true"}, nil, 1, 1, false, 0, false, 0, false, false, "", 1},
			{"step drops incoherent tpn before sparse (4 tasks)", []string{"-N", "1,3", "-n", "4", "--ntasks-per-node=1", "true"}, []string{"SLURM_JOB_ID=10"}, 1, 1, true, 4, true, 0, false, false, "", 1},
			{"step drops incoherent tpn before sparse (2 tasks)", []string{"-N", "1,3", "-n", "2", "--ntasks-per-node=1", "true"}, []string{"SLURM_JOB_ID=10"}, 1, 1, true, 2, true, 0, false, false, "", 1},
			{"step env ntasks yields to CLI nodes+tpn", []string{"-N", "1,3", "--ntasks-per-node=1", "true"}, []string{"SLURM_JOB_ID=10", "SLURM_NTASKS=8"}, 1, 1, true, 1, true, 1, true, false, "", 0},
			{"step honors coherent sparse tpn", []string{"-N", "1,3", "-n", "3", "--ntasks-per-node=1", "true"}, []string{"SLURM_JOB_ID=10"}, 3, 3, true, 3, true, 1, true, false, "", 0},
			{"hostlist preserves env origin of SLURM_JOB_NUM_NODES", []string{"-w", "cn1,cn2", "--ntasks-per-node=2", "true"}, []string{"SLURM_JOB_ID=10", "SLURM_JOB_NUM_NODES=2", "SLURM_NTASKS=3"}, 2, 2, true, 3, true, 2, true, true, "cn1,cn2", 0},
			{"ntasks < min_nodes clamps before env-ntasks reset", []string{"-N", "2", "--ntasks-per-node=2", "true"}, []string{"SLURM_JOB_ID=10", "SLURM_NTASKS=1"}, 1, 1, true, 2, true, 2, true, false, "", 0},
			{"MAX_JOB_SIZE_BITMAP upper bound accepted", []string{"-N", "1,16383", "true"}, nil, 1, 1, false, 0, false, 0, false, false, "", 1},
		} {
			p, err := parseSrun(tc.args, tc.env, "/tmp", now)
			if err != nil {
				t.Errorf("%s failed: %v", tc.name, err)
				continue
			}
			if p.opts.NodesMin != tc.wantMin || p.opts.NodesMax != tc.wantMax {
				t.Errorf("%s: nodes=%d..%d, want %d..%d", tc.name, p.opts.NodesMin, p.opts.NodesMax, tc.wantMin, tc.wantMax)
			}
			if tc.checkNtasks && (!p.opts.NtasksSet || p.opts.Ntasks != tc.wantNtasks) {
				t.Errorf("%s: ntasks=%d(%v), want %d(true)", tc.name, p.opts.Ntasks, p.opts.NtasksSet, tc.wantNtasks)
			}
			if tc.checkTpn && (p.opts.NtasksPerNodeSet != tc.wantTpnSet || p.opts.NtasksPerNode != tc.wantTpn) {
				t.Errorf("%s: tpn=%d(%v), want %d(%v)", tc.name, p.opts.NtasksPerNode, p.opts.NtasksPerNodeSet, tc.wantTpn, tc.wantTpnSet)
			}
			if tc.checkHosts && p.opts.Nodelist != tc.wantHosts {
				t.Errorf("%s: nodelist=%q, want %q", tc.name, p.opts.Nodelist, tc.wantHosts)
			}
			if tc.wantWarn > 0 && len(p.warnings) == 0 {
				t.Errorf("%s: expected warning, got none", tc.name)
			}
			if tc.wantWarn < 0 && len(p.warnings) != 0 {
				t.Errorf("%s: unexpected warnings %v", tc.name, p.warnings)
			}
		}

		for _, badArgs := range [][]string{
			{"-N", "1", "-w", "node01,node02", "true"},
			{"-N", "1,3", "-n", "2", "--ntasks-per-node=1", "true"},
			{"-N", "1,16384", "true"},
		} {
			if _, err := parseSrun(badArgs, nil, "/tmp", now); err == nil {
				t.Errorf("accepted invalid node args %v", badArgs)
			}
		}

		// Nodefile is read once (prefilled pipe with closed writer so a second read immediately gets EOF)
		// and displaced -F missing -w cn01 succeeds (Slurm slurm_opt.c:2942).
		pr, pw, err := os.Pipe()
		if err != nil {
			t.Fatalf("os.Pipe failed: %v", err)
		}
		if _, err := pw.WriteString("cn01\n"); err != nil {
			_ = pr.Close()
			_ = pw.Close()
			t.Fatalf("pipe write failed: %v", err)
		}
		_ = pw.Close()
		defer pr.Close()
		pPipe, err := parseSrun([]string{"-F", fmt.Sprintf("/proc/self/fd/%d", pr.Fd()), "true"}, nil, "/tmp", now)
		if err != nil || pPipe.opts.Nodelist != "cn01" || pPipe.opts.NodesMin != 1 {
			t.Fatalf("-F <pipe> failed: nodelist=%q min=%d err=%v", pPipe.opts.Nodelist, pPipe.opts.NodesMin, err)
		}
		pDisplaced, err := parseSrun([]string{"-F", "./missing-nodefile", "-w", "cn01", "true"}, nil, t.TempDir(), now)
		if err != nil || pDisplaced.opts.Nodelist != "cn01" {
			t.Fatalf("-F missing -w cn01 failed: nodelist=%q err=%v", pDisplaced.opts.Nodelist, err)
		}

		// Missing hostfiles via --nodelist or --exclude return file-read errors rather than passing literal paths.
		for _, flag := range []string{"--nodelist", "--exclude"} {
			if _, err := parseSrun([]string{flag, "./nonexistent-hostfile", "true"}, nil, t.TempDir(), now); err == nil || !strings.Contains(err.Error(), "Failed to read "+flag) {
				t.Errorf("%s missing file: got %v, want file-read error", flag, err)
			}
		}
	})

	t.Run("partition, reservation, tres-per-task, license, and mail-type conversions", func(t *testing.T) {
		p, err := parseSrun([]string{"-p", "gpu,cpu", "--reservation=r1,r2", "--tres-per-task=cpu=4,gres/gpu:1", "-L", "solver2(x,y):2[site=foo,mode=bar]", "--mail-type=BEGIN,REQUEUE", "true"}, nil, "/tmp", now)
		if err != nil {
			t.Fatal(err)
		}
		if p.opts.Partition != "gpu" || p.opts.Reservation != "r1" || p.opts.CpusPerTask != 4 || !p.opts.CpusPerTaskSet {
			t.Fatalf("part=%q resv=%q cpt=%v(%v)", p.opts.Partition, p.opts.Reservation, p.opts.CpusPerTask, p.opts.CpusPerTaskSet)
		}
		if len(p.opts.Licenses) != 1 || p.opts.Licenses[0].Key != "solver2" || p.opts.Licenses[0].Count != 2 {
			t.Fatalf("Licenses = %v", p.opts.Licenses)
		}
		if p.opts.MailType != "BEGIN" || !p.opts.MailTypeSet {
			t.Fatalf("MailType = %q (%v), want BEGIN", p.opts.MailType, p.opts.MailTypeSet)
		}
		for _, wantWarn := range []string{
			"--partition=gpu,cpu",
			"--reservation=r1,r2",
			"--tres-per-task",
			"ignoring [args]",
			"ignoring layer selector",
			"REQUEUE",
		} {
			if !slices.ContainsFunc(p.warnings, func(w string) bool { return strings.Contains(w, wantWarn) }) {
				t.Errorf("missing expected warning containing %q; got %v", wantWarn, p.warnings)
			}
		}

		// Licenses drop zero-count entries and aggregate duplicate keys (Slurm licenses.c:1036, :1044).
		pLicAgg, err := parseSrun([]string{"-L", "solver2:0,matlab:1;solver2:1;solver2:2", "true"}, nil, "/tmp", now)
		if err != nil {
			t.Fatalf("license zero/duplicate parse failed: %v", err)
		}
		if len(pLicAgg.opts.Licenses) != 2 || pLicAgg.opts.Licenses[0].Key != "matlab" || pLicAgg.opts.Licenses[0].Count != 1 || pLicAgg.opts.Licenses[1].Key != "solver2" || pLicAgg.opts.Licenses[1].Count != 3 {
			t.Fatalf("Licenses = %v, want [matlab:1 solver2:3]", pLicAgg.opts.Licenses)
		}
		if _, err := parseSrun([]string{"-L", "solver2:4294967295;solver2:1", "true"}, nil, "/tmp", now); err == nil {
			t.Error("accepted overflowing duplicate license counts")
		}

		// Purely unsupported --mail-type=REQUEUE warns and leaves MailType unset.
		pMailOnly, err := parseSrun([]string{"--mail-type=REQUEUE", "true"}, nil, "/tmp", now)
		if err != nil || pMailOnly.opts.MailType != "" || pMailOnly.opts.MailTypeSet || len(pMailOnly.warnings) == 0 {
			t.Fatalf("--mail-type=REQUEUE: mailType=%q(%v) warns=%v err=%v", pMailOnly.opts.MailType, pMailOnly.opts.MailTypeSet, pMailOnly.warnings, err)
		}

		// Source-based reconciliation and suffix support for -c and --tres-per-task=cpu= per Slurm slurm_opt.c:5790 and srun.1:3697.
		pTptSuffix, err := parseSrun([]string{"--tres-per-task=cpu=1K", "true"}, nil, "/tmp", now)
		if err != nil || pTptSuffix.opts.CpusPerTask != 1024 || !pTptSuffix.opts.CpusPerTaskSet {
			t.Fatalf("--tres-per-task=cpu=1K: cpt=%v(%v) err=%v", pTptSuffix.opts.CpusPerTask, pTptSuffix.opts.CpusPerTaskSet, err)
		}
		pCliTpt, err := parseSrun([]string{"--tres-per-task=cpu=4", "true"}, []string{"SLURM_CPUS_PER_TASK=2"}, "/tmp", now)
		if err != nil || pCliTpt.opts.CpusPerTask != 4 {
			t.Fatalf("SLURM_CPUS_PER_TASK=2 + CLI --tres-per-task=cpu=4: cpt=%v err=%v", pCliTpt.opts.CpusPerTask, err)
		}
		pCliCpus, err := parseSrun([]string{"-c", "4", "true"}, []string{"SLURM_TRES_PER_TASK=cpu=2"}, "/tmp", now)
		if err != nil || pCliCpus.opts.CpusPerTask != 4 {
			t.Fatalf("SLURM_TRES_PER_TASK=cpu=2 + CLI -c 4: cpt=%v err=%v", pCliCpus.opts.CpusPerTask, err)
		}
		pEnvSame, err := parseSrun([]string{"true"}, []string{"SLURM_CPUS_PER_TASK=2", "SLURM_TRES_PER_TASK=cpu=2"}, "/tmp", now)
		if err != nil || pEnvSame.opts.CpusPerTask != 2 {
			t.Fatalf("matching env cpus/tres-per-task: cpt=%v err=%v", pEnvSame.opts.CpusPerTask, err)
		}
		for _, tc := range []struct {
			args []string
			env  []string
		}{
			{[]string{"-c", "4", "--tres-per-task=cpu=4", "true"}, nil},
			{[]string{"-c", "2", "--tres-per-task=cpu=4", "true"}, nil},
			{[]string{"true"}, []string{"SLURM_CPUS_PER_TASK=2", "SLURM_TRES_PER_TASK=cpu=4"}},
		} {
			if _, err := parseSrun(tc.args, tc.env, "/tmp", now); err == nil {
				t.Errorf("accepted conflicting cpus/tres-per-task args=%v env=%v", tc.args, tc.env)
			}
		}
	})

	t.Run("memory units and zero fallback", func(t *testing.T) {
		p0, err := parseSrun([]string{"--mem=0", "true"}, nil, "/tmp", now)
		if err != nil {
			t.Fatal(err)
		}
		if p0.opts.MemPerNode != nil || len(p0.warnings) == 0 {
			t.Fatalf("--mem=0: mem=%v warns=%v", p0.opts.MemPerNode, p0.warnings)
		}

		// Ignored --mem=0 must not wipe existing SLURM_MEM_PER_CPU, SLURM_MEM_PER_NODE, or earlier CLI --mem.
		pPreserveMem, err := parseSrun([]string{"--mem=0", "true"}, []string{"SLURM_MEM_PER_CPU=256"}, "/tmp", now)
		if err != nil {
			t.Fatal(err)
		}
		if pPreserveMem.opts.MemPerNode != nil || pPreserveMem.opts.MemPerCpu == nil || *pPreserveMem.opts.MemPerCpu != 256*(1<<20) || len(pPreserveMem.warnings) == 0 {
			t.Fatalf("SLURM_MEM_PER_CPU=256 + --mem=0: mem=%v memPerCpu=%v warns=%v", pPreserveMem.opts.MemPerNode, pPreserveMem.opts.MemPerCpu, pPreserveMem.warnings)
		}
		pPreserveSameDimEnv, err := parseSrun([]string{"--mem=0", "true"}, []string{"SLURM_MEM_PER_NODE=256"}, "/tmp", now)
		if err != nil || pPreserveSameDimEnv.opts.MemPerNode == nil || *pPreserveSameDimEnv.opts.MemPerNode != 256*(1<<20) || len(pPreserveSameDimEnv.warnings) == 0 {
			t.Fatalf("SLURM_MEM_PER_NODE=256 + --mem=0: mem=%v warns=%v err=%v", pPreserveSameDimEnv.opts.MemPerNode, pPreserveSameDimEnv.warnings, err)
		}
		pPreserveSameDimCLI, err := parseSrun([]string{"--mem=256", "--mem=0", "true"}, nil, "/tmp", now)
		if err != nil || pPreserveSameDimCLI.opts.MemPerNode == nil || *pPreserveSameDimCLI.opts.MemPerNode != 256*(1<<20) || len(pPreserveSameDimCLI.warnings) == 0 {
			t.Fatalf("--mem=256 --mem=0: mem=%v warns=%v err=%v", pPreserveSameDimCLI.opts.MemPerNode, pPreserveSameDimCLI.warnings, err)
		}

		pG, err := parseSrun([]string{"--mem=2G", "true"}, nil, "/tmp", now)
		if err != nil {
			t.Fatal(err)
		}
		if pG.opts.MemPerNode == nil || *pG.opts.MemPerNode != 2*(1<<30) {
			t.Fatalf("--mem=2G: mem=%v", pG.opts.MemPerNode)
		}

		if _, err := parseSrun([]string{"--mem=1G", "--mem-per-cpu=512M", "true"}, nil, "/tmp", now); err == nil {
			t.Fatal("expected mutual exclusion error for --mem and --mem-per-cpu")
		}
		if _, err := parseSrun([]string{"true"}, []string{"SLURM_MEM_PER_NODE=1024", "SLURM_MEM_PER_CPU=256"}, "/tmp", now); err == nil {
			t.Fatal("expected mutual exclusion error for SLURM_MEM_PER_NODE + SLURM_MEM_PER_CPU")
		}
	})

	t.Run("gres shorthand, gpus single-node vs multi-node, env override and cross-jobid", func(t *testing.T) {
		for _, tc := range []struct {
			name         string
			args         []string
			env          []string
			wantNil      bool
			wantGpuTotal uint64
			wantGpuSpec  map[string]uint64
			wantExtra    map[string]uint64
			wantMin      uint32
			wantMax      uint32
			wantWarn     int    // 1=must warn, -1=must not warn, 0=don't care
			forbidWarn   string // if non-empty, no warning may contain this substring
		}{
			{"merged gpu + fpga with ignored flag", []string{"-N", "1", "-G", "a100:2", "--gres=fpga:1:no_consume", "true"}, nil, false, 2, map[string]uint64{"a100": 2}, map[string]uint64{"fpga": 1}, 0, 0, 1, ""},
			{"multi-node -G warns and degrades", []string{"-N", "2", "-G", "4", "true"}, nil, true, 0, nil, nil, 0, 0, 1, ""},
			{"implicit multi-node -n 4 -G 2 degrades", []string{"-n", "4", "-G", "2", "true"}, nil, true, 0, nil, nil, 0, 0, 1, ""},
			{"implicit single-node -G model", []string{"-n", "4", "--ntasks-per-node=4", "-G", "a100", "true"}, nil, false, 1, map[string]uint64{"a100": 1}, nil, 0, 0, -1, ""},
			{"step CLI -G resets env gpn and keeps non-GPU gres", []string{"-N", "1", "--gpus=1", "true"}, []string{"SLURM_JOB_ID=10", "SLURM_GPUS_PER_NODE=2", "SLURM_GRES=fpga:1"}, false, 1, nil, map[string]uint64{"fpga": 1}, 0, 0, 0, ""},
			{"step qualified SLURM_STEP_GRES alone", []string{"true"}, []string{"SLURM_JOB_ID=10", "SLURM_STEP_GRES=gres/gpu:1"}, false, 1, nil, nil, 0, 0, -1, ""},
			{"step bare SLURM_STEP_GRES count 0 ignored", []string{"--gpus-per-node=2", "true"}, []string{"SLURM_JOB_ID=10", "SLURM_STEP_GRES=gpu:0"}, false, 2, nil, nil, 0, 0, -1, ""},
			{"step qualified generic SLURM_STEP_GRES overwrites gpn", []string{"--gpus-per-node=1", "true"}, []string{"SLURM_JOB_ID=10", "SLURM_STEP_GRES=gres/gpu:3"}, false, 3, nil, nil, 0, 0, -1, ""},
			{"step qualified typed SLURM_STEP_GRES merges with gpn", []string{"--gpus-per-node=a100:2", "true"}, []string{"SLURM_JOB_ID=10", "SLURM_STEP_GRES=gres/gpu:h100:1"}, false, 3, map[string]uint64{"a100": 2, "h100": 1}, nil, 0, 0, -1, ""},
			{"equals generic syntax", []string{"--gres=gpu=2", "true"}, nil, false, 2, nil, nil, 0, 0, -1, ""},
			{"equals typed syntax", []string{"--gres=gpu:a100=2", "true"}, nil, false, 2, map[string]uint64{"a100": 2}, nil, 0, 0, -1, ""},
			{"equals UINT64_MAX-1 boundary", []string{"--gres=gpu=18446744073709551614", "true"}, nil, false, math.MaxUint64 - 1, nil, nil, 0, 0, -1, ""},
			{"disjoint types narrow range 1-2 to 1 and merge", []string{"-N", "1-2", "-n", "2", "-G", "a100=1", "--gpus-per-node=h100=1", "true"}, nil, false, 2, map[string]uint64{"a100": 1, "h100": 1}, nil, 1, 1, -1, ""},
			{"disjoint types on fixed 2 nodes warn and keep per-node", []string{"-N", "2", "-G", "a100=2", "--gpus-per-node=h100=1", "true"}, nil, false, 1, map[string]uint64{"h100": 1}, nil, 2, 2, 1, ""},
			{"shared + disjoint job types merge on 1 node", []string{"-N", "1", "-G", "a100=2,v100=1", "--gpus-per-node=a100=2", "true"}, nil, false, 3, map[string]uint64{"a100": 2, "v100": 1}, nil, 1, 1, -1, ""},
			{"step per-node wins for shared typed count", []string{"-N", "1", "-G", "a100=1", "--gpus-per-node=a100=2", "true"}, []string{"SLURM_JOB_ID=10"}, false, 2, map[string]uint64{"a100": 2}, nil, 1, 1, -1, ""},
			{"step per-node wins for untyped count", []string{"-N", "1", "-G", "1", "--gpus-per-node=2", "true"}, []string{"SLURM_JOB_ID=10"}, false, 2, nil, nil, 1, 1, -1, ""},
			{"step shared + disjoint types merge", []string{"-N", "1", "-G", "a100=1,v100=1", "--gpus-per-node=a100=2", "true"}, []string{"SLURM_JOB_ID=10"}, false, 3, map[string]uint64{"a100": 2, "v100": 1}, nil, 1, 1, -1, ""},
			{"cross-job --jobid=42 preserves --gpus=1", []string{"--jobid=42", "--gpus=1", "true"}, []string{"CRANE_JOB_ID=10", "CRANE_JOB_NUM_NODES=2"}, false, 1, nil, nil, 0, 0, -1, ""},
			{"step 2-node layout degrades --gpus=1", []string{"--jobid=42", "-n", "4", "--ntasks-per-node=2", "--gpus=1", "true"}, nil, true, 0, nil, nil, 0, 0, 1, ""},
			{"gres/ TRES prefix stripped", []string{"--gres=gres/gpu:a100:2", "true"}, nil, false, 2, map[string]uint64{"a100": 2}, nil, 0, 0, -1, ""},
			{"ntasks=1 clamps 2-node step and keeps --gpus=1", []string{"-n", "1", "--gpus=1", "nvidia-smi"}, []string{"CRANE_JOB_ID=10", "CRANE_JOB_NUM_NODES=2", "CRANE_NTASKS=2"}, false, 1, nil, nil, 1, 1, 1, "--gpus"},
			{"reconciled fixed 2-node -G 4 --gpus-per-node=2", []string{"-N", "2", "-n", "2", "-G", "4", "--gpus-per-node=2", "true"}, nil, false, 2, nil, nil, 2, 2, -1, ""},
			{"reconciled sparse -N 1,3 -G 6 --gpus-per-node=2", []string{"-N", "1,3", "-n", "3", "-G", "6", "--gpus-per-node=2", "true"}, nil, false, 2, nil, nil, 3, 3, -1, ""},
			{"reconciled range -N 1-4 -G 4 --gpus-per-node=2", []string{"-N", "1-4", "-G", "4", "--gpus-per-node=2", "true"}, nil, false, 2, nil, nil, 2, 2, -1, ""},
			{"reconciled --gres=gpu:1 --gpus=2", []string{"-N", "2", "--gres=gpu:1", "--gpus=2", "true"}, nil, false, 1, nil, nil, 2, 2, -1, ""},
			{"standalone --gres=none keeps --gpus-per-node", []string{"--gres=none", "--gpus-per-node=2", "true"}, nil, false, 2, nil, nil, 0, 0, -1, ""},
			{"step env SLURM_GRES=none suppresses env gpn", []string{"true"}, []string{"CRANE_JOB_ID=10", "SLURM_GRES=none", "SLURM_GPUS_PER_NODE=2"}, true, 0, nil, nil, 0, 0, -1, ""},
			{"step CLI --gres=none suppresses env gpus and gpn", []string{"--gres=none", "true"}, []string{"CRANE_JOB_ID=10", "SLURM_GPUS=1", "SLURM_GPUS_PER_NODE=2"}, true, 0, nil, nil, 0, 0, -1, ""},
			{"step SLURM_STEP_GRES=none suppresses CLI gpn", []string{"--gpus-per-node=2", "true"}, []string{"CRANE_JOB_ID=10", "SLURM_STEP_GRES=none"}, true, 0, nil, nil, 0, 0, -1, ""},
			{"step --gres=none suppresses -G", []string{"--gres=none", "-G", "2", "true"}, []string{"CRANE_JOB_ID=10"}, true, 0, nil, nil, 0, 0, -1, ""},
			{"multi-node --gpus=0 is silent noop", []string{"-N", "2", "--gpus=0", "true"}, nil, true, 0, nil, nil, 0, 0, -1, ""},
		} {
			p, err := parseSrun(tc.args, tc.env, "/tmp", now)
			if err != nil {
				t.Errorf("%s failed: %v", tc.name, err)
				continue
			}
			if tc.wantNil {
				if p.opts.Gres != nil {
					t.Errorf("%s: gres=%v, want nil", tc.name, p.opts.Gres)
				}
			} else {
				if p.opts.Gres == nil || len(p.opts.Gres.NameGresMap) != 1+len(tc.wantExtra) {
					t.Errorf("%s: gres=%v, want gpu + %d extra entries", tc.name, p.opts.Gres, len(tc.wantExtra))
					continue
				}
				gpu := p.opts.Gres.NameGresMap["gpu"]
				if gpu == nil || gpu.Total != tc.wantGpuTotal || len(gpu.Specified) != len(tc.wantGpuSpec) {
					t.Errorf("%s: gpu=%v, want total=%d spec=%v", tc.name, gpu, tc.wantGpuTotal, tc.wantGpuSpec)
				} else {
					for k, wantCnt := range tc.wantGpuSpec {
						if gpu.Specified[k] != wantCnt {
							t.Errorf("%s: gpu.Specified[%q]=%d, want %d", tc.name, k, gpu.Specified[k], wantCnt)
						}
					}
				}
				for name, wantCnt := range tc.wantExtra {
					if extra := p.opts.Gres.NameGresMap[name]; extra == nil || extra.Total != wantCnt {
						t.Errorf("%s: gres[%q]=%v, want total=%d", tc.name, name, extra, wantCnt)
					}
				}
			}
			if tc.wantMin > 0 && (p.opts.NodesMin != tc.wantMin || p.opts.NodesMax != tc.wantMax) {
				t.Errorf("%s: nodes=%d..%d, want %d..%d", tc.name, p.opts.NodesMin, p.opts.NodesMax, tc.wantMin, tc.wantMax)
			}
			if tc.wantWarn > 0 && len(p.warnings) == 0 {
				t.Errorf("%s: expected warning, got none", tc.name)
			}
			if tc.wantWarn < 0 && len(p.warnings) != 0 {
				t.Errorf("%s: unexpected warnings %v", tc.name, p.warnings)
			}
			if tc.forbidWarn != "" && slices.ContainsFunc(p.warnings, func(w string) bool { return strings.Contains(w, tc.forbidWarn) }) {
				t.Errorf("%s: unexpected warning containing %q in %v", tc.name, tc.forbidWarn, p.warnings)
			}
		}

		// Last-wins typed merge must never suffer transient uint64 overflow, either
		// across map traversal order or from a base total replaced by SLURM_STEP_GRES.
		for _, tc := range []struct {
			name    string
			gpn     string
			stepEnv string
		}{
			{"order-independent replacement", "a=1,b=18446744073709551614", "gres/gpu:a=2,gres/gpu:b=1"},
			{"overflowing base replaced by fallback", "a=2,b=18446744073709551614", "gres/gpu:b=1"},
		} {
			for i := range 8 {
				pDet, err := parseSrun(
					[]string{"--gpus-per-node=" + tc.gpn, "true"},
					[]string{"SLURM_JOB_ID=10", "SLURM_STEP_GRES=" + tc.stepEnv},
					"/tmp", now,
				)
				if err != nil || pDet.opts.Gres == nil || pDet.opts.Gres.NameGresMap["gpu"].Total != 3 ||
					pDet.opts.Gres.NameGresMap["gpu"].Specified["a"] != 2 || pDet.opts.Gres.NameGresMap["gpu"].Specified["b"] != 1 {
					t.Fatalf("%s iter %d failed: gres=%v err=%v", tc.name, i, pDet.opts.Gres, err)
				}
			}
		}

		// Binary (K/KiB..) and decimal (KB..) count suffixes in --gres per Slurm slurm_protocol_defs.c:6396.
		for _, tc := range []struct {
			spec  string
			model string
			want  uint64
		}{
			{"shard:1K", "", 1024},
			{"shard:1KiB", "", 1024},
			{"shard:1KB", "", 1000},
			{"shard:share:2KB", "share", 2000},
		} {
			pSuffix, err := parseSrun([]string{"--gres=" + tc.spec, "true"}, nil, "/tmp", now)
			if err != nil {
				t.Fatalf("--gres=%s failed: %v", tc.spec, err)
			}
			gc := pSuffix.opts.Gres.NameGresMap["shard"]
			if gc == nil || gc.Total != tc.want || (tc.model == "" && len(gc.Specified) != 0) || (tc.model != "" && gc.Specified[tc.model] != tc.want) {
				t.Fatalf("--gres=%s got %v, want total=%d model=%q", tc.spec, gc, tc.want, tc.model)
			}
		}

		// Conflicting, out-of-bounds, overflowing, or malformed GPU/GRES combinations fail.
		for _, tc := range []struct {
			args []string
			env  []string
		}{
			{[]string{"-n", "1", "-G", "4", "--gpus-per-node=2", "true"}, nil},
			{[]string{"-N", "1,3", "-n", "3", "-G", "4", "--gpus-per-node=2", "true"}, nil},
			{[]string{"-N", "2", "--gpus=4", "--gpus-per-node=3", "true"}, nil},
			{[]string{"-N", "3", "--gpus=4", "--gpus-per-node=2", "true"}, nil},
			{[]string{"-N", "2", "--gres=gpu:1", "--gpus=3", "true"}, nil},
			{[]string{"-N", "2", "--gres=gpu:1", "--gpus-per-node=2", "true"}, nil},
			{[]string{"--gres=gpu=1", "--gpus-per-node=2", "true"}, nil},
			{[]string{"--gres=gpu:a100=2", "--gpus-per-node=2", "true"}, nil},
			{[]string{"--gres=gpumem=1", "--gpus-per-node=2", "--cpu-bind=help", "true"}, nil},
			{[]string{"--gpus-per-node=2", "true"}, []string{"SLURM_GRES=gpu:1"}},
			{[]string{"--gres=gpu:1", "true"}, []string{"SLURM_GPUS_PER_NODE=2"}},
			{[]string{"-G", "1", "true"}, []string{"SLURM_JOB_ID=10", "SLURM_GRES=gpu:1", "SLURM_GPUS_PER_NODE=2"}},
			{[]string{"-G", "1", "--cpu-bind=help", "true"}, []string{"SLURM_JOB_ID=10", "SLURM_GRES=gpu:1", "SLURM_GPUS_PER_NODE="}},
			{[]string{"true"}, []string{"SLURM_JOB_ID=10", "SLURM_STEP_GRES=gpu:1"}},
			{[]string{"--gpus-per-node=1", "true"}, []string{"SLURM_JOB_ID=10", "SLURM_STEP_GRES=gpu:3"}},
			{[]string{"--gpus-per-node=a100:2", "true"}, []string{"SLURM_JOB_ID=10", "SLURM_STEP_GRES=gres/gpu:1"}},
			{[]string{"-N", "1", "-G", "1", "--gpus-per-node=a100=1", "true"}, nil},
			{[]string{"-N", "1", "-G", "a100=1", "--gpus-per-node=1", "true"}, nil},
			{[]string{"-N", "1", "-G", "1", "--gpus-per-node=a100=1", "true"}, []string{"SLURM_JOB_ID=10"}},
			{[]string{"-N", "2", "-G", "a100=1", "--gpus-per-node=h100=1", "true"}, nil},
			{[]string{"-n", "4", "--ntasks-per-node=2", "-G", "a100=1", "--gpus-per-node=h100=1", "true"}, nil},
			{[]string{"-N", "2", "-G", "a100=4,v100=1", "--gpus-per-node=a100=2", "true"}, nil},
			{[]string{"-N", "2", "-G", "a100=4,h100=3", "--gpus-per-node=a100=2,h100=1", "true"}, nil},
			{[]string{"--gpus-per-node=a=2,b=18446744073709551614", "true"}, nil},
			{[]string{"--gpus-per-node=a=2,b=18446744073709551614", "true"}, []string{"SLURM_JOB_ID=10", "SLURM_STEP_GRES=gres/fpga:1"}},
			{[]string{"--gres=gpu=18446744073709551615", "true"}, nil},
			{[]string{"--gres=gpu=bad", "true"}, nil},
			{[]string{"--gres=gpu=", "true"}, nil},
			{[]string{"--gres=gpu:-1", "true"}, nil},
			{[]string{"--gres=,", "true"}, nil},
			{[]string{"-N", "2", "--gpus=a100:bad:extra", "true"}, nil},
			{[]string{"--gpus=-1", "true"}, nil},
			{[]string{"--gpus=1.5", "true"}, nil},
			{[]string{"--gpus=99999999999999999999999", "true"}, nil},
		} {
			if _, err := parseSrun(tc.args, tc.env, "/tmp", now); err == nil {
				t.Errorf("accepted invalid GPU/GRES args=%v env=%v", tc.args, tc.env)
			}
		}
	})

	t.Run("cpu-bind supported, modifier-only, and unsupported modes", func(t *testing.T) {
		pOk, err := parseSrun([]string{"--cpu-bind=quiet,no", "true"}, nil, "/tmp", now)
		if err != nil {
			t.Fatal(err)
		}
		if pOk.opts.CpuBinding == nil || pOk.opts.CpuBinding.Mode != protos.CpuBinding_NONE || len(pOk.warnings) != 0 {
			t.Fatalf("--cpu-bind=quiet,no: binding=%v warns=%v", pOk.opts.CpuBinding, pOk.warnings)
		}

		pThread, err := parseSrun([]string{"--cpu-bind=v,thread", "true"}, nil, "/tmp", now)
		if err != nil {
			t.Fatal(err)
		}
		if pThread.opts.CpuBinding == nil || pThread.opts.CpuBinding.Mode != protos.CpuBinding_THREADS || !pThread.opts.CpuBinding.Verbose || len(pThread.warnings) != 0 {
			t.Fatalf("--cpu-bind=v,thread: binding=%v warns=%v", pThread.opts.CpuBinding, pThread.warnings)
		}

		pModOnly, err := parseSrun([]string{"--cpu-bind=verbose", "true"}, nil, "/tmp", now)
		if err != nil {
			t.Fatal(err)
		}
		if pModOnly.opts.CpuBinding == nil || pModOnly.opts.CpuBinding.Mode != protos.CpuBinding_THREADS || !pModOnly.opts.CpuBinding.Verbose || len(pModOnly.warnings) != 0 {
			t.Fatalf("--cpu-bind=verbose: binding=%v warns=%v", pModOnly.opts.CpuBinding, pModOnly.warnings)
		}

		pBad, err := parseSrun([]string{"--cpu-bind=verbose,cores", "true"}, nil, "/tmp", now)
		if err != nil {
			t.Fatal(err)
		}
		if pBad.opts.CpuBinding != nil || len(pBad.warnings) == 0 {
			t.Fatalf("--cpu-bind=verbose,cores: binding=%v warns=%v", pBad.opts.CpuBinding, pBad.warnings)
		}

		// List-valued map_cpu/mask_cpu payloads (: or =) emit a single warning instead of one per CPU index.
		for _, spec := range []string{"verbose,map_cpu:0,1,2,3", "map_cpu=0,1,2"} {
			pMap, err := parseSrun([]string{"--cpu-bind=" + spec, "true"}, nil, "/tmp", now)
			if err != nil {
				t.Fatal(err)
			}
			if pMap.opts.CpuBinding != nil || len(pMap.warnings) != 1 || !strings.Contains(pMap.warnings[0], "map_cpu") {
				t.Fatalf("--cpu-bind=%s: binding=%v warns=%v", spec, pMap.opts.CpuBinding, pMap.warnings)
			}
		}
	})

	t.Run("mpi normalization and fallback", func(t *testing.T) {
		for _, tc := range []struct {
			in       string
			want     string
			wantWarn bool
		}{
			{"none", "", false},
			{"pmix", "pmix", false},
			{"pmix_v4", "pmix", true},
			{"pmix_bogus", "", true},
			{"pmi2", "pmi2", false},
			{"cray_shasta", "", true},
		} {
			p, err := parseSrun([]string{"--mpi=" + tc.in, "true"}, nil, "/tmp", now)
			if err != nil {
				t.Fatalf("--mpi=%s failed: %v", tc.in, err)
			}
			if p.opts.Mpi != tc.want || (len(p.warnings) > 0) != tc.wantWarn {
				t.Errorf("--mpi=%s: mpi=%q warns=%v, want mpi=%q warn=%v", tc.in, p.opts.Mpi, p.warnings, tc.want, tc.wantWarn)
			}
		}
	})

	t.Run("dependency partial filtering", func(t *testing.T) {
		p, err := parseSrun([]string{"-d", "afterok:10,singleton,aftercorr:20,afterok:30_[1,3]:31_[0-10:2],after:40+2", "true"}, nil, "/tmp", now)
		if err != nil {
			t.Fatal(err)
		}
		if p.opts.Dependencies == nil || len(p.opts.Dependencies.Deps) != 2 {
			t.Fatalf("Dependencies = %v, want 2 kept deps", p.opts.Dependencies)
		}
		if p.opts.Dependencies.Deps[0].JobId != 10 || p.opts.Dependencies.Deps[1].JobId != 40 || p.opts.Dependencies.Deps[1].DelaySeconds != 120 {
			t.Errorf("unexpected deps: %v", p.opts.Dependencies.Deps)
		}
		if len(p.warnings) < 4 {
			t.Errorf("expected warnings for singleton/aftercorr/bracketed array selectors, got %v", p.warnings)
		}
		for _, badDep := range []string{"afterok:10_[5-1]", ",", "afterok:10,", "afterok:10_1+bogus"} {
			if _, err := parseSrun([]string{"-d", badDep, "true"}, nil, "/tmp", now); err == nil {
				t.Errorf("accepted invalid dependency %q", badDep)
			}
		}
	})

	t.Run("export follows Slurm launch.c order, NONE stop, and final merge", func(t *testing.T) {
		// Slurm launch.c:542 merges inherited env LAST when ALL is set, overwriting FOO=new with FOO=old,
		// while preserving newly introduced variables like NEWVAR=1.
		p, err := parseSrun([]string{"--export=FOO=new,NEWVAR=1,ALL", "true"}, []string{"FOO=old", "BAR=kept"}, "/tmp", now)
		if err != nil {
			t.Fatal(err)
		}
		if p.opts.PrebuiltEnv["FOO"] != "old" || p.opts.PrebuiltEnv["BAR"] != "kept" || p.opts.PrebuiltEnv["NEWVAR"] != "1" {
			t.Fatalf("PrebuiltEnv = %v, want FOO=old BAR=kept NEWVAR=1", p.opts.PrebuiltEnv)
		}

		// Slurm launch.c:520 stops token processing at NONE; only SLURM*/_SLURM_SPANK_OPTION_*/CRANE_* remain (spank.h:49).
		pNone, err := parseSrun([]string{"--export=NONE,FOO=1", "true"}, []string{"NONE=bad", "BAR=drop", "SLURM_X=keep", "_SLURM_SPANK_OPTION_Y=keep", "SPANK_Y=drop", "CRANE_Z=keep"}, "/tmp", now)
		if err != nil {
			t.Fatal(err)
		}
		if pNone.opts.PrebuiltEnv["SLURM_X"] != "keep" || pNone.opts.PrebuiltEnv["_SLURM_SPANK_OPTION_Y"] != "keep" || pNone.opts.PrebuiltEnv["CRANE_Z"] != "keep" {
			t.Fatalf("--export=NONE,FOO=1 = %v", pNone.opts.PrebuiltEnv)
		}
		for _, forbid := range []string{"FOO", "NONE", "BAR", "SPANK_Y"} {
			if _, leaked := pNone.opts.PrebuiltEnv[forbid]; leaked {
				t.Errorf("%s should not be exported with --export=NONE,FOO=1", forbid)
			}
		}

		// Explicit empty --export= or empty SRUN_EXPORT_ENV= restricts export to scheduler variables
		// (Slurm slurm_opt.c:1457, srun/opt.c:594, :687, launch.c:510).
		for _, tc := range []struct {
			name string
			args []string
			env  []string
		}{
			{
				name: "cli empty --export=",
				args: []string{"--export=", "true"},
				env:  []string{"ORDINARY=drop", "SLURM_X=keep", "_SLURM_SPANK_OPTION_Y=keep"},
			},
			{
				name: "env empty SRUN_EXPORT_ENV=",
				args: []string{"true"},
				env:  []string{"SRUN_EXPORT_ENV=", "ORDINARY=drop", "SLURM_X=keep", "_SLURM_SPANK_OPTION_Y=keep"},
			},
			{
				name: "env empty SRUN_EXPORT_ENV= overrides SLURM_EXPORT_ENV=ALL",
				args: []string{"true"},
				env:  []string{"SLURM_EXPORT_ENV=ALL", "SRUN_EXPORT_ENV=", "ORDINARY=drop", "SLURM_X=keep", "_SLURM_SPANK_OPTION_Y=keep"},
			},
		} {
			pEmpty, err := parseSrun(tc.args, tc.env, "/tmp", now)
			if err != nil {
				t.Fatalf("%s failed: %v", tc.name, err)
			}
			if _, leaked := pEmpty.opts.PrebuiltEnv["ORDINARY"]; leaked {
				t.Errorf("%s leaked ORDINARY: %v", tc.name, pEmpty.opts.PrebuiltEnv)
			}
			if pEmpty.opts.PrebuiltEnv["SLURM_X"] != "keep" || pEmpty.opts.PrebuiltEnv["_SLURM_SPANK_OPTION_Y"] != "keep" {
				t.Fatalf("%s missing Slurm/SPANK vars: %v", tc.name, pEmpty.opts.PrebuiltEnv)
			}
		}

		// ALL before NONE sets all=true before stopping at NONE, preserving inherited env.
		pAllNone, err := parseSrun([]string{"--export=ALL,NONE", "true"}, []string{"BAR=kept", "CRANE_X=keep"}, "/tmp", now)
		if err != nil {
			t.Fatal(err)
		}
		if pAllNone.opts.PrebuiltEnv["BAR"] != "kept" || pAllNone.opts.PrebuiltEnv["CRANE_X"] != "keep" {
			t.Fatalf("--export=ALL,NONE = %v, want BAR=kept and CRANE_X=keep", pAllNone.opts.PrebuiltEnv)
		}
	})

	t.Run("remote IO patterns warn and preserve existing destination", func(t *testing.T) {
		// Isolated unsupported remote pattern leaves default forwarding ("", resolved to "all" by crun).
		pOut, err := parseSrun([]string{"-o", "run.%t", "true"}, nil, "/tmp", now)
		if err != nil {
			t.Fatal(err)
		}
		if pOut.opts.Output != "" || pOut.opts.Err != "" || !pOut.opts.OutputSet || len(pOut.warnings) == 0 {
			t.Fatalf("-o run.%%t: output=%q(%v) err=%q warns=%v", pOut.opts.Output, pOut.opts.OutputSet, pOut.opts.Err, pOut.warnings)
		}
		// Existing supported output/input from env or earlier CLI is preserved when a remote pattern is ignored.
		pEnvKeep, err := parseSrun([]string{"-o", "run.%t", "true"}, []string{"SRUN_OUTPUT=keep.log"}, "/tmp", now)
		if err != nil || pEnvKeep.opts.Output != "keep.log" || pEnvKeep.opts.Err != "keep.log" || len(pEnvKeep.warnings) == 0 {
			t.Fatalf("SRUN_OUTPUT=keep.log -o run.%%t: output=%q err=%q warns=%v err=%v", pEnvKeep.opts.Output, pEnvKeep.opts.Err, pEnvKeep.warnings, err)
		}
		pCliKeep, err := parseSrun([]string{"-o", "keep.log", "-o", "run.%t", "true"}, nil, "/tmp", now)
		if err != nil || pCliKeep.opts.Output != "keep.log" || pCliKeep.opts.Err != "keep.log" || len(pCliKeep.warnings) == 0 {
			t.Fatalf("-o keep.log -o run.%%t: output=%q err=%q warns=%v err=%v", pCliKeep.opts.Output, pCliKeep.opts.Err, pCliKeep.warnings, err)
		}
		pIn, err := parseSrun([]string{"-i", "in.%3n", "true"}, nil, "/tmp", now)
		if err != nil || pIn.opts.Input != "" || !pIn.opts.InputSet || len(pIn.warnings) == 0 {
			t.Fatalf("-i in.%%3n: input=%q(%v) warns=%v err=%v", pIn.opts.Input, pIn.opts.InputSet, pIn.warnings, err)
		}
		pInKeep, err := parseSrun([]string{"-i", "in.%3n", "true"}, []string{"SRUN_INPUT=keep.in"}, "/tmp", now)
		if err != nil || pInKeep.opts.Input != "keep.in" || len(pInKeep.warnings) == 0 {
			t.Fatalf("SRUN_INPUT=keep.in -i in.%%3n: input=%q warns=%v err=%v", pInKeep.opts.Input, pInKeep.warnings, err)
		}
		// Higher-priority env aliases supersede earlier remote-pattern env vars without stale warnings.
		pEnvOutSuperseded, err := parseSrun([]string{"true"}, []string{"SLURM_STDOUTMODE=run.%t", "SRUN_OUTPUT=keep.log"}, "/tmp", now)
		if err != nil || pEnvOutSuperseded.opts.Output != "keep.log" || pEnvOutSuperseded.opts.Err != "keep.log" || len(pEnvOutSuperseded.warnings) != 0 {
			t.Fatalf("SLURM_STDOUTMODE=run.%%t SRUN_OUTPUT=keep.log: output=%q err=%q warns=%v parseErr=%v",
				pEnvOutSuperseded.opts.Output, pEnvOutSuperseded.opts.Err, pEnvOutSuperseded.warnings, err)
		}
		pEnvInSuperseded, err := parseSrun([]string{"true"}, []string{"SLURM_STDINMODE=in.%t", "SRUN_INPUT=keep.in"}, "/tmp", now)
		if err != nil || pEnvInSuperseded.opts.Input != "keep.in" || len(pEnvInSuperseded.warnings) != 0 {
			t.Fatalf("SLURM_STDINMODE=in.%%t SRUN_INPUT=keep.in: input=%q warns=%v parseErr=%v",
				pEnvInSuperseded.opts.Input, pEnvInSuperseded.warnings, err)
		}
		pEnvOutKeepWarn, err := parseSrun([]string{"true"}, []string{"SLURM_STDOUTMODE=keep.log", "SRUN_OUTPUT=run.%t"}, "/tmp", now)
		if err != nil || pEnvOutKeepWarn.opts.Output != "keep.log" || pEnvOutKeepWarn.opts.Err != "keep.log" || len(pEnvOutKeepWarn.warnings) == 0 {
			t.Fatalf("SLURM_STDOUTMODE=keep.log SRUN_OUTPUT=run.%%t: output=%q err=%q warns=%v parseErr=%v",
				pEnvOutKeepWarn.opts.Output, pEnvOutKeepWarn.opts.Err, pEnvOutKeepWarn.warnings, err)
		}
		// Local job-scoped patterns (%j) and escaped %%t continue to use local files.
		pLocal, err := parseSrun([]string{"-o", "run.%j.%%t", "true"}, nil, "/tmp", now)
		if err != nil || pLocal.opts.Output != "run.%j.%%t" || pLocal.opts.Err != "run.%j.%%t" || len(pLocal.warnings) != 0 {
			t.Fatalf("-o run.%%j.%%%%t: output=%q err=%q warns=%v err=%v", pLocal.opts.Output, pLocal.opts.Err, pLocal.warnings, err)
		}
	})

	t.Run("exclusive, deadline/begin, x11, pty fd, CLI grammar and empty required args", func(t *testing.T) {
		pExcl, err := parseSrun([]string{"--exclusive=user", "--x11=first", "--pty=3", "bash"}, nil, "/tmp", now)
		if err != nil {
			t.Fatal(err)
		}
		if pExcl.opts.Exclusive {
			t.Errorf("--exclusive=user should not set Exclusive=true")
		}
		if !pExcl.opts.X11 || !pExcl.opts.X11Fwd {
			t.Errorf("X11=%v X11Fwd=%v, want true/true", pExcl.opts.X11, pExcl.opts.X11Fwd)
		}
		if len(pExcl.warnings) < 3 {
			t.Errorf("expected 3 warnings, got %v", pExcl.warnings)
		}

		// Early-exit short-circuiting respects Slurm's immediate vs deferred setter phases.
		for _, okEarly := range [][]string{
			{"-V", "-n", "bad"},
			{"--dependency=bogus", "-V"},
		} {
			pEarly, err := parseSrun(okEarly, nil, "/tmp", now)
			if err != nil || !pEarly.earlyExit {
				t.Fatalf("%v: early=%v err=%v, want immediate version exit", okEarly, pEarly.earlyExit, err)
			}
		}

		// Fractional CLI -c, -Q -v, invalid immediate options before -V, deferred --cpu-bind=help, and invalid earlier occurrences fail per Slurm.
		for _, badArgs := range [][]string{
			{"-c", "0.5", "true"},
			{"-Q", "-v", "true"},
			{"-n", "bad", "-V"},
			{"--cpu-bind=help"},
			{"--cpu-bind=help", "-n", "bad", "true"},
			{"--cpu-bind=help", "--mem=64M", "--mem-per-cpu=32M", "true"},
			{"--cpu-bind=help", "-c", "2", "--tres-per-task=cpu=4", "true"},
			{"--cpu-bind=help", "--gres=gpu:1", "--gpus-per-node=2", "true"},
			{"--hint=help", "--mem=64M", "--mem-per-cpu=32M", "true"},
			{"--hint=help", "-c", "2", "--tres-per-task=cpu=4", "true"},
			{"--test-only", "-c", "bad"},
			{"--test-only", "-Q", "-v"},
			{"--mpi=list", "-n", "bad"},
			{"--ntasks=bad", "--ntasks=1", "true"},
			{"--jobid=bad", "--jobid=42", "true"},
			{"--pty=bad", "true"},
			{"--begin=now+2hours", "--deadline=now+1hour", "true"},
		} {
			if _, err := parseSrun(badArgs, nil, "/tmp", now); err == nil {
				t.Errorf("accepted invalid args %v", badArgs)
			}
		}
		for _, emptyFlag := range []string{
			"--jobid=", "--nodelist=", "--nodefile=", "--exclude=",
			"--time=", "--mem=", "--mem-per-cpu=", "--gres=", "--gpus=", "--gpus-per-node=",
			"--tres-per-task=", "--begin=", "--deadline=", "--licenses=", "--open-mode=",
			"--partition=", "--reservation=",
		} {
			if _, err := parseSrun([]string{emptyFlag, "true"}, nil, "/tmp", now); err == nil {
				t.Errorf("silently ignored empty required-arg option %s", emptyFlag)
			}
		}
	})

	t.Run("step mode ignores job-only flags without error", func(t *testing.T) {
		argv := []string{
			"--jobid=42",
			"-J", "stepname",
			"-N", "1-2",
			"-p", "compute",
			"-A", "acct1",
			"-q", "normal",
			"--reservation=r1",
			"-H",
			"-b", "now+1hour",
			"--deadline=2027-01-01T00:00:00",
			"-L", "foo:1",
			"-d", "afterok:1",
			"--signal=USR1@10",
			"--wckey=wk1",
			"--mail-type=ALL",
			"--mail-user=a@b.com",
			"--exclusive",
			"--external-launcher",
			"hostname",
		}
		p, err := parseSrun(argv, nil, "/tmp", now)
		if err != nil {
			t.Fatalf("step mode parseSrun failed: %v", err)
		}
		if p.opts.JobID == nil || *p.opts.JobID != 42 || p.opts.JobName != "stepname" || p.opts.NodesMin != 1 || !p.opts.ExternalLauncher {
			t.Errorf("unexpected step options: %+v", p.opts)
		}
		if p.opts.Partition != "" || p.opts.Account != "" || p.opts.Qos != "" || p.opts.Hold || p.opts.Exclusive || len(p.opts.Licenses) != 0 || p.opts.DeadlineTime != nil {
			t.Errorf("job-only options leaked into step RunOptions: %+v", p.opts)
		}
		for _, wantFlag := range []string{
			"--nodes=1-2", "--partition", "--account", "--qos", "--reservation",
			"--hold", "--begin", "--deadline", "--licenses", "--dependency",
			"--signal", "--wckey", "--mail-type", "--mail-user", "--exclusive",
		} {
			if !slices.ContainsFunc(p.warnings, func(w string) bool { return strings.Contains(w, wantFlag) }) {
				t.Errorf("step mode missing warning for %s in %v", wantFlag, p.warnings)
			}
		}
	})
}

func TestSrunHelpVersionUsageAndEarlyExits(t *testing.T) {
	now := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)

	helpPlan, err := parseSrun([]string{"-h"}, nil, "/tmp", now)
	if err != nil || !helpPlan.earlyExit {
		t.Fatalf("-h: plan=%+v err=%v", helpPlan, err)
	}
	for _, required := range []string{
		"Allocate resource and run executable interactive",
		"Usage:",
		"  srun [flags] executable",
		"Flags:",
		"-v, --verbose",
		"-V, --version",
		"output version information and exit",
	} {
		if !strings.Contains(helpPlan.earlyOutput, required) {
			t.Errorf("srun -h missing expected help fragment %q\n%s", required, helpPlan.earlyOutput)
		}
	}
	if strings.Contains(helpPlan.earlyOutput, "--config") {
		t.Errorf("standalone srun -h must not expose Crane-only --config:\n%s", helpPlan.earlyOutput)
	}

	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"-V"}, "slurm 26.11.0\n"},
		{[]string{"--usage"}, "Usage: srun"},
		{[]string{"--autocomplete=--cpu"}, "--cpu-bind="},
		{[]string{"--mpi=list"}, "pmix"},
		{[]string{"--gres=help"}, "gres"},
		{[]string{"--gres=list"}, "gres"},
		{[]string{"--runtime=list"}, "runtime"},
		{[]string{"--cpu-bind=help", "true"}, "threads"},
		{[]string{"--cpu-bind=verbose,help", "true"}, "threads"},
		{[]string{"--hint=help", "true"}, "hint"},
		{[]string{"--hint=help", "--cpu-bind=verbose", "true"}, "hint"},
		{[]string{"--hint=help", "--cpu-bind=help", "true"}, "threads"},
		{[]string{"--hint=help", "--gpus=a:b:bad", "true"}, "hint"},
		{[]string{"--mem-bind=verbose,help"}, "Memory bind"},
	} {
		p, err := parseSrun(tc.args, nil, "/tmp", now)
		if err != nil || !p.earlyExit || !strings.Contains(p.earlyOutput, tc.want) {
			t.Errorf("%v: early=%v out=%q err=%v, want %q", tc.args, p.earlyExit, p.earlyOutput, err, tc.want)
		}
	}

	// Slurm src/common/slurm_opt.c:5412: CLI --hint=help overrides env SLURM_CPU_BIND,
	// env SLURM_NSOCKETS_PER_NODE / SLURM_NCORES_PER_SOCKET do not suppress env SLURM_HINT=help
	// (slurm_opt.c:5458-5465), and -Q -v records an error while still exiting 0 for help (opt.c:1027, :1124).
	for _, tc := range []struct {
		name      string
		args      []string
		env       []string
		wantOut   string
		wantError string
	}{
		{
			name:    "CLI --hint=help overrides env SLURM_CPU_BIND",
			args:    []string{"--hint=help", "true"},
			env:     []string{"SLURM_CPU_BIND=threads"},
			wantOut: "hint",
		},
		{
			name:    "env SLURM_HINT=help preserved alongside env SLURM_NSOCKETS_PER_NODE",
			args:    []string{"true"},
			env:     []string{"SLURM_JOB_ID=10", "SLURM_HINT=help", "SLURM_NSOCKETS_PER_NODE=2"},
			wantOut: "hint",
		},
		{
			name:      "-Q -v with --cpu-bind=help emits error and prints binding help",
			args:      []string{"-Q", "-v", "--cpu-bind=help", "true"},
			wantOut:   "threads",
			wantError: "don't specify both --verbose (-v) and --quiet (-Q)",
		},
		{
			name:    "SLURM_STEP_GRES deferred past --cpu-bind=help despite SLURM_GPUS_PER_NODE",
			args:    []string{"--cpu-bind=help", "true"},
			env:     []string{"SLURM_JOB_ID=10", "SLURM_STEP_GRES=gpu:1", "SLURM_GPUS_PER_NODE=2"},
			wantOut: "threads",
		},
		{
			name:    "step CLI -G with non-GPU SLURM_GRES and SLURM_GPUS_PER_NODE allows --cpu-bind=help",
			args:    []string{"-G", "1", "--cpu-bind=help", "true"},
			env:     []string{"SLURM_JOB_ID=10", "SLURM_GRES=fpga:1", "SLURM_GPUS_PER_NODE=2"},
			wantOut: "threads",
		},
		{
			name:    "case-sensitive gres/gpu check allows uppercase --gres=GPU=1 before --cpu-bind=help",
			args:    []string{"--gres=GPU=1", "--gpus-per-node=2", "--cpu-bind=help", "true"},
			wantOut: "threads",
		},
	} {
		p, err := parseSrun(tc.args, tc.env, "/tmp", now)
		if err != nil || !p.earlyExit || !strings.Contains(p.earlyOutput, tc.wantOut) {
			t.Fatalf("%s: early=%v out=%q err=%v, want %q", tc.name, p.earlyExit, p.earlyOutput, err, tc.wantOut)
		}
		if tc.wantError != "" && !slices.ContainsFunc(p.earlyErrors, func(e string) bool { return strings.Contains(e, tc.wantError) }) {
			t.Errorf("%s: missing earlyError %q in %v", tc.name, tc.wantError, p.earlyErrors)
		}
	}

	// An ignored workload --hint (e.g. nomultithread) must preserve effective SLURM_CPU_BIND
	// instead of clearing it and falling back to backend default THREADS.
	pWorkloadHint, err := parseSrun([]string{"--hint=nomultithread", "true"}, []string{"SLURM_CPU_BIND=none"}, "/tmp", now)
	if err != nil || pWorkloadHint.earlyExit || pWorkloadHint.opts.CpuBinding == nil || pWorkloadHint.opts.CpuBinding.Mode != protos.CpuBinding_NONE {
		t.Fatalf("SLURM_CPU_BIND=none --hint=nomultithread: early=%v binding=%v err=%v", pWorkloadHint.earlyExit, pWorkloadHint.opts.CpuBinding, err)
	}
	if !slices.ContainsFunc(pWorkloadHint.warnings, func(w string) bool { return strings.Contains(w, "--hint") }) {
		t.Errorf("SLURM_CPU_BIND=none --hint=nomultithread missing --hint warning: %v", pWorkloadHint.warnings)
	}
	for _, tc := range []struct {
		name string
		args []string
		env  []string
	}{
		{
			name: "CLI --hint=help disabled by CLI --cpu-bind=threads",
			args: []string{"--hint=help", "--cpu-bind=threads", "-v", "true"},
			env:  []string{"SLURM_JOB_ID=10"},
		},
		{
			name: "env SLURM_HINT=help disabled by CLI --cpu-bind=threads",
			args: []string{"--cpu-bind=threads", "true"},
			env:  []string{"SLURM_HINT=help"},
		},
		{
			name: "env SLURM_HINT=help disabled by env SLURM_CPU_BIND=threads",
			args: []string{"true"},
			env:  []string{"SLURM_HINT=help", "SLURM_CPU_BIND=threads"},
		},
	} {
		p, err := parseSrun(tc.args, tc.env, "/tmp", now)
		if err != nil || p.earlyExit || p.opts.CpuBinding == nil || p.opts.CpuBinding.Mode != protos.CpuBinding_THREADS {
			t.Fatalf("%s: early=%v binding=%v err=%v", tc.name, p.earlyExit, p.opts.CpuBinding, err)
		}
		if slices.ContainsFunc(p.warnings, func(w string) bool { return strings.Contains(w, "--hint") }) {
			t.Errorf("%s emitted unexpected --hint warning: %v", tc.name, p.warnings)
		}
	}
}

func TestSrunEnvironmentVariables(t *testing.T) {
	now := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)

	t.Run("standalone job env and CLI override", func(t *testing.T) {
		env := []string{
			"SLURM_ACCOUNT=env_acct",
			"SLURM_PARTITION=env_part",
			"SLURM_NTASKS=4",
			"SLURM_CPUS_PER_TASK=2",
			"SLURM_TIMELIMIT=30",
			"SLURM_MEM_PER_NODE=256",
			"SLURM_WORKING_DIR=/working/cwd",
			"SLURM_REMOTE_CWD=/remote/cwd",
			"SLURM_EXPORT_ENV=A=1",
			"SRUN_EXPORT_ENV=B=2",
			"SLURM_STDERRMODE=old.err",
			"SRUN_ERROR=new.err",
			"SLURM_LABELIO=1",
			"SLURM_UNBUFFEREDIO=1",
			"SLURM_OVERLAP=false",
			"SLURM_OVERCOMMIT=no",
			"SLURM_EXTERNAL_LAUNCHER=",
			"SLURM_EXCLUSIVE= user ",
			"SLURM_HOSTFILE=/tmp/hosts",
			"SLURM_WAIT4SWITCH=60",
			"SRUN_CONTAINER=/opt/img",
		}
		p, err := parseSrun([]string{"-p", "cli_part", "hostname"}, env, "/tmp", now)
		if err != nil {
			t.Fatal(err)
		}
		// SLURM_WORKING_DIR overrides SLURM_REMOTE_CWD per Slurm src/srun/opt.c:638, :663.
		if p.opts.Account != "env_acct" || p.opts.Partition != "cli_part" || p.opts.Ntasks != 4 || p.opts.CpusPerTask != 2 || p.opts.Cwd != "/working/cwd" {
			t.Errorf("env/CLI merge mismatch: %+v", p.opts)
		}
		if p.opts.TimeLimit.GetSeconds() != 1800 {
			t.Errorf("TimeLimit = %v, want 1800s", p.opts.TimeLimit)
		}
		if p.opts.MemPerNode == nil || *p.opts.MemPerNode != 256*(1<<20) {
			t.Errorf("MemPerNode = %v, want 256MiB", p.opts.MemPerNode)
		}
		if p.opts.Err != "new.err" || p.opts.PrebuiltEnv["B"] != "2" || p.opts.ExternalLauncher {
			t.Errorf("SRUN_* / launcher env mismatch: err=%q env=%v ext=%v", p.opts.Err, p.opts.PrebuiltEnv, p.opts.ExternalLauncher)
		}
		for _, wantWarn := range []string{"--label", "--unbuffered", "--container", "--switches", "SLURM_HOSTFILE", "--exclusive="} {
			if !slices.ContainsFunc(p.warnings, func(w string) bool { return strings.Contains(w, wantWarn) }) {
				t.Errorf("expected warning for %s, got %v", wantWarn, p.warnings)
			}
		}
		for _, forbid := range []string{"--overlap", "--overcommit", "--external-launcher"} {
			if slices.ContainsFunc(p.warnings, func(w string) bool { return strings.Contains(w, forbid) }) {
				t.Errorf("falsy env var triggered unexpected warning %s in %v", forbid, p.warnings)
			}
		}
	})

	t.Run("SLURM_JOB_ID without CRANE_JOB_ID enters step mode", func(t *testing.T) {
		p, err := parseSrun([]string{"hostname"}, []string{"SLURM_JOB_ID=77", "SLURM_NTASKS=2"}, "/tmp", now)
		if err != nil {
			t.Fatal(err)
		}
		if p.opts.JobID == nil || *p.opts.JobID != 77 || p.opts.Ntasks != 2 {
			t.Fatalf("JobID=%v Ntasks=%d", p.opts.JobID, p.opts.Ntasks)
		}
	})

	t.Run("inside Crane job honors SLURM_CPUS_PER_TASK and salloc env while isolating cross-jobid", func(t *testing.T) {
		// Batch job: matching CRANE_* vars are present, so unchanged SLURM_WORKING_DIR/JOB_NAME/MEM_PER_NODE
		// are skipped, while SLURM_CPUS_PER_TASK and explicit user SLURM_NTASKS overrides apply.
		batchEnv := []string{
			"CRANE_JOB_ID=42",
			"CRANE_JOB_NAME=parent_batch",
			"CRANE_WORKING_DIR=/parent/dir",
			"CRANE_NTASKS=4",
			"CRANE_MEM_PER_NODE=1024M",
			"SLURM_JOB_ID=42",
			"SLURM_JOB_NAME=parent_batch",
			"SLURM_WORKING_DIR=/parent/dir",
			"SLURM_NTASKS=2",
			"SLURM_MEM_PER_NODE=1024",
			"SLURM_CPUS_PER_TASK=4",
			"SLURM_EXTERNAL_LAUNCHER=1",
			"SLURM_STEP_GRES=gres/gpu:2",
		}
		p, err := parseSrun([]string{"--mem-per-cpu=64M", "hostname"}, batchEnv, "/child/dir", now)
		if err != nil {
			t.Fatal(err)
		}
		if p.opts.Cwd != "" || p.opts.JobName != "" || p.opts.MemPerNode != nil || p.opts.MemPerCpu == nil || !p.opts.CpusPerTaskSet || p.opts.CpusPerTask != 4 || !p.opts.NtasksSet || p.opts.Ntasks != 2 {
			t.Fatalf("nested batch srun env mismatch: cwd=%q name=%q mem=%v memPerCpu=%v cpt=%v(%v) ntasks=%d(%v)",
				p.opts.Cwd, p.opts.JobName, p.opts.MemPerNode, p.opts.MemPerCpu, p.opts.CpusPerTask, p.opts.CpusPerTaskSet, p.opts.Ntasks, p.opts.NtasksSet)
		}
		if p.opts.Gres == nil || p.opts.Gres.NameGresMap["gpu"].Total != 2 {
			t.Fatalf("SLURM_STEP_GRES=gres/gpu:2 not applied: gres=%v", p.opts.Gres)
		}

		// User overriding SLURM_JOB_NAME / SLURM_WORKING_DIR inside a batch job takes effect.
		pRenamed, err := parseSrun([]string{"hostname"}, []string{
			"CRANE_JOB_ID=42",
			"CRANE_JOB_NAME=parent",
			"SLURM_JOB_NAME=renamed",
			"CRANE_WORKING_DIR=/parent",
			"SLURM_WORKING_DIR=/override",
			"SLURM_STEP_GRES=none",
			"SLURM_GPUS_PER_NODE=2",
		}, "/child/dir", now)
		if err != nil {
			t.Fatal(err)
		}
		if pRenamed.opts.JobName != "renamed" || pRenamed.opts.Cwd != "/override" || pRenamed.opts.Gres != nil {
			t.Fatalf("batch override / SLURM_STEP_GRES=none mismatch: name=%q cwd=%q gres=%v", pRenamed.opts.JobName, pRenamed.opts.Cwd, pRenamed.opts.Gres)
		}

		// Interactive allocation (calloc/salloc): only CRANE_JOB_ID is set, so user SLURM_* vars apply.
		sallocEnv := []string{"CRANE_JOB_ID=42", "SLURM_NTASKS=4", "SLURM_CPUS_PER_TASK=2", "SLURM_JOB_NAME=my_step", "SLURM_WORKING_DIR=/tmp/work"}
		pAlloc, err := parseSrun([]string{"hostname"}, sallocEnv, "/child/dir", now)
		if err != nil {
			t.Fatal(err)
		}
		if !pAlloc.opts.NtasksSet || pAlloc.opts.Ntasks != 4 || !pAlloc.opts.CpusPerTaskSet || pAlloc.opts.CpusPerTask != 2 || pAlloc.opts.JobName != "my_step" || pAlloc.opts.Cwd != "/tmp/work" {
			t.Fatalf("salloc SLURM_* env ignored: ntasks=%d(%v) cpt=%v(%v) name=%q cwd=%q",
				pAlloc.opts.Ntasks, pAlloc.opts.NtasksSet, pAlloc.opts.CpusPerTask, pAlloc.opts.CpusPerTaskSet, pAlloc.opts.JobName, pAlloc.opts.Cwd)
		}

		// Explicit --external-launcher=0 disables inherited SLURM_EXTERNAL_LAUNCHER=1.
		pDisableExt, err := parseSrun([]string{"--external-launcher=0", "hostname"}, batchEnv, "/child/dir", now)
		if err != nil {
			t.Fatal(err)
		}
		if !pDisableExt.opts.ExternalLauncherSet || pDisableExt.opts.ExternalLauncher {
			t.Fatalf("--external-launcher=0 failed to record explicit disable: set=%v val=%v", pDisableExt.opts.ExternalLauncherSet, pDisableExt.opts.ExternalLauncher)
		}

		// Cross-job --jobid=99 inside CRANE_JOB_ID=42 or SLURM_JOB_ID=42 must not inherit job 42's allocation or step GRES vars.
		crossEnv := append(slices.Clone(batchEnv), "SLURM_MEM_PER_CPU=256", "SLURM_GPUS_PER_NODE=2")
		pCross, err := parseSrun([]string{"--jobid=99", "hostname"}, crossEnv, "/child/dir", now)
		if err != nil {
			t.Fatal(err)
		}
		if pCross.opts.CpusPerTaskSet || pCross.opts.ExternalLauncher || pCross.opts.Cwd != "" || pCross.opts.JobName != "" || pCross.opts.MemPerCpu != nil || pCross.opts.Gres != nil {
			t.Fatalf("cross-job --jobid=99 leaked parent job 42 env: %+v", pCross.opts)
		}
		pSlurmCross, err := parseSrun([]string{"--jobid=99", "hostname"}, []string{"SLURM_JOB_ID=42", "SLURM_MEM_PER_CPU=256", "SLURM_GPUS_PER_NODE=2", "SLURM_STEP_GRES=gres/gpu:2"}, "/child/dir", now)
		if err != nil {
			t.Fatal(err)
		}
		if pSlurmCross.opts.MemPerCpu != nil || pSlurmCross.opts.Gres != nil {
			t.Fatalf("Slurm-only cross-job --jobid=99 leaked job 42 env: mem=%v gres=%v", pSlurmCross.opts.MemPerCpu, pSlurmCross.opts.Gres)
		}
		// Numeric job ID comparison: SLURM_JOB_ID=0010 matches --jobid=10 and keeps allocation memory.
		pPaddedSame, err := parseSrun([]string{"--jobid=10", "hostname"}, []string{"SLURM_JOB_ID=0010", "SLURM_MEM_PER_CPU=256"}, "/child/dir", now)
		if err != nil {
			t.Fatal(err)
		}
		if pPaddedSame.opts.MemPerCpu == nil || *pPaddedSame.opts.MemPerCpu != 256*(1<<20) {
			t.Fatalf("SLURM_JOB_ID=0010 --jobid=10 dropped memory: memPerCpu=%v", pPaddedSame.opts.MemPerCpu)
		}
	})
}

type srunStreamScenario struct {
	stdout           string
	taskExits        []*protos.StreamCrunReply_TaskExitStatusReply
	completionStatus *protos.JobStatus
}

type srunCaptureServer struct {
	protos.UnimplementedCraneForeDServer
	requests chan *protos.StreamCrunRequest
	mu       sync.Mutex
	scenario *srunStreamScenario
}

func (s *srunCaptureServer) setScenario(sc *srunStreamScenario) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.scenario = sc
}

func (s *srunCaptureServer) CrunStream(stream protos.CraneForeD_CrunStreamServer) error {
	req, err := stream.Recv()
	if err != nil {
		return err
	}
	select {
	case s.requests <- req:
	case <-stream.Context().Done():
		return stream.Context().Err()
	}
	s.mu.Lock()
	sc := s.scenario
	s.mu.Unlock()
	if sc == nil {
		return stream.Send(&protos.StreamCrunReply{
			Type: protos.StreamCrunReply_STEP_ID_REPLY,
			Payload: &protos.StreamCrunReply_PayloadStepIdReply{
				PayloadStepIdReply: &protos.StreamCrunReply_StepIdReply{
					Ok:            false,
					FailureReason: "captured srun request",
				},
			},
		})
	}
	setupReplies := []*protos.StreamCrunReply{
		{
			Type: protos.StreamCrunReply_STEP_ID_REPLY,
			Payload: &protos.StreamCrunReply_PayloadStepIdReply{
				PayloadStepIdReply: &protos.StreamCrunReply_StepIdReply{
					Ok:     true,
					JobId:  100,
					StepId: 0,
				},
			},
		},
		{
			Type: protos.StreamCrunReply_STEP_RES_ALLOC_REPLY,
			Payload: &protos.StreamCrunReply_PayloadStepAllocReply{
				PayloadStepAllocReply: &protos.StreamCrunReply_StepResAllocatedReply{
					Ok:                   true,
					AllocatedCranedRegex: "cn01",
					NtasksTotal:          2,
				},
			},
		},
		{
			Type: protos.StreamCrunReply_TASK_IO_FORWARD_READY,
			Payload: &protos.StreamCrunReply_PayloadTaskIoForwardReadyReply{
				PayloadTaskIoForwardReadyReply: &protos.StreamCrunReply_TaskIOForwardReadyReply{
					Ok: true,
				},
			},
		},
	}
	for _, reply := range setupReplies {
		if err := stream.Send(reply); err != nil {
			return err
		}
	}
	// Wait for crun's stdin EOF (from /dev/null) after TASK_IO_FORWARD_READY so
	// forwardLocalRequests finishes before we deliver completion ACK and close
	// the stream. The subprocess timeout bounds this wait.
	for {
		inReq, err := stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return err
		}
		if inReq.Type == protos.StreamCrunRequest_TASK_IO_FORWARD &&
			inReq.GetPayloadTaskIoForwardReq().GetEof() {
			break
		}
	}
	var finishReplies []*protos.StreamCrunReply
	if sc.stdout != "" {
		finishReplies = append(finishReplies, &protos.StreamCrunReply{
			Type: protos.StreamCrunReply_TASK_IO_FORWARD,
			Payload: &protos.StreamCrunReply_PayloadTaskIoForwardReply{
				PayloadTaskIoForwardReply: &protos.StreamCrunReply_TaskIOForwardReply{
					Msg: []byte(sc.stdout),
				},
			},
		})
	}
	for _, exit := range sc.taskExits {
		finishReplies = append(finishReplies, &protos.StreamCrunReply{
			Type: protos.StreamCrunReply_TASK_EXIT_STATUS,
			Payload: &protos.StreamCrunReply_PayloadTaskExitStatusReply{
				PayloadTaskExitStatusReply: exit,
			},
		})
	}
	status := protos.JobStatus_Completed
	if sc.completionStatus != nil {
		status = *sc.completionStatus
	}
	finishReplies = append(finishReplies, &protos.StreamCrunReply{
		Type: protos.StreamCrunReply_STEP_COMPLETION_ACK_REPLY,
		Payload: &protos.StreamCrunReply_PayloadStepCompletionAckReply{
			PayloadStepCompletionAckReply: &protos.StreamCrunReply_StepCompletionAckReply{
				Ok:     true,
				Status: &status,
			},
		},
	})
	for _, reply := range finishReplies {
		if err := stream.Send(reply); err != nil {
			return err
		}
	}
	return nil
}

func TestSrunCommandProcess(t *testing.T) {
	separator := slices.Index(os.Args, "--")
	if separator < 0 {
		return
	}
	argv := os.Args[separator+1:]
	if len(argv) == 0 {
		t.Fatal("missing srun argv")
	}
	configPath := os.Getenv("CRANE_TEST_SRUN_CONFIG")
	if configPath == "" {
		configPath = utils.DefaultConfigPath
	}
	os.Exit(runWithConfig(configPath, argv))
}

func TestSrunEndToEndSubmission(t *testing.T) {
	dir := t.TempDir()
	sockPath := filepath.Join(dir, "cfored.sock")
	listener, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatal(err)
	}
	capture := &srunCaptureServer{requests: make(chan *protos.StreamCrunRequest, 4)}
	server := grpc.NewServer()
	protos.RegisterCraneForeDServer(server, capture)
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		if err := <-serveDone; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("serve test cfored: %v", err)
		}
	})

	configPath := filepath.Join(dir, "config.yaml")
	config := fmt.Sprintf("CraneBaseDir: %q\nCranedCforedSockPath: cfored.sock\nCraneCtldForInternalListenPort: 10013\n", dir)
	if err := os.WriteFile(configPath, []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}

	runSrunSubprocess := func(t *testing.T, extraEnv []string, srunArgs ...string) (*protos.StreamCrunRequest, string, string, int) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		args := append([]string{"-test.run=^TestSrunCommandProcess$", "--", "srun"}, srunArgs...)
		cmd := exec.CommandContext(ctx, executable, args...)
		for _, kv := range os.Environ() {
			key, _, _ := strings.Cut(kv, "=")
			lowerKey := strings.ToLower(key)
			if strings.HasPrefix(key, "CRANE_") || strings.HasPrefix(key, "SLURM_") || strings.HasPrefix(key, "SRUN_") ||
				lowerKey == "http_proxy" || lowerKey == "https_proxy" || lowerKey == "all_proxy" {
				continue
			}
			cmd.Env = append(cmd.Env, kv)
		}
		hasCfgOverride := slices.ContainsFunc(extraEnv, func(kv string) bool {
			return strings.HasPrefix(kv, "CRANE_TEST_SRUN_CONFIG=")
		})
		if !hasCfgOverride {
			cmd.Env = append(cmd.Env, "CRANE_TEST_SRUN_CONFIG="+configPath)
		}
		cmd.Env = append(cmd.Env, extraEnv...)
		var stdout, stderr bytes.Buffer
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		err := cmd.Run()
		code := 0
		if err != nil {
			if exitErr, ok := errors.AsType[*exec.ExitError](err); ok {
				code = exitErr.ExitCode()
			} else {
				t.Fatalf("exec srun failed: %v", err)
			}
		}
		var req *protos.StreamCrunRequest
		select {
		case req = <-capture.requests:
		default:
		}
		return req, stdout.String(), stderr.String(), code
	}

	t.Run("standalone job with mixed supported, partial, and unsupported options", func(t *testing.T) {
		req, stdout, stderr, code := runSrunSubprocess(t, nil,
			"-p", "p1,p2",
			"-N", "1",
			"-n", "2",
			"-G", "a100:1",
			"-t", "0:05",
			"--error=job.err",
			"--open-mode=truncate",
			"--mpi=pmix_v4",
			"--cpu-bind=verbose",
			"-l", "-s", "-E", "--constraint=gpu", "--distribution=cyclic",
			"echo", "hello", "-s",
		)
		if code != 1 || stdout != "" || !strings.Contains(stderr, "captured srun request") {
			t.Fatalf("unexpected exit=%d stdout=%q stderr:\n%s", code, stdout, stderr)
		}
		if strings.Contains(stderr, "srun: error: \n") || strings.HasSuffix(strings.TrimRight(stderr, "\n"), "srun: error:") {
			t.Errorf("unexpected empty srun: error: line in stderr:\n%s", stderr)
		}
		if req == nil || req.Type != protos.StreamCrunRequest_JOB_REQUEST {
			t.Fatalf("expected JOB_REQUEST, got %v", req)
		}
		job := req.GetPayloadJobReq().GetJob()
		if job.PartitionName != "p1" || job.NodeNumMin != 1 || job.Ntasks != 2 || job.TimeLimit.GetSeconds() != 60 {
			t.Errorf("job fields mismatch: part=%q nodes=%d ntasks=%d time=%d", job.PartitionName, job.NodeNumMin, job.Ntasks, job.TimeLimit.GetSeconds())
		}
		if job.IoMeta.ErrorFilePattern != "job.err" || job.IoMeta.OpenModeAppend == nil || *job.IoMeta.OpenModeAppend {
			t.Errorf("IoMeta mismatch (want explicit OpenModeAppend=false): %v", job.IoMeta)
		}
		if job.GetInteractiveMeta().GetMpi() != "pmix" {
			t.Errorf("MPI = %q, want pmix", job.GetInteractiveMeta().GetMpi())
		}
		if job.CpuBinding == nil || job.CpuBinding.Mode != protos.CpuBinding_THREADS || !job.CpuBinding.Verbose {
			t.Errorf("CpuBinding = %v, want THREADS+verbose", job.CpuBinding)
		}
		if job.GresPerNode == nil || job.GresPerNode.NameGresMap["gpu"].Specified["a100"] != 1 {
			t.Errorf("GresPerNode = %v", job.GresPerNode)
		}
		if job.CmdLine != "echo hello -s" {
			t.Errorf("CmdLine = %q, want %q", job.CmdLine, "echo hello -s")
		}
		for _, w := range []string{"--label", "--oversubscribe", "--preserve-env", "--constraint", "--distribution"} {
			if !strings.Contains(stderr, w) {
				t.Errorf("missing warning %q in stderr:\n%s", w, stderr)
			}
		}
	})

	t.Run("step mode via --jobid overrides CRANE_JOB_ID cleanly", func(t *testing.T) {
		req, stdout, stderr, code := runSrunSubprocess(t,
			[]string{"CRANE_JOB_ID=10", "CRANE_MEM_PER_NODE=2048M", "CRANE_NTASKS=8"},
			"--jobid=42",
			"-J", "substep",
			"-p", "ignored_part",
			"--licenses=foo",
			"--deadline=2027-01-01T00:00:00",
			"--exclusive",
			"--error=step.err",
			"hostname",
		)
		if code != 1 || stdout != "" || !strings.Contains(stderr, "captured srun request") {
			t.Fatalf("unexpected exit=%d stdout=%q stderr:\n%s", code, stdout, stderr)
		}
		if strings.Contains(stderr, "srun: error: \n") || strings.HasSuffix(strings.TrimRight(stderr, "\n"), "srun: error:") {
			t.Errorf("unexpected empty srun: error: line in stderr:\n%s", stderr)
		}
		if req == nil || req.Type != protos.StreamCrunRequest_STEP_REQUEST {
			t.Fatalf("expected STEP_REQUEST, got %v", req)
		}
		step := req.GetPayloadStepReq().GetStep()
		if step.JobId != 42 || step.Name != "substep" || step.IoMeta.ErrorFilePattern != "step.err" {
			t.Errorf("step fields mismatch: jobId=%d name=%q err=%q", step.JobId, step.Name, step.IoMeta.ErrorFilePattern)
		}
		if step.MemPerNode != nil || step.Ntasks != 1 {
			t.Errorf("leaked parent job 10 env into --jobid=42: mem=%v ntasks=%d", step.MemPerNode, step.Ntasks)
		}
	})

	t.Run("cross-layer step inheritance, workload hint wire preservation, and step GRES passthrough", func(t *testing.T) {
		// CLI ordinary --hint + --cpu-bind=none preserves wire CpuBinding_NONE and emits --hint warning on stderr.
		cliHintReq, cliHintOut, cliHintErr, cliHintCode := runSrunSubprocess(t, nil,
			"--hint=nomultithread", "--cpu-bind=none", "true",
		)
		if cliHintCode != 1 || cliHintOut != "" || cliHintReq == nil {
			t.Fatalf("CLI --hint=nomultithread --cpu-bind=none failed: code=%d stdout=%q stderr=%q", cliHintCode, cliHintOut, cliHintErr)
		}
		if cliBind := cliHintReq.GetPayloadJobReq().GetJob().GetCpuBinding(); cliBind == nil || cliBind.Mode != protos.CpuBinding_NONE {
			t.Fatalf("CLI --hint=nomultithread --cpu-bind=none mutated CpuBinding: %v", cliBind)
		}
		if !strings.Contains(cliHintErr, "--hint") {
			t.Errorf("CLI --hint=nomultithread --cpu-bind=none missing --hint warning in stderr:\n%s", cliHintErr)
		}

		// Mirrored CRANE_* + SLURM_* allocation env exercises real srun -> crun step inheritance.
		stepReq, stepOut, stepErr, stepCode := runSrunSubprocess(t,
			[]string{
				"CRANE_JOB_ID=10", "CRANE_JOB_NUM_NODES=2", "CRANE_NTASKS=3",
				"SLURM_JOB_ID=10", "SLURM_JOB_NUM_NODES=2", "SLURM_NTASKS=3",
			},
			"-w", "cn1,cn2", "--ntasks-per-node=2", "true",
		)
		if stepCode != 1 || stepOut != "" || stepReq == nil {
			t.Fatalf("mirrored CRANE_*/SLURM_* step wire check failed: code=%d stdout=%q stderr=%q", stepCode, stepOut, stepErr)
		}
		step := stepReq.GetPayloadStepReq().GetStep()
		if step.NodeNum != 2 || step.Ntasks != 3 || step.NtasksPerNode != 2 || step.Nodelist != "cn1,cn2" {
			t.Errorf("mirrored step wire layout mismatch: nodes=%d ntasks=%d tpn=%d nodelist=%q", step.NodeNum, step.Ntasks, step.NtasksPerNode, step.Nodelist)
		}

		// Step-mode GresPerNode passthrough from merged SLURM_STEP_GRES + --gpus-per-node.
		gresReq, gresOut, gresErr, gresCode := runSrunSubprocess(t,
			[]string{"SLURM_JOB_ID=10", "SLURM_STEP_GRES=gres/gpu:h100:1"},
			"--gpus-per-node=a100:2", "true",
		)
		if gresCode != 1 || gresOut != "" || gresReq == nil || gresReq.Type != protos.StreamCrunRequest_STEP_REQUEST {
			t.Fatalf("step GRES wire check failed: code=%d stdout=%q req=%v stderr=%q", gresCode, gresOut, gresReq, gresErr)
		}
		if gpu := gresReq.GetPayloadStepReq().GetStep().GetGresPerNode().GetNameGresMap()["gpu"]; gpu == nil || gpu.Total != 3 || gpu.Specified["a100"] != 2 || gpu.Specified["h100"] != 1 {
			t.Errorf("step GRES wire gpu = %v, want total=3 a100=2 h100=1", gpu)
		}

		// Explicit --external-launcher=0 overrides inherited SLURM_EXTERNAL_LAUNCHER=1 on the wire.
		extOffReq, extOffOut, extOffErr, extOffCode := runSrunSubprocess(t,
			[]string{"CRANE_JOB_ID=10", "SLURM_JOB_ID=10", "SLURM_EXTERNAL_LAUNCHER=1"},
			"--external-launcher=0", "true",
		)
		if extOffCode != 1 || extOffOut != "" || extOffReq == nil || extOffReq.Type != protos.StreamCrunRequest_STEP_REQUEST {
			t.Fatalf("--external-launcher=0 wire check failed: code=%d stdout=%q req=%v stderr=%q", extOffCode, extOffOut, extOffReq, extOffErr)
		}
		if extOffReq.GetPayloadStepReq().GetStep().GetExternalLauncher() {
			t.Errorf("--external-launcher=0 leaked ExternalLauncher=true on wire")
		}
	})

	t.Run("successful stream keeps stdout pure and propagates aggregated task and OOM exit status", func(t *testing.T) {
		defer capture.setScenario(nil)

		// Clean workload stdout: zero client progress messages on stdout or stderr.
		capture.setScenario(&srunStreamScenario{stdout: "PAYLOAD\n"})
		req, stdout, stderr, code := runSrunSubprocess(t, nil, "printf", "PAYLOAD\\n")
		if code != 0 || req == nil || stdout != "PAYLOAD\n" || stderr != "" {
			t.Fatalf("clean stream: code=%d req=%v stdout=%q stderr=%q", code, req, stdout, stderr)
		}

		// Local output open failure (directory path) cancels cleanly without deadlock and maps to SLURM_EXIT_ERROR.
		unwritableDir := t.TempDir()
		capture.setScenario(&srunStreamScenario{stdout: strings.Repeat("PAYLOAD\n", 4)})
		_, ioOut, ioErr, ioCode := runSrunSubprocess(t, []string{"SLURM_EXIT_ERROR=7"}, "-o", unwritableDir, "true")
		if ioCode != 7 || ioOut != "" || !strings.Contains(ioErr, "Failed to open file") {
			t.Fatalf("unwritable -o dir with SLURM_EXIT_ERROR=7: code=%d stdout=%q stderr=%q", ioCode, ioOut, ioErr)
		}

		// Exhaustive exit-order permutations are unit-tested in internal/crun;
		// subprocess cases verify end-to-end stream propagation and OOM precedence.
		oomStatus := protos.JobStatus_OutOfMemory
		for _, tc := range []struct {
			name             string
			env              []string
			exits            []*protos.StreamCrunReply_TaskExitStatusReply
			completionStatus *protos.JobStatus
			want             int
			wantStderrSubstr string
		}{
			{
				name: "signaled 137 takes precedence over ordinary 200",
				exits: []*protos.StreamCrunReply_TaskExitStatusReply{
					{TaskId: 0, ExitCode: 200, Signaled: false},
					{TaskId: 1, ExitCode: 137, Signaled: true},
				},
				want: 137,
			},
			{
				name: "OOM after signaled 137 overrides to 1 even with SLURM_EXIT_ERROR",
				env:  []string{"SLURM_EXIT_ERROR=7"},
				exits: []*protos.StreamCrunReply_TaskExitStatusReply{
					{TaskId: 0, ExitCode: 137, Signaled: true},
				},
				completionStatus: &oomStatus,
				want:             1,
				wantStderrSubstr: "Out Of Memory",
			},
		} {
			capture.setScenario(&srunStreamScenario{
				stdout:           "PAYLOAD\n",
				taskExits:        tc.exits,
				completionStatus: tc.completionStatus,
			})
			_, out, errOut, rc := runSrunSubprocess(t, tc.env, "-n", "2", "true")
			if rc != tc.want || out != "PAYLOAD\n" || (tc.wantStderrSubstr != "" && !strings.Contains(errOut, tc.wantStderrSubstr)) {
				t.Errorf("%s: code=%d stdout=%q stderr=%q, want code=%d stdout=%q stderrSubstr=%q",
					tc.name, rc, out, errOut, tc.want, "PAYLOAD\n", tc.wantStderrSubstr)
			}
		}
	})

	t.Run("standalone CLI contract: version, getopt 255, deferred help, config/validation errors, SLURM_EXIT_ERROR, non-TTY pty", func(t *testing.T) {
		req, stdout, stderr, code := runSrunSubprocess(t, nil, "--version")
		if code != 0 || req != nil || stdout != "slurm 26.11.0\n" || stderr != "" {
			t.Fatalf("--version: code=%d req=%v stdout=%q stderr=%q", code, req, stdout, stderr)
		}

		// Unknown options (including Crane-only --config) exit 255 with Try --help on stderr.
		for _, badFlag := range [][]string{{"--bogus"}, {"--config", configPath, "true"}} {
			req, stdout, stderr, code = runSrunSubprocess(t, nil, badFlag...)
			if code != 255 || req != nil || stdout != "" || !strings.Contains(stderr, `Try "srun --help" for more information`) {
				t.Fatalf("%v: code=%d req=%v stdout=%q stderr=%q", badFlag, code, req, stdout, stderr)
			}
		}

		// Deferred help emits stdout help, stderr early diagnostic, exit 0, and zero RPC.
		req, stdout, stderr, code = runSrunSubprocess(t, nil, "-Q", "-v", "--cpu-bind=help", "true")
		if code != 0 || req != nil || !strings.Contains(stdout, "threads") || !strings.Contains(stderr, "don't specify both --verbose (-v) and --quiet (-Q)") {
			t.Fatalf("-Q -v --cpu-bind=help: code=%d req=%v stdout=%q stderr=%q", code, req, stdout, stderr)
		}

		// --test-only with an executable warns on stderr, exits 0, and sends zero RPC.
		req, stdout, stderr, code = runSrunSubprocess(t, nil, "--test-only", "echo", "hi")
		if code != 0 || req != nil || stdout != "" || !strings.Contains(stderr, "--test-only") {
			t.Fatalf("--test-only echo hi: code=%d req=%v stdout=%q stderr=%q", code, req, stdout, stderr)
		}

		// Pre-RPC parseSrun validation failure exits 1 with srun: error: on stderr and zero RPC.
		req, stdout, stderr, code = runSrunSubprocess(t, []string{"SLURM_GRES=gpu:1"}, "--gpus-per-node=2", "true")
		if code != 1 || req != nil || stdout != "" || !strings.Contains(stderr, "mutually exclusive") {
			t.Fatalf("pre-RPC conflict: code=%d req=%v stdout=%q stderr=%q", code, req, stdout, stderr)
		}

		// Config failure obeys SLURM_EXIT_ERROR instead of calling os.Exit(2).
		malformedCfg := filepath.Join(dir, "bad.yaml")
		if err := os.WriteFile(malformedCfg, []byte(":\n\t[broken"), 0600); err != nil {
			t.Fatal(err)
		}
		req, stdout, stderr, code = runSrunSubprocess(t, []string{"CRANE_TEST_SRUN_CONFIG=" + malformedCfg, "SLURM_EXIT_ERROR=7"}, "hostname")
		if code != 7 || req != nil || stdout != "" || !strings.Contains(stderr, "srun: error:") {
			t.Fatalf("malformed config with SLURM_EXIT_ERROR=7: code=%d req=%v stdout=%q stderr=%q", code, req, stdout, stderr)
		}

		// Validation errors from crun use srun error prefix on stderr and exit 1; runtime failure respects SLURM_EXIT_ERROR.
		req, stdout, stderr, code = runSrunSubprocess(t, nil, "-N", "2", "-n", "4", "--ntasks-per-node=1", "hostname")
		if code != 1 || req != nil || stdout != "" || !strings.Contains(stderr, "srun: error:") || strings.Contains(stderr, "cwrapper: error:") {
			t.Fatalf("validation error: code=%d req=%v stdout=%q stderr=%q", code, req, stdout, stderr)
		}
		req, stdout, stderr, code = runSrunSubprocess(t, []string{"SLURM_EXIT_ERROR=7"}, "hostname")
		if code != 7 || req == nil || stdout != "" || !strings.Contains(stderr, "captured srun request") {
			t.Fatalf("SLURM_EXIT_ERROR=7: code=%d req=%v stdout=%q stderr=%q", code, req, stdout, stderr)
		}

		// With non-terminal stdin (/dev/null), --pty=4 must warn on stderr and omit PTY.
		req, stdout, stderr, code = runSrunSubprocess(t, nil, "--pty=4", "hostname")
		if code != 1 || stdout != "" || req == nil || req.GetPayloadJobReq().GetJob().GetInteractiveMeta().GetPty() {
			t.Fatalf("--pty=4 with non-TTY stdin: code=%d stdout=%q req=%v stderr=\n%s", code, stdout, req, stderr)
		}
		if !strings.Contains(stderr, "--pty=4") {
			t.Errorf("missing --pty=4 warning in stderr:\n%s", stderr)
		}
	})
}
