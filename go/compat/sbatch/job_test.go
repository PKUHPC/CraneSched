// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package sbatch

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	pb "github.com/PKUHPC/CraneSched/go/generated/protos"
	"github.com/PKUHPC/CraneSched/go/internal/util"
)

func TestSharedGresRequestsUsePublicSemantics(t *testing.T) {
	for _, tc := range []struct {
		options        options
		count          uint64
		empty, invalid bool
	}{
		{options{"gres": "shard"}, 1, false, false},
		{options{"gres": "shard:a100:1KiB"}, 1024, false, false},
		{options{"gres": "shard:4,shard:2"}, 2, false, false},
		{options{"gres": "none"}, 0, true, false},
		{options{"gres": "shard:0"}, 0, true, false},
		{options{"gres": "shard:4", "gpus-per-node": "1"}, 0, false, true},
		{options{"gres": "shard:4", "gpus": "1"}, 0, false, true},
		{options{"gres": "shard:4,gpu:1"}, 0, false, true},
		{options{"gres": "shard:a100:4,shard:2"}, 0, false, true},
		{options{"gres": ""}, 0, false, true},
		{options{"gpus-per-node": ""}, 0, false, true},
	} {
		job := &pb.JobToCtld{NodeNumMin: 1, NodeNumMax: 1}
		err := setGres(job, tc.options)
		if tc.invalid {
			if err == nil {
				t.Fatalf("accepted %v", tc.options)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if job.GresPerNode == nil || job.GresPerNode.GetNameGresMap()["shard"].GetTotal() != tc.count || (tc.empty && len(job.GresPerNode.NameGresMap) != 0) {
			t.Fatalf("%v => %v", tc.options, job.GresPerNode)
		}
	}
}

func TestMixedResourceRequest(t *testing.T) {
	o := options{"gpus": "a100:2", "gres": "fpga:1", "nodes": "1"}
	job, err := buildJob(script{name: "gpu", body: "#!/bin/sh\n:\n"}, o, map[string]string{}, t.TempDir(), []string{"sbatch"})
	if err != nil {
		t.Fatal(err)
	}
	devices := job.GresPerNode.NameGresMap
	if devices["gpu"].GetSpecified()["a100"] != 2 || devices["fpga"].GetTotal() != 1 {
		t.Fatalf("resources=%v", devices)
	}
	o["nodes"] = "2"
	if _, err := buildJob(script{name: "gpu"}, o, map[string]string{}, t.TempDir(), nil); err == nil {
		t.Fatal("per-job count was multiplied across nodes")
	}
}

func TestArrayListPreservesMembership(t *testing.T) {
	for _, tc := range []struct {
		input                     string
		start, end, stride, limit uint32
	}{
		{"5,1,3,3%2", 1, 5, 2, 2}, {"2-4,0,1%1", 0, 4, 0, 1}, {"7,7", 7, 7, 0, 0}, {"1,,2", 1, 2, 0, 0},
	} {
		a, err := batchArray(tc.input)
		if err != nil || a.GetStart() != tc.start || a.GetEnd() != tc.end || a.GetStride() != tc.stride || a.GetMaxConcurrent() != tc.limit {
			t.Errorf("%s gave %v, %v", tc.input, a, err)
		}
	}
	for _, v := range []string{"1,2,5", ",,", "1-10001,2", "1,2%"} {
		if _, err := batchArray(v); err == nil {
			t.Errorf("accepted %q", v)
		}
	}
	repeated := strings.Repeat("1-10000,", 2000) + "1-10000"
	if a, err := batchArray(repeated); err != nil || a.GetStart() != 1 || a.GetEnd() != 10000 || a.GetStride() != 0 {
		t.Fatalf("repeated ranges gave %v, %v", a, err)
	}
}

func TestBatchPathKeepsEscapedTokens(t *testing.T) {
	got, err := batchPath("%%S-%J-%s-%1000j-%03b-%r", "/work")
	if err != nil || got != "%%S-%j-batch-%10j-%3b-%r" {
		t.Fatalf("path=%q error=%v", got, err)
	}
	if abs, err := batchPath("/logs/%J.out", "/work"); err != nil || abs != "/logs/%j.out" {
		t.Fatalf("abs path=%q error=%v", abs, err)
	}
	if lit, err := batchPath("\\%j.out", "/work/run%j"); err != nil || lit != "/work/run%j/\\%j.out" {
		t.Fatalf("literal path=%q error=%v", lit, err)
	}
	if escAbs, err := batchPath("/logs/alias/\\%x/../out", "/work"); err != nil || escAbs != "/logs/alias/\\%x/../out" {
		t.Fatalf("escaped abs parent path=%q error=%v", escAbs, err)
	}
	if escRel, err := batchPath("\\%x/../out", "/work"); err != nil || escRel != "/work/\\%x/../out" {
		t.Fatalf("escaped rel parent path=%q error=%v", escRel, err)
	}
	if escRoot, err := batchPath("\\%j.out", "/"); err != nil || escRoot != "/\\%j.out" {
		t.Fatalf("escaped root cwd path=%q error=%v", escRoot, err)
	}
	if relDotDot, err := batchPath("%x/../out", "/work"); err != nil || relDotDot != "%x/../out" {
		t.Fatalf("relative parent path=%q error=%v", relDotDot, err)
	}
	if absDotDot, err := batchPath("/logs/%x/../out", "/work"); err != nil || absDotDot != "/logs/%x/../out" {
		t.Fatalf("absolute parent path=%q error=%v", absDotDot, err)
	}
	if _, err := batchPath("%S.out", "/work"); err == nil {
		t.Fatal("expected SLUID capability diagnostic")
	}
}

func TestDependencySelectors(t *testing.T) {
	deps, err := (options{}).dependencies("AFTER:42+3:43?afterOK:44+5")
	if err != nil || !deps.GetIsOr() || len(deps.GetDeps()) != 3 {
		t.Fatalf("%v: %v", deps, err)
	}
	if deps.Deps[0].JobId != 42 || deps.Deps[0].DelaySeconds != 180 || deps.Deps[2].JobId != 44 || deps.Deps[2].Type != pb.DependencyType_AFTER_OK || deps.Deps[2].DelaySeconds != 0 {
		t.Fatalf("unexpected conditions %v", deps.Deps)
	}
	deps, err = (options{}).dependencies("42,43")
	if err != nil || len(deps.GetDeps()) != 2 || deps.Deps[0].Type != pb.DependencyType_AFTER_ANY {
		t.Fatalf("bare job IDs: %v, %v", deps, err)
	}
}

func TestCompatOptionsAndMappings(t *testing.T) {
	dir := t.TempDir()
	s := script{name: "t", body: "#!/bin/sh\n:\n"}

	t.Run("gres_default_count_and_exclusive_aliases_and_infinite_time", func(t *testing.T) {
		for _, excl := range []string{"", "exclusive", "allocation", "ALLOCATION"} {
			j, err := buildJob(s, options{"gres": "gpu,fpga:xilinx", "exclusive": excl, "time": "-1"}, map[string]string{}, dir, nil)
			if err != nil {
				t.Fatalf("exclusive=%q: %v", excl, err)
			}
			if !j.Exclusive || j.TimeLimit.Seconds != util.MaxJobTimeLimit {
				t.Fatalf("exclusive=%v time=%v", j.Exclusive, j.TimeLimit)
			}
			if j.GresPerNode.NameGresMap["gpu"].GetTotal() != 1 || j.GresPerNode.NameGresMap["fpga"].GetSpecified()["xilinx"] != 1 {
				t.Fatalf("gres=%v", j.GresPerNode)
			}
		}
		if _, err := buildJob(s, options{"exclusive": "bogus"}, map[string]string{}, dir, nil); err == nil {
			t.Fatal("accepted invalid --exclusive=bogus")
		}
		if jReq, err := buildJob(s, options{"requeue": ""}, map[string]string{}, dir, nil); err != nil || !jReq.RequeueIfFailed {
			t.Fatalf("requeue=%v err=%v", jReq.GetRequeueIfFailed(), err)
		}
		if _, err := buildJob(s, options{"requeue": "expedite"}, map[string]string{}, dir, nil); err == nil {
			t.Fatal("accepted unsupported --requeue=expedite")
		}
		for _, bad := range []string{"1", "bogus"} {
			if _, err := buildJob(s, options{"requeue": bad}, map[string]string{}, dir, nil); err == nil {
				t.Fatalf("accepted invalid --requeue=%s", bad)
			}
		}
	})

	t.Run("io_none_and_same_path_preserved", func(t *testing.T) {
		j, err := buildJob(s, options{"input": "none", "output": "NONE", "error": "None"}, map[string]string{}, dir, nil)
		if err != nil {
			t.Fatal(err)
		}
		if j.IoMeta.InputFilePattern != "/dev/null" || j.IoMeta.OutputFilePattern != "/dev/null" || j.IoMeta.ErrorFilePattern != "/dev/null" {
			t.Fatalf("io=%+v", j.IoMeta)
		}
		j2, err := buildJob(s, options{"output": "./none"}, map[string]string{}, dir, nil)
		if err != nil || j2.IoMeta.OutputFilePattern != "./none" {
			t.Fatalf("io=%+v err=%v", j2.IoMeta, err)
		}
		j3, err := buildJob(s, options{"output": "combined.log", "error": "combined.log", "open-mode": "truncate"}, map[string]string{}, dir, nil)
		if err != nil || j3.IoMeta.OutputFilePattern != "combined.log" || j3.IoMeta.ErrorFilePattern != "combined.log" {
			t.Fatalf("explicit same-path stderr should be preserved for queries: io=%+v err=%v", j3.IoMeta, err)
		}
		jSlash, err := buildJob(s, options{"job-name": "a/b", "output": "%x/../out"}, map[string]string{}, dir, nil)
		if err != nil || jSlash.Name != "a/b" || jSlash.IoMeta.OutputFilePattern != "%x/../out" {
			t.Fatalf("slash job-name parent traversal collapsed prematurely: name=%q io=%+v err=%v", jSlash.Name, jSlash.IoMeta, err)
		}
		j4, err := buildJob(s, options{"chdir": filepath.Join(dir, "run%j"), "input": "in.dat", "output": "out.log", "error": "err.log"}, map[string]string{}, dir, nil)
		if err != nil || j4.Cwd != filepath.Join(dir, "run%j") || j4.IoMeta.InputFilePattern != "in.dat" || j4.IoMeta.OutputFilePattern != "out.log" || j4.IoMeta.ErrorFilePattern != "err.log" {
			t.Fatalf("cwd token isolation failed: cwd=%q io=%+v err=%v", j4.Cwd, j4.IoMeta, err)
		}
		j5, err := buildJob(s, options{"chdir": filepath.Join(dir, "run%j"), "output": "out.log", "error": filepath.Join(dir, "run%j", "out.log")}, map[string]string{}, dir, nil)
		if err != nil || j5.IoMeta.OutputFilePattern != "out.log" || j5.IoMeta.ErrorFilePattern != filepath.Join(dir, "run%j", "out.log") {
			t.Fatalf("must not merge relative output with %%-expanding absolute error: io=%+v err=%v", j5.IoMeta, err)
		}
		j6, err := buildJob(s, options{"job-name": "/tmp/job", "chdir": dir, "output": "%x.out", "error": filepath.Join(dir, "%x.out")}, map[string]string{}, dir, nil)
		if err != nil || j6.IoMeta.OutputFilePattern != "%x.out" || j6.IoMeta.ErrorFilePattern != filepath.Join(dir, "%x.out") {
			t.Fatalf("must not merge relative %%x output with absolute error before expansion: io=%+v err=%v", j6.IoMeta, err)
		}
	})

	t.Run("nodelist_and_nodefile_defaults_and_precedence", func(t *testing.T) {
		j, err := buildJob(s, options{"nodelist": "n1,n2,n1"}, map[string]string{}, dir, nil)
		if err != nil || j.NodeNumMin != 2 || j.NodeNumMax != 2 || j.Ntasks != 2 {
			t.Fatalf("nodelist default count failed: min=%d max=%d ntasks=%d err=%v", j.NodeNumMin, j.NodeNumMax, j.Ntasks, err)
		}
		if _, err := buildJob(s, options{"nodelist": "n1", "nodes": "2"}, map[string]string{}, dir, nil); err == nil {
			t.Fatal("accepted -w n1 -N 2")
		}
		if _, err := buildJob(s, options{"nodelist": "n1,n2", "nodes": "1"}, map[string]string{}, dir, nil); err == nil {
			t.Fatal("accepted -w n1,n2 -N 1")
		}
		huge := "rack[000-999]node[000-999]slot[000-999]"
		if _, err := buildJob(s, options{"nodelist": huge, "nodes": "1"}, map[string]string{}, dir, nil); err == nil {
			t.Fatal("accepted oversized cartesian hostlist with -N 1")
		}
		if _, err := buildJob(s, options{"nodelist": huge}, map[string]string{}, dir, nil); err == nil {
			t.Fatal("accepted oversized cartesian hostlist without --nodes")
		}
		hostFile := filepath.Join(dir, "hosts")
		if err := os.WriteFile(hostFile, []byte("h1 h2 h3\n"), 0600); err != nil {
			t.Fatal(err)
		}
		o := options{}
		o.set("nodelist", "n1")
		o.set("nodefile", hostFile)
		jFile, err := buildJob(s, o, map[string]string{}, dir, nil)
		if err != nil || jFile.Nodelist != "h1,h2,h3" || jFile.NodeNumMin != 3 {
			t.Fatalf("nodefile override failed: nodelist=%q min=%d err=%v", jFile.Nodelist, jFile.NodeNumMin, err)
		}
		jListFile, err := buildJob(s, options{"nodelist": "./hosts"}, map[string]string{}, dir, nil)
		if err != nil || jListFile.Nodelist != "h1,h2,h3" || jListFile.NodeNumMin != 3 || jListFile.NodeNumMax != 3 {
			t.Fatalf("nodelist slash-file failed: nodelist=%q min=%d max=%d err=%v", jListFile.Nodelist, jListFile.NodeNumMin, jListFile.NodeNumMax, err)
		}
		if _, err := buildJob(s, options{"nodelist": "./missing-hosts"}, map[string]string{}, dir, nil); err == nil {
			t.Fatal("accepted missing nodelist hostfile")
		}
		emptyHosts := filepath.Join(dir, "empty-hosts")
		if err := os.WriteFile(emptyHosts, []byte(" \n\t "), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := buildJob(s, options{"nodelist": "./empty-hosts"}, map[string]string{}, dir, nil); err == nil {
			t.Fatal("accepted empty nodelist hostfile")
		}
		if _, err := buildJob(s, options{"nodefile": emptyHosts}, map[string]string{}, dir, nil); err == nil {
			t.Fatal("accepted empty nodefile")
		}
		annotatedHosts := filepath.Join(dir, "annotated-hosts")
		if err := os.WriteFile(annotatedHosts, []byte("# full-line comment\r\n  # indented comment\nh1*4 # inline comment *0\nh2*2,h1*1\nnode[1,3]*2,node[5-6]\n"), 0600); err != nil {
			t.Fatal(err)
		}
		jAnnotated, err := buildJob(s, options{"nodefile": annotatedHosts}, map[string]string{}, dir, nil)
		if err != nil || jAnnotated.Nodelist != "h1,h2,node1,node3,node5,node6" || jAnnotated.NodeNumMin != 6 || jAnnotated.NodeNumMax != 6 {
			t.Fatalf("annotated hostfile failed: nodelist=%q min=%d max=%d err=%v", jAnnotated.Nodelist, jAnnotated.NodeNumMin, jAnnotated.NodeNumMax, err)
		}
		jNodelistAnnotated, err := buildJob(s, options{"nodelist": "./annotated-hosts"}, map[string]string{}, dir, nil)
		if err != nil || jNodelistAnnotated.Nodelist != jAnnotated.Nodelist || jNodelistAnnotated.NodeNumMin != 6 {
			t.Fatalf("annotated nodelist file failed: nodelist=%q min=%d err=%v", jNodelistAnnotated.Nodelist, jNodelistAnnotated.NodeNumMin, err)
		}
		dupCartesian := "n[1,1,1,1,1,1,1,1,1,1]m[1,1,1,1,1,1,1,1,1,1]k[1,1,1,1,1,1,1,1,1,1]p[1,1,1,1,1,1,1,1,1,1]q[1,1,1,1,1,1,1,1,1,1]"
		if _, err := buildJob(s, options{"nodelist": dupCartesian}, map[string]string{}, dir, nil); err == nil {
			t.Fatal("accepted duplicate cartesian explosion in --nodelist")
		}
		dupHostFile := filepath.Join(dir, "dup-cartesian-hosts")
		if err := os.WriteFile(dupHostFile, []byte(dupCartesian+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := buildJob(s, options{"nodefile": dupHostFile}, map[string]string{}, dir, nil); err == nil {
			t.Fatal("accepted duplicate cartesian explosion in --nodefile")
		}
		if _, err := buildJob(s, options{}, map[string]string{"SLURM_HOSTFILE": hostFile}, dir, nil); err == nil || !strings.Contains(err.Error(), "not supported") {
			t.Fatalf("expected unsupported SLURM_HOSTFILE diagnostic, got %v", err)
		}
		if jOverride, err := buildJob(s, options{"nodelist": "n1"}, map[string]string{"SLURM_HOSTFILE": hostFile}, dir, nil); err != nil || jOverride.Nodelist != "n1" {
			t.Fatalf("explicit --nodelist should override SLURM_HOSTFILE: nodelist=%q err=%v", jOverride.GetNodelist(), err)
		}
		if jOverrideFile, err := buildJob(s, options{"nodefile": hostFile}, map[string]string{"SLURM_HOSTFILE": hostFile}, dir, nil); err != nil || jOverrideFile.Nodelist != "h1,h2,h3" {
			t.Fatalf("explicit --nodefile should override SLURM_HOSTFILE: nodelist=%q err=%v", jOverrideFile.GetNodelist(), err)
		}
		if got := stripHostfileComment(`h1\#a # trailing`); got != "h1#a " {
			t.Fatalf("stripHostfileComment escaped hash = %q, want %q", got, "h1#a ")
		}
		for _, tc := range []struct {
			name, content string
		}{
			{"comments_only", "# just a comment\n  # second comment\n"},
			{"zero_repeat", "h1*0\n"},
			{"negative_repeat", "h1*-2\n"},
			{"non_numeric_repeat", "h1*abc\n"},
			{"missing_host", "*4\n"},
			{"non_alnum_line", "-bad\n"},
		} {
			p := filepath.Join(dir, tc.name)
			if err := os.WriteFile(p, []byte(tc.content), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := buildJob(s, options{"nodefile": p}, map[string]string{}, dir, nil); err == nil {
				t.Fatalf("accepted invalid hostfile %s (%q)", tc.name, tc.content)
			}
		}
	})

	t.Run("deadline_impossible_window_rejected", func(t *testing.T) {
		if _, err := buildJob(s, options{"time": "60", "deadline": "now+5minutes"}, map[string]string{}, dir, nil); err == nil {
			t.Fatal("accepted time > deadline window")
		}
		if _, err := buildJob(s, options{"time": "200000-00:00:00", "deadline": "now+5minutes"}, map[string]string{}, dir, nil); err == nil {
			t.Fatal("accepted >292y time exceeding deadline window")
		}
		if _, err := buildJob(s, options{"time": "4000000-00:00:00", "deadline": "now+5minutes"}, map[string]string{}, dir, nil); err == nil {
			t.Fatal("accepted finite time >= MaxJobTimeLimit")
		}
		if _, err := batchTime("4000000-00:00:00"); err == nil {
			t.Fatal("batchTime accepted finite duration >= MaxJobTimeLimit")
		}
		if _, err := buildJob(s, options{"begin": "now+10minutes", "deadline": "now+5minutes"}, map[string]string{}, dir, nil); err == nil {
			t.Fatal("accepted deadline < begin")
		}
		if _, err := buildJob(s, options{"deadline": "now+5minutes"}, map[string]string{}, dir, nil); err != nil {
			t.Fatalf("rejected deadline without explicit time limit: %v", err)
		}
		if _, err := buildJob(s, options{"time": "5", "deadline": "now+5minutes"}, map[string]string{}, dir, nil); err != nil {
			t.Fatalf("rejected exact time == deadline window: %v", err)
		}
		if _, err := buildJob(s, options{"time": "2", "deadline": "now+5minutes"}, map[string]string{}, dir, nil); err != nil {
			t.Fatalf("rejected feasible time + deadline: %v", err)
		}
	})
}
