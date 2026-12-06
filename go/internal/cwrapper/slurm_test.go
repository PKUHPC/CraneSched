// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package cwrapper

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"github.com/PKUHPC/CraneSched/go/internal/cacctmgr"
	"github.com/PKUHPC/CraneSched/go/internal/cbatch"
	"github.com/PKUHPC/CraneSched/go/internal/util"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestNormalizeSacctmgrArgsAcceptsNameFilters(t *testing.T) {
	tests := []struct {
		args       []string
		wantArgs   []string
		wantFilter map[string]string
	}{
		{
			args:       []string{"show", "account", "Name=acct1"},
			wantArgs:   []string{"cacctmgr", "show", "account", "name=acct1"},
			wantFilter: map[string]string{"name": "acct1"},
		},
		{
			args:       []string{"list", "user", "Accounts=acct1", "Names=user1"},
			wantArgs:   []string{"cacctmgr", "show", "user", "account=acct1", "name=user1"},
			wantFilter: map[string]string{"name": "user1", "account": "acct1"},
		},
		{
			args:       []string{"show", "qos", "Name=normal"},
			wantArgs:   []string{"cacctmgr", "show", "qos", "name=normal"},
			wantFilter: map[string]string{"name": "normal"},
		},
		{
			args:       []string{"show", "user", "where", "Name=user1", "Account=acct1"},
			wantArgs:   []string{"cacctmgr", "show", "user", "where", "name=user1", "account=acct1"},
			wantFilter: map[string]string{"name": "user1", "account": "acct1"},
		},
	}

	for _, tt := range tests {
		got := normalizeSacctmgrArgs(tt.args)
		if !slices.Equal(got, tt.wantArgs) {
			t.Errorf("normalizeSacctmgrArgs(%v) = %v, want %v", tt.args, got, tt.wantArgs)
			continue
		}

		command, err := cacctmgr.ParseCAcctMgrCommand(strings.Join(got[1:], " "))
		if err != nil {
			t.Errorf("ParseCAcctMgrCommand(%v) returned error: %v", got[1:], err)
			continue
		}
		for key, want := range tt.wantFilter {
			if value := command.GetFilterValue(key); value != want {
				t.Errorf("%v filter %s = %q, want %q", tt.args, key, value, want)
			}
		}
	}
}

func TestBatchWorkingDirectorySubmission(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	recorder := &batchSubmissionRecorder{jobs: make(chan *protos.JobToCtld, 1)}
	server := grpc.NewServer()
	protos.RegisterCraneCtldServer(server, recorder)
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		if err := <-serveDone; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("serve submission recorder: %v", err)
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
	submitDir := t.TempDir()
	scriptPath := filepath.Join(t.TempDir(), "job.sh")
	for _, commandName := range []string{"cbatch", "sbatch"} {
		for _, tt := range []struct {
			name      string
			flags     []string
			directive string
			want      string
		}{
			{name: "CLI long dot", flags: []string{"--chdir=."}, directive: "#SBATCH --chdir=script-results", want: submitDir},
			{name: "CLI short relative", flags: []string{"-D", "cli-results"}, want: filepath.Join(submitDir, "cli-results")},
			{name: "SBATCH long relative", directive: "#SBATCH --chdir=script-results", want: filepath.Join(submitDir, "script-results")},
			{name: "SBATCH short relative", directive: "#SBATCH -D script-results", want: filepath.Join(submitDir, "script-results")},
			{name: "CBATCH long relative", directive: "#CBATCH --chdir=script-results", want: filepath.Join(submitDir, "script-results")},
			{name: "CBATCH short relative", directive: "#CBATCH -D script-results", want: filepath.Join(submitDir, "script-results")},
			{name: "CLI overrides CBATCH", flags: []string{"--chdir=cli-results"}, directive: "#CBATCH --chdir=script-results", want: filepath.Join(submitDir, "cli-results")},
		} {
			t.Run(commandName+"/"+tt.name, func(t *testing.T) {
				if err := os.WriteFile(scriptPath, []byte("#!/bin/sh\n"+tt.directive+"\npwd\n"), 0600); err != nil {
					t.Fatal(err)
				}
				// Each invocation needs fresh global Cobra flags, as in a real CLI process.
				args := []string{"-test.run=^TestWrapperCLICommandProcess$", "--", commandName, "--config", configPath}
				args = append(args, tt.flags...)
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				command := exec.CommandContext(ctx, executable, append(args, scriptPath)...)
				command.Dir = submitDir
				output, err := command.CombinedOutput()
				if err != nil {
					t.Fatalf("%s failed: %v\n%s", commandName, err, output)
				}
				select {
				case job := <-recorder.jobs:
					if job.Cwd != tt.want || job.SubmitDir != submitDir {
						t.Errorf("%s submitted Cwd=%q SubmitDir=%q, want %q and %q", commandName, job.Cwd, job.SubmitDir, tt.want, submitDir)
					}
				default:
					t.Fatalf("%s did not submit a job\n%s", commandName, output)
				}
			})
		}
	}
}

func TestWrapperCLICommandProcess(t *testing.T) {
	separator := slices.Index(os.Args, "--")
	if separator < 0 {
		return
	}
	args := os.Args[separator+1:]
	if len(args) == 0 {
		t.Fatal("missing CLI command")
	}
	switch args[0] {
	case "cbatch":
		os.Args = args
		cbatch.ParseCmdArgs()
	case "sbatch":
		os.Args = append([]string{"cwrapper"}, args...)
		ParseCmdArgs()
	case "sacct":
		os.Args = append([]string{"cwrapper"}, args...)
		ParseCmdArgs()
	default:
		t.Fatalf("unexpected command %q", args[0])
	}
}

func TestNormalizeSacctArgsRespectsOptionBoundaries(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want []string
	}{
		{
			name: "converts -o= Slurm list",
			args: []string{"-F", "-o=JobID,State"},
			want: []string{"-F", "-o=%JobID %State"},
		},
		{
			name: "preserves --name value starting with -o=",
			args: []string{"--name", "-o=night", "-o", "JobName"},
			want: []string{"--name", "-o=night", "-o", "%JobName"},
		},
		{
			name: "preserves --name value starting with --format=",
			args: []string{"--name", "--format=night", "-F", "-o=JobID,State"},
			want: []string{"--name", "--format=night", "-F", "-o=%JobID %State"},
		},
		{
			name: "preserves other option values matching sacct flags",
			args: []string{"-A", "-o=acct", "-u", "--format=usr", "-q", "-n", "-p", "-v", "-w", "-o=cn01", "-o=JobID,JobName"},
			want: []string{"-A", "-o=acct", "-u", "--format=usr", "-q", "-n", "-p", "-v", "-w", "-o=cn01", "-o=%JobID %JobName"},
		},
		{
			name: "preserves short cluster value-taking option argument",
			args: []string{"-FA", "-o=acct", "-o=JobID,State"},
			want: []string{"-FA", "-o=acct", "-o=%JobID %State"},
		},
		{
			name: "does not rewrite attached short option value containing o=",
			args: []string{"-Ao=acct", "-o=JobID"},
			want: []string{"-Ao=acct", "-o=%JobID"},
		},
		{
			name: "preserves inline long option value containing -o=",
			args: []string{"--name=-o=night", "-o=JobID,State"},
			want: []string{"--name=-o=night", "-o=%JobID %State"},
		},
		{
			name: "normalizes sacct long aliases while preserving their values",
			args: []string{"--jobs", "-o=4930", "--starttime", "-o=start", "--endtime", "-o=end", "-o=JobID"},
			want: []string{"--job", "-o=4930", "--start-time", "-o=start", "--end-time", "-o=end", "-o=%JobID"},
		},
		{
			name: "preserves config option values",
			args: []string{"-C", "-o=cfg.yaml", "--config", "-o=cfg2.yaml", "-o=JobID"},
			want: []string{"-C", "-o=cfg.yaml", "--config", "-o=cfg2.yaml", "-o=%JobID"},
		},
		{
			name: "converts clustered -Fo= and -Fo",
			args: []string{"-Fo=JobName%5", "-Fo", "JobID,State"},
			want: []string{"-Fo=%5JobName", "-Fo", "%JobID %State"},
		},
		{
			name: "stops rewriting after double dash",
			args: []string{"-n", "--", "-o=JobID,State"},
			want: []string{"-N", "--", "-o=JobID,State"},
		},
		{
			name: "keeps baseline attached -oJobID,JobName unchanged",
			args: []string{"-F", "-oJobID,JobName"},
			want: []string{"-F", "-oJobID,JobName"},
		},
		{
			name: "preserves double dash when passed as option value",
			args: []string{"--name", "--", "-o=JobID,State"},
			want: []string{"--name", "--", "-o=%JobID %State"},
		},
		{
			name: "forwards non-ASCII short options without panicking",
			args: []string{"-中", "-F中", "-é", "-Fé", string([]byte{'-', 0xff}), "-o=JobID"},
			want: []string{"-中", "-F中", "-é", "-Fé", string([]byte{'-', 0xff}), "-o=%JobID"},
		},
		{
			name: "preserves non-ASCII values for value-taking options",
			args: []string{"-A中", "-A", "-中", "--name", "-é", "-o=JobID"},
			want: []string{"-A中", "-A", "-中", "--name", "-é", "-o=%JobID"},
		},
		{
			name: "handles long alias without trailing value",
			args: []string{"--jobs"},
			want: []string{"--job"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := normalizeSacctArgs(tt.args)
			if !slices.Equal(got, tt.want) {
				t.Fatalf("normalizeSacctArgs(%q) = %q, want %q", tt.args, got, tt.want)
			}
		})
	}
}

func TestSacctFullAndFormatCombinations(t *testing.T) {
	const longJobName = "very_long_slurm_accounting_job_name_over_thirty_chars"
	const shortJobName = "ok"
	const start = int64(1_700_000_000)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	reply := &protos.QueryJobsInfoReply{
		Ok: true,
		JobInfoList: []*protos.JobInfo{
			{
				JobId:                     4930,
				Name:                      longJobName,
				Username:                  "alice",
				Partition:                 "gpu-a100",
				Account:                   "ml",
				NodeNum:                   1,
				Status:                    protos.JobStatus_Failed,
				ExitCode:                  1,
				Qos:                       "normal",
				Priority:                  100,
				TimeLimit:                 durationpb.New(10 * time.Minute),
				StartTime:                 timestamppb.New(time.Unix(start, 0)),
				EndTime:                   timestamppb.New(time.Unix(start+15, 0)),
				SubmitTime:                timestamppb.New(time.Unix(start-5, 0)),
				ElapsedTime:               durationpb.New(15 * time.Second),
				ReqTotalResView:           &protos.ResourceView{CpuCount: 4, MemoryBytes: 1024 * 1024 * 1024},
				AllocatedResView:          &protos.ResourceView{CpuCount: 4, MemoryBytes: 1024 * 1024 * 1024},
				PendingReasonOrCranedList: &protos.JobInfo_CranedList{CranedList: "cn001"},
				QueryVisibility:           protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
			},
			{
				JobId:                     4929,
				Name:                      shortJobName,
				Username:                  "bob",
				Partition:                 "cpu",
				Account:                   "ml",
				NodeNum:                   1,
				Status:                    protos.JobStatus_Running,
				ExitCode:                  0,
				Qos:                       "normal",
				Priority:                  100,
				TimeLimit:                 durationpb.New(10 * time.Minute),
				StartTime:                 timestamppb.New(time.Unix(start, 0)),
				EndTime:                   timestamppb.New(time.Unix(start+15, 0)),
				SubmitTime:                timestamppb.New(time.Unix(start-5, 0)),
				ElapsedTime:               durationpb.New(15 * time.Second),
				ReqTotalResView:           &protos.ResourceView{CpuCount: 2, MemoryBytes: 1024 * 1024 * 1024},
				AllocatedResView:          &protos.ResourceView{CpuCount: 2, MemoryBytes: 1024 * 1024 * 1024},
				PendingReasonOrCranedList: &protos.JobInfo_CranedList{CranedList: "cn002"},
				QueryVisibility:           protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
			},
		},
	}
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
	queryServer := &sacctQueryServer{
		reply: reply,
		repliesByName: map[string]*protos.QueryJobsInfoReply{
			"multiline": multilineReply,
		},
	}
	server := grpc.NewServer()
	protos.RegisterCraneCtldServer(server, queryServer)
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		if err := <-serveDone; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("serve sacct query server: %v", err)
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

	runSacct := func(t *testing.T, sacctArgs ...string) (string, string, int) {
		t.Helper()
		args := []string{"-test.run=^TestWrapperCLICommandProcess$", "--", "sacct", "--config", configPath}
		args = append(args, sacctArgs...)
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
		t.Fatalf("exec sacct %v failed unexpectedly: %v", sacctArgs, err)
		return "", "", -1
	}

	for _, tc := range []struct {
		name string
		args []string
	}{
		{name: "separate -o Slurm list", args: []string{"-F", "-o", "JobID,JobName,State"}},
		{name: "equals -o= Slurm list", args: []string{"-F", "-o=JobID,JobName,State"}},
		{name: "equals --format= Slurm list", args: []string{"-F", "--format=JobID,JobName,State"}},
		{name: "percent format", args: []string{"-F", "-o", "%j %n %t"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, stderr, code := runSacct(t, tc.args...)
			if code != 0 {
				t.Fatalf("sacct %v exit=%d stderr=%q\n%s", tc.args, code, stderr, out)
			}
			lines := strings.Split(strings.TrimSpace(out), "\n")
			if len(lines) != 3 {
				t.Fatalf("got %d lines, want 3:\n%s", len(lines), out)
			}
			header := strings.Fields(lines[0])
			wantHeader := []string{"JOBID", "JOBNAME", "STATE"}
			if !slices.Equal(header, wantHeader) {
				t.Fatalf("header = %v, want %v", header, wantHeader)
			}
			if !strings.Contains(lines[1], longJobName) {
				t.Fatalf("expected untruncated job name in sacct -F -o output:\n%s", out)
			}
		})
	}

	t.Run("full with explicit width keeps full header and cells with left and right alignment", func(t *testing.T) {
		wantColWidth := len(longJobName)

		leftOut, stderr, code := runSacct(t, "-F", "-o=JobID%10,JobName%5")
		if code != 0 {
			t.Fatalf("sacct -F -o=JobID%%10,JobName%%5 exit=%d stderr=%q\n%s", code, stderr, leftOut)
		}
		leftLines := strings.Split(strings.TrimSuffix(leftOut, "\n"), "\n")
		if len(leftLines) != 3 {
			t.Fatalf("got %d lines, want 3:\n%s", len(leftLines), leftOut)
		}
		if !strings.HasPrefix(leftLines[0], "JOBID      JOBNAME") {
			t.Fatalf("left header = %q, want JOBID padded to 10 + full JOBNAME", leftLines[0])
		}
		if leftLines[1] != "4930       "+longJobName {
			t.Fatalf("left long row = %q", leftLines[1])
		}
		if leftLines[2] != "4929       "+shortJobName+strings.Repeat(" ", wantColWidth-len(shortJobName)) {
			t.Fatalf("left short row = %q", leftLines[2])
		}

		rightOut, stderr, code := runSacct(t, "-F", "-o=JobID%.10,JobName%.5")
		if code != 0 {
			t.Fatalf("sacct -F -o=JobID%%.10,JobName%%.5 exit=%d stderr=%q\n%s", code, stderr, rightOut)
		}
		rightLines := strings.Split(strings.TrimSuffix(rightOut, "\n"), "\n")
		if len(rightLines) != 3 {
			t.Fatalf("got %d lines, want 3:\n%s", len(rightLines), rightOut)
		}
		wantRightHeader := "     JOBID " + strings.Repeat(" ", wantColWidth-len("JOBNAME")) + "JOBNAME"
		if strings.TrimRight(rightLines[0], " ") != wantRightHeader {
			t.Fatalf("right header = %q, want %q", rightLines[0], wantRightHeader)
		}
		if rightLines[1] != "      4930 "+longJobName {
			t.Fatalf("right long row = %q", rightLines[1])
		}
		if rightLines[2] != "      4929 "+strings.Repeat(" ", wantColWidth-len(shortJobName))+shortJobName {
			t.Fatalf("right short row = %q", rightLines[2])
		}

		standaloneOut, stderr, code := runSacct(t, "-o=JobName%5")
		if code != 0 {
			t.Fatalf("standalone sacct -o=JobName%%5 exit=%d stderr=%q\n%s", code, stderr, standaloneOut)
		}
		standaloneLines := strings.Split(strings.TrimSpace(standaloneOut), "\n")
		if strings.TrimSpace(standaloneLines[0]) != "JOBNA" || strings.TrimSpace(standaloneLines[1]) != "very_" {
			t.Fatalf("standalone sacct -o=JobName%%5 should keep baseline truncation:\n%s", standaloneOut)
		}
	})

	t.Run("option values starting with -o= or --format= reach query server verbatim", func(t *testing.T) {
		out, stderr, code := runSacct(t, "--name", "-o=night", "-o", "JobName")
		if code != 0 {
			t.Fatalf("sacct --name -o=night -o JobName exit=%d stderr=%q\n%s", code, stderr, out)
		}
		req := queryServer.lastRequest()
		if !slices.Equal(req.GetFilterJobNames(), []string{"-o=night"}) {
			t.Fatalf("FilterJobNames = %q, want [\"-o=night\"]", req.GetFilterJobNames())
		}
		if header := strings.Fields(strings.Split(strings.TrimSpace(out), "\n")[0]); !slices.Equal(header, []string{"JOBNAME"}) {
			t.Fatalf("header = %v, want [JOBNAME]", header)
		}

		out, stderr, code = runSacct(t, "--name", "--format=night", "-F", "-o=JobID,JobName")
		if code != 0 {
			t.Fatalf("sacct --name --format=night -F -o=JobID,JobName exit=%d stderr=%q\n%s", code, stderr, out)
		}
		req = queryServer.lastRequest()
		if !slices.Equal(req.GetFilterJobNames(), []string{"--format=night"}) {
			t.Fatalf("FilterJobNames = %q, want [\"--format=night\"]", req.GetFilterJobNames())
		}
		if !strings.Contains(out, longJobName) {
			t.Fatalf("expected untruncated job name:\n%s", out)
		}

		out, stderr, code = runSacct(t, "-FA", "-o=ml", "-o=JobID,Account")
		if code != 0 {
			t.Fatalf("sacct -FA -o=ml -o=JobID,Account exit=%d stderr=%q\n%s", code, stderr, out)
		}
		req = queryServer.lastRequest()
		if !slices.Equal(req.GetFilterAccounts(), []string{"-o=ml"}) {
			t.Fatalf("FilterAccounts = %q, want [\"-o=ml\"]", req.GetFilterAccounts())
		}

		out, stderr, code = runSacct(t, "--name", "--", "-o=JobID")
		if code != 0 {
			t.Fatalf("sacct --name -- -o=JobID exit=%d stderr=%q\n%s", code, stderr, out)
		}
		req = queryServer.lastRequest()
		if !slices.Equal(req.GetFilterJobNames(), []string{"--"}) {
			t.Fatalf("FilterJobNames = %q, want [\"--\"]", req.GetFilterJobNames())
		}

		out, stderr, code = runSacct(t, "-A中", "--name", "-中", "-o=JobID")
		if code != 0 {
			t.Fatalf("sacct -A中 --name -中 -o=JobID exit=%d stderr=%q\n%s", code, stderr, out)
		}
		req = queryServer.lastRequest()
		if !slices.Equal(req.GetFilterAccounts(), []string{"中"}) || !slices.Equal(req.GetFilterJobNames(), []string{"-中"}) {
			t.Fatalf("FilterAccounts=%q FilterJobNames=%q, want [\"中\"] and [\"-中\"]",
				req.GetFilterAccounts(), req.GetFilterJobNames())
		}
	})

	t.Run("non-ASCII short options return normal flag errors without panicking", func(t *testing.T) {
		for _, args := range [][]string{
			{"-中"},
			{"-F中"},
			{"-é"},
			{"-F", "-中", "-o=JobID"},
		} {
			out, stderr, code := runSacct(t, args...)
			if code != util.ErrorGeneric {
				t.Fatalf("sacct %v exit=%d, want %d (stdout=%q stderr=%q)",
					args, code, util.ErrorGeneric, out, stderr)
			}
			if out != "" {
				t.Fatalf("sacct %v unexpected stdout: %q", args, out)
			}
			if !strings.Contains(stderr, "unknown shorthand flag") || strings.Contains(stderr, "panic") {
				t.Fatalf("sacct %v unexpected stderr: %q", args, stderr)
			}
		}

		for _, args := range [][]string{
			{"--", "-o=JobID"},
			{"--", "-中"},
		} {
			out, stderr, code := runSacct(t, args...)
			if code != util.ErrorGeneric || out != "" || !strings.Contains(stderr, "accepts 0 arg(s)") {
				t.Fatalf("sacct %v exit=%d stdout=%q stderr=%q", args, code, out, stderr)
			}
		}
	})

	t.Run("full with multiline comments aligns single and multi-column unicode output", func(t *testing.T) {
		out, stderr, code := runSacct(t, "--name", "multiline", "-n", "-F", "-o=Comment%.8")
		if code != 0 || stderr != "" {
			t.Fatalf("sacct -n -F -o=Comment%%.8 exit=%d stderr=%q\n%s", code, stderr, out)
		}
		wantSingleRight := "  训练甲\n        \n       b\n      ok\n"
		if out != wantSingleRight {
			t.Fatalf("sacct single right multiline mismatch:\ngot:  %q\nwant: %q", out, wantSingleRight)
		}

		out, stderr, code = runSacct(t, "--name", "multiline", "-n", "-F", "-o=Comment%8")
		if code != 0 || stderr != "" {
			t.Fatalf("sacct -n -F -o=Comment%%8 exit=%d stderr=%q\n%s", code, stderr, out)
		}
		wantSingleLeft := "训练甲  \n        \nb       \nok      \n"
		if out != wantSingleLeft {
			t.Fatalf("sacct single left multiline mismatch:\ngot:  %q\nwant: %q", out, wantSingleLeft)
		}

		out, stderr, code = runSacct(t, "--name", "multiline", "-F", "-o=JobID,Comment%.8,State")
		if code != 0 || stderr != "" {
			t.Fatalf("sacct -F -o=JobID,Comment%%.8,State exit=%d stderr=%q\n%s", code, stderr, out)
		}
		wantMulti := "" +
			"JOBID  COMMENT STATE   \n" +
			"5100    训练甲 Failed \n" +
			"                      \n" +
			"             b        \n" +
			"5099        ok Running\n"
		if out != wantMulti {
			t.Fatalf("sacct multi-column multiline mismatch:\ngot:  %q\nwant: %q", out, wantMulti)
		}

		out, stderr, code = runSacct(t, "--name", "multiline", "-n", "-F", "-o=JobID%6,Comment%8,State%.6")
		if code != 0 || stderr != "" {
			t.Fatalf("sacct -n -F -o=JobID%%6,Comment%%8,State%%.6 exit=%d stderr=%q\n%s", code, stderr, out)
		}
		// "Running" has width 7 (> 6), so %.6 expands to 7 (" Failed" and "Running").
		wantMultiNoHeader := "" +
			"5100   训练甲    Failed\n" +
			"                       \n" +
			"       b               \n" +
			"5099   ok       Running\n"
		if out != wantMultiNoHeader {
			t.Fatalf("sacct multi-column noheader multiline mismatch:\ngot:  %q\nwant: %q", out, wantMultiNoHeader)
		}
	})

	t.Run("standalone -F uses Slurm NodeList header", func(t *testing.T) {
		out, stderr, code := runSacct(t, "-F")
		if code != 0 {
			t.Fatalf("sacct -F exit=%d stderr=%q\n%s", code, stderr, out)
		}
		header := strings.Fields(strings.Split(strings.TrimSpace(out), "\n")[0])
		if !slices.Contains(header, "NODELIST") || slices.Contains(header, "CRANEDLIST") {
			t.Fatalf("expected NODELIST in sacct -F header: %v", header)
		}
		if !strings.Contains(out, longJobName) {
			t.Fatalf("expected untruncated job name in sacct -F output:\n%s", out)
		}
	})

	t.Run("json preserves Slurm node_list output standalone and combined", func(t *testing.T) {
		standaloneJSON, stderr, code := runSacct(t, "--json")
		if code != 0 {
			t.Fatalf("sacct --json exit=%d stderr=%q\n%s", code, stderr, standaloneJSON)
		}
		combinedJSON, stderr, code := runSacct(t, "--json", "-F", "-o", "BadField")
		if code != 0 {
			t.Fatalf("sacct --json -F -o BadField exit=%d stderr=%q\n%s", code, stderr, combinedJSON)
		}
		if standaloneJSON != combinedJSON {
			t.Fatalf("combined sacct JSON differs from standalone:\nstandalone:\n%s\ncombined:\n%s",
				standaloneJSON, combinedJSON)
		}
		if !strings.Contains(standaloneJSON, `"node_list"`) || strings.Contains(standaloneJSON, `"craned_list"`) {
			t.Fatalf("unexpected sacct --json output:\n%s", standaloneJSON)
		}
	})

	t.Run("empty and invalid formats exit with ErrorInvalidFormat", func(t *testing.T) {
		for _, args := range [][]string{
			{"-o", ""},
			{"--format="},
			{"-o="},
			{"-F", "-o", ""},
			{"-F", "--format="},
			{"-F", "-o="},
			{"-o", "BadField"},
			{"-F", "-o", "BadField"},
		} {
			out, stderr, code := runSacct(t, args...)
			if code != util.ErrorInvalidFormat {
				t.Fatalf("sacct %v exit=%d, want %d (stdout=%q stderr=%q)",
					args, code, util.ErrorInvalidFormat, out, stderr)
			}
			if out != "" {
				t.Fatalf("sacct %v unexpected stdout: %q", args, out)
			}
			if !strings.Contains(stderr, "Invalid format specifier") {
				t.Fatalf("sacct %v stderr = %q, want Invalid format specifier", args, stderr)
			}
		}
	})
}

type sacctQueryServer struct {
	protos.UnimplementedCraneCtldServer
	reply         *protos.QueryJobsInfoReply
	repliesByName map[string]*protos.QueryJobsInfoReply
	mu            sync.Mutex
	req           *protos.QueryJobsInfoRequest
}

func (s *sacctQueryServer) QueryJobsInfo(_ context.Context, req *protos.QueryJobsInfoRequest) (*protos.QueryJobsInfoReply, error) {
	s.mu.Lock()
	s.req = req
	s.mu.Unlock()
	if len(req.GetFilterJobNames()) == 1 {
		if r, ok := s.repliesByName[req.GetFilterJobNames()[0]]; ok {
			return r, nil
		}
	}
	return s.reply, nil
}

func (s *sacctQueryServer) lastRequest() *protos.QueryJobsInfoRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.req
}

type batchSubmissionRecorder struct {
	protos.UnimplementedCraneCtldServer
	jobs chan *protos.JobToCtld
}

func (s *batchSubmissionRecorder) SubmitBatchJob(_ context.Context, req *protos.SubmitBatchJobRequest) (*protos.SubmitBatchJobReply, error) {
	s.jobs <- req.Job
	return &protos.SubmitBatchJobReply{
		Ok:      true,
		Payload: &protos.SubmitBatchJobReply_JobId{JobId: 1},
	}, nil
}
