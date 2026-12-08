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
	for _, tt := range []struct {
		name string
		args []string
		want []string
	}{
		{"-o= list", []string{"-F", "-o=JobID,State"}, []string{"-F", "-o=%JobID %State"}},
		{"percent passthrough and aliases", []string{"-o", "%j %t", "--format=JobID,User,Elapsed"}, []string{"-o", "%j %t", "--format=%JobID %UserName %ElapsedTime"}},
		{"--name -o=", []string{"--name", "-o=night", "-o", "JobName"}, []string{"--name", "-o=night", "-o", "%JobName"}},
		{"--name --format=", []string{"--name", "--format=night", "-F", "-o=JobID,State"}, []string{"--name", "--format=night", "-F", "-o=%JobID %State"}},
		{"value-taking flags", []string{"-A", "-o=acct", "-u", "--format=usr", "-q", "-n", "-p", "-v", "-w", "-o=cn01", "-o=JobID,JobName"}, []string{"-A", "-o=acct", "-u", "--format=usr", "-q", "-n", "-p", "-v", "-w", "-o=cn01", "-o=%JobID %JobName"}},
		{"short cluster value", []string{"-FA", "-o=acct", "-o=JobID,State"}, []string{"-FA", "-o=acct", "-o=%JobID %State"}},
		{"attached short value", []string{"-Ao=acct", "-o=JobID"}, []string{"-Ao=acct", "-o=%JobID"}},
		{"inline long value", []string{"--name=-o=night", "-o=JobID,State"}, []string{"--name=-o=night", "-o=%JobID %State"}},
		{"long aliases", []string{"--jobs", "-o=4930", "--starttime", "-o=start", "--endtime", "-o=end", "-o=JobID"}, []string{"--job", "-o=4930", "--start-time", "-o=start", "--end-time", "-o=end", "-o=%JobID"}},
		{"config values", []string{"-C", "-o=cfg.yaml", "--config", "-o=cfg2.yaml", "-o=JobID"}, []string{"-C", "-o=cfg.yaml", "--config", "-o=cfg2.yaml", "-o=%JobID"}},
		{"clustered -Fo/-Fo=", []string{"-Fo=JobName%5", "-Fo", "JobID,State"}, []string{"-Fo=%5JobName", "-Fo", "%JobID %State"}},
		{"double dash stops scan", []string{"-n", "--", "-o=JobID,State"}, []string{"-N", "--", "-o=JobID,State"}},
		{"baseline attached -oJobID", []string{"-F", "-oJobID,JobName"}, []string{"-F", "-oJobID,JobName"}},
		{"double dash as option value", []string{"--name", "--", "-o=JobID,State"}, []string{"--name", "--", "-o=%JobID %State"}},
		{"non-ASCII short flags", []string{"-中", "-F中", "-é", "-Fé", string([]byte{'-', 0xff}), "-o=JobID"}, []string{"-中", "-F中", "-é", "-Fé", string([]byte{'-', 0xff}), "-o=%JobID"}},
		{"non-ASCII option values", []string{"-A中", "-A", "-中", "--name", "-é", "-o=JobID"}, []string{"-A中", "-A", "-中", "--name", "-é", "-o=%JobID"}},
		{"trailing long alias", []string{"--jobs"}, []string{"--job"}},
	} {
		if got := normalizeSacctArgs(tt.args); !slices.Equal(got, tt.want) {
			t.Errorf("%s: normalizeSacctArgs(%q) = %q, want %q", tt.name, tt.args, got, tt.want)
		}
	}
}

func TestSacctFullAndFormatCombinations(t *testing.T) {
	const longJobName = "very_long_slurm_accounting_job_name_over_thirty_chars"
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	stale := durationpb.New(10 * time.Minute)
	step := func(jobID, stepID uint32, st protos.StepType, status protos.JobStatus, node string, limit *durationpb.Duration) *protos.StepInfo {
		return &protos.StepInfo{JobId: jobID, StepId: stepID, StepType: st, Status: status, TimeLimit: limit, CranedList: node, QueryVisibility: protos.QueryVisibility_QUERY_VISIBILITY_DETAILS}
	}
	tlJob := func(id uint32, status protos.JobStatus, node string, limit *durationpb.Duration, steps ...*protos.StepInfo) *protos.JobInfo {
		return &protos.JobInfo{JobId: id, Name: "timelimit", Status: status, TimeLimit: limit, PendingReasonOrCranedList: &protos.JobInfo_CranedList{CranedList: node}, QueryVisibility: protos.QueryVisibility_QUERY_VISIBILITY_DETAILS, StepInfoList: steps}
	}
	queryServer := &sacctQueryServer{
		reply: &protos.QueryJobsInfoReply{
			Ok: true,
			JobInfoList: []*protos.JobInfo{
				{JobId: 4930, Name: longJobName, Account: "ml", Status: protos.JobStatus_Failed, ExtraAttr: fmt.Sprintf(`{"comment":%q}`, "训练甲\n\nb"), QueryVisibility: protos.QueryVisibility_QUERY_VISIBILITY_DETAILS},
				{JobId: 4929, Name: "ok", Account: "ml", Status: protos.JobStatus_Running, ExtraAttr: `{"comment":"ok"}`, QueryVisibility: protos.QueryVisibility_QUERY_VISIBILITY_DETAILS},
			},
		},
		repliesByName: map[string]*protos.QueryJobsInfoReply{
			"timelimit": {
				Ok: true,
				JobInfoList: []*protos.JobInfo{
					tlJob(6003, protos.JobStatus_Running, "cn001", durationpb.New(20*time.Minute),
						step(6003, 0, protos.StepType_DAEMON, protos.JobStatus_Running, "cn001", stale),
						step(6003, 1, protos.StepType_PRIMARY, protos.JobStatus_Running, "cn001", stale),
						step(6003, 2, protos.StepType_COMMON, protos.JobStatus_Running, "cn001", util.InvalidDuration()),
						step(6003, 3, protos.StepType_COMMON, protos.JobStatus_Running, "cn001", durationpb.New(3*time.Minute)),
						step(6003, 4, protos.StepType_COMMON, protos.JobStatus_Running, "cn001", durationpb.New(0)),
					),
					tlJob(6002, protos.JobStatus_Completed, "cn002", durationpb.New(25*time.Hour+2*time.Minute+3*time.Second),
						step(6002, 0, protos.StepType_DAEMON, protos.JobStatus_Completed, "cn002", stale),
						step(6002, 1, protos.StepType_PRIMARY, protos.JobStatus_Completed, "cn002", stale),
						step(6002, 2, protos.StepType_COMMON, protos.JobStatus_Completed, "cn002", nil),
						step(6002, 3, protos.StepType_COMMON, protos.JobStatus_Completed, "cn002", durationpb.New(3*time.Minute)),
					),
				},
			},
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
	if err := os.WriteFile(configPath, fmt.Appendf(nil, "ControlMachine: %q\nCraneCtldListenPort: %q\nCraneCtldForInternalListenPort: %q\n", host, port, port), 0600); err != nil {
		t.Fatal(err)
	}
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}

	runSacct := func(t *testing.T, sacctArgs ...string) (string, string, int) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, executable, append([]string{"-test.run=^TestWrapperCLICommandProcess$", "--", "sacct", "--config", configPath}, sacctArgs...)...)
		var stdout, stderr bytes.Buffer
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		err := cmd.Run()
		if err == nil {
			return stdout.String(), stderr.String(), 0
		}
		if exitErr, ok := errors.AsType[*exec.ExitError](err); ok {
			return stdout.String(), stderr.String(), exitErr.ExitCode()
		}
		t.Fatalf("exec sacct %v failed: %v", sacctArgs, err)
		return "", "", -1
	}

	t.Run("Slurm -F -o forms, NODELIST, -n, width conversion, inherited time limits, and raw node_list JSON", func(t *testing.T) {
		for _, args := range [][]string{
			{"-F", "-o", "JobID,JobName,State"},
			{"-F", "-o=JobID,JobName,State"},
			{"-F", "--format=JobID,JobName,State"},
		} {
			out, stderr, code := runSacct(t, args...)
			lines := strings.Split(strings.TrimSpace(out), "\n")
			if code != 0 || stderr != "" || len(lines) != 3 || !slices.Equal(strings.Fields(lines[0]), []string{"JOBID", "JOBNAME", "STATE"}) || !strings.Contains(lines[1], longJobName) {
				t.Fatalf("sacct %v exit=%d stderr=%q\n%s", args, code, stderr, out)
			}
		}

		wantLimits := map[string]string{
			"6003": "00:20:00", "6003.0": "00:20:00", "6003.1": "00:20:00", "6003.2": "00:20:00", "6003.3": "00:03:00", "6003.4": "00:00:00",
			"6002": "1-01:02:03", "6002.0": "1-01:02:03", "6002.1": "1-01:02:03", "6002.2": "1-01:02:03", "6002.3": "00:03:00",
		}
		wantStates := map[string]string{
			"6003": "Running", "6003.0": "Running", "6003.1": "Running", "6003.2": "Running", "6003.3": "Running", "6003.4": "Running",
			"6002": "Completed", "6002.0": "Completed", "6002.1": "Completed", "6002.2": "Completed", "6002.3": "Completed",
		}

		fullOut, stderr, code := runSacct(t, "--name", "timelimit", "-F")
		fullLines := strings.Split(strings.TrimSuffix(fullOut, "\n"), "\n")
		tlStart, nextStart := strings.Index(fullLines[0], "TIMELIMIT"), strings.Index(fullLines[0], "STARTTIME")
		if code != 0 || stderr != "" || !strings.Contains(fullLines[0], "NODELIST") || strings.Contains(fullLines[0], "CRANEDLIST") || tlStart < 0 || nextStart <= tlStart || len(fullLines) != len(wantLimits)+1 {
			t.Fatalf("sacct -F exit=%d stderr=%q\n%s", code, stderr, fullOut)
		}
		seenFull := make(map[string]bool, len(wantLimits))
		for _, line := range fullLines[1:] {
			fields := strings.Fields(line)
			if len(fields) == 0 {
				continue
			}
			id := fields[0]
			wantLimit, ok := wantLimits[id]
			if !ok || seenFull[id] {
				t.Fatalf("unexpected/duplicate sacct -F row %s:\n%s", id, fullOut)
			}
			seenFull[id] = true
			if len(line) < nextStart || strings.TrimSpace(line[tlStart:nextStart]) != wantLimit {
				t.Errorf("sacct -F row %s TIMELIMIT = %q, want %q", id, line, wantLimit)
			}
		}
		if len(seenFull) != len(wantLimits) {
			t.Fatalf("sacct -F saw %d unique rows, want %d:\n%s", len(seenFull), len(wantLimits), fullOut)
		}

		combOut, stderr, code := runSacct(t, "--name", "timelimit", "-F", "-o=JobID,State,TimeLimit")
		combLines := strings.Split(strings.TrimSpace(combOut), "\n")
		if code != 0 || stderr != "" || len(combLines) != len(wantLimits)+1 || !slices.Equal(strings.Fields(combLines[0]), []string{"JOBID", "STATE", "TIMELIMIT"}) {
			t.Fatalf("sacct -F -o timelimit exit=%d stderr=%q\n%s", code, stderr, combOut)
		}
		seenComb := make(map[string]bool, len(wantLimits))
		for _, line := range combLines[1:] {
			f := strings.Fields(line)
			if len(f) == 0 {
				continue
			}
			wantLimit, ok := wantLimits[f[0]]
			if !ok || seenComb[f[0]] {
				t.Fatalf("unexpected/duplicate sacct -F -o row %q:\n%s", line, combOut)
			}
			seenComb[f[0]] = true
			if len(f) != 3 || f[1] != wantStates[f[0]] || f[2] != wantLimit {
				t.Errorf("sacct -F -o row %q, want (%q, %q)", line, wantStates[f[0]], wantLimit)
			}
		}
		if len(seenComb) != len(wantLimits) {
			t.Fatalf("sacct -F -o saw %d unique rows, want %d:\n%s", len(seenComb), len(wantLimits), combOut)
		}

		if truncOut, stderr, code := runSacct(t, "--name", "timelimit", "-o=JobID,TimeLimit%5"); code != 0 || stderr != "" || !strings.Contains(truncOut, "6003.0 00:20") || !strings.Contains(truncOut, "6002.0 1-01:") {
			t.Fatalf("sacct -o=JobID,TimeLimit%%5 exit=%d stderr=%q\n%s", code, stderr, truncOut)
		}
		wantMulti := "4930   训练甲 Failed \n                     \n            b        \n4929       ok Running\n"
		if noHeaderOut, stderr, code := runSacct(t, "-n", "-F", "-o=JobID,Comment%.8,State"); code != 0 || stderr != "" || noHeaderOut != wantMulti {
			t.Fatalf("sacct -n -F -o=JobID,Comment%%.8,State exit=%d stderr=%q got=%q", code, stderr, noHeaderOut)
		}

		standaloneJSON, stderr, code := runSacct(t, "--name", "timelimit", "--json")
		combinedJSON, stderr2, code2 := runSacct(t, "--name", "timelimit", "--json", "-F", "-o", "BadField")
		if code != 0 || code2 != 0 || stderr != "" || stderr2 != "" || combinedJSON != standaloneJSON ||
			!strings.Contains(standaloneJSON, `"node_list"`) || strings.Contains(standaloneJSON, `"craned_list"`) ||
			!strings.Contains(standaloneJSON, `"600s"`) || !strings.Contains(standaloneJSON, `"315576000000s"`) || !strings.Contains(standaloneJSON, `"0s"`) {
			t.Fatalf("unexpected sacct --json (codes %d/%d):\n%s", code, code2, standaloneJSON)
		}
	})

	t.Run("option values starting with -o=, --format=, --, or non-ASCII reach query server verbatim", func(t *testing.T) {
		for _, tc := range []struct {
			args          []string
			wantNames     []string
			wantAccounts  []string
			wantSubstrOut string
		}{
			{[]string{"--name", "-o=night", "-o", "JobName"}, []string{"-o=night"}, nil, "JOBNAME"},
			{[]string{"--name", "--format=night", "-F", "-o=JobID,JobName"}, []string{"--format=night"}, nil, longJobName},
			{[]string{"-FA", "-o=ml", "-o=JobID,Account"}, nil, []string{"-o=ml"}, "ACCOUNT"},
			{[]string{"--name", "--", "-o=JobID"}, []string{"--"}, nil, "JOBID"},
			{[]string{"-A中", "--name", "-中", "-o=JobID"}, []string{"-中"}, []string{"中"}, "JOBID"},
		} {
			out, stderr, code := runSacct(t, tc.args...)
			if code != 0 || stderr != "" || !strings.Contains(out, tc.wantSubstrOut) {
				t.Fatalf("sacct %v exit=%d stderr=%q\n%s", tc.args, code, stderr, out)
			}
			req := queryServer.lastRequest()
			if tc.wantNames != nil && !slices.Equal(req.GetFilterJobNames(), tc.wantNames) {
				t.Fatalf("sacct %v FilterJobNames = %q, want %q", tc.args, req.GetFilterJobNames(), tc.wantNames)
			}
			if tc.wantAccounts != nil && !slices.Equal(req.GetFilterAccounts(), tc.wantAccounts) {
				t.Fatalf("sacct %v FilterAccounts = %q, want %q", tc.args, req.GetFilterAccounts(), tc.wantAccounts)
			}
		}
	})

	t.Run("non-ASCII short options, -- positional args, and empty/invalid Slurm formats return expected errors", func(t *testing.T) {
		for _, tc := range []struct {
			args     []string
			wantErr  string
			wantCode int
		}{
			{[]string{"-中"}, "unknown shorthand flag", util.ErrorGeneric},
			{[]string{"-F中"}, "unknown shorthand flag", util.ErrorGeneric},
			{[]string{"-é"}, "unknown shorthand flag", util.ErrorGeneric},
			{[]string{"--", "-o=JobID"}, "accepts 0 arg(s)", util.ErrorGeneric},
			{[]string{"-o", ""}, "Invalid format specifier", util.ErrorInvalidFormat},
			{[]string{"-o="}, "Invalid format specifier", util.ErrorInvalidFormat},
			{[]string{"--format="}, "Invalid format specifier", util.ErrorInvalidFormat},
			{[]string{"-F", "-o", ""}, "Invalid format specifier", util.ErrorInvalidFormat},
			{[]string{"-F", "-o", "BadField"}, "Invalid format specifier", util.ErrorInvalidFormat},
		} {
			out, stderr, code := runSacct(t, tc.args...)
			if code != tc.wantCode || out != "" || !strings.Contains(stderr, tc.wantErr) || strings.Contains(stderr, "panic") {
				t.Fatalf("sacct %v exit=%d stdout=%q stderr=%q, want code=%d err~=%q", tc.args, code, out, stderr, tc.wantCode, tc.wantErr)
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
