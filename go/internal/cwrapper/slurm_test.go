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
	step := func(jobID, stepID uint32, st protos.StepType, status protos.JobStatus, node string, limit *durationpb.Duration) *protos.StepInfo {
		return &protos.StepInfo{JobId: jobID, StepId: stepID, StepType: st, Status: status, TimeLimit: limit, CranedList: node, QueryVisibility: protos.QueryVisibility_QUERY_VISIBILITY_DETAILS}
	}
	queryServer := &sacctQueryServer{
		reply: &protos.QueryJobsInfoReply{
			Ok: true,
			JobInfoList: []*protos.JobInfo{
				{
					JobId: 4930, Name: longJobName, Account: "ml", Status: protos.JobStatus_Running,
					TimeLimit: durationpb.New(20 * time.Minute), ExtraAttr: fmt.Sprintf(`{"comment":%q}`, "训练甲\n\nb"),
					PendingReasonOrCranedList: &protos.JobInfo_CranedList{CranedList: "cn001"},
					QueryVisibility:           protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
					StepInfoList: []*protos.StepInfo{
						step(4930, 0, protos.StepType_DAEMON, protos.JobStatus_Running, "cn001", durationpb.New(10*time.Minute)),
						step(4930, 1, protos.StepType_COMMON, protos.JobStatus_Running, "cn001", durationpb.New(3*time.Minute)),
						step(4930, 2, protos.StepType_COMMON, protos.JobStatus_Running, "cn001", durationpb.New(0)),
					},
				},
				{
					JobId: 4929, Name: "ok", Account: "ml", Status: protos.JobStatus_Completed,
					TimeLimit: durationpb.New(25*time.Hour + 2*time.Minute + 3*time.Second), ExtraAttr: `{"comment":"ok"}`,
					PendingReasonOrCranedList: &protos.JobInfo_CranedList{CranedList: "cn002"},
					QueryVisibility:           protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
					StepInfoList: []*protos.StepInfo{
						step(4929, 0, protos.StepType_COMMON, protos.JobStatus_Completed, "cn002", nil),
					},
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
		t.Fatalf("exec sacct %v failed: %v", sacctArgs, err)
		return "", "", -1
	}

	wantLimits := map[string]string{
		"4930": "00:20:00", "4930.0": "00:20:00", "4930.1": "00:03:00", "4930.2": "00:00:00",
		"4929": "1-01:02:03", "4929.0": "1-01:02:03",
	}

	// Standalone -F: Slurm NODELIST header, untruncated JobName, and inherited step time limits.
	fullOut, stderr, code := runSacct(t, "-F")
	fullLines := strings.Split(strings.TrimSuffix(fullOut, "\n"), "\n")
	tlStart, nextStart := strings.Index(fullLines[0], "TIMELIMIT"), strings.Index(fullLines[0], "STARTTIME")
	if code != 0 || stderr != "" || !strings.Contains(fullLines[0], "NODELIST") || strings.Contains(fullLines[0], "CRANEDLIST") ||
		!strings.Contains(fullOut, longJobName) || tlStart < 0 || nextStart <= tlStart || len(fullLines) != len(wantLimits)+1 {
		t.Fatalf("sacct -F exit=%d stderr=%q\n%s", code, stderr, fullOut)
	}
	seenFull := make(map[string]bool, len(wantLimits))
	for _, line := range fullLines[1:] {
		id := strings.Fields(line)[0]
		if want, ok := wantLimits[id]; !ok || seenFull[id] || len(line) < nextStart || strings.TrimSpace(line[tlStart:nextStart]) != want {
			t.Fatalf("sacct -F row %q invalid (want %q):\n%s", line, want, fullOut)
		}
		seenFull[id] = true
	}

	// Combined -F -o= with option-value boundary (-FA -o=ml) reaching gRPC verbatim.
	combOut, stderr, code := runSacct(t, "-FA", "-o=ml", "-o=JobID,State,TimeLimit")
	combLines := strings.Split(strings.TrimSpace(combOut), "\n")
	if code != 0 || stderr != "" || len(combLines) != len(wantLimits)+1 || !slices.Equal(strings.Fields(combLines[0]), []string{"JOBID", "STATE", "TIMELIMIT"}) {
		t.Fatalf("sacct -FA -o=ml -o=... exit=%d stderr=%q\n%s", code, stderr, combOut)
	}
	if got := queryServer.lastRequest().GetFilterAccounts(); !slices.Equal(got, []string{"-o=ml"}) {
		t.Fatalf("FilterAccounts = %q, want [-o=ml]", got)
	}
	seenComb := make(map[string]bool, len(wantLimits))
	for _, line := range combLines[1:] {
		f := strings.Fields(line)
		if want, ok := wantLimits[f[0]]; !ok || seenComb[f[0]] || len(f) != 3 || f[2] != want {
			t.Fatalf("sacct -F -o row %q invalid (want %q):\n%s", line, want, combOut)
		}
		seenComb[f[0]] = true
	}

	// -n -> -N, Slurm %.8 right-align width conversion, and multiline Unicode alignment.
	noHdrOut, stderr, code := runSacct(t, "-n", "-F", "-o=JobID,Comment%.8,State")
	if code != 0 || stderr != "" || strings.Contains(noHdrOut, "JOBID") || !strings.Contains(noHdrOut, "4930     训练甲 Running") || !strings.Contains(noHdrOut, "\n              b          \n") {
		t.Fatalf("sacct -n -F -o=JobID,Comment%%.8,State exit=%d stderr=%q\n%q", code, stderr, noHdrOut)
	}

	// --json activates Slurm node_list mode, ignores invalid -F -o, and keeps raw durations.
	if jsonOut, stderr, code := runSacct(t, "--json", "-F", "-o", "BadField"); code != 0 || stderr != "" ||
		!strings.Contains(jsonOut, `"node_list"`) || strings.Contains(jsonOut, `"craned_list"`) ||
		!strings.Contains(jsonOut, `"600s"`) || !strings.Contains(jsonOut, `"0s"`) {
		t.Fatalf("unexpected sacct --json exit=%d stderr=%q:\n%s", code, stderr, jsonOut)
	}

	// Error exit paths: invalid Slurm format (CraneError) and non-ASCII short flag (generic error, no panic).
	if out, stderr, code := runSacct(t, "-F", "-o", "BadField"); code != util.ErrorInvalidFormat || out != "" || !strings.Contains(stderr, "Invalid format specifier") {
		t.Fatalf("sacct -F -o BadField exit=%d stdout=%q stderr=%q, want %d", code, out, stderr, util.ErrorInvalidFormat)
	}
	if out, stderr, code := runSacct(t, "-中"); code != util.ErrorGeneric || out != "" || !strings.Contains(stderr, "unknown shorthand flag") || strings.Contains(stderr, "panic") {
		t.Fatalf("sacct -中 exit=%d stdout=%q stderr=%q, want %d", code, out, stderr, util.ErrorGeneric)
	}
}

type sacctQueryServer struct {
	protos.UnimplementedCraneCtldServer
	reply *protos.QueryJobsInfoReply
	mu    sync.Mutex
	req   *protos.QueryJobsInfoRequest
}

func (s *sacctQueryServer) QueryJobsInfo(_ context.Context, req *protos.QueryJobsInfoRequest) (*protos.QueryJobsInfoReply, error) {
	s.mu.Lock()
	s.req = req
	s.mu.Unlock()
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
