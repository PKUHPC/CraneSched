// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package cwrapper

import (
	"context"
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
	"github.com/PKUHPC/CraneSched/go/internal/cacctmgr"
	"github.com/PKUHPC/CraneSched/go/internal/cbatch"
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
				args := []string{"-test.run=^TestBatchWorkingDirectoryCommandProcess$", "--", commandName, "--config", configPath}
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

func TestBatchWorkingDirectoryCommandProcess(t *testing.T) {
	separator := slices.Index(os.Args, "--")
	if separator < 0 {
		return
	}
	args := os.Args[separator+1:]
	if len(args) == 0 {
		t.Fatal("missing batch command")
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

func TestSacctFullAndFormatCombinations(t *testing.T) {
	const longJobName = "very_long_slurm_accounting_job_name_over_thirty_chars"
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
		},
	}
	server := grpc.NewServer()
	protos.RegisterCraneCtldServer(server, &sacctQueryServer{reply: reply})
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

	runSacct := func(t *testing.T, sacctArgs ...string) (string, error) {
		t.Helper()
		args := []string{"-test.run=^TestBatchWorkingDirectoryCommandProcess$", "--", "sacct", "--config", configPath}
		args = append(args, sacctArgs...)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, executable, args...)
		out, err := cmd.CombinedOutput()
		return string(out), err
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
			out, err := runSacct(t, tc.args...)
			if err != nil {
				t.Fatalf("sacct %v failed: %v\n%s", tc.args, err, out)
			}
			lines := strings.Split(strings.TrimSpace(out), "\n")
			if len(lines) != 2 {
				t.Fatalf("got %d lines, want 2:\n%s", len(lines), out)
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

	t.Run("standalone -F uses Slurm NodeList header", func(t *testing.T) {
		out, err := runSacct(t, "-F")
		if err != nil {
			t.Fatalf("sacct -F failed: %v\n%s", err, out)
		}
		header := strings.Fields(strings.Split(strings.TrimSpace(out), "\n")[0])
		if !slices.Contains(header, "NODELIST") || slices.Contains(header, "CRANEDLIST") {
			t.Fatalf("expected NODELIST in sacct -F header: %v", header)
		}
		if !strings.Contains(out, longJobName) {
			t.Fatalf("expected untruncated job name in sacct -F output:\n%s", out)
		}
	})

	t.Run("json preserves Slurm node_list output", func(t *testing.T) {
		out, err := runSacct(t, "--json")
		if err != nil {
			t.Fatalf("sacct --json failed: %v\n%s", err, out)
		}
		if !strings.Contains(out, `"node_list"`) || strings.Contains(out, `"craned_list"`) {
			t.Fatalf("unexpected sacct --json output:\n%s", out)
		}
	})

	t.Run("full with invalid format fails explicitly", func(t *testing.T) {
		out, err := runSacct(t, "-F", "-o", "BadField")
		if err == nil {
			t.Fatalf("expected sacct -F -o BadField to fail, got:\n%s", out)
		}
		if !strings.Contains(out, "Invalid format specifier") {
			t.Fatalf("expected invalid format error, got:\n%s", out)
		}
	})
}

type sacctQueryServer struct {
	protos.UnimplementedCraneCtldServer
	reply *protos.QueryJobsInfoReply
}

func (s *sacctQueryServer) QueryJobsInfo(_ context.Context, _ *protos.QueryJobsInfoRequest) (*protos.QueryJobsInfoReply, error) {
	return s.reply, nil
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
