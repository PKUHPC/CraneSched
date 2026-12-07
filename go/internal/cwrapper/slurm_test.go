// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package cwrapper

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
	multiDay := 25*time.Hour + 2*time.Minute + 3*time.Second
	res := func() *protos.ResourceView {
		return &protos.ResourceView{CpuCount: 2, MemoryBytes: 1024 * 1024 * 1024}
	}
	timeLimitReply := &protos.QueryJobsInfoReply{
		Ok: true,
		JobInfoList: []*protos.JobInfo{
			{
				JobId:                     6003,
				Name:                      "timelimit",
				Username:                  "alice",
				Partition:                 "cpu",
				Account:                   "ml",
				NodeNum:                   1,
				Status:                    protos.JobStatus_Running,
				Qos:                       "normal",
				Priority:                  100,
				TimeLimit:                 durationpb.New(10 * time.Minute),
				StartTime:                 timestamppb.New(time.Unix(start, 0)),
				SubmitTime:                timestamppb.New(time.Unix(start-5, 0)),
				ElapsedTime:               durationpb.New(15 * time.Second),
				ReqTotalResView:           res(),
				AllocatedResView:          res(),
				PendingReasonOrCranedList: &protos.JobInfo_CranedList{CranedList: "cn001"},
				QueryVisibility:           protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
				StepInfoList: []*protos.StepInfo{
					{
						JobId:            6003,
						StepId:           1,
						StepType:         protos.StepType_COMMON,
						Name:             "running_sentinel_step",
						NodeNum:          1,
						Status:           protos.JobStatus_Running,
						TimeLimit:        util.InvalidDuration(),
						StartTime:        timestamppb.New(time.Unix(start+1, 0)),
						SubmitTime:       timestamppb.New(time.Unix(start+1, 0)),
						ElapsedTime:      durationpb.New(10 * time.Second),
						ReqTotalResView:  res(),
						AllocatedResView: res(),
						CranedList:       "cn001",
						QueryVisibility:  protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
					},
					{
						JobId:            6003,
						StepId:           2,
						StepType:         protos.StepType_COMMON,
						Name:             "running_explicit_step",
						NodeNum:          1,
						Status:           protos.JobStatus_Running,
						TimeLimit:        durationpb.New(3 * time.Minute),
						StartTime:        timestamppb.New(time.Unix(start+2, 0)),
						SubmitTime:       timestamppb.New(time.Unix(start+2, 0)),
						ElapsedTime:      durationpb.New(5 * time.Second),
						ReqTotalResView:  res(),
						AllocatedResView: res(),
						CranedList:       "cn001",
						QueryVisibility:  protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
					},
				},
			},
			{
				JobId:                     6002,
				Name:                      "timelimit",
				Username:                  "bob",
				Partition:                 "cpu",
				Account:                   "ml",
				NodeNum:                   1,
				Status:                    protos.JobStatus_Completed,
				Qos:                       "normal",
				Priority:                  100,
				TimeLimit:                 durationpb.New(multiDay),
				StartTime:                 timestamppb.New(time.Unix(start, 0)),
				EndTime:                   timestamppb.New(time.Unix(start+30, 0)),
				SubmitTime:                timestamppb.New(time.Unix(start-5, 0)),
				ElapsedTime:               durationpb.New(30 * time.Second),
				ReqTotalResView:           res(),
				AllocatedResView:          res(),
				PendingReasonOrCranedList: &protos.JobInfo_CranedList{CranedList: "cn002"},
				QueryVisibility:           protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
				StepInfoList: []*protos.StepInfo{
					{
						JobId:            6002,
						StepId:           1,
						StepType:         protos.StepType_COMMON,
						Name:             "archived_sentinel_step",
						NodeNum:          1,
						Status:           protos.JobStatus_Completed,
						TimeLimit:        util.InvalidDuration(),
						StartTime:        timestamppb.New(time.Unix(start, 0)),
						EndTime:          timestamppb.New(time.Unix(start+20, 0)),
						SubmitTime:       timestamppb.New(time.Unix(start, 0)),
						ElapsedTime:      durationpb.New(20 * time.Second),
						ReqTotalResView:  res(),
						AllocatedResView: res(),
						CranedList:       "cn002",
						QueryVisibility:  protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
					},
					{
						JobId:            6002,
						StepId:           2,
						StepType:         protos.StepType_COMMON,
						Name:             "old_record_nil_step",
						NodeNum:          1,
						Status:           protos.JobStatus_Completed,
						TimeLimit:        nil,
						StartTime:        timestamppb.New(time.Unix(start, 0)),
						EndTime:          timestamppb.New(time.Unix(start+15, 0)),
						SubmitTime:       timestamppb.New(time.Unix(start, 0)),
						ElapsedTime:      durationpb.New(15 * time.Second),
						ReqTotalResView:  res(),
						AllocatedResView: res(),
						CranedList:       "cn002",
						QueryVisibility:  protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
					},
					{
						JobId:            6002,
						StepId:           3,
						StepType:         protos.StepType_COMMON,
						Name:             "explicit_zero_step",
						NodeNum:          1,
						Status:           protos.JobStatus_Completed,
						TimeLimit:        durationpb.New(0),
						StartTime:        timestamppb.New(time.Unix(start, 0)),
						EndTime:          timestamppb.New(time.Unix(start+10, 0)),
						SubmitTime:       timestamppb.New(time.Unix(start, 0)),
						ElapsedTime:      durationpb.New(10 * time.Second),
						ReqTotalResView:  res(),
						AllocatedResView: res(),
						CranedList:       "cn002",
						QueryVisibility:  protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
					},
				},
			},
			{
				JobId:                     6001,
				Name:                      "timelimit",
				Username:                  "carol",
				Partition:                 "gpu",
				Account:                   "ml",
				NodeNum:                   1,
				Status:                    protos.JobStatus_Failed,
				ExitCode:                  1,
				Qos:                       "normal",
				Priority:                  100,
				TimeLimit:                 util.InvalidDuration(),
				StartTime:                 timestamppb.New(time.Unix(start, 0)),
				EndTime:                   timestamppb.New(time.Unix(start+25, 0)),
				SubmitTime:                timestamppb.New(time.Unix(start-5, 0)),
				ElapsedTime:               durationpb.New(25 * time.Second),
				ReqTotalResView:           res(),
				AllocatedResView:          res(),
				PendingReasonOrCranedList: &protos.JobInfo_CranedList{CranedList: "cn003"},
				QueryVisibility:           protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
				StepInfoList: []*protos.StepInfo{
					{
						JobId:            6001,
						StepId:           1,
						StepType:         protos.StepType_COMMON,
						Name:             "unlimited_sentinel_step",
						NodeNum:          1,
						Status:           protos.JobStatus_Failed,
						ExitCode:         1,
						TimeLimit:        util.InvalidDuration(),
						StartTime:        timestamppb.New(time.Unix(start, 0)),
						EndTime:          timestamppb.New(time.Unix(start+25, 0)),
						SubmitTime:       timestamppb.New(time.Unix(start, 0)),
						ElapsedTime:      durationpb.New(25 * time.Second),
						ReqTotalResView:  res(),
						AllocatedResView: res(),
						CranedList:       "cn003",
						QueryVisibility:  protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
					},
					{
						JobId:            6001,
						StepId:           2,
						StepType:         protos.StepType_COMMON,
						Name:             "unlimited_nil_step",
						NodeNum:          1,
						Status:           protos.JobStatus_Failed,
						ExitCode:         1,
						TimeLimit:        nil,
						StartTime:        timestamppb.New(time.Unix(start, 0)),
						EndTime:          timestamppb.New(time.Unix(start+25, 0)),
						SubmitTime:       timestamppb.New(time.Unix(start, 0)),
						ElapsedTime:      durationpb.New(25 * time.Second),
						ReqTotalResView:  res(),
						AllocatedResView: res(),
						CranedList:       "cn003",
						QueryVisibility:  protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
					},
					{
						JobId:            6001,
						StepId:           3,
						StepType:         protos.StepType_COMMON,
						Name:             "unlimited_parent_finite_step",
						NodeNum:          1,
						Status:           protos.JobStatus_Completed,
						TimeLimit:        durationpb.New(5 * time.Minute),
						StartTime:        timestamppb.New(time.Unix(start, 0)),
						EndTime:          timestamppb.New(time.Unix(start+12, 0)),
						SubmitTime:       timestamppb.New(time.Unix(start, 0)),
						ElapsedTime:      durationpb.New(12 * time.Second),
						ReqTotalResView:  res(),
						AllocatedResView: res(),
						CranedList:       "cn003",
						QueryVisibility:  protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
					},
				},
			},
			{
				JobId:                     6000,
				Name:                      "timelimit",
				Username:                  "dave",
				Partition:                 "cpu",
				Account:                   "ml",
				NodeNum:                   1,
				Status:                    protos.JobStatus_Completed,
				Qos:                       "normal",
				Priority:                  100,
				TimeLimit:                 nil,
				StartTime:                 timestamppb.New(time.Unix(start, 0)),
				EndTime:                   timestamppb.New(time.Unix(start+18, 0)),
				SubmitTime:                timestamppb.New(time.Unix(start-5, 0)),
				ElapsedTime:               durationpb.New(18 * time.Second),
				ReqTotalResView:           res(),
				AllocatedResView:          res(),
				PendingReasonOrCranedList: &protos.JobInfo_CranedList{CranedList: "cn004"},
				QueryVisibility:           protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
				StepInfoList: []*protos.StepInfo{
					{
						JobId:            6000,
						StepId:           1,
						StepType:         protos.StepType_COMMON,
						Name:             "nil_parent_nil_step",
						NodeNum:          1,
						Status:           protos.JobStatus_Completed,
						TimeLimit:        nil,
						StartTime:        timestamppb.New(time.Unix(start, 0)),
						EndTime:          timestamppb.New(time.Unix(start+18, 0)),
						SubmitTime:       timestamppb.New(time.Unix(start, 0)),
						ElapsedTime:      durationpb.New(18 * time.Second),
						ReqTotalResView:  res(),
						AllocatedResView: res(),
						CranedList:       "cn004",
						QueryVisibility:  protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
					},
					{
						JobId:            6000,
						StepId:           2,
						StepType:         protos.StepType_COMMON,
						Name:             "nil_parent_sentinel_step",
						NodeNum:          1,
						Status:           protos.JobStatus_Completed,
						TimeLimit:        util.InvalidDuration(),
						StartTime:        timestamppb.New(time.Unix(start, 0)),
						EndTime:          timestamppb.New(time.Unix(start+18, 0)),
						SubmitTime:       timestamppb.New(time.Unix(start, 0)),
						ElapsedTime:      durationpb.New(18 * time.Second),
						ReqTotalResView:  res(),
						AllocatedResView: res(),
						CranedList:       "cn004",
						QueryVisibility:  protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
					},
					{
						JobId:            6000,
						StepId:           3,
						StepType:         protos.StepType_COMMON,
						Name:             "nil_parent_finite_step",
						NodeNum:          1,
						Status:           protos.JobStatus_Completed,
						TimeLimit:        durationpb.New(2 * time.Minute),
						StartTime:        timestamppb.New(time.Unix(start, 0)),
						EndTime:          timestamppb.New(time.Unix(start+9, 0)),
						SubmitTime:       timestamppb.New(time.Unix(start, 0)),
						ElapsedTime:      durationpb.New(9 * time.Second),
						ReqTotalResView:  res(),
						AllocatedResView: res(),
						CranedList:       "cn004",
						QueryVisibility:  protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
					},
				},
			},
		},
	}
	queryServer := &sacctQueryServer{
		reply: reply,
		repliesByName: map[string]*protos.QueryJobsInfoReply{
			"multiline": multilineReply,
			"timelimit": timeLimitReply,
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

	t.Run("step time limit inherits parent configured limit through sacct wrapper while preserving raw Slurm JSON", func(t *testing.T) {
		wantLimits := map[string]string{
			"6003":   "00:10:00",
			"6003.1": "00:10:00",
			"6003.2": "00:03:00",
			"6002":   "1-01:02:03",
			"6002.1": "1-01:02:03",
			"6002.2": "1-01:02:03",
			"6002.3": "00:00:00",
			"6001":   "unlimited",
			"6001.1": "unlimited",
			"6001.2": "unlimited",
			"6001.3": "00:05:00",
			"6000":   "unlimited",
			"6000.1": "unlimited",
			"6000.2": "unlimited",
			"6000.3": "00:02:00",
		}

		// Standalone sacct -F shows NODELIST header and inherited TIMELIMIT values.
		fullOut, stderr, code := runSacct(t, "--name", "timelimit", "-F")
		if code != 0 || stderr != "" {
			t.Fatalf("sacct -F exit=%d stderr=%q\n%s", code, stderr, fullOut)
		}
		fullLines := strings.Split(strings.TrimSuffix(fullOut, "\n"), "\n")
		if len(fullLines) != len(wantLimits)+1 {
			t.Fatalf("sacct -F got %d lines, want %d:\n%s", len(fullLines), len(wantLimits)+1, fullOut)
		}
		header := fullLines[0]
		if !strings.Contains(header, "NODELIST") || strings.Contains(header, "CRANEDLIST") {
			t.Fatalf("expected NODELIST in sacct -F header: %q", header)
		}
		tlStart := strings.Index(header, "TIMELIMIT")
		nextStart := strings.Index(header, "STARTTIME")
		if tlStart < 0 || nextStart <= tlStart {
			t.Fatalf("could not locate TIMELIMIT column in header: %q", header)
		}
		for _, line := range fullLines[1:] {
			id := strings.Fields(line)[0]
			got := strings.TrimSpace(line[tlStart:nextStart])
			if got != wantLimits[id] {
				t.Errorf("sacct -F row %s TIMELIMIT = %q, want %q", id, got, wantLimits[id])
			}
		}

		// Slurm comma-separated field lists and percent specifiers, standalone and combined with -F.
		for _, args := range [][]string{
			{"--name", "timelimit", "-o", "JobID,TimeLimit"},
			{"--name", "timelimit", "-o=JobID,Timelimit"},
			{"--name", "timelimit", "--format=JobID,TimeLimit"},
			{"--name", "timelimit", "-F", "-o", "JobID,TimeLimit"},
			{"--name", "timelimit", "-F", "-o=JobID,TimeLimit%.5"},
			{"--name", "timelimit", "-o", "%j %l"},
			{"--name", "timelimit", "-F", "-o", "%j %l"},
		} {
			out, stderr, code := runSacct(t, args...)
			if code != 0 || stderr != "" {
				t.Fatalf("sacct %v exit=%d stderr=%q\n%s", args, code, stderr, out)
			}
			lines := strings.Split(strings.TrimSpace(out), "\n")
			if headerFields := strings.Fields(lines[0]); !slices.Equal(headerFields, []string{"JOBID", "TIMELIMIT"}) {
				t.Fatalf("sacct %v header = %v, want [JOBID TIMELIMIT]", args, headerFields)
			}
			if len(lines) != len(wantLimits)+1 {
				t.Fatalf("sacct %v got %d lines, want %d:\n%s", args, len(lines), len(wantLimits)+1, out)
			}
			for _, line := range lines[1:] {
				fields := strings.Fields(line)
				if len(fields) != 2 {
					t.Fatalf("sacct %v row %q has %d fields, want 2", args, line, len(fields))
				}
				if fields[1] != wantLimits[fields[0]] {
					t.Errorf("sacct %v row %s TIMELIMIT = %q, want %q", args, fields[0], fields[1], wantLimits[fields[0]])
				}
			}
		}

		// Standalone sacct -o with explicit narrow width preserves baseline truncation.
		truncOut, stderr, code := runSacct(t, "--name", "timelimit", "-o=JobID,TimeLimit%5")
		if code != 0 || stderr != "" {
			t.Fatalf("sacct -o=JobID,TimeLimit%%5 exit=%d stderr=%q\n%s", code, stderr, truncOut)
		}
		truncByID := make(map[string]string)
		for _, line := range strings.Split(strings.TrimSpace(truncOut), "\n")[1:] {
			fields := strings.Fields(line)
			truncByID[fields[0]] = fields[1]
		}
		if truncByID["6003.1"] != "00:10" || truncByID["6002.2"] != "1-01:" || truncByID["6001.1"] != "unlim" {
			t.Fatalf("standalone sacct -o=JobID,TimeLimit%%5 = %v", truncByID)
		}

		// No-header Slurm wrapper retains inherited values without header.
		noHeaderOut, stderr, code := runSacct(t, "--name", "timelimit", "-n", "-F", "-o=JobID,TimeLimit")
		if code != 0 || stderr != "" {
			t.Fatalf("sacct -n -F -o=JobID,TimeLimit exit=%d stderr=%q\n%s", code, stderr, noHeaderOut)
		}
		if strings.Contains(noHeaderOut, "JOBID") || strings.Contains(noHeaderOut, "TIMELIMIT") {
			t.Fatalf("sacct -n unexpectedly printed header:\n%s", noHeaderOut)
		}
		noHeaderLines := strings.Split(strings.TrimSpace(noHeaderOut), "\n")
		if len(noHeaderLines) != len(wantLimits) {
			t.Fatalf("sacct -n got %d rows, want %d:\n%s", len(noHeaderLines), len(wantLimits), noHeaderOut)
		}
		for _, line := range noHeaderLines {
			fields := strings.Fields(line)
			if len(fields) != 2 || fields[1] != wantLimits[fields[0]] {
				t.Errorf("sacct -n row %q, want TIMELIMIT %q", line, wantLimits[fields[0]])
			}
		}

		// Slurm JSON preserves node_list and raw step time_limit values without inheritance substitution.
		jsonOut, stderr, code := runSacct(t, "--name", "timelimit", "--json")
		if code != 0 || stderr != "" {
			t.Fatalf("sacct --json exit=%d stderr=%q\n%s", code, stderr, jsonOut)
		}
		jsonCombinedOut, stderr, code := runSacct(t, "--name", "timelimit", "--json", "-F", "-o", "JobID,TimeLimit")
		if code != 0 || stderr != "" {
			t.Fatalf("sacct --json -F -o exit=%d stderr=%q\n%s", code, stderr, jsonCombinedOut)
		}
		if jsonOut != jsonCombinedOut {
			t.Fatalf("sacct --json -F -o differs from standalone --json:\nstandalone:\n%s\ncombined:\n%s", jsonOut, jsonCombinedOut)
		}
		if !strings.Contains(jsonOut, `"node_list"`) || strings.Contains(jsonOut, `"craned_list"`) {
			t.Fatalf("unexpected sacct --json node_list output:\n%s", jsonOut)
		}
		var payload struct {
			JobInfoList []struct {
				JobID        uint32  `json:"job_id"`
				TimeLimit    *string `json:"time_limit"`
				StepInfoList []struct {
					StepID    uint32  `json:"step_id"`
					TimeLimit *string `json:"time_limit"`
				} `json:"step_info_list"`
			} `json:"job_info_list"`
		}
		if err := json.Unmarshal([]byte(jsonOut), &payload); err != nil {
			t.Fatalf("invalid sacct JSON: %v\n%s", err, jsonOut)
		}
		checkDuration := func(got *string, want string, present bool, label string) {
			t.Helper()
			if !present {
				if got != nil {
					t.Fatalf("%s time_limit = %q, want omitted", label, *got)
				}
				return
			}
			if got == nil || *got != want {
				t.Fatalf("%s time_limit = %v, want %q", label, got, want)
			}
		}
		for _, job := range payload.JobInfoList {
			switch job.JobID {
			case 6003:
				checkDuration(job.TimeLimit, "600s", true, "job 6003")
				for _, step := range job.StepInfoList {
					if step.StepID == 1 {
						checkDuration(step.TimeLimit, "315576000000s", true, "step 6003.1")
					} else if step.StepID == 2 {
						checkDuration(step.TimeLimit, "180s", true, "step 6003.2")
					}
				}
			case 6002:
				checkDuration(job.TimeLimit, "90123s", true, "job 6002")
				for _, step := range job.StepInfoList {
					switch step.StepID {
					case 1:
						checkDuration(step.TimeLimit, "315576000000s", true, "step 6002.1")
					case 2:
						checkDuration(step.TimeLimit, "", false, "step 6002.2")
					case 3:
						checkDuration(step.TimeLimit, "0s", true, "step 6002.3")
					}
				}
			case 6001:
				checkDuration(job.TimeLimit, "315576000000s", true, "job 6001")
				for _, step := range job.StepInfoList {
					switch step.StepID {
					case 1:
						checkDuration(step.TimeLimit, "315576000000s", true, "step 6001.1")
					case 2:
						checkDuration(step.TimeLimit, "", false, "step 6001.2")
					case 3:
						checkDuration(step.TimeLimit, "300s", true, "step 6001.3")
					}
				}
			case 6000:
				checkDuration(job.TimeLimit, "", false, "job 6000")
				for _, step := range job.StepInfoList {
					switch step.StepID {
					case 1:
						checkDuration(step.TimeLimit, "", false, "step 6000.1")
					case 2:
						checkDuration(step.TimeLimit, "315576000000s", true, "step 6000.2")
					case 3:
						checkDuration(step.TimeLimit, "120s", true, "step 6000.3")
					}
				}
			}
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
