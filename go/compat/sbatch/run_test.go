// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package sbatch

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PKUHPC/CraneSched/go/compat/utils"
	pb "github.com/PKUHPC/CraneSched/go/generated/protos"
	"github.com/tidwall/gjson"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestGresMissingArgumentDoesNotOverrideHold(t *testing.T) {
	for _, tc := range []struct {
		name, directive, args string
	}{
		{"gpus-per-node", "#SBATCH --gpus-per-node", "--gpus-per-node=1"},
		{"gres", "#SBATCH --gres", "--gres=gpu:1"},
		{"gpus", "#SBATCH --gpus", "--gpus=1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &recorder{jobs: make(chan *pb.JobToCtld, 1)}
			cfg := serveController(t, r)
			var out, diag bytes.Buffer
			args := []string{"sbatch"}
			if tc.args != "" {
				args = append(args, tc.args)
			}
			code := execute(t.Context(), cfg, args, nil,
				strings.NewReader("#!/bin/sh\n"+tc.directive+"\n#SBATCH --hold\ntrue\n"), &out, &diag)
			if code == 0 || len(r.jobs) != 0 || !strings.Contains(diag.String(), "requires an argument") {
				t.Fatalf("code=%d diag=%q submitted=%d", code, diag.String(), len(r.jobs))
			}
		})
	}
	t.Run("valid-count-and-hold", func(t *testing.T) {
		r := &recorder{jobs: make(chan *pb.JobToCtld, 1)}
		cfg := serveController(t, r)
		var out, diag bytes.Buffer
		code := execute(t.Context(), cfg, []string{"sbatch"}, nil,
			strings.NewReader("#!/bin/sh\n#SBATCH --gpus-per-node 2\n#SBATCH --hold\ntrue\n"), &out, &diag)
		if code != 0 || len(r.jobs) != 1 {
			t.Fatalf("code=%d diag=%q\n", code, diag.String())
		}
		j := <-r.jobs
		if !j.GetHold() || j.GresPerNode.GetNameGresMap()["gpu"].GetTotal() != 2 {
			t.Fatalf("hold=%v gres=%v", j.GetHold(), j.GresPerNode)
		}
	})
}

func TestGresMissingArgumentAcrossScriptAndCommandLine(t *testing.T) {
	checkRejected := func(t *testing.T, code int, diag string, submitted int) {
		t.Helper()
		if code == 0 || submitted != 0 || !strings.Contains(diag, "requires an argument") {
			t.Fatalf("code=%d diag=%q submitted=%d", code, diag, submitted)
		}
	}

	t.Run("script-short-option", func(t *testing.T) {
		r := &recorder{jobs: make(chan *pb.JobToCtld, 1)}
		cfg := serveController(t, r)
		var out, diag bytes.Buffer
		code := execute(t.Context(), cfg, []string{"sbatch", "-G1"}, nil,
			strings.NewReader("#!/bin/sh\n#SBATCH -G\n#SBATCH -H\ntrue\n"), &out, &diag)
		checkRejected(t, code, diag.String(), len(r.jobs))
	})

	t.Run("command-line", func(t *testing.T) {
		scriptPath := filepath.Join(t.TempDir(), "job.sh")
		if err := os.WriteFile(scriptPath, []byte("#!/bin/sh\ntrue\n"), 0600); err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			name string
			args []string
		}{
			{"gpus-per-node", []string{"--gpus-per-node", "--hold", "--gpus-per-node=1"}},
			{"gres", []string{"--gres", "--hold", "--gres=gpu:1"}},
			{"gpus", []string{"--gpus", "--hold", "--gpus=1"}},
			{"short-gpus", []string{"-G", "-H", "-G1"}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				r := &recorder{jobs: make(chan *pb.JobToCtld, 1)}
				cfg := serveController(t, r)
				var out, diag bytes.Buffer
				args := append([]string{"sbatch"}, tc.args...)
				args = append(args, scriptPath)
				code := execute(t.Context(), cfg, args, nil, nil, &out, &diag)
				checkRejected(t, code, diag.String(), len(r.jobs))
			})
		}
	})

	t.Run("valid-count-and-hold", func(t *testing.T) {
		for _, tc := range []struct {
			name, directive string
			args            []string
		}{
			{"script-short", "#SBATCH -G2\n#SBATCH -H", nil},
			{"cli-long", "", []string{"--gpus-per-node", "2", "--hold"}},
			{"cli-equals", "", []string{"--gpus-per-node=2", "--hold"}},
			{"cli-short", "", []string{"-G2", "-H"}},
			{"cli-gres", "", []string{"--gres", "gpu:2", "--hold"}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				r := &recorder{jobs: make(chan *pb.JobToCtld, 1)}
				cfg := serveController(t, r)
				var out, diag bytes.Buffer
				body := "#!/bin/sh\ntrue\n"
				if tc.directive != "" {
					body = "#!/bin/sh\n" + tc.directive + "\ntrue\n"
				}
				code := execute(t.Context(), cfg, append([]string{"sbatch"}, tc.args...), nil,
					strings.NewReader(body), &out, &diag)
				if code != 0 || len(r.jobs) != 1 {
					t.Fatalf("code=%d diag=%q submitted=%d", code, diag.String(), len(r.jobs))
				}
				j := <-r.jobs
				if !j.GetHold() || j.GresPerNode.GetNameGresMap()["gpu"].GetTotal() != 2 {
					t.Fatalf("hold=%v gres=%v", j.GetHold(), j.GresPerNode)
				}
			})
		}
	})
}

func TestGresSourceOverrides(t *testing.T) {
	for _, tc := range []struct {
		name, directive string
		args            []string
		count           uint64
	}{
		{"adjacent-marker", "#SBATCH--gres=gpu:2080ti", nil, 1},
		{"cli-overrides-invalid-directive", "#SBATCH --gres=invalid::", []string{"--gres=gpu:2080ti:3"}, 3},
		{"duplicate-cli", "#SBATCH --gres=invalid::", []string{"--gres=invalid::", "--gres=gpu:2080ti:4"}, 4},
		{"none", "#SBATCH --gres=gpu:1", []string{"--gres=none"}, 0},
		{"zero", "#SBATCH --gres=gpu:1", []string{"--gres=gpu:0"}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &recorder{jobs: make(chan *pb.JobToCtld, 1)}
			cfg := serveController(t, r)
			var out, diag bytes.Buffer
			code := execute(t.Context(), cfg, append([]string{"sbatch"}, tc.args...), nil,
				strings.NewReader("#!/bin/sh\n"+tc.directive+"\ntrue\n"), &out, &diag)
			if code != 0 || len(r.jobs) != 1 {
				t.Fatalf("code=%d diag=%q submitted=%d", code, diag.String(), len(r.jobs))
			}
			job := <-r.jobs
			if job.GresPerNode == nil || job.GresPerNode.GetNameGresMap()["gpu"].GetTotal() != tc.count {
				t.Fatalf("request=%v", job.GresPerNode)
			}
		})
	}
}

type recorder struct {
	pb.UnimplementedCraneCtldServer
	mu         sync.Mutex
	jobs       chan *pb.JobToCtld
	replies    []*pb.QueryJobsInfoReply
	errs       []error
	blockFirst chan struct{}
	queries    int
}

func (r *recorder) queryCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.queries
}

func (r *recorder) SubmitBatchJob(ctx context.Context, req *pb.SubmitBatchJobRequest) (*pb.SubmitBatchJobReply, error) {
	r.jobs <- req.Job
	if req.Job.Name == "lost-response" {
		return nil, status.Error(codes.Unavailable, "response lost")
	}
	return &pb.SubmitBatchJobReply{Ok: true, Payload: &pb.SubmitBatchJobReply_JobId{JobId: 97}}, nil
}
func (r *recorder) QueryJobsInfo(ctx context.Context, req *pb.QueryJobsInfoRequest) (*pb.QueryJobsInfoReply, error) {
	if req.Mode != pb.QueryJobsInfoMode_QUERY_JOBS_INFO_ACCOUNTING || req.OmitSteps || !req.GetOptionIncludeCompletedJobs() || len(req.FilterJobIds) != 1 || req.FilterJobIds[0].JobId != 97 {
		return nil, status.Error(codes.InvalidArgument, "unexpected wait query")
	}
	if len(r.replies) > 0 || len(r.errs) > 0 || r.blockFirst != nil {
		r.mu.Lock()
		idx := r.queries
		r.queries++
		r.mu.Unlock()
		if idx == 0 && r.blockFirst != nil {
			<-ctx.Done()
			close(r.blockFirst)
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		if idx < len(r.errs) && r.errs[idx] != nil {
			return nil, r.errs[idx]
		}
		if len(r.replies) > 0 {
			return r.replies[min(idx, len(r.replies)-1)], nil
		}
	}
	return &pb.QueryJobsInfoReply{Ok: true, JobInfoList: []*pb.JobInfo{{JobId: 97, Status: pb.JobStatus_Failed, ExitCode: 7}}}, nil
}

func TestDirectiveHashCompatibility(t *testing.T) {
	for _, tc := range []struct {
		name, directive string
		wantOutput      string
		wantHold        bool
	}{
		{"unquoted-hash-ends-value", "#SBATCH --output=job.out#note --hold", "job.out", false},
		{"quoted-hash-preserved", "#SBATCH --output='job#2.out' --hold", "job#2.out", true},
		{"separate-comment", "#SBATCH --output job.out # comment --hold", "job.out", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &recorder{jobs: make(chan *pb.JobToCtld, 1)}
			cfg := serveController(t, r)
			var out, diag bytes.Buffer
			code := execute(t.Context(), cfg, []string{"sbatch"}, nil,
				strings.NewReader("#!/bin/sh\n"+tc.directive+"\ntrue\n"), &out, &diag)
			if code != 0 || len(r.jobs) != 1 {
				t.Fatalf("code=%d diag=%q submitted=%d", code, diag.String(), len(r.jobs))
			}
			j := <-r.jobs
			if j.GetIoMeta().GetOutputFilePattern() != tc.wantOutput || j.GetHold() != tc.wantHold {
				t.Fatalf("output=%q hold=%v, want %q %v", j.GetIoMeta().GetOutputFilePattern(), j.GetHold(), tc.wantOutput, tc.wantHold)
			}
		})
	}
}

func serveController(t *testing.T, r *recorder) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	pb.RegisterCraneCtldServer(srv, r)
	go srv.Serve(listener)
	t.Cleanup(srv.Stop)
	cfg := filepath.Join(t.TempDir(), "config.yaml")
	port := listener.Addr().(*net.TCPAddr).Port
	if err := os.WriteFile(cfg, []byte(fmt.Sprintf("ControlMachine: \"127.0.0.1\"\nCraneCtldListenPort: \"%d\"\n", port)), 0600); err != nil {
		t.Fatal(err)
	}
	return cfg
}

func TestSubmissionEffects(t *testing.T) {
	r := &recorder{jobs: make(chan *pb.JobToCtld, 10)}
	cfg := serveController(t, r)
	dir := t.TempDir()
	scriptPath := filepath.Join(dir, "job")
	body := "#!/bin/sh\n#SBATCH -J 'from script' --mem=32M\ntrue\n#SBATCH --unsupported-after-body\n"
	if err := os.WriteFile(scriptPath, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name               string
		args, env          []string
		code               int
		out, diag, jobName string
	}{
		{"script", []string{scriptPath}, nil, 0, "Submitted batch job 97\n", "", "from script"},
		{"environment", []string{"--parsable", scriptPath}, []string{"SBATCH_JOB_NAME=from env"}, 0, "97\n", "", "from env"},
		{"CLI and script argv", []string{"-W", "-J", "cli", scriptPath, "", "a b", "--time=5"}, []string{"SBATCH_JOB_NAME=from env"}, 7, "Submitted batch job 97\n", "", "cli"},
		{"all memory", []string{"--mem=0", "--wrap=:"}, nil, 1, "", "all memory", ""},
		{"explicit memory overrides environment kind", []string{"--mem=1GB", "--wrap=:"}, []string{"SBATCH_MEM_PER_CPU=2"}, 0, "Submitted batch job 97\n", "", "wrap"},
		{"env overrides script memory then CLI switches kind", []string{"--mem-per-cpu=1M", scriptPath}, []string{"SBATCH_MEM_PER_NODE=64M"}, 0, "Submitted batch job 97\n", "", "from script"},
		{"explicit memory kinds conflict", []string{"--mem-per-cpu=1M", scriptPath}, nil, 1, "", "mutually exclusive", ""},
		{"environment memory kinds conflict", []string{"--wrap=:"}, []string{"SBATCH_MEM_PER_NODE=2", "SBATCH_MEM_PER_CPU=8"}, 1, "", "SLURM_MEM_PER_CPU, SLURM_MEM_PER_GPU", ""},
		{"SLURM_HOSTFILE unsupported without nodelist", []string{"--wrap=:"}, []string{"SLURM_HOSTFILE=hosts"}, 1, "", "not supported", ""},
		{"SLURM_HOSTFILE ignored when nodelist given", []string{"-w", "n1", "--wrap=:"}, []string{"SLURM_HOSTFILE=hosts"}, 0, "Submitted batch job 97\n", "", "wrap"},
		{"malformed dependency", []string{"--dependency=afterok:not12", "--wrap=:"}, nil, 1, "", "Batch job submission failed: Job dependency problem", ""},
		{"invalid prediction dependency", []string{"--test-only", "--dependency=garbage", "--wrap=:"}, nil, 1, "", "allocation failure: Job dependency problem", ""},
		{"lost response", []string{"-Jlost-response", "--wrap=:"}, nil, 1, "", "could not be confirmed", "lost-response"},
		{"scheduler prediction", []string{"--test-only", "--wrap=:"}, nil, 1, "", "not supported", ""},
		{"constraint", []string{"-Cfeature", "--wrap=:"}, nil, 1, "", "not supported", ""},
		{"conflicting script sources", []string{"--wrap=:", scriptPath}, nil, 1, "", "Script arguments not permitted", ""},
		{"colon in script positional args allowed", []string{scriptPath, "foo", ":", "bar"}, nil, 0, "Submitted batch job 97\n", "", "from script"},
		{"hetjob colon rejected before script", []string{"-N1", ":", "-N2", scriptPath}, nil, 1, "", "heterogeneous jobs", ""},
		{"hetjob colon rejected after option value dashdash", []string{"-J", "--", ":", "-N2", scriptPath}, nil, 1, "", "heterogeneous jobs", ""},
		{"colon after end of options is script path", []string{"--", ":"}, nil, 1, "", "Unable to open file :", ""},
		{"nodes exceeding tasks warns to stderr and clamps", []string{"-N", "2", "-n", "1", "--wrap=:"}, nil, 0, "Submitted batch job 97\n", "sbatch: warning: can't run 1 processes on 2 nodes, setting nnodes to 1\n", "wrap"},
		{"nodes exceeding tasks verbose prints effective nodes", []string{"-v", "-N", "2", "-n", "1", "--wrap=:"}, nil, 0, "Submitted batch job 97\n", "sbatch: nodes               : 1\n", "wrap"},
		{"nodes exceeding tasks suppressed by quiet", []string{"-Q", "-N", "2", "-n", "1", "--wrap=:"}, nil, 0, "", "", "wrap"},
		{"max nodes exceeding tasks clamps silently", []string{"-N", "1-4", "-n", "2", "--wrap=:"}, nil, 0, "Submitted batch job 97\n", "", "wrap"},
		{"node range without ntasks unsupported", []string{"-N", "2-4", "--wrap=:"}, nil, 1, "", "not supported", ""},
		{"node times ntasks-per-node uint32 overflow rejected", []string{"-Q", "-N", "3", "--ntasks-per-node=1431655766", "--wrap=:"}, nil, 255, "", "Numeric argument too large", ""},
		{"requeue env empty accepted", []string{"--wrap=:"}, []string{"SBATCH_REQUEUE="}, 0, "Submitted batch job 97\n", "", "wrap"},
		{"requeue env 1 rejected", []string{"--wrap=:"}, []string{"SBATCH_REQUEUE=1"}, 255, "", "Invalid --requeue specification", ""},
		{"requeue flag 1 rejected", []string{"--requeue=1", "--wrap=:"}, nil, 255, "", "Invalid --requeue specification", ""},
		{"verbose prints raw io path without clean and maps none", []string{"-v", "-D", "/work", "-o", "%x/../out", "-e", "NONE", "--wrap=:"}, nil, 0, "Submitted batch job 97\n", "sbatch: output              : /work/%x/../out\n", "wrap"},
		{"env verbose conflicts with CLI quiet", []string{"-Q", "--wrap=:"}, []string{"SBATCH_DEBUG=1"}, 1, "", "don't specify both --verbose (-v) and --quiet (-Q)", ""},
		{"env verbose leading space conflicts with CLI quiet", []string{"-Q", "--wrap=:"}, []string{"SBATCH_DEBUG= 1"}, 1, "", "don't specify both --verbose (-v) and --quiet (-Q)", ""},
		{"env verbose reset by first CLI -v", []string{"-v", "--wrap=:"}, []string{"SBATCH_DEBUG=2"}, 0, "Submitted batch job 97\n", "sbatch: verbose             : 1\n", "wrap"},
		{"env verbose yes rejected even with -V", []string{"-V"}, []string{"SBATCH_DEBUG=yes"}, 1, "", `Invalid numeric value "yes" for --verbose.`, ""},
		{"env verbose yes rejected", []string{"--wrap=:"}, []string{"SBATCH_DEBUG=yes"}, 1, "", `Invalid numeric value "yes" for --verbose.`, ""},
		{"env verbose negative rejected", []string{"--wrap=:"}, []string{"SBATCH_DEBUG=-1"}, 1, "", `Invalid numeric value "-1" for --verbose.`, ""},
		{"env verbose zero allows quiet", []string{"-Q", "--wrap=:"}, []string{"SBATCH_DEBUG=0"}, 0, "", "", "wrap"},
		{"env verbose empty allows quiet", []string{"-Q", "--wrap=:"}, []string{"SBATCH_DEBUG="}, 0, "", "", "wrap"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out, diag bytes.Buffer
			code := execute(t.Context(), cfg, append([]string{"sbatch"}, tc.args...), tc.env, strings.NewReader(""), &out, &diag)
			if code != tc.code || out.String() != tc.out || !strings.Contains(diag.String(), tc.diag) || (tc.diag == "" && diag.Len() != 0) {
				t.Fatalf("code=%d stdout=%q stderr=%q", code, out.String(), diag.String())
			}
			if tc.jobName == "" {
				if len(r.jobs) != 0 {
					t.Fatal("rejected command submitted a job")
				}
				return
			}
			if len(r.jobs) != 1 {
				t.Fatalf("got %d submissions", len(r.jobs))
			}
			j := <-r.jobs
			if j.Name != tc.jobName {
				t.Errorf("name=%q", j.Name)
			}
			if tc.name == "explicit memory overrides environment kind" && (j.GetMemPerNode() != 1<<30 || j.MemPerCpu != nil) {
				t.Errorf("memory=%v per cpu=%v", j.MemPerNode, j.MemPerCpu)
			}
			if tc.name == "env overrides script memory then CLI switches kind" && (j.GetMemPerCpu() != 1<<20 || j.MemPerNode != nil) {
				t.Errorf("memory=%v per cpu=%v", j.MemPerNode, j.MemPerCpu)
			}
			if tc.name == "CLI and script argv" {
				if args := j.GetBatchMeta().Arguments; !slices.Equal(args, []string{"", "a b", "--time=5"}) || j.ShScript != body || j.GetMemPerNode() != 32<<20 {
					t.Errorf("argv=%q mem=%d script=%q", args, j.GetMemPerNode(), j.ShScript)
				}
			}
			if tc.name == "colon in script positional args allowed" {
				if args := j.GetBatchMeta().Arguments; !slices.Equal(args, []string{"foo", ":", "bar"}) {
					t.Errorf("argv=%q, want [foo : bar]", args)
				}
			}
			if tc.name == "nodes exceeding tasks warns to stderr and clamps" || tc.name == "nodes exceeding tasks verbose prints effective nodes" || tc.name == "nodes exceeding tasks suppressed by quiet" {
				if j.NodeNumMin != 1 || j.NodeNumMax != 1 || j.Ntasks != 1 || j.GetSubmittedSize().GetMaxNodes() != 2 {
					t.Errorf("nodes=%d..%d ntasks=%d submitted=%+v", j.NodeNumMin, j.NodeNumMax, j.Ntasks, j.SubmittedSize)
				}
			}
			if tc.name == "max nodes exceeding tasks clamps silently" {
				if j.NodeNumMin != 1 || j.NodeNumMax != 2 || j.Ntasks != 2 || j.GetSubmittedSize().GetMaxNodes() != 4 {
					t.Errorf("nodes=%d..%d ntasks=%d submitted=%+v", j.NodeNumMin, j.NodeNumMax, j.Ntasks, j.SubmittedSize)
				}
			}
			if tc.name == "verbose prints raw io path without clean and maps none" {
				if !strings.Contains(diag.String(), "sbatch: error               : /dev/null\n") {
					t.Errorf("stderr=%q missing mapped /dev/null for error", diag.String())
				}
			}
		})
	}
}

func TestWaitExitStatus(t *testing.T) {
	for _, tc := range []struct {
		job  *pb.JobInfo
		want int
	}{
		{&pb.JobInfo{Status: pb.JobStatus_Cancelled, ExitCode: 320}, 0},
		{&pb.JobInfo{Status: pb.JobStatus_Cancelled, NodeNum: 1, ExecutionNode: []string{"n1"}, ExitCode: 271}, 1},
		{&pb.JobInfo{Status: pb.JobStatus_Failed, ExitCode: 7}, 7},
	} {
		if got := waitExitStatus(tc.job); got != tc.want {
			t.Errorf("status=%v exit=%d nodes=%d: got %d, want %d", tc.job.Status, tc.job.ExitCode, tc.job.NodeNum, got, tc.want)
		}
	}
}

func TestWaitArrayWaitsForRunningChildrenAndRejectsTruncatedResults(t *testing.T) {
	spec := &pb.ArraySpec{Start: 0, End: 1}
	parentCancelled := &pb.JobInfo{JobId: 97, ArraySpec: spec, Status: pb.JobStatus_Cancelled, ExitCode: 320}
	childRunning := &pb.JobInfo{JobId: 98, ArrayTask: &pb.ArrayTaskIdentity{ArrayJobId: 97, TaskId: 0}, Status: pb.JobStatus_Running, NodeNum: 1, ExecutionNode: []string{"n1"}}
	childKilled := &pb.JobInfo{JobId: 98, ArrayTask: &pb.ArrayTaskIdentity{ArrayJobId: 97, TaskId: 0}, Status: pb.JobStatus_Cancelled, NodeNum: 1, ExecutionNode: []string{"n1"}, ExitCode: 271}

	newSession := func(t *testing.T, replies []*pb.QueryJobsInfoReply) (*utils.Session, *recorder) {
		t.Helper()
		r := &recorder{replies: replies}
		session, err := utils.OpenSession(t.Context(), serveController(t, r))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = session.Close() })
		return session, r
	}

	t.Run("waits for active child after parent cancellation", func(t *testing.T) {
		session, r := newSession(t, []*pb.QueryJobsInfoReply{
			{Ok: true, JobInfoList: []*pb.JobInfo{parentCancelled, childRunning}},
			{Ok: true, JobInfoList: []*pb.JobInfo{parentCancelled, childKilled}},
		})
		code, err := waitJob(t.Context(), session, 97, spec)
		if err != nil || code != 1 || r.queryCount() != 2 {
			t.Fatalf("code=%d err=%v queries=%d, want code=1 err=nil queries=2", code, err, r.queryCount())
		}
	})

	t.Run("rejects truncated reply before deciding parent completion", func(t *testing.T) {
		session, _ := newSession(t, []*pb.QueryJobsInfoReply{
			{Ok: true, HasMore: true, JobInfoList: []*pb.JobInfo{parentCancelled}},
		})
		if _, err := waitJob(t.Context(), session, 97, spec); err == nil || !strings.Contains(err.Error(), "Incomplete status query") {
			t.Fatalf("err=%v, want incomplete status query error", err)
		}
	})

	t.Run("retries transient query error and fails permanent error", func(t *testing.T) {
		orig := waitPollInterval
		waitPollInterval = 10 * time.Millisecond
		t.Cleanup(func() { waitPollInterval = orig })

		r := &recorder{
			errs:    []error{status.Error(codes.Unavailable, "ctld restarting"), nil},
			replies: []*pb.QueryJobsInfoReply{nil, {Ok: true, JobInfoList: []*pb.JobInfo{{JobId: 97, Status: pb.JobStatus_Failed, ExitCode: 7}}}},
		}
		session, err := utils.OpenSession(t.Context(), serveController(t, r))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = session.Close() })
		code, err := waitJob(t.Context(), session, 97, nil)
		if err != nil || code != 7 || r.queryCount() != 2 {
			t.Fatalf("transient retry: code=%d err=%v queries=%d", code, err, r.queryCount())
		}

		rPerm := &recorder{errs: []error{status.Error(codes.PermissionDenied, "forbidden")}}
		sessionPerm, err := utils.OpenSession(t.Context(), serveController(t, rPerm))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = sessionPerm.Close() })
		if _, err := waitJob(t.Context(), sessionPerm, 97, nil); status.Code(err) != codes.PermissionDenied || rPerm.queryCount() != 1 {
			t.Fatalf("permanent error: err=%v queries=%d", err, rPerm.queryCount())
		}
	})

	t.Run("retries stalled query after per-poll timeout", func(t *testing.T) {
		origPoll, origTimeout := waitPollInterval, waitQueryTimeout
		waitPollInterval = 5 * time.Millisecond
		waitQueryTimeout = 100 * time.Millisecond
		t.Cleanup(func() {
			waitPollInterval = origPoll
			waitQueryTimeout = origTimeout
		})

		r := &recorder{
			blockFirst: make(chan struct{}),
			replies: []*pb.QueryJobsInfoReply{
				nil,
				{Ok: true, JobInfoList: []*pb.JobInfo{{JobId: 97, Status: pb.JobStatus_Completed, ExitCode: 0}}},
			},
		}
		session, err := utils.OpenSession(t.Context(), serveController(t, r))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = session.Close() })
		code, err := waitJob(t.Context(), session, 97, nil)
		if err != nil || code != 0 {
			t.Fatalf("stalled poll retry: code=%d err=%v", code, err)
		}
		select {
		case <-r.blockFirst:
		case <-t.Context().Done():
			t.Fatal("timed out waiting for first stalled handler to exit")
		}
		if queries := r.queryCount(); queries != 2 {
			t.Fatalf("stalled poll retry: queries=%d, want 2", queries)
		}
	})
}

func TestOverriddenInvalidOptionsAndRelativeScriptWithChdir(t *testing.T) {
	r := &recorder{jobs: make(chan *pb.JobToCtld, 4)}
	cfg := serveController(t, r)
	root := t.TempDir()
	submitDir := filepath.Join(root, "submit")
	workDir := filepath.Join(root, "work")
	for _, d := range []string{filepath.Join(submitDir, "sub"), filepath.Join(workDir, "sub")} {
		if err := os.MkdirAll(d, 0700); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("overridden invalid directive fails before RPC", func(t *testing.T) {
		badScript := filepath.Join(root, "bad-time.sh")
		if err := os.WriteFile(badScript, []byte("#!/bin/sh\n#SBATCH --time=bad\ntrue\n"), 0600); err != nil {
			t.Fatal(err)
		}
		var out, diag bytes.Buffer
		code := execute(t.Context(), cfg, []string{"sbatch", "-t", "1", badScript}, nil, strings.NewReader(""), &out, &diag)
		if code != 255 || !strings.Contains(diag.String(), "Invalid --time specification") || len(r.jobs) != 0 {
			t.Fatalf("code=%d diag=%q submitted=%d", code, diag.String(), len(r.jobs))
		}
	})

	t.Run("overridden valid syntax capability option succeeds", func(t *testing.T) {
		capScript := filepath.Join(root, "mem0.sh")
		if err := os.WriteFile(capScript, []byte("#!/bin/sh\n#SBATCH --mem=0\ntrue\n"), 0600); err != nil {
			t.Fatal(err)
		}
		var out, diag bytes.Buffer
		code := execute(t.Context(), cfg, []string{"sbatch", "--mem=32M", capScript}, nil, strings.NewReader(""), &out, &diag)
		if code != 0 || diag.Len() != 0 || len(r.jobs) != 1 {
			t.Fatalf("code=%d diag=%q submitted=%d", code, diag.String(), len(r.jobs))
		}
		<-r.jobs
	})

	t.Run("relative script lookup matches Slurm search_path with -D", func(t *testing.T) {
		files := map[string]string{
			filepath.Join(submitDir, "job.sh"):        "#!/bin/sh\necho from-submit-dot\n",
			filepath.Join(workDir, "job.sh"):          "#!/bin/sh\necho from-work-dot\n",
			filepath.Join(submitDir, "sub", "job.sh"): "#!/bin/sh\necho from-submit-sub\n",
			filepath.Join(workDir, "sub", "job.sh"):   "#!/bin/sh\necho from-work-sub\n",
		}
		for p, content := range files {
			if err := os.WriteFile(p, []byte(content), 0600); err != nil {
				t.Fatal(err)
			}
		}
		origWD, err := os.Getwd()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chdir(origWD) })
		if err := os.Chdir(submitDir); err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct{ arg, wantBody string }{
			{"./job.sh", "from-submit-dot"},
			{"job.sh", "from-work-dot"},
			{"sub/job.sh", "from-work-sub"},
		} {
			var out, diag bytes.Buffer
			code := execute(t.Context(), cfg, []string{"sbatch", "-D", workDir, tc.arg}, nil, strings.NewReader(""), &out, &diag)
			if code != 0 || len(r.jobs) != 1 {
				t.Fatalf("%s: code=%d diag=%q", tc.arg, code, diag.String())
			}
			j := <-r.jobs
			if !strings.Contains(j.ShScript, tc.wantBody) {
				t.Fatalf("%s: script=%q want substring %q", tc.arg, j.ShScript, tc.wantBody)
			}
		}

		// Preserve raw symlink/.. components in -D so OS path resolution follows
		// the symlink's real parent rather than filepath.Clean's lexical parent.
		symRoot := t.TempDir()
		realParent := filepath.Join(symRoot, "real-parent")
		realChild := filepath.Join(realParent, "child")
		linkBase := filepath.Join(symRoot, "link-base")
		if err := os.MkdirAll(realChild, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(linkBase, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(realChild, filepath.Join(linkBase, "via")); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(realParent, "sym.sh"), []byte("#!/bin/sh\necho from-real-parent\n"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(linkBase, "sym.sh"), []byte("#!/bin/sh\necho from-link-base\n"), 0600); err != nil {
			t.Fatal(err)
		}
		symlinkParent := filepath.Join(linkBase, "via") + "/.."
		var out, diag bytes.Buffer
		code := execute(t.Context(), cfg, []string{"sbatch", "-D", symlinkParent, "sym.sh"}, nil, strings.NewReader(""), &out, &diag)
		if code != 0 || len(r.jobs) != 1 {
			t.Fatalf("symlink -D: code=%d diag=%q", code, diag.String())
		}
		j := <-r.jobs
		if j.Cwd != symlinkParent || !strings.Contains(j.ShScript, "from-real-parent") {
			t.Fatalf("symlink -D: cwd=%q script=%q", j.Cwd, j.ShScript)
		}
	})
}

func TestScriptDirectivesChdirAndSignal(t *testing.T) {
	r := &recorder{jobs: make(chan *pb.JobToCtld, 4)}
	cfg := serveController(t, r)
	root := t.TempDir()
	submitDir := filepath.Join(root, "submit")
	absoluteDir := filepath.Join(root, "abs")
	if err := os.MkdirAll(submitDir, 0700); err != nil {
		t.Fatal(err)
	}
	origWD, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chdir(origWD) })
	if err := os.Chdir(submitDir); err != nil {
		t.Fatal(err)
	}
	scriptPath := filepath.Join(root, "directive.sh")

	for _, tc := range []struct {
		name      string
		directive string
		args      []string
		wantCwd   string
		wantOut   string
	}{
		{"dot", "#SBATCH --chdir=.\n#SBATCH -o rel.out", nil, submitDir + "/.", "rel.out"},
		{"relative", "#SBATCH --chdir=results\n#SBATCH -o rel.out", nil, filepath.Join(submitDir, "results"), "rel.out"},
		{"cwd_with_percent", "#SBATCH --chdir=run%j\n#SBATCH -o rel.out", nil, filepath.Join(submitDir, "run%j"), "rel.out"},
		{"parent", "#SBATCH --chdir=../results", nil, submitDir + "/../results", "slurm-%j.out"},
		{"absolute", "#SBATCH --chdir=" + absoluteDir, nil, absoluteDir, "slurm-%j.out"},
		{"cli_overrides_script", "#SBATCH --chdir=" + absoluteDir, []string{"-D", "results"}, filepath.Join(submitDir, "results"), "slurm-%j.out"},
	} {
		t.Run("chdir/"+tc.name, func(t *testing.T) {
			if err := os.WriteFile(scriptPath, []byte("#!/bin/sh\n"+tc.directive+"\npwd\n"), 0600); err != nil {
				t.Fatal(err)
			}
			var out, diag bytes.Buffer
			code := execute(t.Context(), cfg, append(append([]string{"sbatch"}, tc.args...), scriptPath), nil, strings.NewReader(""), &out, &diag)
			if code != 0 || diag.Len() != 0 || len(r.jobs) != 1 {
				t.Fatalf("code=%d diag=%q submitted=%d", code, diag.String(), len(r.jobs))
			}
			j := <-r.jobs
			if j.Cwd != tc.wantCwd || j.SubmitDir != submitDir || j.GetIoMeta().GetOutputFilePattern() != tc.wantOut {
				t.Fatalf("cwd=%q submitDir=%q out=%q, want %q / %q / %q", j.Cwd, j.SubmitDir, j.GetIoMeta().GetOutputFilePattern(), tc.wantCwd, submitDir, tc.wantOut)
			}
		})
	}

	t.Run("signal_valid_override_and_invalid", func(t *testing.T) {
		if err := os.WriteFile(scriptPath, []byte("#!/bin/sh\n#SBATCH --signal=B:USR1@0\ntrue\n"), 0600); err != nil {
			t.Fatal(err)
		}
		var out, diag bytes.Buffer
		if code := execute(t.Context(), cfg, []string{"sbatch", scriptPath}, nil, strings.NewReader(""), &out, &diag); code != 0 || len(r.jobs) != 1 {
			t.Fatalf("script signal: code=%d diag=%q", code, diag.String())
		}
		if j := <-r.jobs; len(j.Signals) != 1 || j.Signals[0].SignalTime != 0 {
			t.Fatalf("script signals=%v", j.Signals)
		}

		out.Reset()
		diag.Reset()
		if code := execute(t.Context(), cfg, []string{"sbatch", "--signal=R:64@65535", scriptPath}, nil, strings.NewReader(""), &out, &diag); code != 0 || len(r.jobs) != 1 {
			t.Fatalf("cli override signal: code=%d diag=%q", code, diag.String())
		}
		if j := <-r.jobs; len(j.Signals) != 1 || j.Signals[0].SignalTime != 65535 {
			t.Fatalf("cli override signals=%v", j.Signals)
		}

		if err := os.WriteFile(scriptPath, []byte("#!/bin/sh\n#SBATCH --signal=R:USR1@65536\ntrue\n"), 0600); err != nil {
			t.Fatal(err)
		}
		out.Reset()
		diag.Reset()
		if code := execute(t.Context(), cfg, []string{"sbatch", "--signal=USR1", scriptPath}, nil, strings.NewReader(""), &out, &diag); code != 1 || !strings.Contains(diag.String(), "Invalid --signal") || len(r.jobs) != 0 {
			t.Fatalf("invalid script signal: code=%d diag=%q submitted=%d", code, diag.String(), len(r.jobs))
		}
	})

	t.Run("pbs_export_preserves_sbatch_export", func(t *testing.T) {
		if err := os.WriteFile(scriptPath, []byte("#!/bin/sh\n#SBATCH --export=ALL\n#PBS -v FOO=bar\ntrue\n"), 0600); err != nil {
			t.Fatal(err)
		}
		var out, diag bytes.Buffer
		env := []string{"TOKEN=abc"}
		if code := execute(t.Context(), cfg, []string{"sbatch", scriptPath}, env, strings.NewReader(""), &out, &diag); code != 0 || len(r.jobs) != 1 {
			t.Fatalf("pbs export merge: code=%d diag=%q submitted=%d", code, diag.String(), len(r.jobs))
		}
		j := <-r.jobs
		if j.Env["TOKEN"] != "abc" || j.Env["FOO"] != "bar" {
			t.Fatalf("expected TOKEN and FOO in env, got %v", j.Env)
		}

		out.Reset()
		diag.Reset()
		if code := execute(t.Context(), cfg, []string{"sbatch", "--export=CLI=1", scriptPath}, env, strings.NewReader(""), &out, &diag); code != 0 || len(r.jobs) != 1 {
			t.Fatalf("cli export override: code=%d diag=%q submitted=%d", code, diag.String(), len(r.jobs))
		}
		j = <-r.jobs
		if j.Env["CLI"] != "1" || j.Env["TOKEN"] != "" || j.Env["FOO"] != "" {
			t.Fatalf("CLI --export must override script directives, got %v", j.Env)
		}
	})
}

func TestMailOptions(t *testing.T) {
	r := &recorder{jobs: make(chan *pb.JobToCtld, 4)}
	cfg := serveController(t, r)
	dir := t.TempDir()

	for _, tc := range []struct {
		name         string
		args         []string
		wantCode     int
		wantDiag     string
		forbidDiag   string
		wantMailType string
		wantMailUser string
		expectSubmit bool
	}{
		{
			name:         "multi_event_without_user_leaves_mail_user_empty",
			args:         []string{"--mail-type=end,fail", "--wrap=:"},
			wantMailType: "END,FAIL",
			expectSubmit: true,
		},
		{
			name:         "user_only_without_type",
			args:         []string{"--mail-user=u@pku.edu.cn,alice", "--wrap=:"},
			wantMailUser: "u@pku.edu.cn,alice",
			expectSubmit: true,
		},
		{
			name:         "time_limit_90_degrades_with_warning",
			args:         []string{"--mail-type=TIME_LIMIT_90", "--wrap=:"},
			wantDiag:     "sbatch: warning: --mail-type=TIME_LIMIT_90",
			wantMailType: "TIMELIMIT",
			expectSubmit: true,
		},
		{
			name:         "quiet_suppresses_degradation_warning",
			args:         []string{"-Q", "--mail-type=TIME_LIMIT_90", "--wrap=:"},
			wantMailType: "TIMELIMIT",
			expectSubmit: true,
		},
		{
			name:         "slurm_permissive_ignores_unknown_alongside_valid",
			args:         []string{"--mail-type=END,BOGUS", "--wrap=:"},
			wantMailType: "END",
			expectSubmit: true,
		},
		{
			name:         "verbose_prints_normalized_mail_type",
			args:         []string{"-v", "--mail-type=time_limit,end", "--wrap=:"},
			wantDiag:     "sbatch: mail-type           : TIMELIMIT,END\n",
			wantMailType: "TIMELIMIT,END",
			expectSubmit: true,
		},
		{
			name:         "rpc_error_emits_no_mail_warning",
			args:         []string{"-Jlost-response", "--mail-type=TIME_LIMIT_90", "--wrap=:"},
			wantCode:     1,
			wantDiag:     "could not be confirmed",
			forbidDiag:   "degrading to TIMELIMIT",
			wantMailType: "TIMELIMIT",
			expectSubmit: true,
		},
		{
			name:     "invalid_mail_user_rejected",
			args:     []string{"--mail-user=-Ssendmail=/bin/sh", "--wrap=:"},
			wantCode: 255,
			wantDiag: "Invalid --mail-user specification",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Cleanup(func() {
				for len(r.jobs) > 0 {
					<-r.jobs
				}
			})
			var out, diag bytes.Buffer
			code := execute(t.Context(), cfg, append([]string{"sbatch"}, tc.args...), nil, strings.NewReader(""), &out, &diag)
			if code != tc.wantCode {
				t.Fatalf("code=%d, want %d; stdout=%q stderr=%q", code, tc.wantCode, out.String(), diag.String())
			}
			if tc.wantDiag == "" && diag.Len() != 0 {
				t.Fatalf("unexpected stderr=%q", diag.String())
			}
			if tc.wantDiag != "" && !strings.Contains(diag.String(), tc.wantDiag) {
				t.Fatalf("stderr=%q missing %q", diag.String(), tc.wantDiag)
			}
			if tc.forbidDiag != "" && strings.Contains(diag.String(), tc.forbidDiag) {
				t.Fatalf("stderr=%q must not contain %q", diag.String(), tc.forbidDiag)
			}
			if !tc.expectSubmit {
				if len(r.jobs) != 0 {
					t.Fatal("rejected command submitted a job")
				}
				return
			}
			if len(r.jobs) != 1 {
				t.Fatalf("got %d submissions, want 1", len(r.jobs))
			}
			j := <-r.jobs
			if got := gjson.Get(j.ExtraAttr, "mail.type").String(); got != tc.wantMailType {
				t.Errorf("mail.type=%q, want %q (extra=%s)", got, tc.wantMailType, j.ExtraAttr)
			}
			if got := gjson.Get(j.ExtraAttr, "mail.user").String(); got != tc.wantMailUser {
				t.Errorf("mail.user=%q, want %q (extra=%s)", got, tc.wantMailUser, j.ExtraAttr)
			}
		})
	}

	t.Run("overridden_invalid_script_mail_type_rejected_early", func(t *testing.T) {
		badScript := filepath.Join(dir, "bad-mail.sh")
		if err := os.WriteFile(badScript, []byte("#!/bin/sh\n#SBATCH --mail-type=bogus\ntrue\n"), 0600); err != nil {
			t.Fatal(err)
		}
		var out, diag bytes.Buffer
		code := execute(t.Context(), cfg, []string{"sbatch", "--mail-type=END", badScript}, nil, strings.NewReader(""), &out, &diag)
		if code != 255 || !strings.Contains(diag.String(), "Invalid --mail-type specification") || len(r.jobs) != 0 {
			t.Fatalf("code=%d diag=%q submitted=%d", code, diag.String(), len(r.jobs))
		}
	})

	t.Run("cli_override_suppresses_script_degradation_warning", func(t *testing.T) {
		t.Cleanup(func() {
			for len(r.jobs) > 0 {
				<-r.jobs
			}
		})
		warnScript := filepath.Join(dir, "warn-mail.sh")
		if err := os.WriteFile(warnScript, []byte("#!/bin/sh\n#SBATCH --mail-type=TIME_LIMIT_90\ntrue\n"), 0600); err != nil {
			t.Fatal(err)
		}
		var out, diag bytes.Buffer
		code := execute(t.Context(), cfg, []string{"sbatch", "--mail-type=END", warnScript}, nil, strings.NewReader(""), &out, &diag)
		if code != 0 || diag.Len() != 0 || len(r.jobs) != 1 {
			t.Fatalf("code=%d diag=%q submitted=%d", code, diag.String(), len(r.jobs))
		}
		if j := <-r.jobs; gjson.Get(j.ExtraAttr, "mail.type").String() != "END" {
			t.Fatalf("mail.type=%q, want END", gjson.Get(j.ExtraAttr, "mail.type").String())
		}
	})

	t.Run("pbs_unrecognized_mail_option_exits_255", func(t *testing.T) {
		pbsScript := filepath.Join(dir, "pbs-mail.sh")
		if err := os.WriteFile(pbsScript, []byte("#!/bin/sh\n#PBS -m p\ntrue\n"), 0600); err != nil {
			t.Fatal(err)
		}
		var out, diag bytes.Buffer
		code := execute(t.Context(), cfg, []string{"sbatch", pbsScript}, nil, strings.NewReader(""), &out, &diag)
		if code != 255 || !strings.Contains(diag.String(), "Invalid --mail-type specification") || len(r.jobs) != 0 {
			t.Fatalf("code=%d diag=%q submitted=%d", code, diag.String(), len(r.jobs))
		}
	})
}
