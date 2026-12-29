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
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/PKUHPC/CraneSched/go/compat/utils"
	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"google.golang.org/grpc"
)

type srunStreamScenario struct {
	stdout                string
	stdoutFrames          []string
	stopOnInputMarker     string
	cancelOnCompletionReq bool
	taskExits             []*protos.StreamCrunReply_TaskExitStatusReply
	completionStatus      *protos.JobStatus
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
	// Wait for either stdin EOF or a client STEP_COMPLETION_REQUEST (e.g. when
	// a local output/input failure cancels the step before stdin reaches EOF,
	// matching real cfored crun_server.go). The subprocess timeout bounds this wait.
	for {
		inReq, err := stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return err
		}
		if inReq.Type == protos.StreamCrunRequest_STEP_COMPLETION_REQUEST {
			if sc.cancelOnCompletionReq {
				if err := stream.Send(&protos.StreamCrunReply{Type: protos.StreamCrunReply_STEP_CANCEL_REQUEST}); err != nil {
					return err
				}
			}
			break
		}
		if inReq.Type == protos.StreamCrunRequest_TASK_IO_FORWARD {
			payload := inReq.GetPayloadTaskIoForwardReq()
			if payload.GetEof() || (sc.stopOnInputMarker != "" && bytes.Contains(payload.GetMsg(), []byte(sc.stopOnInputMarker))) {
				break
			}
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
	for _, frame := range sc.stdoutFrames {
		finishReplies = append(finishReplies, &protos.StreamCrunReply{
			Type: protos.StreamCrunReply_TASK_IO_FORWARD,
			Payload: &protos.StreamCrunReply_PayloadTaskIoForwardReply{
				PayloadTaskIoForwardReply: &protos.StreamCrunReply_TaskIOForwardReply{
					Msg: []byte(frame),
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

	runSrunSubprocessWithStdout := func(t *testing.T, stdoutOverride io.Writer, extraEnv []string, srunArgs ...string) (*protos.StreamCrunRequest, string, string, int) {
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
		if stdoutOverride != nil {
			cmd.Stdout = stdoutOverride
		} else {
			cmd.Stdout = &stdout
		}
		cmd.Stderr = &stderr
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
	runSrunSubprocess := func(t *testing.T, extraEnv []string, srunArgs ...string) (*protos.StreamCrunRequest, string, string, int) {
		t.Helper()
		return runSrunSubprocessWithStdout(t, nil, extraEnv, srunArgs...)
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
			"--signal=USR1@120",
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
		if len(job.Signals) != 1 || job.Signals[0].SignalNumber != 10 || job.Signals[0].SignalTime != 120 {
			t.Errorf("Signals = %v, want [{SignalNumber:10 SignalTime:120}]", job.Signals)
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

		// Explicit --external-launcher=false overrides inherited SLURM_EXTERNAL_LAUNCHER=1
		// and removes stale SLURM_EXTERNAL_LAUNCHER from workload Env under both default and --export=NONE.
		for _, extraArgs := range [][]string{{"--external-launcher=false", "true"}, {"--external-launcher=no", "--export=NONE", "true"}} {
			extOffReq, extOffOut, extOffErr, extOffCode := runSrunSubprocess(t,
				[]string{"CRANE_JOB_ID=10", "SLURM_JOB_ID=10", "SLURM_EXTERNAL_LAUNCHER=1"},
				extraArgs...,
			)
			if extOffCode != 1 || extOffOut != "" || extOffReq == nil || extOffReq.Type != protos.StreamCrunRequest_STEP_REQUEST {
				t.Fatalf("%v wire check failed: code=%d stdout=%q req=%v stderr=%q", extraArgs, extOffCode, extOffOut, extOffReq, extOffErr)
			}
			stepOff := extOffReq.GetPayloadStepReq().GetStep()
			if stepOff.GetExternalLauncher() {
				t.Errorf("%v leaked ExternalLauncher=true on wire", extraArgs)
			}
			if _, leaked := stepOff.GetEnv()["SLURM_EXTERNAL_LAUNCHER"]; leaked {
				t.Errorf("%v leaked SLURM_EXTERNAL_LAUNCHER in StepToCtld.Env", extraArgs)
			}
		}

		// Cross-job --jobid=42 strips stale parent allocation GPU/GRES/launcher vars from both
		// the immediate step and a nested second-hop srun launched inside job 42, under both
		// default export and --export=NONE.
		for _, extraArgs := range [][]string{{"--jobid=42", "true"}, {"--jobid=42", "--export=NONE", "true"}} {
			crossReq, crossOut, crossErr, crossCode := runSrunSubprocess(t,
				[]string{
					"CRANE_JOB_ID=10", "SLURM_JOB_ID=10",
					"SLURM_STEP_GRES=gres/gpu:2", "SLURM_GRES=gpu:2", "SLURM_GPUS_PER_NODE=2", "SLURM_GPUS=2",
					"SLURM_EXTERNAL_LAUNCHER=1",
				},
				extraArgs...,
			)
			if crossCode != 1 || crossOut != "" || crossReq == nil || crossReq.Type != protos.StreamCrunRequest_STEP_REQUEST {
				t.Fatalf("cross-job %v wire check failed: code=%d stdout=%q req=%v stderr=%q", extraArgs, crossCode, crossOut, crossReq, crossErr)
			}
			crossStep := crossReq.GetPayloadStepReq().GetStep()
			if crossStep.GetGresPerNode() != nil {
				t.Errorf("cross-job %v leaked GresPerNode=%v", extraArgs, crossStep.GetGresPerNode())
			}
			for _, staleKey := range []string{"SLURM_STEP_GRES", "SLURM_GRES", "SLURM_GPUS_PER_NODE", "SLURM_GPUS", "SLURM_EXTERNAL_LAUNCHER"} {
				if _, leaked := crossStep.GetEnv()[staleKey]; leaked {
					t.Errorf("cross-job %v leaked %s in StepToCtld.Env", extraArgs, staleKey)
				}
			}
			// Feed captured step1 Env into a nested second-hop srun on target job 42.
			var hop2Env []string
			for k, v := range crossStep.GetEnv() {
				if k != "CRANE_JOB_ID" && k != "SLURM_JOB_ID" {
					hop2Env = append(hop2Env, k+"="+v)
				}
			}
			hop2Env = append(hop2Env, "CRANE_JOB_ID=42", "SLURM_JOB_ID=42")
			hop2Req, hop2Out, hop2Err, hop2Code := runSrunSubprocess(t, hop2Env, "true")
			if hop2Code != 1 || hop2Out != "" || hop2Req == nil || hop2Req.Type != protos.StreamCrunRequest_STEP_REQUEST {
				t.Fatalf("nested hop2 after %v failed: code=%d stdout=%q req=%v stderr=%q", extraArgs, hop2Code, hop2Out, hop2Req, hop2Err)
			}
			hop2Step := hop2Req.GetPayloadStepReq().GetStep()
			if hop2Step.GetJobId() != 42 || hop2Step.GetGresPerNode() != nil || hop2Step.GetExternalLauncher() {
				t.Errorf("nested hop2 after %v inherited stale parent settings: jobId=%d gres=%v ext=%v",
					extraArgs, hop2Step.GetJobId(), hop2Step.GetGresPerNode(), hop2Step.GetExternalLauncher())
			}
		}

		// Stale-key cleanup without --export must not alter default CRANE_EXPORT_ENV=NONE / GetUserEnv policy.
		preserveReq, preserveOut, preserveErr, preserveCode := runSrunSubprocess(t,
			[]string{
				"CRANE_JOB_ID=10", "SLURM_JOB_ID=10", "SLURM_STEP_GRES=gres/gpu:2",
				"CRANE_EXPORT_ENV=NONE", "ORDINARY_MARKER=drop-me",
			},
			"--jobid=42", "true",
		)
		if preserveCode != 1 || preserveOut != "" || preserveReq == nil || preserveReq.Type != protos.StreamCrunRequest_STEP_REQUEST {
			t.Fatalf("CRANE_EXPORT_ENV=NONE cross-job check failed: code=%d stdout=%q req=%v stderr=%q", preserveCode, preserveOut, preserveReq, preserveErr)
		}
		preserveStep := preserveReq.GetPayloadStepReq().GetStep()
		if !preserveStep.GetGetUserEnv() {
			t.Errorf("stale-key unset broke GetUserEnv=true under CRANE_EXPORT_ENV=NONE")
		}
		if _, leaked := preserveStep.GetEnv()["ORDINARY_MARKER"]; leaked {
			t.Errorf("stale-key unset leaked ORDINARY_MARKER under CRANE_EXPORT_ENV=NONE")
		}
		if _, leaked := preserveStep.GetEnv()["SLURM_STEP_GRES"]; leaked {
			t.Errorf("stale-key unset leaked SLURM_STEP_GRES under CRANE_EXPORT_ENV=NONE")
		}

		// Winning SLURM_NTASKS=4 overrides deprecated SLURM_NPROCS=2 and matches CRANE_NTASKS=4.
		ntasksReq, ntasksOut, ntasksErr, ntasksCode := runSrunSubprocess(t,
			[]string{"CRANE_JOB_ID=10", "CRANE_NTASKS=4", "SLURM_NPROCS=2", "SLURM_NTASKS=4"},
			"true",
		)
		if ntasksCode != 1 || ntasksOut != "" || ntasksReq == nil || ntasksReq.Type != protos.StreamCrunRequest_STEP_REQUEST {
			t.Fatalf("SLURM_NTASKS over SLURM_NPROCS wire check failed: code=%d stdout=%q req=%v stderr=%q", ntasksCode, ntasksOut, ntasksReq, ntasksErr)
		}
		if got := ntasksReq.GetPayloadStepReq().GetStep().GetNtasks(); got != 4 {
			t.Errorf("SLURM_NPROCS=2 SLURM_NTASKS=4 wire Ntasks = %d, want 4", got)
		}

		// Discarded incoherent --ntasks-per-node clears inherited parent CRANE_NTASKS_PER_NODE on the wire,
		// while an unoverridden step continues to inherit it.
		clearReq, clearOut, clearErr, clearCode := runSrunSubprocess(t,
			[]string{"CRANE_JOB_ID=10", "CRANE_NTASKS_PER_NODE=2"},
			"-N", "2", "-n", "4", "--ntasks-per-node=1", "true",
		)
		if clearCode != 1 || clearOut != "" || clearReq == nil || clearReq.Type != protos.StreamCrunRequest_STEP_REQUEST {
			t.Fatalf("cleared tpn wire check failed: code=%d stdout=%q req=%v stderr=%q", clearCode, clearOut, clearReq, clearErr)
		}
		if got := clearReq.GetPayloadStepReq().GetStep().GetNtasksPerNode(); got != 0 {
			t.Errorf("discarded --ntasks-per-node wire NtasksPerNode = %d, want 0 (cleared inherited 2)", got)
		}
		if !strings.Contains(clearErr, "ignoring --ntasks-per-node") {
			t.Errorf("discarded --ntasks-per-node missing warning in stderr: %q", clearErr)
		}
		keepReq, keepOut, keepErr, keepCode := runSrunSubprocess(t,
			[]string{"CRANE_JOB_ID=10", "CRANE_NTASKS_PER_NODE=2"},
			"-N", "2", "-n", "4", "true",
		)
		if keepCode != 1 || keepOut != "" || keepReq == nil || keepReq.Type != protos.StreamCrunRequest_STEP_REQUEST {
			t.Fatalf("inherited tpn control failed: code=%d stdout=%q req=%v stderr=%q", keepCode, keepOut, keepReq, keepErr)
		}
		if got := keepReq.GetPayloadStepReq().GetStep().GetNtasksPerNode(); got != 2 {
			t.Errorf("inherited CRANE_NTASKS_PER_NODE=2 wire NtasksPerNode = %d, want 2", got)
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

		// Crossed STEP_CANCEL_REQUEST while waiting for completion ACK must not log.Fatalf;
		// standalone srun drains to ACK and preserves SLURM_EXIT_ERROR.
		capture.setScenario(&srunStreamScenario{cancelOnCompletionReq: true})
		_, xOut, xErr, xCode := runSrunSubprocess(t, []string{"SLURM_EXIT_ERROR=7"}, "-i", "none", "-o", unwritableDir, "true")
		if xCode != 7 || xOut != "" || !strings.Contains(xErr, "Failed to open file") || strings.Contains(xErr, "JOB_CANCEL_REQUEST in WaitAck") {
			t.Fatalf("crossed STEP_CANCEL_REQUEST in WaitAck: code=%d stdout=%q stderr=%q", xCode, xOut, xErr)
		}

		// Failed stdout sink (/dev/full) reports to stderr, drains past channel capacity without
		// deadlocking, and maps to SLURM_EXIT_ERROR even when the server ACKs normally.
		if fullDev, err := os.OpenFile("/dev/full", os.O_WRONLY, 0); err == nil {
			defer fullDev.Close()
			manyFrames := make([]string, 65)
			for i := range manyFrames {
				manyFrames[i] = "PAYLOAD\n"
			}
			for _, tc := range []struct {
				name string
				sc   *srunStreamScenario
			}{
				{"single frame", &srunStreamScenario{stdout: "PAYLOAD\n"}},
				{"over channel capacity (65 frames)", &srunStreamScenario{stdoutFrames: manyFrames}},
			} {
				capture.setScenario(tc.sc)
				req, _, fullErr, fullCode := runSrunSubprocessWithStdout(t, fullDev, []string{"SLURM_EXIT_ERROR=7"}, "true")
				if fullCode != 7 || req == nil || !strings.Contains(fullErr, "Failed to") {
					t.Fatalf("/dev/full stdout (%s): code=%d req=%v stderr=%q, want exit 7 and stderr diagnostic", tc.name, fullCode, req, fullErr)
				}
			}
		}

		// Local input open/read failures (missing file and directory) map to SLURM_EXIT_ERROR even when task ACK is 0.
		for _, badIn := range []struct {
			name string
			path string
			want string
		}{
			{"missing input file", filepath.Join(unwritableDir, "absent.in"), "Failed to open file"},
			{"directory input file", unwritableDir, "Failed to read from file"},
		} {
			capture.setScenario(&srunStreamScenario{})
			_, inOut, inErr, inCode := runSrunSubprocess(t, []string{"SLURM_EXIT_ERROR=7"}, "-i", badIn.path, "cat")
			if inCode != 7 || inOut != "" || !strings.Contains(inErr, badIn.want) {
				t.Fatalf("%s with SLURM_EXIT_ERROR=7: code=%d stdout=%q stderr=%q", badIn.name, inCode, inOut, inErr)
			}
		}

		// Idle FIFO writer kept open after job ACK must not hang CLI shutdown.
		// Open O_RDWR in the test process so early client failure never blocks openat.
		fifoPath := filepath.Join(unwritableDir, "idle-input.fifo")
		if err := syscall.Mkfifo(fifoPath, 0600); err != nil {
			t.Fatal(err)
		}
		fifoHolder, err := os.OpenFile(fifoPath, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer fifoHolder.Close()
		if _, err := fifoHolder.Write([]byte("fifo-marker\n")); err != nil {
			t.Fatal(err)
		}
		capture.setScenario(&srunStreamScenario{stdout: "FIFO_OK\n", stopOnInputMarker: "fifo-marker"})
		_, fifoOut, fifoErr, fifoCode := runSrunSubprocess(t, nil, "-i", fifoPath, "true")
		if fifoCode != 0 || fifoOut != "FIFO_OK\n" || fifoErr != "" {
			t.Fatalf("idle open FIFO srun: code=%d stdout=%q stderr=%q, want exit 0 and FIFO_OK\\n", fifoCode, fifoOut, fifoErr)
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

		// Unknown options (including Crane-only --config) and invalid CLI --signal
		// setters exit 255 with Try --help on stderr and send zero RPC.
		for _, badFlag := range [][]string{
			{"--bogus"},
			{"--config", configPath, "true"},
			{"--signal=BAD", "--version"},
			{"--signal=R:B:USR1@45", "true"},
			{"--signal=bb:TERM", "true"},
			{"--signal=USR1,TERM", "true"},
		} {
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

		// --test-only with an executable warns on stderr, exits 0, and sends zero RPC,
		// while still rejecting locally detectable invalid resource requests.
		req, stdout, stderr, code = runSrunSubprocess(t, nil, "--test-only", "echo", "hi")
		if code != 0 || req != nil || stdout != "" || !strings.Contains(stderr, "--test-only") {
			t.Fatalf("--test-only echo hi: code=%d req=%v stdout=%q stderr=%q", code, req, stdout, stderr)
		}
		req, stdout, stderr, code = runSrunSubprocess(t, nil, "--test-only", "--pty", "true")
		if code != 0 || req != nil || stdout != "" || !strings.Contains(stderr, "--test-only") {
			t.Fatalf("--test-only --pty true (non-TTY): code=%d req=%v stdout=%q stderr=%q", code, req, stdout, stderr)
		}
		for _, badTestOnly := range [][]string{
			{"--test-only", "-N", "2", "-n", "4", "--ntasks-per-node=1", "true"},
			{"--test-only", "-N", "2", "-n", "4", "--ntasks-per-node=1"},
			{"--test-only", "--pty", "-o", "out.log", "true"},
		} {
			req, stdout, stderr, code = runSrunSubprocess(t, nil, badTestOnly...)
			if code != 1 || req != nil || stdout != "" || !strings.Contains(stderr, "srun: error:") {
				t.Fatalf("%v: code=%d req=%v stdout=%q stderr=%q", badTestOnly, code, req, stdout, stderr)
			}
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
