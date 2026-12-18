package calloc

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"github.com/PKUHPC/CraneSched/go/internal/util"
	"github.com/spf13/cobra"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

type allocationServer struct {
	protos.UnimplementedCraneForeDServer
	completion      chan *protos.StreamCallocRequest_JobCompleteReq
	disconnect      bool
	cancelBeforeAck bool
}

func (s *allocationServer) CallocStream(stream protos.CraneForeD_CallocStreamServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	if err := stream.Send(&protos.StreamCallocReply{
		Type:    protos.StreamCallocReply_JOB_ID_REPLY,
		Payload: &protos.StreamCallocReply_PayloadJobIdReply{PayloadJobIdReply: &protos.StreamCallocReply_JobIdReply{Ok: true, JobId: 42, StepId: 1}},
	}); err != nil {
		return err
	}
	if err := stream.Send(&protos.StreamCallocReply{
		Type:    protos.StreamCallocReply_JOB_RES_ALLOC_REPLY,
		Payload: &protos.StreamCallocReply_PayloadJobAllocReply{PayloadJobAllocReply: &protos.StreamCallocReply_JobResAllocatedReply{Ok: true}},
	}); err != nil {
		return err
	}
	if s.disconnect {
		return nil
	}
	request, err := stream.Recv()
	if err != nil {
		return err
	}
	s.completion <- request.GetPayloadJobCompleteReq()
	if s.cancelBeforeAck {
		if err := stream.Send(&protos.StreamCallocReply{Type: protos.StreamCallocReply_JOB_CANCEL_REQUEST}); err != nil {
			return err
		}
	}
	return stream.Send(&protos.StreamCallocReply{
		Type:    protos.StreamCallocReply_JOB_COMPLETION_ACK_REPLY,
		Payload: &protos.StreamCallocReply_PayloadJobCompletionAckReply{PayloadJobCompletionAckReply: &protos.StreamCallocReply_JobCompletionAckReply{Ok: true}},
	})
}

// Exercise the real shell and client state machine: failures after allocation
// must complete the server handshake before being returned to the caller.
func TestAllocationShellCleanup(t *testing.T) {
	for _, name := range []string{"pipe", "completion_race", "start_failure", "shell_failure", "disconnect", "sigterm_ignored", "sighup_ignored", "sigterm_exit_zero"} {
		t.Run(name, func(t *testing.T) {
			terminating := strings.HasPrefix(name, "sigterm_") || strings.HasPrefix(name, "sighup_")
			dir := t.TempDir()
			listener, err := net.Listen("unix", filepath.Join(dir, "cfored.sock"))
			if err != nil {
				t.Fatal(err)
			}
			server := grpc.NewServer()
			backend := &allocationServer{completion: make(chan *protos.StreamCallocRequest_JobCompleteReq, 1), disconnect: name == "disconnect", cancelBeforeAck: name == "completion_race"}
			protos.RegisterCraneForeDServer(server, backend)
			go server.Serve(listener)
			defer server.Stop()
			oldVars, oldConfig, oldStdin := gVars, FlagConfigFilePath, os.Stdin
			defer func() { gVars, FlagConfigFilePath, os.Stdin = oldVars, oldConfig, oldStdin }()
			FlagConfigFilePath = filepath.Join(dir, "config.yaml")
			if err := os.WriteFile(FlagConfigFilePath, []byte(fmt.Sprintf("CraneBaseDir: %s\nCranedCforedSockPath: cfored.sock\nCraneCtldForInternalListenPort: \"10011\"\n", dir)), 0600); err != nil {
				t.Fatal(err)
			}
			gVars = GlobalVariables{shellPath: "/bin/sh"}
			gVars.globalCtx, gVars.globalCtxCancel = context.WithTimeout(context.Background(), 5*time.Second)
			defer gVars.globalCtxCancel()
			input, writer, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			defer input.Close()
			os.Stdin = input
			marker := filepath.Join(dir, "job-id")
			script := fmt.Sprintf("printf '%%s' \"$CRANE_JOB_ID\" > '%s'\n", marker)
			if name == "start_failure" {
				gVars.shellPath = filepath.Join(dir, "missing-shell")
			}
			if name == "shell_failure" {
				script = "exit 7\n"
			}
			if name == "disconnect" {
				script = "sleep 30\n"
			}
			if terminating {
				script = fmt.Sprintf("trap '' TERM HUP\nsleep 30 &\necho $! > '%s.child'\necho $$ > '%s'\nwait\n", marker, marker)
				if name == "sigterm_exit_zero" {
					script = fmt.Sprintf("trap 'exit 0' TERM\necho $$ > '%s'\nwhile :; do :; done\n", marker)
				}
			}
			if _, err := writer.WriteString(script); err != nil {
				t.Fatal(err)
			}
			writer.Close()
			if terminating {
				done := make(chan struct{})
				go func() { err = StartCallocStream(&protos.JobToCtld{}); close(done) }()
				defer func() {
					if data, readErr := os.ReadFile(marker); readErr == nil {
						if pid, parseErr := strconv.Atoi(strings.TrimSpace(string(data))); parseErr == nil && pid > 0 {
							_ = syscall.Kill(-pid, syscall.SIGKILL)
						}
					}
					gVars.globalCtxCancel()
					<-done
				}()
				waitForShellPID(t, marker)
				sig := syscall.SIGTERM
				if name == "sighup_ignored" {
					sig = syscall.SIGHUP
				}
				if signalErr := syscall.Kill(os.Getpid(), sig); signalErr != nil {
					t.Fatal(signalErr)
				}
				select {
				case <-done:
				case <-time.After(4 * time.Second):
					t.Fatal("termination signal did not release the allocation")
				}
				if name == "sigterm_ignored" || name == "sighup_ignored" {
					assertProcessExited(t, waitForShellPID(t, marker+".child"))
				}
			} else {
				err = StartCallocStream(&protos.JobToCtld{})
			}
			if (err != nil) != (name == "start_failure" || name == "shell_failure" || name == "disconnect" || terminating) {
				t.Fatalf("unexpected result: %v", err)
			}
			if name == "disconnect" {
				return
			}
			select {
			case completion := <-backend.completion:
				if completion == nil || completion.JobId != 42 || completion.StepId != 1 {
					t.Fatalf("wrong completion: %v", completion)
				}
			default:
				t.Fatal("client returned without releasing its allocation")
			}
			if name == "pipe" || name == "completion_race" {
				data, err := os.ReadFile(marker)
				if err != nil || string(data) != "42" {
					t.Fatalf("shell did not execute with allocation environment: %q, %v", data, err)
				}
			}
		})
	}
}

func TestCallocGresSources(t *testing.T) {
	// Fresh commands keep repeated-option state and values out of RootCmd and
	// the package globals. Restore the process environment after every case.
	clearEnv := func(t *testing.T) {
		t.Helper()
		for _, suffix := range []string{"GRES", "GPUS_PER_NODE", "GPUS", "GPUS_PER_TASK", "GPUS_PER_SOCKET", "GRES_FLAGS", "MEM_PER_GPU", "CPUS_PER_GPU"} {
			name := "SALLOC_" + suffix
			t.Setenv(name, "")
			if err := os.Unsetenv(name); err != nil {
				t.Fatal(err)
			}
		}
	}
	fpgaGPU := &protos.GresMap{NameGresMap: map[string]*protos.GresCount{
		"fpga": {Total: 2},
		"gpu":  {Total: 3, Specified: map[string]uint64{"2080ti": 3}},
	}}
	for _, tc := range []struct {
		name string
		args []string
		env  map[string]string
		want *protos.GresMap
		err  string
	}{
		{name: "omitted"},
		{name: "environment", env: map[string]string{"SALLOC_GRES": "fpga:2", "SALLOC_GPUS_PER_NODE": "2080ti:3"}, want: fpgaGPU},
		{name: "last-cli-gres", args: []string{"--gres=shard:9", "--gres", "none"}, env: map[string]string{"SALLOC_GRES": "invalid::"}, want: &protos.GresMap{}},
		{name: "last-cli-gpu", args: []string{"--gpus-per-node=invalid", "--gpus-per-node=2080ti:3"}, env: map[string]string{"SALLOC_GRES": "fpga:2", "SALLOC_GPUS_PER_NODE": "invalid"}, want: fpgaGPU},
		{name: "cli-gres-env-gpu", args: []string{"--gres=fpga:2"}, env: map[string]string{"SALLOC_GRES": "gpu:1", "SALLOC_GPUS_PER_NODE": "2080ti:3"}, want: fpgaGPU},
		{name: "cli-none", args: []string{"--gres=none"}, want: &protos.GresMap{}},
		{name: "env-none", env: map[string]string{"SALLOC_GRES": "none"}, want: &protos.GresMap{}},
		{name: "cli-zero", args: []string{"--gres=gpu:0"}, want: &protos.GresMap{}},
		{name: "env-zero", env: map[string]string{"SALLOC_GRES": "gpu:0"}, want: &protos.GresMap{}},
		{name: "empty-cli-gres", args: []string{"--gres="}, env: map[string]string{"SALLOC_GRES": "fpga:2"}, err: "invalid --gres:"},
		{name: "empty-cli-gpu", args: []string{"--gpus-per-node="}, env: map[string]string{"SALLOC_GPUS_PER_NODE": "2080ti:3"}, err: "invalid --gpus-per-node:"},
		{name: "empty-env-gres", env: map[string]string{"SALLOC_GRES": ""}, err: "invalid --gres:"},
		{name: "empty-env-gpu", env: map[string]string{"SALLOC_GPUS_PER_NODE": ""}, err: "invalid --gpus-per-node:"},
		{name: "cli-over-empty-env", args: []string{"--gres=fpga:2", "--gpus-per-node=2080ti:3"}, env: map[string]string{"SALLOC_GRES": "", "SALLOC_GPUS_PER_NODE": ""}, want: fpgaGPU},
		{name: "duplicate-gpu", args: []string{"--gres=gpu:1"}, env: map[string]string{"SALLOC_GPUS_PER_NODE": "2080ti:3"}, err: "GPU requested both through --gres and a GPU option"},
		{name: "shard-conflict", args: []string{"--gpus-per-node=2080ti:3"}, env: map[string]string{"SALLOC_GRES": "shard:1"}, err: "gpu and shard cannot be requested together"},
		{name: "unrelated-prefixes", env: map[string]string{"SBATCH_GRES": "invalid::", "SBATCH_GPUS_PER_NODE": "invalid", "SBATCH_GPUS": "1", "SLURM_GRES": "invalid::", "SLURM_GPUS_PER_NODE": "invalid", "SLURM_GPUS": "1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clearEnv(t)
			for name, value := range tc.env {
				t.Setenv(name, value)
			}
			cmd := &cobra.Command{}
			cmd.Flags().String("gres", "", "")
			cmd.Flags().String("gpus-per-node", "", "")
			if err := cmd.ParseFlags(tc.args); err != nil {
				t.Fatal(err)
			}
			got, err := buildGresPerNode(cmd)
			if tc.err != "" {
				if err == nil || !strings.Contains(err.Error(), tc.err) {
					t.Fatalf("resources=%v error=%v, want error containing %q", got, err, tc.err)
				}
				return
			}
			if err != nil || !proto.Equal(got, tc.want) {
				t.Fatalf("resources=%v error=%v, want %v", got, err, tc.want)
			}
		})
	}
	for _, name := range []string{"SALLOC_GPUS", "SALLOC_GPUS_PER_TASK", "SALLOC_GPUS_PER_SOCKET", "SALLOC_GRES_FLAGS", "SALLOC_MEM_PER_GPU", "SALLOC_CPUS_PER_GPU"} {
		t.Run(name, func(t *testing.T) {
			clearEnv(t)
			cmd := &cobra.Command{}
			cmd.Flags().String("gres", "", "")
			if err := cmd.ParseFlags([]string{"--gres=none"}); err != nil {
				t.Fatal(err)
			}
			t.Setenv(name, "1")
			if got, err := buildGresPerNode(cmd); err == nil || err.Error() != "unsupported resource option environment "+name {
				t.Fatalf("resources=%v error=%v, want unsupported environment error", got, err)
			}
			t.Setenv(name, "")
			if got, err := buildGresPerNode(cmd); err != nil || got == nil || len(got.NameGresMap) != 0 {
				t.Fatalf("empty unsupported environment: resources=%v error=%v", got, err)
			}
		})
	}
}

func TestMainCallocRejectsInvalidSignal(t *testing.T) {
	oldSignal := FlagSignal
	t.Cleanup(func() { FlagSignal = oldSignal })

	for _, tt := range []struct {
		input string
		why   string
	}{
		{"", "empty signal"},
		{"R:USR1@65536", "invalid signal time"},
		{"B:USR1@1", "B: is only supported for batch submissions"},
	} {
		t.Run(tt.input, func(t *testing.T) {
			cmd := &cobra.Command{}
			cmd.Flags().StringVar(&FlagSignal, "signal", "", "")
			if err := cmd.ParseFlags([]string{"--signal=" + tt.input}); err != nil {
				t.Fatal(err)
			}
			err := MainCalloc(cmd, nil)
			argErr, ok := errors.AsType[*util.CraneError](err)
			if !ok || argErr.Code != util.ErrorCmdArg || !strings.Contains(argErr.Message, "--signal: "+tt.why) {
				t.Fatalf("got %v, want a --signal argument error containing %q", err, tt.why)
			}
		})
	}
}
