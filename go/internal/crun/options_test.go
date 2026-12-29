/**
 * Copyright (c) 2026 Peking University and Peking University
 * Changsha Institute for Computing and Digital Economy
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of the
 * License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */

package crun

import (
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"github.com/PKUHPC/CraneSched/go/internal/util"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestBuildSubmissionJobOptions(t *testing.T) {
	t.Setenv("CRANE_JOB_ID", "")
	if err := os.Unsetenv("CRANE_JOB_ID"); err != nil {
		t.Fatal(err)
	}

	begin := timestamppb.New(time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC))
	deadline := timestamppb.New(time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC))
	appendMode := false
	wckey := "proj1"

	sub, err := buildSubmission(RunOptions{
		ExecutionSettings: ExecutionSettings{
			ConfigFilePath:    "",
			ConfigFilePathSet: true,
			LocalFileAppend:   false,
			QuitOnInterrupt:   true,
		},
		NodesMin:         2,
		NodesMax:         4,
		NodesSet:         true,
		Ntasks:           8,
		NtasksSet:        true,
		CpusPerTask:      2,
		CpusPerTaskSet:   true,
		TimeLimit:        &durationpb.Duration{Seconds: 300},
		BeginTime:        begin,
		DeadlineTime:     deadline,
		Wckey:            &wckey,
		IoOpenModeAppend: &appendMode,
		PrebuiltEnv:      map[string]string{"FOO": "bar"},
	}, []string{"echo", "hi"})
	if err != nil {
		t.Fatalf("buildSubmission failed: %v", err)
	}
	if sub.job == nil || sub.step != nil {
		t.Fatalf("expected job submission, got job=%v step=%v", sub.job, sub.step)
	}
	if sub.job.NodeNumMin != 2 || sub.job.NodeNumMax != 4 || sub.job.Ntasks != 8 {
		t.Errorf("node/task mismatch: min=%d max=%d ntasks=%d", sub.job.NodeNumMin, sub.job.NodeNumMax, sub.job.Ntasks)
	}
	if sub.job.BeginTime.AsTime() != begin.AsTime() || sub.job.DeadlineTime.AsTime() != deadline.AsTime() {
		t.Errorf("begin/deadline mismatch: begin=%v deadline=%v", sub.job.BeginTime, sub.job.DeadlineTime)
	}
	if sub.job.IoMeta.OpenModeAppend == nil || *sub.job.IoMeta.OpenModeAppend {
		t.Errorf("IoMeta.OpenModeAppend = %v, want false", sub.job.IoMeta.OpenModeAppend)
	}
	if sub.job.Env["FOO"] != "bar" || len(sub.job.Env) != 1 {
		t.Errorf("PrebuiltEnv = %v, want only FOO=bar", sub.job.Env)
	}
	if !sub.exec.QuitOnInterrupt || sub.exec.ConfigFilePath != "" || !sub.exec.ConfigFilePathSet {
		t.Errorf("exec settings mismatch: %+v", sub.exec)
	}

	memNode := uint64(1024 << 20)
	memCpu := uint64(256 << 20)
	_, err = buildSubmission(RunOptions{MemPerNode: &memNode, MemPerCpu: &memCpu}, []string{"hostname"})
	argErr, ok := errors.AsType[*util.CraneError](err)
	if !ok || argErr.Code != util.ErrorCmdArg || !strings.Contains(argErr.Message, "mutually exclusive") {
		t.Fatalf("MemPerNode+MemPerCpu got %v, want mutual-exclusion CraneError", err)
	}

	// Preserve non-nil empty GresMap (e.g. native crun --gres=fpga:0) so
	// controller's has_gres_per_node() sees an explicit empty GRES message.
	emptyGres, err := util.ParseGres("fpga:0")
	if err != nil {
		t.Fatal(err)
	}
	subEmptyGres, err := buildSubmission(RunOptions{Gres: emptyGres}, []string{"hostname"})
	if err != nil {
		t.Fatalf("buildSubmission with empty GresMap failed: %v", err)
	}
	if subEmptyGres.job.GresPerNode == nil {
		t.Fatal("job.GresPerNode = nil, want non-nil empty GresMap for native --gres=fpga:0")
	}

	// ValidateOptions checks pure resource/flag constraints without probing terminal or X11.
	if err := ValidateOptions(RunOptions{
		NodesMin:         2,
		NodesMax:         2,
		NodesSet:         true,
		Ntasks:           4,
		NtasksSet:        true,
		NtasksPerNode:    1,
		NtasksPerNodeSet: true,
	}, []string{"true"}); err == nil {
		t.Fatal("ValidateOptions(-N2 -n4 --ntasks-per-node=1) = nil, want CheckJobArgs error")
	}
	if err := ValidateOptions(RunOptions{
		ExecutionSettings: ExecutionSettings{Pty: true},
	}, []string{"true"}); err != nil {
		t.Fatalf("ValidateOptions(--pty without TTY) = %v, want nil (no terminal probe)", err)
	}
	if err := ValidateOptions(RunOptions{
		ExecutionSettings: ExecutionSettings{Pty: true, Output: "out.log"},
		OutputSet:         true,
	}, []string{"true"}); err == nil {
		t.Fatal("ValidateOptions(--pty -o out.log) = nil, want incompatibility error")
	}
	if err := ValidateOptions(RunOptions{Mpi: "bogus"}, []string{"true"}); err == nil {
		t.Fatal("ValidateOptions(--mpi=bogus) = nil, want unsupported MPI error")
	}

	// Native buildSubmission keeps terminal-size check ahead of --pty/-o conflict
	// when stdin is not a terminal (matching original crun exit-6 order).
	if _, err := buildSubmission(RunOptions{
		ExecutionSettings: ExecutionSettings{Pty: true, Output: "out.log"},
		OutputSet:         true,
	}, []string{"true"}); err != nil {
		if ce, ok := errors.AsType[*util.CraneError](err); !ok || ce.Code != util.ErrorSystem {
			t.Fatalf("buildSubmission(--pty -o out.log without TTY) = %v, want ErrorSystem (terminal size before conflict)", err)
		}
	} else {
		t.Fatal("buildSubmission(--pty -o out.log without TTY) = nil, want ErrorSystem")
	}

	// UnsetEnvKeys strips targeted keys without altering default CRANE_EXPORT_ENV / GetUserEnv handling.
	t.Setenv("CRANE_EXPORT_ENV", "NONE")
	t.Setenv("ORDINARY_MARKER", "should-not-export")
	t.Setenv("SLURM_STEP_GRES", "gres/gpu:2")
	subUnset, err := buildSubmission(RunOptions{
		Export:       "NONE",
		UnsetEnvKeys: []string{"SLURM_STEP_GRES"},
	}, []string{"true"})
	if err != nil {
		t.Fatalf("buildSubmission with UnsetEnvKeys failed: %v", err)
	}
	if !subUnset.job.GetUserEnv {
		t.Error("UnsetEnvKeys unexpectedly cleared GetUserEnv")
	}
	if _, leaked := subUnset.job.Env["ORDINARY_MARKER"]; leaked {
		t.Error("UnsetEnvKeys leaked ORDINARY_MARKER under Export=NONE")
	}
	if _, leaked := subUnset.job.Env["SLURM_STEP_GRES"]; leaked {
		t.Error("UnsetEnvKeys did not remove SLURM_STEP_GRES")
	}
}

func TestBuildSubmissionStepIsolationAndRejections(t *testing.T) {
	t.Setenv("CRANE_JOB_ID", "10")
	t.Setenv("CRANE_NTASKS", "8")
	t.Setenv("CRANE_MEM_PER_NODE", "1024M")
	t.Setenv("SLURM_EXTERNAL_LAUNCHER", "1")

	// Targeting the same job ID inherits CRANE_* env vars and SLURM_EXTERNAL_LAUNCHER.
	sameID := uint32(10)
	sameSub, err := buildSubmission(RunOptions{JobID: &sameID}, []string{"hostname"})
	if err != nil {
		t.Fatalf("same-job buildSubmission failed: %v", err)
	}
	if sameSub.step == nil || sameSub.step.JobId != 10 || sameSub.step.Ntasks != 8 || sameSub.step.MemPerNode == nil || *sameSub.step.MemPerNode != 1024<<20 || !sameSub.step.ExternalLauncher {
		t.Errorf("same-job step did not inherit CRANE_* / launcher env: %+v", sameSub.step)
	}

	// Native crun does not set ExternalLauncherSet, preserving base SLURM_EXTERNAL_LAUNCHER=1 inheritance.
	nativeFalseSub, err := buildSubmission(RunOptions{
		JobID:            &sameID,
		ExternalLauncher: false,
	}, []string{"hostname"})
	if err != nil {
		t.Fatalf("native ExternalLauncher=false buildSubmission failed: %v", err)
	}
	if nativeFalseSub.step == nil || !nativeFalseSub.step.ExternalLauncher {
		t.Errorf("native unset ExternalLauncherSet broke inherited SLURM_EXTERNAL_LAUNCHER=1: %+v", nativeFalseSub.step)
	}

	// Standalone adapter setting ExternalLauncherSet=true explicitly disables inherited SLURM_EXTERNAL_LAUNCHER=1.
	disabledSub, err := buildSubmission(RunOptions{
		JobID:               &sameID,
		ExternalLauncher:    false,
		ExternalLauncherSet: true,
	}, []string{"hostname"})
	if err != nil {
		t.Fatalf("same-job explicit disable buildSubmission failed: %v", err)
	}
	if disabledSub.step == nil || disabledSub.step.ExternalLauncher {
		t.Errorf("explicit ExternalLauncher=false did not override inherited env: %+v", disabledSub.step)
	}

	// Standalone adapter setting NtasksPerNodeSet=true with NtasksPerNode=0 clears inherited CRANE_NTASKS_PER_NODE.
	t.Setenv("CRANE_NTASKS_PER_NODE", "2")
	inheritedTpnSub, err := buildSubmission(RunOptions{JobID: &sameID}, []string{"hostname"})
	if err != nil || inheritedTpnSub.step == nil || inheritedTpnSub.step.NtasksPerNode != 2 {
		t.Fatalf("same-job inherited CRANE_NTASKS_PER_NODE=2: sub=%+v err=%v", inheritedTpnSub, err)
	}
	clearedTpnSub, err := buildSubmission(RunOptions{
		JobID:            &sameID,
		NtasksPerNode:    0,
		NtasksPerNodeSet: true,
	}, []string{"hostname"})
	if err != nil || clearedTpnSub.step == nil || clearedTpnSub.step.NtasksPerNode != 0 {
		t.Fatalf("same-job cleared NtasksPerNode: sub=%+v err=%v", clearedTpnSub, err)
	}

	// Targeting another job ID must not inherit job 10's CRANE_* env vars or SLURM_EXTERNAL_LAUNCHER.
	otherID := uint32(42)
	sub, err := buildSubmission(RunOptions{
		JobID:            &otherID,
		JobName:          "custom-step",
		AllowStepJobName: true,
	}, []string{"hostname"})
	if err != nil {
		t.Fatalf("buildSubmission step failed: %v", err)
	}
	if sub.step == nil || sub.job != nil {
		t.Fatalf("expected step submission, got job=%v step=%v", sub.job, sub.step)
	}
	if sub.step.JobId != 42 || sub.step.Name != "custom-step" || sub.step.Ntasks != 1 || sub.step.MemPerNode != nil || sub.step.ExternalLauncher {
		t.Errorf("step fields mismatch: jobId=%d name=%q ntasks=%d mem=%v ext=%v",
			sub.step.JobId, sub.step.Name, sub.step.Ntasks, sub.step.MemPerNode, sub.step.ExternalLauncher)
	}
	if sub.step.IoMeta.OpenModeAppend != nil {
		t.Errorf("IoMeta.OpenModeAppend = %v, want nil when unset", sub.step.IoMeta.OpenModeAppend)
	}

	zeroID := uint32(0)
	for _, tc := range []struct {
		name string
		opts RunOptions
		want string
	}{
		{
			name: "zero jobid",
			opts: RunOptions{JobID: &zeroID},
			want: "--jobid must be > 0",
		},
		{
			name: "step job name disallowed for native crun",
			opts: RunOptions{JobID: &otherID, JobName: "custom", AllowStepJobName: false},
			want: "--job is not supported in step",
		},
		{
			name: "licenses in step",
			opts: RunOptions{JobID: &otherID, Licenses: []*protos.JobToCtld_License{{Key: "foo", Count: 1}}},
			want: "--licenses is not supported in step",
		},
		{
			name: "deadline in step",
			opts: RunOptions{JobID: &otherID, DeadlineTime: timestamppb.Now()},
			want: "--deadline is not supported in step",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := buildSubmission(tc.opts, []string{"hostname"})
			argErr, ok := errors.AsType[*util.CraneError](err)
			if !ok || argErr.Code != util.ErrorCmdArg || !strings.Contains(argErr.Message, tc.want) {
				t.Fatalf("got %v, want CraneError(%d) containing %q", err, util.ErrorCmdArg, tc.want)
			}
		})
	}
}
