package ccon

import (
	"bytes"
	"context"
	"errors"
	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"github.com/PKUHPC/CraneSched/go/internal/util"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestContainerStepGresPresence(t *testing.T) {
	for _, tc := range []struct {
		args             []string
		count            uint64
		present, invalid bool
	}{
		{nil, 0, false, false},
		{[]string{"--gres=none"}, 0, true, false},
		{[]string{"--gres=shard:0"}, 0, true, false},
		{[]string{"--gres=shard:a100"}, 1, true, false},
		{[]string{"--gres=shard:1K"}, 1024, true, false},
		{[]string{"--gres=shard:4", "--gres=shard:2"}, 2, true, false},
		{[]string{"--gres="}, 0, true, true},
		{[]string{"--gres=gpu:1,shard:1"}, 0, true, true},
	} {
		flags := &Flags{}
		cmd := &cobra.Command{}
		cmd.Flags().StringVar(&flags.Crane.Gres, "gres", "", "")
		if err := cmd.ParseFlags(tc.args); err != nil {
			t.Fatal(err)
		}
		step := &protos.StepToCtld{}
		err := applyStepResourceOptions(cmd, flags, step)
		if tc.invalid {
			if err == nil {
				t.Fatalf("accepted %v", tc.args)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if (step.GresPerNode != nil) != tc.present || step.GetGresPerNode().GetNameGresMap()["shard"].GetTotal() != tc.count {
			t.Fatalf("%v produced %v", tc.args, step.GresPerNode)
		}
	}
}

type fakeCtldAttachClient struct {
	protos.CraneCtldClient
	queryFn  func(ctx context.Context, req *protos.QueryJobsInfoRequest) (*protos.QueryJobsInfoReply, error)
	attachFn func(ctx context.Context, req *protos.AttachContainerStepRequest) (*protos.AttachContainerStepReply, error)
}

func (f *fakeCtldAttachClient) QueryJobsInfo(ctx context.Context, in *protos.QueryJobsInfoRequest, _ ...grpc.CallOption) (*protos.QueryJobsInfoReply, error) {
	return f.queryFn(ctx, in)
}

func (f *fakeCtldAttachClient) AttachContainerStep(ctx context.Context, in *protos.AttachContainerStepRequest, _ ...grpc.CallOption) (*protos.AttachContainerStepReply, error) {
	return f.attachFn(ctx, in)
}

func TestBuildPodMetaAppliesContainerIdentityPolicy(t *testing.T) {
	tests := []struct {
		name    string
		uid     uint32
		gids    []uint32
		user    string
		userns  bool
		wantUID uint32
		wantGID uint32
		wantErr string
	}{
		{"userns defaults to root", 1000, []uint32{1000}, "", true, 0, 0, ""},
		{"userns explicit root", 1000, []uint32{1000}, "0:0", true, 0, 0, ""},
		{"userns root UID only", 1000, []uint32{1000}, "0", true, 0, 0, ""},
		{"userns effective group differs from UID", 1000, []uint32{2000}, "", true, 0, 0, ""},
		{"userns duplicate effective group", 1000, []uint32{1000, 1000}, "", true, 0, 0, ""},
		{"userns supplementary groups reduced", 1000, []uint32{1000, 2000, 2001}, "", true, 0, 0, ""},
		{"userns explicit root reduces supplementary groups", 1000, []uint32{1000, 2000}, "0:0", true, 0, 0, ""},
		{"userns nonzero UID", 1000, []uint32{1000}, "42:0", true, 42, 0, ""},
		{"userns nonzero GID", 1000, []uint32{1000}, "0:42", true, 0, 42, ""},
		{"userns UID only keeps zero GID", 1000, []uint32{2000}, "123", true, 123, 0, ""},
		{"userns explicit identity", 1000, []uint32{2000}, "123:456", true, 123, 456, ""},
		{"userns IDs independent of host NSS", 1000, []uint32{2000}, "42420:42421", true, 42420, 42421, ""},
		{"root may select a userns identity", 0, []uint32{0}, "123:456", true, 123, 456, ""},
		{"userns nonroot reduces supplementary groups", 1000, []uint32{2000, 2001}, "123:456", true, 123, 456, ""},
		{"host defaults preserve groups", 1000, []uint32{1000, 2000, 2001}, "", false, 1000, 1000, ""},
		{"host effective group differs from UID", 1000, []uint32{2000, 2001}, "", false, 1000, 2000, ""},
		{"host UID only keeps effective group", 1000, []uint32{2000, 2001}, "1000", false, 1000, 2000, ""},
		{"host explicit identity", 1000, []uint32{1000, 2000}, "1000:1000", false, 1000, 1000, ""},
		{"host other UID rejected", 1000, []uint32{1000}, "0:1000", false, 0, 0, "submitter"},
		{"host supplementary GID cannot replace effective group", 1000, []uint32{1000, 2000}, "1000:2000", false, 0, 0, "submitter"},
		{"root must use own host identity", 0, []uint32{0}, "1000:1000", false, 0, 0, "submitter"},
		{"empty userns groups", 1000, nil, "", true, 0, 0, "empty"},
		{"empty host groups", 1000, nil, "", false, 0, 0, "empty"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			job := &protos.JobToCtld{Uid: tt.uid, Gids: append([]uint32(nil), tt.gids...)}
			meta, err := buildPodMeta(nil, &Flags{Run: RunFlags{Network: "default", User: tt.user, UserNS: tt.userns}}, job)
			wantGids := tt.gids
			if tt.userns && len(wantGids) > 1 {
				wantGids = wantGids[:1]
			}
			if job.Uid != tt.uid || !reflect.DeepEqual(job.Gids, wantGids) {
				t.Fatalf("execution identity = %d:%v, want %d:%v", job.Uid, job.Gids, tt.uid, wantGids)
			}
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("error = %v, want error containing %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if meta.RunAsUser != tt.wantUID || meta.RunAsGroup != tt.wantGID {
				t.Fatalf("container identity = %d:%d, want %d:%d", meta.RunAsUser, meta.RunAsGroup, tt.wantUID, tt.wantGID)
			}
		})
	}
}

func TestContainerStepCannotOverrideParentIdentity(t *testing.T) {
	for _, args := range [][]string{
		{"--user=123:456"},
		{"--userns=true"},
		{"--userns=false"},
		{"--userns=true", "--user=123:456"},
	} {
		t.Run(strings.Join(args, " "), func(t *testing.T) {
			flags := &Flags{}
			cmd := &cobra.Command{}
			cmd.Flags().StringVar(&flags.Run.User, "user", "", "")
			cmd.Flags().BoolVar(&flags.Run.UserNS, "userns", false, "")
			if err := cmd.ParseFlags(args); err != nil {
				t.Fatal(err)
			}
			_, err := buildContainerStep(cmd, flags, 1, "example.invalid/test:1", nil)
			if err == nil || !strings.Contains(err.Error(), "pod configuration is inherited from the job") {
				t.Fatalf("error = %v, want inherited Pod configuration", err)
			}
		})
	}
}

func TestBuildPodMetaRejectsHostNetworkWithUserns(t *testing.T) {
	job := &protos.JobToCtld{Uid: 1000, Gids: []uint32{1000}}
	if _, err := buildPodMeta(nil, &Flags{Run: RunFlags{Network: "host", UserNS: true}}, job); err == nil ||
		!strings.Contains(err.Error(), "--userns=false") {
		t.Fatalf("buildPodMeta(host, userns=true) error = %v, want error mentioning --userns=false", err)
	}

	meta, err := buildPodMeta(nil, &Flags{Run: RunFlags{Network: "host", UserNS: false}}, job)
	if err != nil {
		t.Fatalf("buildPodMeta(host, userns=false) unexpected error: %v", err)
	}
	if meta.Userns || meta.GetNamespace().GetNetwork() != protos.PodJobAdditionalMeta_NODE {
		t.Fatalf("PodMeta = %+v, want Userns=false and Network=NODE", meta)
	}
}

func TestContainerCPUFlagsPreserveExplicitValues(t *testing.T) {
	for _, tc := range []struct {
		args    []string
		wantErr string
	}{
		{[]string{"-c", "0", "run"}, "0.02"},
		{[]string{"--cpus-per-task=0.01", "run"}, "0.02"},
		{[]string{"run", "--cpus=0.01"}, "0.02"},
		{[]string{"-c", "1", "run", "--cpus=1"}, "mutually exclusive"},
	} {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			flags := &Flags{Run: RunFlags{Network: "default"}}
			root := &cobra.Command{Use: "ccon", TraverseChildren: true}
			root.Flags().AddFlagSet(flags.GetCraneFlagSet())
			run := &cobra.Command{Use: "run"}
			run.Flags().Float64Var(&flags.Run.Cpus, "cpus", 0, "")
			root.AddCommand(run)
			cmd, args, err := root.Traverse(tc.args)
			if err != nil || cmd != run {
				t.Fatalf("expected run subcommand, got %v, err %v", cmd, err)
			}
			if err := cmd.ParseFlags(args); err != nil {
				t.Fatal(err)
			}
			job, err := buildContainerJob(cmd, flags, "example.invalid/test:1", nil)
			if err == nil {
				err = util.CheckJobArgs(job)
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("job error = %v, want %q", err, tc.wantErr)
			}
			step, err := buildContainerStep(cmd, flags, 1, "example.invalid/test:1", nil)
			if err == nil {
				err = util.CheckStepArgs(step)
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("step error = %v, want %q", err, tc.wantErr)
			}
		})
	}
}

func TestContainerJobEnforcesSingleTaskPerNode(t *testing.T) {
	tests := []struct {
		name              string
		args              []string
		wantNodes         uint32
		wantNtasks        uint32
		wantNtasksPerNode uint32
		wantErr           string
	}{
		{
			name:              "default single node",
			args:              nil,
			wantNodes:         1,
			wantNtasks:        1,
			wantNtasksPerNode: 1,
		},
		{
			name:              "multi-node 1 container per node",
			args:              []string{"--nodes=3"},
			wantNodes:         3,
			wantNtasks:        3,
			wantNtasksPerNode: 1,
		},
		{
			name:    "ntasks without nodes rejected",
			args:    []string{"--ntasks=2"},
			wantErr: "at most 1 task per node",
		},
		{
			name:    "single node with multiple tasks rejected",
			args:    []string{"--nodes=1", "--ntasks=2"},
			wantErr: "at most 1 task per node",
		},
		{
			name:    "ntasks-per-node > 1 rejected",
			args:    []string{"--nodes=2", "--ntasks-per-node=2"},
			wantErr: "at most 1 task per node",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			flags := &Flags{
				Run:   RunFlags{Network: "default", UserNS: false},
				Crane: CraneFlags{Time: "00:05:00"},
			}
			cmd := &cobra.Command{}
			cmd.Flags().Uint32Var(&flags.Crane.Nodes, "nodes", 0, "")
			cmd.Flags().Uint32Var(&flags.Crane.Ntasks, "ntasks", 0, "")
			cmd.Flags().Uint32Var(&flags.Crane.NtasksPerNode, "ntasks-per-node", 0, "")
			if err := cmd.ParseFlags(tt.args); err != nil {
				t.Fatal(err)
			}

			job, err := buildContainerJob(cmd, flags, "example.invalid/test:1", []string{"true"})
			if err == nil {
				err = util.CheckJobArgs(job)
			}
			if err == nil {
				err = validateContainerJob(job)
			}
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("error = %v, want error containing %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if job.NodeNumMin != tt.wantNodes || job.Ntasks != tt.wantNtasks || job.NtasksPerNode != tt.wantNtasksPerNode {
				t.Fatalf("job = (nodes=%d, ntasks=%d, ntasks_per_node=%d), want (%d, %d, %d)",
					job.NodeNumMin, job.Ntasks, job.NtasksPerNode, tt.wantNodes, tt.wantNtasks, tt.wantNtasksPerNode)
			}
		})
	}
}

func TestContainerStepInheritsNodesAndEnforcesSingleTaskPerNode(t *testing.T) {
	tests := []struct {
		name              string
		envNodes          string
		envNtasks         string
		envNtasksPerNode  string
		args              []string
		wantNodes         uint32
		wantNtasks        uint32
		wantNtasksPerNode uint32
		wantErr           string
	}{
		{
			name:              "inherits parent node count without shrinking to 1",
			envNodes:          "3",
			envNtasks:         "3",
			envNtasksPerNode:  "1",
			wantNodes:         3,
			wantNtasks:        3,
			wantNtasksPerNode: 1,
		},
		{
			name:              "ignores parent multi-task-per-node env",
			envNodes:          "3",
			envNtasks:         "6",
			envNtasksPerNode:  "2",
			wantNodes:         3,
			wantNtasks:        3,
			wantNtasksPerNode: 1,
		},
		{
			name:              "explicit subset node count",
			envNodes:          "4",
			envNtasks:         "4",
			envNtasksPerNode:  "1",
			args:              []string{"--nodes=2"},
			wantNodes:         2,
			wantNtasks:        2,
			wantNtasksPerNode: 1,
		},
		{
			name:      "explicit single node multiple tasks rejected",
			envNodes:  "3",
			envNtasks: "3",
			args:      []string{"--nodes=1", "--ntasks=2"},
			wantErr:   "at most 1 task per node",
		},
		{
			name:      "explicit ntasks-per-node > 1 rejected",
			envNodes:  "3",
			envNtasks: "3",
			args:      []string{"--ntasks-per-node=2"},
			wantErr:   "at most 1 task per node",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("CRANE_JOB_NUM_NODES", tt.envNodes)
			t.Setenv("CRANE_NTASKS", tt.envNtasks)
			t.Setenv("CRANE_NTASKS_PER_NODE", tt.envNtasksPerNode)

			flags := &Flags{}
			cmd := &cobra.Command{}
			cmd.Flags().Uint32Var(&flags.Crane.Nodes, "nodes", 0, "")
			cmd.Flags().Uint32Var(&flags.Crane.Ntasks, "ntasks", 0, "")
			cmd.Flags().Uint32Var(&flags.Crane.NtasksPerNode, "ntasks-per-node", 0, "")
			cmd.Flags().StringVar(&flags.Crane.Time, "time", "", "")
			if err := cmd.ParseFlags(append([]string{"--time=00:05:00"}, tt.args...)); err != nil {
				t.Fatal(err)
			}

			step, err := buildContainerStep(cmd, flags, 1, "example.invalid/test:1", []string{"true"})
			if err == nil {
				err = util.CheckStepArgs(step)
			}
			if err == nil {
				err = validateContainerStep(step)
			}
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("error = %v, want error containing %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if step.NodeNum != tt.wantNodes || step.Ntasks != tt.wantNtasks || step.NtasksPerNode != tt.wantNtasksPerNode {
				t.Fatalf("step = (nodes=%d, ntasks=%d, ntasks_per_node=%d), want (%d, %d, %d)",
					step.NodeNum, step.Ntasks, step.NtasksPerNode, tt.wantNodes, tt.wantNtasks, tt.wantNtasksPerNode)
			}
		})
	}
}

func TestAttachBackoffCurvesAndPhaseReset(t *testing.T) {
	tests := []struct {
		name  string
		phase attachPhase
		want  []time.Duration
	}{
		{
			name:  "pending doubles up to 10s",
			phase: attachPhasePending,
			want: []time.Duration{
				500 * time.Millisecond, 1 * time.Second, 2 * time.Second,
				4 * time.Second, 8 * time.Second, 10 * time.Second, 10 * time.Second,
			},
		},
		{
			name:  "configuring doubles up to 2s",
			phase: attachPhaseConfiguring,
			want: []time.Duration{
				200 * time.Millisecond, 400 * time.Millisecond, 800 * time.Millisecond,
				1600 * time.Millisecond, 2 * time.Second, 2 * time.Second,
			},
		},
		{
			name:  "starting doubles up to 5s",
			phase: attachPhaseStarting,
			want: []time.Duration{
				200 * time.Millisecond, 400 * time.Millisecond, 800 * time.Millisecond,
				1600 * time.Millisecond, 3200 * time.Millisecond, 5 * time.Second, 5 * time.Second,
			},
		},
		{
			name:  "completing doubles up to 1s",
			phase: attachPhaseCompleting,
			want: []time.Duration{
				200 * time.Millisecond, 400 * time.Millisecond, 800 * time.Millisecond,
				1 * time.Second, 1 * time.Second,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var b attachBackoff
			got := make([]time.Duration, len(tt.want))
			for i := range len(tt.want) {
				got[i] = b.Next(tt.phase)
			}
			if !slices.Equal(got, tt.want) {
				t.Fatalf("backoff = %v, want %v", got, tt.want)
			}
		})
	}

	// Verify phase change immediately resets the backoff delay.
	var b attachBackoff
	for range 6 {
		b.Next(attachPhasePending)
	}
	if d := b.Next(attachPhaseConfiguring); d != 200*time.Millisecond {
		t.Fatalf("after pending->configuring reset got %v, want 200ms", d)
	}
	if d := b.Next(attachPhaseStarting); d != 200*time.Millisecond {
		t.Fatalf("after configuring->starting reset got %v, want 200ms", d)
	}
}

func TestAttachAfterRunStateMachine(t *testing.T) {
	makeJob := func(status protos.JobStatus) *protos.JobInfo {
		return &protos.JobInfo{
			JobId:           100,
			Type:            protos.JobType_Container,
			Status:          status,
			QueryVisibility: protos.QueryVisibility_QUERY_VISIBILITY_PUBLIC,
		}
	}
	makeStep := func(stepID uint32, status protos.JobStatus, nodes ...string) *protos.StepInfo {
		return &protos.StepInfo{
			JobId:           100,
			StepId:          stepID,
			Status:          status,
			ExecutionNode:   nodes,
			QueryVisibility: protos.QueryVisibility_QUERY_VISIBILITY_PUBLIC,
		}
	}
	errReply := func(code protos.ErrCode, desc string, st *protos.JobStatus) *protos.AttachContainerStepReply {
		return &protos.AttachContainerStepReply{
			Ok:            false,
			Status:        &protos.RichError{Code: code, Description: desc},
			CurrentStatus: st,
		}
	}

	t.Run("not_ready uses phase-aware backoff with zero status queries before stream then checks exit", func(t *testing.T) {
		replies := []*protos.AttachContainerStepReply{
			errReply(protos.ErrCode_ERR_CRI_CONTAINER_NOT_READY, "pending", new(protos.JobStatus_Pending)),
			errReply(protos.ErrCode_ERR_CRI_CONTAINER_NOT_READY, "pending", new(protos.JobStatus_Pending)),
			errReply(protos.ErrCode_ERR_CRI_CONTAINER_NOT_READY, "suspended", new(protos.JobStatus_Suspended)),
			errReply(protos.ErrCode_ERR_CRI_CONTAINER_NOT_READY, "configuring", new(protos.JobStatus_Configuring)),
			errReply(protos.ErrCode_ERR_CRI_CONTAINER_NOT_READY, "starting", new(protos.JobStatus_Starting)),
			errReply(protos.ErrCode_ERR_CRI_CONTAINER_NOT_READY, "creating", nil),
			{Ok: true, Url: "http://node01/attach/1"},
		}
		idx := 0
		var sleeps []time.Duration
		streamCalls := 0
		queryCalls := 0
		deps := attachDeps{
			queryStep: func(ctx context.Context, jobID, stepID uint32) (*protos.JobInfo, *protos.StepInfo, error) {
				if streamCalls == 0 {
					t.Fatal("normal attach loop must not call QueryJobsInfo before stream ends")
				}
				queryCalls++
				return makeJob(protos.JobStatus_Completed), makeStep(1, protos.JobStatus_Completed, "node01"), nil
			},
			attach: func(ctx context.Context, req *protos.AttachContainerStepRequest) (*protos.AttachContainerStepReply, error) {
				r := replies[idx]
				idx++
				return r, nil
			},
			stream: func(ctx context.Context, url string, opts StreamOptions, jobID, stepID uint32) (bool, error) {
				streamCalls++
				if url != "http://node01/attach/1" {
					t.Fatalf("stream url = %q, want http://node01/attach/1", url)
				}
				return false, nil
			},
			sleep: func(ctx context.Context, d time.Duration) error {
				sleeps = append(sleeps, d)
				return nil
			},
			out: &bytes.Buffer{},
		}

		if err := attachAfterRunWithDeps(t.Context(), &Flags{}, 100, 1, deps); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if streamCalls != 1 || queryCalls != 1 {
			t.Fatalf("streamCalls=%d queryCalls=%d, want 1 and 1", streamCalls, queryCalls)
		}
		wantSleeps := []time.Duration{
			500 * time.Millisecond, // Pending #1
			1 * time.Second,        // Pending #2
			2 * time.Second,        // Suspended (same pending phase)
			200 * time.Millisecond, // Configuring (phase reset)
			200 * time.Millisecond, // Starting (phase reset)
			400 * time.Millisecond, // unset CurrentStatus defaults to Starting
		}
		if !slices.Equal(sleeps, wantSleeps) {
			t.Fatalf("sleeps = %v, want %v", sleeps, wantSleeps)
		}
	})

	t.Run("post-stream EOF waits for terminal status and forwards real exit code", func(t *testing.T) {
		t.Run("container exit 0 returns nil", func(t *testing.T) {
			deps := attachDeps{
				attach: func(ctx context.Context, req *protos.AttachContainerStepRequest) (*protos.AttachContainerStepReply, error) {
					return &protos.AttachContainerStepReply{Ok: true, Url: "http://node01/attach/1"}, nil
				},
				stream: func(ctx context.Context, url string, opts StreamOptions, jobID, stepID uint32) (bool, error) {
					return false, nil
				},
				queryStep: func(ctx context.Context, jobID, stepID uint32) (*protos.JobInfo, *protos.StepInfo, error) {
					return makeJob(protos.JobStatus_Completed), makeStep(1, protos.JobStatus_Completed, "node01"), nil
				},
				out: &bytes.Buffer{},
			}
			if err := attachAfterRunWithDeps(t.Context(), &Flags{}, 100, 1, deps); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})

		t.Run("container exit 42 after brief Running/Completing forwards CommandExitError(42)", func(t *testing.T) {
			now := time.Unix(2000, 0)
			queryCalls := 0
			var sleeps []time.Duration
			deps := attachDeps{
				attach: func(ctx context.Context, req *protos.AttachContainerStepRequest) (*protos.AttachContainerStepReply, error) {
					return &protos.AttachContainerStepReply{Ok: true, Url: "http://node01/attach/1"}, nil
				},
				stream: func(ctx context.Context, url string, opts StreamOptions, jobID, stepID uint32) (bool, error) {
					return false, nil
				},
				queryStep: func(ctx context.Context, jobID, stepID uint32) (*protos.JobInfo, *protos.StepInfo, error) {
					queryCalls++
					switch queryCalls {
					case 1:
						return makeJob(protos.JobStatus_Running), makeStep(1, protos.JobStatus_Running, "node01"), nil
					case 2:
						return makeJob(protos.JobStatus_Completing), makeStep(1, protos.JobStatus_Completing, "node01"), nil
					default:
						step := makeStep(1, protos.JobStatus_Failed, "node01")
						step.ExitCode = 42
						return makeJob(protos.JobStatus_Failed), step, nil
					}
				},
				sleep: func(ctx context.Context, d time.Duration) error {
					sleeps = append(sleeps, d)
					now = now.Add(d)
					return nil
				},
				now: func() time.Time { return now },
				out: &bytes.Buffer{},
			}
			err := attachAfterRunWithDeps(t.Context(), &Flags{}, 100, 1, deps)
			var cmdExitErr *util.CommandExitError
			if !errors.As(err, &cmdExitErr) || cmdExitErr.Code != 42 {
				t.Fatalf("err = (%T, %v), want CommandExitError(42)", err, err)
			}
			wantSleeps := []time.Duration{200 * time.Millisecond, 400 * time.Millisecond}
			if !slices.Equal(sleeps, wantSleeps) {
				t.Fatalf("sleeps = %v, want %v", sleeps, wantSleeps)
			}
		})

		t.Run("signal-encoded and high process exit codes decode across both paths while 324 stays ErrorBackend", func(t *testing.T) {
			for _, tc := range []struct {
				name     string
				status   protos.JobStatus
				rawCode  uint32
				wantCode int
			}{
				{"OOM SIGKILL 256+9 -> 137", protos.JobStatus_OutOfMemory, 256 + 9, 137},
				{"signal boundary 256+63 -> 191", protos.JobStatus_Failed, 256 + 63, 191},
				{"high process exit 192", protos.JobStatus_Failed, 192, 192},
				{"high process exit 196", protos.JobStatus_Failed, 196, 196},
				{"high process exit 255", protos.JobStatus_Failed, 255, 255},
			} {
				t.Run(tc.name, func(t *testing.T) {
					// Post-stream EOF path
					deps := attachDeps{
						attach: func(ctx context.Context, req *protos.AttachContainerStepRequest) (*protos.AttachContainerStepReply, error) {
							return &protos.AttachContainerStepReply{Ok: true, Url: "http://node01/attach/1"}, nil
						},
						stream: func(ctx context.Context, url string, opts StreamOptions, jobID, stepID uint32) (bool, error) {
							return false, nil
						},
						queryStep: func(ctx context.Context, jobID, stepID uint32) (*protos.JobInfo, *protos.StepInfo, error) {
							step := makeStep(1, tc.status, "node01")
							step.ExitCode = tc.rawCode
							return makeJob(tc.status), step, nil
						},
						out:    &bytes.Buffer{},
						errOut: &bytes.Buffer{},
					}
					err := attachAfterRunWithDeps(t.Context(), &Flags{}, 100, 1, deps)
					cmdExitErr, ok := err.(*util.CommandExitError)
					if !ok || cmdExitErr.Code != tc.wantCode {
						t.Fatalf("post-stream err = (%T, %v), want *util.CommandExitError(%d)", err, err, tc.wantCode)
					}

					// Pre-attach exited path
					var preErrOut bytes.Buffer
					preDeps := attachDeps{
						attach: func(ctx context.Context, req *protos.AttachContainerStepRequest) (*protos.AttachContainerStepReply, error) {
							return errReply(protos.ErrCode_ERR_CRI_CONTAINER_EXITED, "exited", new(tc.status)), nil
						},
						queryStep: func(ctx context.Context, jobID, stepID uint32) (*protos.JobInfo, *protos.StepInfo, error) {
							step := makeStep(1, tc.status, "node01")
							step.ExitCode = tc.rawCode
							return makeJob(tc.status), step, nil
						},
						out:    &bytes.Buffer{},
						errOut: &preErrOut,
					}
					preErr := attachAfterRunWithDeps(t.Context(), &Flags{}, 100, 1, preDeps)
					preCmdErr, ok := preErr.(*util.CommandExitError)
					if !ok || preCmdErr.Code != tc.wantCode {
						t.Fatalf("pre-attach err = (%T, %v), want *util.CommandExitError(%d)", preErr, preErr, tc.wantCode)
					}
					if !strings.Contains(preErrOut.String(), tc.status.String()) {
						t.Fatalf("pre-attach errOut = %q, want status %q", preErrOut.String(), tc.status.String())
					}
				})
			}
		})

		t.Run("non-Completed with zero or Crane-internal exit code falls back to ErrorBackend", func(t *testing.T) {
			for _, tc := range []struct {
				name     string
				status   protos.JobStatus
				exitCode uint32
			}{
				{"failed with zero exit code", protos.JobStatus_Failed, 0},
				{"failed with internal EC_SPAWN_FAILED 324", protos.JobStatus_Failed, 324},
				{"exceed time limit with internal EC_EXCEED_TIME_LIMIT", protos.JobStatus_ExceedTimeLimit, 325},
			} {
				t.Run(tc.name, func(t *testing.T) {
					deps := attachDeps{
						attach: func(ctx context.Context, req *protos.AttachContainerStepRequest) (*protos.AttachContainerStepReply, error) {
							return &protos.AttachContainerStepReply{Ok: true, Url: "http://node01/attach/1"}, nil
						},
						stream: func(ctx context.Context, url string, opts StreamOptions, jobID, stepID uint32) (bool, error) {
							return false, nil
						},
						queryStep: func(ctx context.Context, jobID, stepID uint32) (*protos.JobInfo, *protos.StepInfo, error) {
							step := makeStep(1, tc.status, "node01")
							step.ExitCode = tc.exitCode
							return makeJob(tc.status), step, nil
						},
						out: &bytes.Buffer{},
					}
					err := attachAfterRunWithDeps(t.Context(), &Flags{}, 100, 1, deps)
					craneErr, ok := errors.AsType[*util.CraneError](err)
					if !ok || craneErr.Code != util.ErrorBackend {
						t.Fatalf("err = (%T, %v), want ErrorBackend", err, err)
					}
				})
			}
		})

		t.Run("user Ctrl-P Ctrl-Q detach skips terminal query and returns nil", func(t *testing.T) {
			deps := attachDeps{
				attach: func(ctx context.Context, req *protos.AttachContainerStepRequest) (*protos.AttachContainerStepReply, error) {
					return &protos.AttachContainerStepReply{Ok: true, Url: "http://node01/attach/1"}, nil
				},
				stream: func(ctx context.Context, url string, opts StreamOptions, jobID, stepID uint32) (bool, error) {
					return true, nil
				},
				queryStep: func(ctx context.Context, jobID, stepID uint32) (*protos.JobInfo, *protos.StepInfo, error) {
					t.Fatal("queryStep must not be called after user detach")
					return nil, nil, nil
				},
				out: &bytes.Buffer{},
			}
			if err := attachAfterRunWithDeps(t.Context(), &Flags{}, 100, 1, deps); err != nil {
				t.Fatalf("unexpected error on detach: %v", err)
			}
		})

		t.Run("common step post-stream wait does not inherit completed parent and fails on timeout", func(t *testing.T) {
			start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			now := start
			deps := attachDeps{
				attach: func(ctx context.Context, req *protos.AttachContainerStepRequest) (*protos.AttachContainerStepReply, error) {
					return &protos.AttachContainerStepReply{Ok: true, Url: "http://node01/attach/2"}, nil
				},
				stream: func(ctx context.Context, url string, opts StreamOptions, jobID, stepID uint32) (bool, error) {
					return false, nil
				},
				queryStep: func(ctx context.Context, jobID, stepID uint32) (*protos.JobInfo, *protos.StepInfo, error) {
					return makeJob(protos.JobStatus_Completed), nil, nil
				},
				sleep: func(ctx context.Context, d time.Duration) error {
					now = now.Add(d)
					return nil
				},
				now: func() time.Time { return now },
				out: &bytes.Buffer{},
			}
			err := attachAfterRunWithDeps(t.Context(), &Flags{}, 100, 2, deps)
			craneErr, ok := errors.AsType[*util.CraneError](err)
			if !ok || craneErr.Code != util.ErrorBackend {
				t.Fatalf("err = (%T, %v), want ErrorBackend timeout", err, err)
			}
			if elapsed := now.Sub(start); elapsed != attachCompletingMaxWait {
				t.Fatalf("elapsed = %s, want %s", elapsed, attachCompletingMaxWait)
			}
		})
	})

	t.Run("exited with terminal status handles Completed fast path and forwards exit code on Failed", func(t *testing.T) {
		t.Run("completed returns nil with logs hint without querying", func(t *testing.T) {
			var out bytes.Buffer
			deps := attachDeps{
				queryStep: func(ctx context.Context, jobID, stepID uint32) (*protos.JobInfo, *protos.StepInfo, error) {
					t.Fatal("queryStep should not be called when CurrentStatus is Completed")
					return nil, nil, nil
				},
				attach: func(ctx context.Context, req *protos.AttachContainerStepRequest) (*protos.AttachContainerStepReply, error) {
					return errReply(protos.ErrCode_ERR_CRI_CONTAINER_EXITED, "exited", new(protos.JobStatus_Completed)), nil
				},
				out: &out,
			}
			if err := attachAfterRunWithDeps(t.Context(), &Flags{}, 100, 1, deps); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			wantSub := "Container 100.1 already completed before attach; use 'ccon logs 100.1'"
			if !strings.Contains(out.String(), wantSub) {
				t.Fatalf("stdout = %q, want substring %q", out.String(), wantSub)
			}
		})

		t.Run("failed with nonzero process exit code prints hint and forwards CommandExitError", func(t *testing.T) {
			var out, errOut bytes.Buffer
			deps := attachDeps{
				attach: func(ctx context.Context, req *protos.AttachContainerStepRequest) (*protos.AttachContainerStepReply, error) {
					return errReply(protos.ErrCode_ERR_CRI_CONTAINER_EXITED, "exited", new(protos.JobStatus_Failed)), nil
				},
				queryStep: func(ctx context.Context, jobID, stepID uint32) (*protos.JobInfo, *protos.StepInfo, error) {
					step := makeStep(1, protos.JobStatus_Failed, "node01")
					step.ExitCode = 42
					return makeJob(protos.JobStatus_Failed), step, nil
				},
				out:    &out,
				errOut: &errOut,
			}
			err := attachAfterRunWithDeps(t.Context(), &Flags{}, 100, 1, deps)
			var cmdExitErr *util.CommandExitError
			if !errors.As(err, &cmdExitErr) || cmdExitErr.Code != 42 {
				t.Fatalf("err = (%T, %v), want CommandExitError(42)", err, err)
			}
			if !strings.Contains(errOut.String(), "status: Failed") || strings.Contains(errOut.String(), "Stream connection lost") {
				t.Fatalf("errOut = %q, want Failed hint without Stream connection lost", errOut.String())
			}
		})

		t.Run("failed with EC_SPAWN_FAILED or unavailable query returns ErrorBackend with status", func(t *testing.T) {
			for _, tc := range []struct {
				name     string
				status   protos.JobStatus
				exitCode uint32
				qErr     error
				wantSub  string
			}{
				{"spawn failure 324", protos.JobStatus_Failed, 324, nil, "status: Failed"},
				{"OOM query failure fallback", protos.JobStatus_OutOfMemory, 0, errors.New("db unavailable"), "status: OutOfMemory"},
			} {
				t.Run(tc.name, func(t *testing.T) {
					deps := attachDeps{
						attach: func(ctx context.Context, req *protos.AttachContainerStepRequest) (*protos.AttachContainerStepReply, error) {
							return errReply(protos.ErrCode_ERR_CRI_CONTAINER_EXITED, "exited", new(tc.status)), nil
						},
						queryStep: func(ctx context.Context, jobID, stepID uint32) (*protos.JobInfo, *protos.StepInfo, error) {
							if tc.qErr != nil {
								return nil, nil, tc.qErr
							}
							step := makeStep(1, tc.status, "node01")
							step.ExitCode = tc.exitCode
							return makeJob(tc.status), step, nil
						},
						out:    &bytes.Buffer{},
						errOut: &bytes.Buffer{},
					}
					err := attachAfterRunWithDeps(t.Context(), &Flags{}, 100, 1, deps)
					craneErr, ok := errors.AsType[*util.CraneError](err)
					if !ok || craneErr.Code != util.ErrorBackend || !strings.Contains(craneErr.Error(), tc.wantSub) {
						t.Fatalf("err = (%T, %v), want ErrorBackend containing %q", err, err, tc.wantSub)
					}
				})
			}
		})
	})

	t.Run("exited with completing waits then resolves via terminal query", func(t *testing.T) {
		now := time.Unix(1000, 0)
		attachCalls := 0
		queryCalls := 0
		var out bytes.Buffer
		deps := attachDeps{
			attach: func(ctx context.Context, req *protos.AttachContainerStepRequest) (*protos.AttachContainerStepReply, error) {
				attachCalls++
				if attachCalls == 1 {
					return errReply(protos.ErrCode_ERR_CRI_CONTAINER_EXITED, "step completing", new(protos.JobStatus_Completing)), nil
				}
				// Left RAM; CurrentStatus is unset (distinct from Pending=0).
				return errReply(protos.ErrCode_ERR_CRI_CONTAINER_EXITED, "job not running", nil), nil
			},
			queryStep: func(ctx context.Context, jobID, stepID uint32) (*protos.JobInfo, *protos.StepInfo, error) {
				queryCalls++
				return makeJob(protos.JobStatus_Completed), makeStep(1, protos.JobStatus_Completed, "node01"), nil
			},
			sleep: func(ctx context.Context, d time.Duration) error {
				now = now.Add(d)
				return nil
			},
			now: func() time.Time { return now },
			out: &out,
		}

		if err := attachAfterRunWithDeps(t.Context(), &Flags{}, 100, 1, deps); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if attachCalls != 2 || queryCalls != 1 {
			t.Fatalf("attachCalls=%d queryCalls=%d, want 2 and 1", attachCalls, queryCalls)
		}
		if !strings.Contains(out.String(), "already completed before attach") {
			t.Fatalf("stdout = %q, want completed hint", out.String())
		}
	})

	t.Run("exited with unset status falls back to backend error if single query finds no terminal status", func(t *testing.T) {
		queryCalls := 0
		deps := attachDeps{
			attach: func(ctx context.Context, req *protos.AttachContainerStepRequest) (*protos.AttachContainerStepReply, error) {
				return errReply(protos.ErrCode_ERR_CRI_CONTAINER_EXITED, "Requested job is not running.", nil), nil
			},
			queryStep: func(ctx context.Context, jobID, stepID uint32) (*protos.JobInfo, *protos.StepInfo, error) {
				queryCalls++
				return nil, nil, nil
			},
			out: &bytes.Buffer{},
		}

		err := attachAfterRunWithDeps(t.Context(), &Flags{}, 100, 1, deps)
		if err == nil || !strings.Contains(err.Error(), "Requested job is not running.") {
			t.Fatalf("err = %v, want direct backend error", err)
		}
		if queryCalls != 1 {
			t.Fatalf("queryCalls = %d, want 1", queryCalls)
		}
	})

	t.Run("permanent invalid_param fails immediately without querying", func(t *testing.T) {
		deps := attachDeps{
			attach: func(ctx context.Context, req *protos.AttachContainerStepRequest) (*protos.AttachContainerStepReply, error) {
				return errReply(protos.ErrCode_ERR_INVALID_PARAM, "TTY not enabled", nil), nil
			},
			queryStep: func(ctx context.Context, jobID, stepID uint32) (*protos.JobInfo, *protos.StepInfo, error) {
				t.Fatal("queryStep should not be called on ERR_INVALID_PARAM")
				return nil, nil, nil
			},
			out: &bytes.Buffer{},
		}

		err := attachAfterRunWithDeps(t.Context(), &Flags{}, 100, 1, deps)
		if err == nil || !strings.Contains(err.Error(), "TTY not enabled") || strings.Contains(err.Error(), "Stream connection lost") {
			t.Fatalf("err = %v, want direct backend TTY error", err)
		}
	})

	t.Run("cri_generic checks terminal status once and preserves error if still running", func(t *testing.T) {
		t.Run("terminal failed", func(t *testing.T) {
			deps := attachDeps{
				attach: func(ctx context.Context, req *protos.AttachContainerStepRequest) (*protos.AttachContainerStepReply, error) {
					return errReply(protos.ErrCode_ERR_CRI_GENERIC, "cri attach failed", nil), nil
				},
				queryStep: func(ctx context.Context, jobID, stepID uint32) (*protos.JobInfo, *protos.StepInfo, error) {
					return makeJob(protos.JobStatus_Running), makeStep(2, protos.JobStatus_Failed, "node01"), nil
				},
				out: &bytes.Buffer{},
			}
			err := attachAfterRunWithDeps(t.Context(), &Flags{}, 100, 2, deps)
			if err == nil || !strings.Contains(err.Error(), "status: Failed") {
				t.Fatalf("err = %v, want Failed terminal status", err)
			}
		})

		t.Run("still running preserves cri error", func(t *testing.T) {
			deps := attachDeps{
				attach: func(ctx context.Context, req *protos.AttachContainerStepRequest) (*protos.AttachContainerStepReply, error) {
					return errReply(protos.ErrCode_ERR_CRI_GENERIC, "cri runtime error", nil), nil
				},
				queryStep: func(ctx context.Context, jobID, stepID uint32) (*protos.JobInfo, *protos.StepInfo, error) {
					return makeJob(protos.JobStatus_Running), makeStep(2, protos.JobStatus_Running, "node01"), nil
				},
				out: &bytes.Buffer{},
			}
			err := attachAfterRunWithDeps(t.Context(), &Flags{}, 100, 2, deps)
			if err == nil || !strings.Contains(err.Error(), "cri runtime error") {
				t.Fatalf("err = %v, want original CRI error", err)
			}
		})
	})

	t.Run("stream error preserves Stream connection lost unless terminal", func(t *testing.T) {
		t.Run("running preserves stream lost", func(t *testing.T) {
			deps := attachDeps{
				attach: func(ctx context.Context, req *protos.AttachContainerStepRequest) (*protos.AttachContainerStepReply, error) {
					return &protos.AttachContainerStepReply{Ok: true, Url: "http://node01/attach/1"}, nil
				},
				stream: func(ctx context.Context, url string, opts StreamOptions, jobID, stepID uint32) (bool, error) {
					return false, errors.New("connection reset by peer")
				},
				queryStep: func(ctx context.Context, jobID, stepID uint32) (*protos.JobInfo, *protos.StepInfo, error) {
					return makeJob(protos.JobStatus_Running), makeStep(1, protos.JobStatus_Running, "node01"), nil
				},
				out: &bytes.Buffer{},
			}
			err := attachAfterRunWithDeps(t.Context(), &Flags{}, 100, 1, deps)
			if err == nil || !strings.Contains(err.Error(), "Stream connection lost") || !strings.Contains(err.Error(), "connection reset by peer") {
				t.Fatalf("err = %v, want Stream connection lost", err)
			}
		})

		t.Run("structured CraneError passes through without Stream connection lost", func(t *testing.T) {
			deps := attachDeps{
				attach: func(ctx context.Context, req *protos.AttachContainerStepRequest) (*protos.AttachContainerStepReply, error) {
					return &protos.AttachContainerStepReply{Ok: true, Url: "http://node01/attach/1"}, nil
				},
				stream: func(ctx context.Context, url string, opts StreamOptions, jobID, stepID uint32) (bool, error) {
					return false, util.NewCraneErr(util.ErrorBackend, "Command exited with invalid status: 999")
				},
				queryStep: func(ctx context.Context, jobID, stepID uint32) (*protos.JobInfo, *protos.StepInfo, error) {
					t.Fatal("queryStep must not run for structured stream CraneError")
					return nil, nil, nil
				},
				out: &bytes.Buffer{},
			}
			err := attachAfterRunWithDeps(t.Context(), &Flags{}, 100, 1, deps)
			var craneErr *util.CraneError
			if !errors.As(err, &craneErr) || !strings.Contains(craneErr.Error(), "invalid status: 999") || strings.Contains(craneErr.Error(), "Stream connection lost") {
				t.Fatalf("err = (%T, %v), want direct CraneError without Stream connection lost", err, err)
			}
		})

		t.Run("completed before attach returns nil", func(t *testing.T) {
			var out bytes.Buffer
			deps := attachDeps{
				attach: func(ctx context.Context, req *protos.AttachContainerStepRequest) (*protos.AttachContainerStepReply, error) {
					return &protos.AttachContainerStepReply{Ok: true, Url: "http://node01/attach/1"}, nil
				},
				stream: func(ctx context.Context, url string, opts StreamOptions, jobID, stepID uint32) (bool, error) {
					return false, errors.New("404 container exited")
				},
				queryStep: func(ctx context.Context, jobID, stepID uint32) (*protos.JobInfo, *protos.StepInfo, error) {
					return makeJob(protos.JobStatus_Completed), makeStep(1, protos.JobStatus_Completed, "node01"), nil
				},
				out: &out,
			}
			if err := attachAfterRunWithDeps(t.Context(), &Flags{}, 100, 1, deps); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !strings.Contains(out.String(), "already completed before attach") {
				t.Fatalf("stdout = %q, want completed hint", out.String())
			}
		})

		t.Run("failed before attach forwards process exit code", func(t *testing.T) {
			var errOut bytes.Buffer
			deps := attachDeps{
				attach: func(ctx context.Context, req *protos.AttachContainerStepRequest) (*protos.AttachContainerStepReply, error) {
					return &protos.AttachContainerStepReply{Ok: true, Url: "http://node01/attach/1"}, nil
				},
				stream: func(ctx context.Context, url string, opts StreamOptions, jobID, stepID uint32) (bool, error) {
					return false, errors.New("404 container exited")
				},
				queryStep: func(ctx context.Context, jobID, stepID uint32) (*protos.JobInfo, *protos.StepInfo, error) {
					step := makeStep(1, protos.JobStatus_Failed, "node01")
					step.ExitCode = 42
					return makeJob(protos.JobStatus_Failed), step, nil
				},
				out:    &bytes.Buffer{},
				errOut: &errOut,
			}
			err := attachAfterRunWithDeps(t.Context(), &Flags{}, 100, 1, deps)
			var cmdExitErr *util.CommandExitError
			if !errors.As(err, &cmdExitErr) || cmdExitErr.Code != 42 {
				t.Fatalf("err = (%T, %v), want CommandExitError(42)", err, err)
			}
			if !strings.Contains(errOut.String(), "status: Failed") {
				t.Fatalf("errOut = %q, want Failed hint", errOut.String())
			}
		})

		t.Run("canceled by signal skips terminal query and returns nil", func(t *testing.T) {
			deps := attachDeps{
				attach: func(ctx context.Context, req *protos.AttachContainerStepRequest) (*protos.AttachContainerStepReply, error) {
					return &protos.AttachContainerStepReply{Ok: true, Url: "http://node01/attach/1"}, nil
				},
				stream: func(ctx context.Context, url string, opts StreamOptions, jobID, stepID uint32) (bool, error) {
					return false, context.Canceled
				},
				queryStep: func(ctx context.Context, jobID, stepID uint32) (*protos.JobInfo, *protos.StepInfo, error) {
					t.Fatal("queryStep must not be called after local signal cancellation")
					return nil, nil, nil
				},
				out: &bytes.Buffer{},
			}
			if err := attachAfterRunWithDeps(t.Context(), &Flags{}, 100, 1, deps); err != nil {
				t.Fatalf("unexpected error on cancel: %v", err)
			}
		})
	})

	t.Run("multi-node error prints full notice and returns nil", func(t *testing.T) {
		var out bytes.Buffer
		deps := attachDeps{
			attach: func(ctx context.Context, req *protos.AttachContainerStepRequest) (*protos.AttachContainerStepReply, error) {
				return errReply(protos.ErrCode_ERR_CRI_MULTIPLE_NODES, "multi-node", nil), nil
			},
			out: &out,
		}
		if err := attachAfterRunWithDeps(t.Context(), &Flags{}, 100, 1, deps); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !strings.Contains(out.String(), "Container submitted successfully. Job ID: 100, Step ID: 1") ||
			!strings.Contains(out.String(), "Multiple nodes requested, auto-attach disabled.") {
			t.Fatalf("stdout = %q, want full multi-node notice", out.String())
		}
	})

	t.Run("completing budget enforces 15s cap and propagates early Unavailable", func(t *testing.T) {
		t.Run("deadline exceeded exits zero with hint", func(t *testing.T) {
			start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			now := start
			calls := 0
			client := &fakeCtldAttachClient{
				attachFn: func(ctx context.Context, req *protos.AttachContainerStepRequest) (*protos.AttachContainerStepReply, error) {
					calls++
					if calls == 1 {
						return errReply(protos.ErrCode_ERR_CRI_CONTAINER_EXITED, "completing", new(protos.JobStatus_Completing)), nil
					}
					dl, ok := ctx.Deadline()
					if !ok || time.Until(dl) > attachCompletingMaxWait {
						t.Fatalf("expected bounded completing deadline, got ok=%v dl=%v", ok, dl)
					}
					<-ctx.Done()
					return nil, status.FromContextError(ctx.Err()).Err()
				},
			}
			var out bytes.Buffer
			deps := defaultAttachDepsWithClient(client)
			deps.out = &out
			deps.now = func() time.Time { return now }
			deps.sleep = func(ctx context.Context, d time.Duration) error {
				now = now.Add(attachCompletingMaxWait - 20*time.Millisecond)
				return nil
			}

			if err := attachAfterRunWithDeps(t.Context(), &Flags{}, 100, 1, deps); err != nil {
				t.Fatalf("unexpected error on completing deadline: %v", err)
			}
			if !strings.Contains(out.String(), "is completing before attach") {
				t.Fatalf("stdout = %q, want completing timeout hint", out.String())
			}
		})

		t.Run("early Unavailable propagates ErrorNetwork", func(t *testing.T) {
			start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			now := start
			calls := 0
			client := &fakeCtldAttachClient{
				attachFn: func(ctx context.Context, req *protos.AttachContainerStepRequest) (*protos.AttachContainerStepReply, error) {
					calls++
					if calls == 1 {
						return errReply(protos.ErrCode_ERR_CRI_CONTAINER_EXITED, "completing", new(protos.JobStatus_Completing)), nil
					}
					return nil, status.Error(codes.Unavailable, "ctld restarted")
				},
			}
			var out bytes.Buffer
			deps := defaultAttachDepsWithClient(client)
			deps.out = &out
			deps.now = func() time.Time { return now }
			deps.sleep = func(ctx context.Context, d time.Duration) error {
				now = now.Add(d)
				return nil
			}

			err := attachAfterRunWithDeps(t.Context(), &Flags{}, 100, 1, deps)
			craneErr, ok := errors.AsType[*util.CraneError](err)
			if !ok || craneErr.Code != util.ErrorNetwork {
				t.Fatalf("error = (%T, %v), want ErrorNetwork", err, err)
			}
			if out.Len() != 0 {
				t.Fatalf("stdout = %q, want empty on early RPC failure", out.String())
			}
		})

		t.Run("NOT_READY after Completing keeps the same 15s deadline and backoff", func(t *testing.T) {
			start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			now := start
			var sleeps []time.Duration
			calls := 0
			deps := attachDeps{
				attach: func(ctx context.Context, req *protos.AttachContainerStepRequest) (*protos.AttachContainerStepReply, error) {
					calls++
					switch calls {
					case 1:
						return errReply(protos.ErrCode_ERR_CRI_CONTAINER_EXITED, "container exited", new(protos.JobStatus_Completing)), nil
					case 2:
						// Container removed from CRI before supervisor reports Completing to Ctld.
						return errReply(protos.ErrCode_ERR_CRI_CONTAINER_NOT_READY, "no container found", new(protos.JobStatus_Running)), nil
					default:
						return errReply(protos.ErrCode_ERR_CRI_CONTAINER_EXITED, "step completing", new(protos.JobStatus_Completing)), nil
					}
				},
				sleep: func(ctx context.Context, d time.Duration) error {
					sleeps = append(sleeps, d)
					now = now.Add(d)
					return nil
				},
				now: func() time.Time { return now },
				out: new(bytes.Buffer),
			}

			if err := attachAfterRunWithDeps(t.Context(), &Flags{}, 100, 1, deps); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if elapsed := now.Sub(start); elapsed != attachCompletingMaxWait {
				t.Fatalf("total elapsed = %s, want exact %s", elapsed, attachCompletingMaxWait)
			}
			wantPrefix := []time.Duration{
				200 * time.Millisecond, // Completing #1
				400 * time.Millisecond, // NOT_READY stays in Completing backoff
				800 * time.Millisecond, // Completing #2
				1 * time.Second,
			}
			if len(sleeps) < len(wantPrefix) {
				t.Fatalf("sleeps = %v, want at least %v", sleeps, wantPrefix)
			}
			for i, want := range wantPrefix {
				if sleeps[i] != want {
					t.Fatalf("sleeps[%d] = %s, want %s (all=%v)", i, sleeps[i], want, sleeps)
				}
			}
			if got := deps.out.(*bytes.Buffer).String(); !strings.Contains(got, "is completing before attach") {
				t.Fatalf("stdout = %q, want completing timeout hint", got)
			}
		})

		t.Run("terminal post-check inherits remaining Completing deadline", func(t *testing.T) {
			start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			now := start
			calls := 0
			client := &fakeCtldAttachClient{
				attachFn: func(ctx context.Context, req *protos.AttachContainerStepRequest) (*protos.AttachContainerStepReply, error) {
					calls++
					if calls == 1 {
						return errReply(protos.ErrCode_ERR_CRI_CONTAINER_EXITED, "completing", new(protos.JobStatus_Completing)), nil
					}
					return errReply(protos.ErrCode_ERR_CRI_CONTAINER_EXITED, "step evicted", nil), nil
				},
				queryFn: func(ctx context.Context, req *protos.QueryJobsInfoRequest) (*protos.QueryJobsInfoReply, error) {
					dl, ok := ctx.Deadline()
					if !ok || time.Until(dl) > 200*time.Millisecond {
						t.Fatalf("expected post-check deadline capped by remaining budget, got ok=%v remaining=%v", ok, time.Until(dl))
					}
					<-ctx.Done()
					return nil, status.FromContextError(ctx.Err()).Err()
				},
			}
			var out bytes.Buffer
			deps := defaultAttachDepsWithClient(client)
			deps.out = &out
			deps.now = func() time.Time { return now }
			deps.sleep = func(ctx context.Context, d time.Duration) error {
				now = now.Add(attachCompletingMaxWait - 30*time.Millisecond)
				return nil
			}

			if err := attachAfterRunWithDeps(t.Context(), &Flags{}, 100, 1, deps); err != nil {
				t.Fatalf("unexpected error on bounded post-check timeout: %v", err)
			}
			if !strings.Contains(out.String(), "is completing before attach") {
				t.Fatalf("stdout = %q, want completing timeout hint", out.String())
			}
		})
	})

	t.Run("default queryStep adapter accepts PUBLIC visibility and enforces filters", func(t *testing.T) {
		var gotReq *protos.QueryJobsInfoRequest
		client := &fakeCtldAttachClient{
			queryFn: func(ctx context.Context, req *protos.QueryJobsInfoRequest) (*protos.QueryJobsInfoReply, error) {
				gotReq = req
				return &protos.QueryJobsInfoReply{
					Ok: true,
					JobInfoList: []*protos.JobInfo{
						{
							JobId:           100,
							Type:            protos.JobType_Container,
							Status:          protos.JobStatus_Running,
							QueryVisibility: protos.QueryVisibility_QUERY_VISIBILITY_PUBLIC,
							StepInfoList: []*protos.StepInfo{
								{
									JobId:           100,
									StepId:          2,
									Status:          protos.JobStatus_Completed,
									ExecutionNode:   []string{"node01"},
									QueryVisibility: protos.QueryVisibility_QUERY_VISIBILITY_PUBLIC,
								},
							},
						},
					},
				}, nil
			},
			attachFn: func(ctx context.Context, req *protos.AttachContainerStepRequest) (*protos.AttachContainerStepReply, error) {
				return errReply(protos.ErrCode_ERR_CRI_CONTAINER_EXITED, "step done", nil), nil
			},
		}
		var out bytes.Buffer
		deps := defaultAttachDepsWithClient(client)
		deps.out = &out

		if err := attachAfterRunWithDeps(t.Context(), &Flags{}, 100, 2, deps); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if gotReq == nil || !gotReq.OptionIncludeCompletedJobs || len(gotReq.FilterJobIds) != 1 ||
			gotReq.FilterJobIds[0].GetJobId() != 100 || !slices.Equal(gotReq.FilterJobIds[0].GetSteps(), []uint32{2}) {
			t.Fatalf("unexpected query request: %+v", gotReq)
		}
		if !strings.Contains(out.String(), "Container 100.2 already completed before attach") {
			t.Fatalf("stdout = %q, want completed hint", out.String())
		}
	})

	t.Run("common step post-check does not inherit enclosing job terminal status", func(t *testing.T) {
		t.Run("missing common step with completed parent preserves attach error", func(t *testing.T) {
			var out bytes.Buffer
			deps := attachDeps{
				attach: func(ctx context.Context, req *protos.AttachContainerStepRequest) (*protos.AttachContainerStepReply, error) {
					return errReply(protos.ErrCode_ERR_CRI_CONTAINER_EXITED, "Requested step not running, already done?", nil), nil
				},
				queryStep: func(ctx context.Context, jobID, stepID uint32) (*protos.JobInfo, *protos.StepInfo, error) {
					return makeJob(protos.JobStatus_Completed), nil, nil
				},
				out: &out,
			}
			err := attachAfterRunWithDeps(t.Context(), &Flags{}, 100, 2, deps)
			if err == nil || !strings.Contains(err.Error(), "Requested step not running") {
				t.Fatalf("err = %v, want preserved attach error", err)
			}
			if out.Len() != 0 {
				t.Fatalf("stdout = %q, want empty", out.String())
			}
		})

		t.Run("nonterminal common step with completed parent preserves stream error", func(t *testing.T) {
			var out bytes.Buffer
			deps := attachDeps{
				attach: func(ctx context.Context, req *protos.AttachContainerStepRequest) (*protos.AttachContainerStepReply, error) {
					return &protos.AttachContainerStepReply{Ok: true, Url: "http://node01/attach/2"}, nil
				},
				stream: func(ctx context.Context, url string, opts StreamOptions, jobID, stepID uint32) (bool, error) {
					return false, errors.New("connection reset by peer")
				},
				queryStep: func(ctx context.Context, jobID, stepID uint32) (*protos.JobInfo, *protos.StepInfo, error) {
					return makeJob(protos.JobStatus_Completed), makeStep(2, protos.JobStatus_Running, "node01"), nil
				},
				out: &out,
			}
			err := attachAfterRunWithDeps(t.Context(), &Flags{}, 100, 2, deps)
			if err == nil || !strings.Contains(err.Error(), "Stream connection lost") {
				t.Fatalf("err = %v, want Stream connection lost", err)
			}
			if out.Len() != 0 {
				t.Fatalf("stdout = %q, want empty", out.String())
			}
		})

		t.Run("primary step still falls back to terminal job status when step is absent", func(t *testing.T) {
			deps := attachDeps{
				attach: func(ctx context.Context, req *protos.AttachContainerStepRequest) (*protos.AttachContainerStepReply, error) {
					return errReply(protos.ErrCode_ERR_CRI_CONTAINER_EXITED, "Requested job is not running.", nil), nil
				},
				queryStep: func(ctx context.Context, jobID, stepID uint32) (*protos.JobInfo, *protos.StepInfo, error) {
					return makeJob(protos.JobStatus_Cancelled), nil, nil
				},
				out: &bytes.Buffer{},
			}
			err := attachAfterRunWithDeps(t.Context(), &Flags{}, 100, 1, deps)
			if err == nil || !strings.Contains(err.Error(), "status: Cancelled") {
				t.Fatalf("err = %v, want Cancelled terminal status", err)
			}
		})
	})

	t.Run("local cancellation winning against buffered successful RPCs returns nil silently without extra queries", func(t *testing.T) {
		t.Run("attach returns EXITED/Failed after ctx canceled", func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			var out, errOut bytes.Buffer
			attachCalls := 0
			deps := attachDeps{
				attach: func(ctx context.Context, req *protos.AttachContainerStepRequest) (*protos.AttachContainerStepReply, error) {
					attachCalls++
					cancel()
					return errReply(protos.ErrCode_ERR_CRI_CONTAINER_EXITED, "exited", new(protos.JobStatus_Failed)), nil
				},
				queryStep: func(ctx context.Context, jobID, stepID uint32) (*protos.JobInfo, *protos.StepInfo, error) {
					t.Fatal("queryStep must not be called after local cancellation")
					return nil, nil, nil
				},
				out:    &out,
				errOut: &errOut,
			}
			if err := attachAfterRunWithDeps(ctx, &Flags{}, 100, 1, deps); err != nil {
				t.Fatalf("err = %v, want nil", err)
			}
			if attachCalls != 1 {
				t.Fatalf("attachCalls = %d, want 1", attachCalls)
			}
			if out.Len() != 0 || errOut.Len() != 0 {
				t.Fatalf("unexpected output out=%q errOut=%q", out.String(), errOut.String())
			}
		})

		t.Run("attach returns Ok after ctx canceled", func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			var out, errOut bytes.Buffer
			attachCalls := 0
			deps := attachDeps{
				attach: func(ctx context.Context, req *protos.AttachContainerStepRequest) (*protos.AttachContainerStepReply, error) {
					attachCalls++
					cancel()
					return &protos.AttachContainerStepReply{Ok: true, Url: "http://node01/attach/1"}, nil
				},
				stream: func(ctx context.Context, url string, opts StreamOptions, jobID, stepID uint32) (bool, error) {
					t.Fatal("stream must not be called after local cancellation")
					return false, nil
				},
				queryStep: func(ctx context.Context, jobID, stepID uint32) (*protos.JobInfo, *protos.StepInfo, error) {
					t.Fatal("queryStep must not be called after local cancellation")
					return nil, nil, nil
				},
				out:    &out,
				errOut: &errOut,
			}
			if err := attachAfterRunWithDeps(ctx, &Flags{}, 100, 1, deps); err != nil {
				t.Fatalf("err = %v, want nil", err)
			}
			if attachCalls != 1 {
				t.Fatalf("attachCalls = %d, want 1", attachCalls)
			}
			if out.Len() != 0 || errOut.Len() != 0 {
				t.Fatalf("unexpected output out=%q errOut=%q", out.String(), errOut.String())
			}
		})

		t.Run("post-stream queryStep returns Failed(42) after ctx canceled", func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			var out, errOut bytes.Buffer
			attachCalls := 0
			streamCalls := 0
			queryCalls := 0
			deps := attachDeps{
				attach: func(ctx context.Context, req *protos.AttachContainerStepRequest) (*protos.AttachContainerStepReply, error) {
					attachCalls++
					return &protos.AttachContainerStepReply{Ok: true, Url: "http://node01/attach/1"}, nil
				},
				stream: func(ctx context.Context, url string, opts StreamOptions, jobID, stepID uint32) (bool, error) {
					streamCalls++
					return false, nil
				},
				queryStep: func(ctx context.Context, jobID, stepID uint32) (*protos.JobInfo, *protos.StepInfo, error) {
					queryCalls++
					cancel()
					step := makeStep(1, protos.JobStatus_Failed, "node01")
					step.ExitCode = 42
					return makeJob(protos.JobStatus_Failed), step, nil
				},
				out:    &out,
				errOut: &errOut,
			}
			if err := attachAfterRunWithDeps(ctx, &Flags{}, 100, 1, deps); err != nil {
				t.Fatalf("err = %v, want nil", err)
			}
			if attachCalls != 1 || streamCalls != 1 || queryCalls != 1 {
				t.Fatalf("call counts attach=%d stream=%d query=%d, want 1/1/1", attachCalls, streamCalls, queryCalls)
			}
			if out.Len() != 0 || errOut.Len() != 0 {
				t.Fatalf("unexpected output out=%q errOut=%q", out.String(), errOut.String())
			}
		})

		t.Run("pre-attach queryStep returns Failed(42) after ctx canceled", func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			var out, errOut bytes.Buffer
			attachCalls := 0
			queryCalls := 0
			deps := attachDeps{
				attach: func(ctx context.Context, req *protos.AttachContainerStepRequest) (*protos.AttachContainerStepReply, error) {
					attachCalls++
					return errReply(protos.ErrCode_ERR_CRI_CONTAINER_EXITED, "exited", new(protos.JobStatus_Failed)), nil
				},
				stream: func(ctx context.Context, url string, opts StreamOptions, jobID, stepID uint32) (bool, error) {
					t.Fatal("stream must not be called when attach returned EXITED")
					return false, nil
				},
				queryStep: func(ctx context.Context, jobID, stepID uint32) (*protos.JobInfo, *protos.StepInfo, error) {
					queryCalls++
					cancel()
					step := makeStep(1, protos.JobStatus_Failed, "node01")
					step.ExitCode = 42
					return makeJob(protos.JobStatus_Failed), step, nil
				},
				out:    &out,
				errOut: &errOut,
			}
			if err := attachAfterRunWithDeps(ctx, &Flags{}, 100, 1, deps); err != nil {
				t.Fatalf("err = %v, want nil", err)
			}
			if attachCalls != 1 || queryCalls != 1 {
				t.Fatalf("call counts attach=%d query=%d, want 1/1", attachCalls, queryCalls)
			}
			if out.Len() != 0 || errOut.Len() != 0 {
				t.Fatalf("unexpected output out=%q errOut=%q", out.String(), errOut.String())
			}
		})
	})

	t.Run("context cancellation during sleep returns nil immediately", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		deps := attachDeps{
			attach: func(ctx context.Context, req *protos.AttachContainerStepRequest) (*protos.AttachContainerStepReply, error) {
				return errReply(protos.ErrCode_ERR_CRI_CONTAINER_NOT_READY, "pending", new(protos.JobStatus_Pending)), nil
			},
			sleep: func(ctx context.Context, d time.Duration) error {
				cancel()
				return ctx.Err()
			},
			out: &bytes.Buffer{},
		}
		if err := attachAfterRunWithDeps(ctx, &Flags{}, 100, 1, deps); err != nil {
			t.Fatalf("unexpected error on cancel: %v", err)
		}
	})
}
