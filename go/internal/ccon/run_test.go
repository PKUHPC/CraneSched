package ccon

import (
	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"github.com/PKUHPC/CraneSched/go/internal/util"
	"reflect"
	"strings"
	"testing"

	"github.com/spf13/cobra"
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
