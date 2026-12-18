package cbatch

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"github.com/PKUHPC/CraneSched/go/internal/util"
	"github.com/spf13/cobra"
	"google.golang.org/protobuf/proto"
)

func TestBatchGresSourcesAndScanning(t *testing.T) {
	oldWrap := FlagWrappedScript
	FlagWrappedScript = ""
	t.Cleanup(func() { FlagWrappedScript = oldWrap })
	for _, tc := range []struct {
		name, script, env string
		flags             []string
		want              uint64
		wantErr           bool
	}{
		{"script-repeat", "#SBATCH --gres=shard:8 --gres 'shard:2'\ntrue\n#SBATCH --gres=shard:99", "", nil, 2, false},
		{"native-after-command", "#CBATCH --gres=shard:1\necho ready\n#CBATCH --gres=shard:4", "", nil, 1, false},
		{"native-only-after-command", "cd /work\n#CBATCH --gres=shard:3", "", nil, 0, false},
		{"native-invalid-after-command", "true\n#CBATCH --gres=shard:-1", "", nil, 0, false},
		{"native-unclosed-quote-after-command", "#CBATCH --gres=shard:2\ntrue\n#CBATCH --gres='unterminated", "", nil, 2, false},
		{"native-comments-and-blanks", "# comment\n\n#CBATCH --gres=shard:3\n# another comment\n\n#CBATCH --gres=shard:4\ntrue", "", nil, 4, false},
		{"compat-comments-and-blanks", "# comment\n\n  #SBATCH --gres=shard:3\n# another comment\n\n#SBATCH --gres=shard:4\ntrue", "", nil, 4, false},
		{"compat-after-export", "#SBATCH --gres=shard:2\nexport MODE=1\n#SBATCH --gres=shard:9", "", nil, 2, false},
		{"compat-invalid-after-command", "#SBATCH --gres=shard:2\nmodule load cuda\n#SBATCH --gres='unterminated", "", nil, 2, false},
		{"mixed-before-command", "#CBATCH --gres=shard:1\n#SBATCH --gres=shard:2\n#CBATCH --gres=shard:3\ntrue", "", nil, 3, false},
		{"directives-do-not-reopen", "#SBATCH --gres=shard:1\n./my_program\n#CBATCH --gres=shard:4\n#SBATCH --gres=shard:9", "", nil, 1, false},
		{"native-column-zero", "#CBATCH --gres=shard:2\ntrue\n  #CBATCH --gres=shard:9", "", nil, 2, false},
		{"adjacent-marker", "#SBATCH--gres=shard:3\ntrue", "", nil, 3, false},
		{"adjacent-marker-multiple", "#CBATCH--gres=shard:8 --gres=shard:2\ntrue", "", nil, 2, false},
		{"adjacent-marker-invalid", "#SBATCH--gres=shard:-1\ntrue", "", nil, 0, true},
		{"ordinary-sbatch-comment", "#SBATCHING notes --gres=shard:4\ntrue", "", nil, 0, false},
		{"ordinary-cbatch-comment", "#CBATCHING notes --gres=shard:-1\ntrue", "", nil, 0, false},
		{"ordinary-comment-does-not-stop-scan", "#SBATCHING note\n#SBATCH --gres=shard:2\ntrue", "", nil, 2, false},
		{"zero", "#SBATCH --gres=shard:0\ntrue", "", nil, 0, false},
		{"empty", "#SBATCH --gres=\ntrue", "", nil, 0, true},
		{"environment", "#SBATCH --gres=invalid::\ntrue", "shard:3", nil, 3, false},
		{"cli", "#SBATCH --gres=gpu:1,shard:1\ntrue", "invalid::", []string{"--gres=shard:4"}, 4, false},
		{"explicit-none", "#SBATCH --gres=shard:8\ntrue", "shard:3", []string{"--gres=none"}, 0, false},
		{"alias-conflict", "#SBATCH --gres=shard:8\ntrue", "", []string{"--gpus-per-node=1"}, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.env != "" {
				t.Setenv("SBATCH_GRES", tc.env)
			} else {
				t.Setenv("SBATCH_GRES", "none")
				if err := os.Unsetenv("SBATCH_GRES"); err != nil {
					t.Fatal(err)
				}
			}
			t.Setenv("SBATCH_GPUS_PER_NODE", "")
			if err := os.Unsetenv("SBATCH_GPUS_PER_NODE"); err != nil {
				t.Fatal(err)
			}
			cmd := &cobra.Command{}
			cmd.Flags().String("gres", "", "")
			cmd.Flags().String("gpus-per-node", "", "")
			if err := cmd.ParseFlags(tc.flags); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(t.TempDir(), "job.sh")
			if err := os.WriteFile(path, []byte("#!/bin/sh\n"+tc.script+"\n"), 0600); err != nil {
				t.Fatal(err)
			}
			job, err := BuildCbatchJob(cmd, []string{path}, &util.Config{})
			if tc.wantErr {
				if err == nil {
					t.Fatal("accepted invalid resource request")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if job.GresPerNode.GetNameGresMap()["shard"].GetTotal() != tc.want {
				t.Fatalf("request=%v", job.GresPerNode)
			}
		})
	}
}

func TestBuildCbatchJobGresSourcePolicy(t *testing.T) {
	oldWrap := FlagWrappedScript
	FlagWrappedScript = ""
	t.Cleanup(func() { FlagWrappedScript = oldWrap })
	empty := &protos.GresMap{}
	fpga := &protos.GresMap{NameGresMap: map[string]*protos.GresCount{
		"fpga": {Total: 2},
	}}
	combined := &protos.GresMap{NameGresMap: map[string]*protos.GresCount{
		"fpga": {Total: 2},
		"gpu":  {Total: 3, Specified: map[string]uint64{"2080ti": 3}},
	}}
	gpu := &protos.GresMap{NameGresMap: map[string]*protos.GresCount{
		"gpu": {Total: 3, Specified: map[string]uint64{"2080ti": 3}},
	}}
	for _, tc := range []struct {
		name, script string
		env          map[string]string
		flags        []string
		want         *protos.GresMap
		wantErr      string
	}{
		{name: "omitted"},
		{name: "script", script: "#CBATCH --gres=fpga:2", want: fpga},
		{name: "explicit-none", flags: []string{"--gres=none"}, want: empty},
		{name: "explicit-zero", flags: []string{"--gres=gpu:0"}, want: empty},
		{name: "environment-overrides-invalid-script", script: "#CBATCH --gres=invalid:: --gpus-per-node=invalid", env: map[string]string{"SBATCH_GRES": "fpga:2", "SBATCH_GPUS_PER_NODE": "2080ti:3"}, want: combined},
		{name: "cli-overrides-invalid-environment", script: "#CBATCH --gres=gpu:1,shard:1", env: map[string]string{"SBATCH_GRES": "invalid::"}, flags: []string{"--gres=shard:9", "--gres=none"}, want: empty},
		{name: "last-gpu-cli", env: map[string]string{"SBATCH_GRES": "fpga:2", "SBATCH_GPUS_PER_NODE": "invalid"}, flags: []string{"--gpus-per-node=invalid", "--gpus-per-node=2080ti:3"}, want: combined},
		{name: "independent-sources", script: "#CBATCH --gres=fpga:2", flags: []string{"--gpus-per-node=2080ti:3"}, want: combined},
		{name: "none-does-not-clear-alias", env: map[string]string{"SBATCH_GPUS_PER_NODE": "2080ti:3"}, flags: []string{"--gres=none"}, want: gpu},
		{name: "empty-cli", env: map[string]string{"SBATCH_GRES": "fpga:2"}, flags: []string{"--gres="}, wantErr: "invalid --gres"},
		{name: "empty-environment", script: "#CBATCH --gres=fpga:2", env: map[string]string{"SBATCH_GRES": ""}, wantErr: "invalid --gres"},
		{name: "empty-gpu-cli", flags: []string{"--gpus-per-node="}, wantErr: "invalid --gpus-per-node"},
		{name: "empty-gpu-environment", env: map[string]string{"SBATCH_GPUS_PER_NODE": ""}, wantErr: "invalid --gpus-per-node"},
		{name: "duplicate-gpu", env: map[string]string{"SBATCH_GPUS_PER_NODE": "1"}, flags: []string{"--gres=gpu:1"}, wantErr: "GPU requested both"},
		{name: "shard-conflict", env: map[string]string{"SBATCH_GPUS_PER_NODE": "1"}, flags: []string{"--gres=shard:1"}, wantErr: "gpu and shard"},
		{name: "unrelated-prefixes", env: map[string]string{"SALLOC_GRES": "invalid::", "SLURM_GPUS_PER_NODE": "invalid", "SALLOC_GPUS": "1", "SLURM_GPUS": "1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, key := range []string{"SBATCH_GRES", "SBATCH_GPUS_PER_NODE", "SBATCH_GPUS", "SBATCH_GPUS_PER_TASK", "SBATCH_GPUS_PER_SOCKET", "SBATCH_GRES_FLAGS", "SBATCH_MEM_PER_GPU", "SBATCH_CPUS_PER_GPU"} {
				t.Setenv(key, "")
				if err := os.Unsetenv(key); err != nil {
					t.Fatal(err)
				}
			}
			for key, value := range tc.env {
				t.Setenv(key, value)
			}
			cmd := &cobra.Command{}
			cmd.Flags().String("gres", "", "")
			cmd.Flags().String("gpus-per-node", "", "")
			if err := cmd.ParseFlags(tc.flags); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(t.TempDir(), "job.sh")
			if err := os.WriteFile(path, []byte("#!/bin/sh\n"+tc.script+"\ntrue\n"), 0600); err != nil {
				t.Fatal(err)
			}
			job, err := BuildCbatchJob(cmd, []string{path}, &util.Config{})
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("got %v, want error containing %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if (job.GresPerNode == nil) != (tc.want == nil) || !proto.Equal(job.GresPerNode, tc.want) {
				t.Fatalf("request=%v, want %v", job.GresPerNode, tc.want)
			}
		})
	}
	for _, name := range []string{"SBATCH_GPUS", "SBATCH_GPUS_PER_TASK", "SBATCH_GPUS_PER_SOCKET", "SBATCH_GRES_FLAGS", "SBATCH_MEM_PER_GPU", "SBATCH_CPUS_PER_GPU"} {
		t.Run(name, func(t *testing.T) {
			for _, key := range []string{"SBATCH_GRES", "SBATCH_GPUS_PER_NODE", "SBATCH_GPUS", "SBATCH_GPUS_PER_TASK", "SBATCH_GPUS_PER_SOCKET", "SBATCH_GRES_FLAGS", "SBATCH_MEM_PER_GPU", "SBATCH_CPUS_PER_GPU"} {
				t.Setenv(key, "")
			}
			t.Setenv(name, "1")
			cmd := &cobra.Command{}
			cmd.Flags().String("gres", "none", "")
			cmd.Flags().String("gpus-per-node", "", "")
			path := filepath.Join(t.TempDir(), "job.sh")
			if err := os.WriteFile(path, []byte("#!/bin/sh\ntrue\n"), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := BuildCbatchJob(cmd, []string{path}, &util.Config{}); err == nil || !strings.Contains(err.Error(), name) {
				t.Fatalf("got %v, want rejection naming %s", err, name)
			}
		})
	}
}

func TestParseCbatchScriptRetainsLinesAfterCommand(t *testing.T) {
	for _, marker := range []string{"#CBATCH", "#SBATCH"} {
		t.Run(marker, func(t *testing.T) {
			body := "#!/bin/sh\n# comment\n\ntrue\n" + marker + " --gres='unterminated\necho done\n"
			path := filepath.Join(t.TempDir(), "job.sh")
			if err := os.WriteFile(path, []byte(body), 0600); err != nil {
				t.Fatal(err)
			}
			var args []CbatchArg
			var shell []string
			if err := ParseCbatchScript(path, &args, &shell); err != nil {
				t.Fatal(err)
			}
			if len(args) != 0 || strings.Join(shell, "\n")+"\n" != body {
				t.Fatalf("late directive was parsed or script changed: args=%v shell=%q", args, shell)
			}
		})
	}
}

func TestBuildCbatchJobNativeDirectiveValues(t *testing.T) {
	const extra = `{ "key": "value with spaces and \"quotes\"", "path": "C:\\work", "hash": "#1" }`
	script := filepath.Join(t.TempDir(), "job.sh")
	body := "#!/bin/sh\n#CBATCH --output -result.log -J \"-foo\" --error job#1.out\n" +
		"#CBATCH --extra-attr " + extra + " --hold --get-user-env=false\ntrue\n"
	if err := os.WriteFile(script, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	job, err := BuildCbatchJob(&cobra.Command{}, []string{script}, &util.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if job.Name != "-foo" || job.GetIoMeta().OutputFilePattern != "-result.log" || job.GetIoMeta().ErrorFilePattern != "job#1.out" {
		t.Fatalf("directive values changed: name=%q io=%v", job.Name, job.GetIoMeta())
	}
	if job.ExtraAttr != extra {
		t.Errorf("extra attributes = %q, want %q", job.ExtraAttr, extra)
	}
	if !job.Hold || job.GetUserEnv {
		t.Errorf("boolean directives: hold=%v get-user-env=%v", job.Hold, job.GetUserEnv)
	}
}

func TestBuildCbatchJobCompatibleDirectiveValues(t *testing.T) {
	oldWrap := FlagWrappedScript
	FlagWrappedScript = ""
	t.Cleanup(func() { FlagWrappedScript = oldWrap })
	for _, tc := range []struct {
		name, directive, wantError string
	}{
		{"attached", `-N2 -Jname -o-output`, ""},
		{"detached", `-N 2 -J name --output "-output"`, ""},
		{"equals", `-N=2 --job-name=name --output=-output`, ""},
		{"negative attached nodes", `-N-2`, "-N value '-2' in script"},
		{"negative detached nodes", `-N -2`, "-N value '-2' in script"},
		{"missing argument", `--output`, "--output requires an argument"},
		{"unknown option", `--no-such-option=value`, "unrecognized directive"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			script := filepath.Join(t.TempDir(), "job.sh")
			body := "#!/bin/sh\n#SBATCH " + tc.directive + " --hold --get-user-env=false\ntrue\n"
			if tc.wantError != "" {
				body = "#!/bin/sh\n#SBATCH " + tc.directive + "\ntrue\n"
			}
			if err := os.WriteFile(script, []byte(body), 0600); err != nil {
				t.Fatal(err)
			}
			job, err := BuildCbatchJob(&cobra.Command{}, []string{script}, &util.Config{})
			if tc.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantError) {
					t.Fatalf("error = %v, want %q", err, tc.wantError)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if job.NodeNumMin != 2 || job.NodeNumMax != 2 || job.Name != "name" || job.GetIoMeta().OutputFilePattern != "-output" {
				t.Fatalf("directive values changed: nodes=%d-%d name=%q io=%v", job.NodeNumMin, job.NodeNumMax, job.Name, job.GetIoMeta())
			}
			if !job.Hold || job.GetUserEnv {
				t.Errorf("boolean directives: hold=%v get-user-env=%v", job.Hold, job.GetUserEnv)
			}
		})
	}
}

func TestBuildCbatchJobSignalOptions(t *testing.T) {
	oldSignal := FlagSignal
	t.Cleanup(func() { FlagSignal = oldSignal })

	for _, tt := range []struct {
		name      string
		directive string
		flags     []string
		wantTimes []uint32
		wantError string
	}{
		{name: "omitted"},
		{name: "empty flag", flags: []string{"--signal="}, wantError: "--signal: empty signal"},
		{name: "empty CBATCH option", directive: "#CBATCH --signal=", wantError: "--signal in script: empty signal"},
		{name: "missing CBATCH value", directive: "#CBATCH --signal", wantError: "--signal requires an argument"},
		{name: "invalid CBATCH short option", directive: "#CBATCH -s 999@3", wantError: "-s in script: invalid signal number"},
		{name: "invalid CBATCH time", directive: "#CBATCH --signal=R:USR1@65536", wantError: "--signal in script: invalid signal time"},
		{name: "invalid script with valid flag", directive: "#CBATCH --signal=", flags: []string{"--signal=USR1"}, wantError: "--signal in script: empty signal"},
		{name: "script and flag combine", directive: "#CBATCH --signal=B:USR1@0", flags: []string{"--signal=R:64@65535"}, wantTimes: []uint32{0, 65535}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cmd := &cobra.Command{}
			cmd.Flags().StringVarP(&FlagSignal, "signal", "s", "", "")
			if err := cmd.ParseFlags(tt.flags); err != nil {
				t.Fatal(err)
			}
			script := filepath.Join(t.TempDir(), "job.sh")
			if err := os.WriteFile(script, []byte("#!/bin/sh\n"+tt.directive+"\ntrue\n"), 0600); err != nil {
				t.Fatal(err)
			}
			job, err := BuildCbatchJob(cmd, []string{script}, &util.Config{})
			if tt.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantError) {
					t.Fatalf("got error %v, want %q", err, tt.wantError)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if len(job.Signals) != len(tt.wantTimes) {
				t.Fatalf("got %d signals, want %d", len(job.Signals), len(tt.wantTimes))
			}
			for i, seconds := range tt.wantTimes {
				if job.Signals[i].SignalTime != seconds {
					t.Errorf("signal %d time = %d, want %d", i, job.Signals[i].SignalTime, seconds)
				}
			}
		})
	}
}

func TestBuildCbatchJobResolvesWorkingDirectory(t *testing.T) {
	oldCwd, oldWrap := FlagCwd, FlagWrappedScript
	t.Cleanup(func() {
		FlagCwd, FlagWrappedScript = oldCwd, oldWrap
	})
	submitDir := t.TempDir()
	t.Chdir(submitDir)
	script := filepath.Join(t.TempDir(), "job.sh")
	absoluteDir := t.TempDir()

	for _, tt := range []struct {
		name      string
		directive string
		args      []string
		wrap      string
		want      string
	}{
		{name: "default", want: submitDir},
		{name: "CBATCH dot", directive: "#CBATCH --chdir=.", want: submitDir},
		{name: "CBATCH relative", directive: "#CBATCH --chdir=results", want: filepath.Join(submitDir, "results")},
		{name: "CBATCH parent", directive: "#CBATCH --chdir=../results", want: filepath.Join(filepath.Dir(submitDir), "results")},
		{name: "CBATCH absolute", directive: "#CBATCH --chdir=" + absoluteDir, want: absoluteDir},
		{name: "CLI dot", args: []string{"--chdir=."}, want: submitDir},
		{name: "CLI relative overrides script", directive: "#CBATCH --chdir=" + absoluteDir, args: []string{"-D", "results"}, want: filepath.Join(submitDir, "results")},
		{name: "CLI absolute overrides script", directive: "#CBATCH --chdir=.", args: []string{"--chdir=" + absoluteDir}, want: absoluteDir},
		{name: "wrapped script", args: []string{"-D", "."}, wrap: "pwd", want: submitDir},
	} {
		t.Run(tt.name, func(t *testing.T) {
			FlagWrappedScript = tt.wrap
			cmd := &cobra.Command{}
			cmd.Flags().StringVarP(&FlagCwd, "chdir", "D", "", "")
			if err := cmd.ParseFlags(tt.args); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(script, []byte("#!/bin/sh\n"+tt.directive+"\npwd\n"), 0600); err != nil {
				t.Fatal(err)
			}
			job, err := BuildCbatchJob(cmd, []string{script}, &util.Config{})
			if err != nil {
				t.Fatal(err)
			}
			if job.Cwd != tt.want {
				t.Errorf("working directory = %q, want %q", job.Cwd, tt.want)
			}
		})
	}
}

func TestBuildCbatchJobPreservesSubmittedLayout(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		directive            string
		submitted, effective uint32
	}{
		{"implicit tasks per node", "", 0, 4},
		{"explicit tasks per node", "#CBATCH --ntasks-per-node=2\n", 2, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			script := filepath.Join(t.TempDir(), "job.sh")
			if err := os.WriteFile(script, []byte("#!/bin/sh\n#CBATCH --ntasks=4\n"+tc.directive+"true\n"), 0600); err != nil {
				t.Fatal(err)
			}
			job, err := BuildCbatchJob(&cobra.Command{}, []string{script}, &util.Config{})
			if err != nil {
				t.Fatal(err)
			}
			size := job.SubmittedSize
			if size == nil || size.MaxNodes != 0 || size.Tasks != 4 || size.TasksPerNode != tc.submitted {
				t.Fatalf("submitted_size = %v, want max_nodes=0 tasks=4 tasks_per_node=%d", size, tc.submitted)
			}
			if job.NtasksPerNode != tc.effective {
				t.Errorf("normalized tasks per node = %d, want %d", job.NtasksPerNode, tc.effective)
			}
		})
	}
}
