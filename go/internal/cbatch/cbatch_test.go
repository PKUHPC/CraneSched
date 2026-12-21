package cbatch

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/PKUHPC/CraneSched/go/internal/util"
	"github.com/spf13/cobra"
	"github.com/tidwall/gjson"
)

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
		{name: "missing CBATCH value", directive: "#CBATCH --signal", wantError: "--signal in script: empty signal"},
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

func TestBuildCbatchJobMailOptions(t *testing.T) {
	oldMailType, oldMailUser, oldExtra := FlagMailType, FlagMailUser, FlagExtraAttr
	t.Cleanup(func() {
		FlagMailType, FlagMailUser, FlagExtraAttr = oldMailType, oldMailUser, oldExtra
	})

	for _, tc := range []struct {
		name         string
		directive    string
		flags        []string
		wantMailType string
		wantMailUser string
		wantExport   string
		wantComment  string
		wantStderr   string
		wantError    string
	}{
		{name: "time_limit_normalized_unpaired", flags: []string{"--mail-type=time_limit,end"}, wantMailType: "TIMELIMIT,END"},
		{name: "time_limit_90_emits_warning", directive: "#CBATCH --mail-type=TIME_LIMIT_90\n", wantMailType: "TIMELIMIT", wantStderr: "Warning: --mail-type=TIME_LIMIT_90"},
		{name: "user_only", flags: []string{"--mail-user=u@pku.edu.cn,alice"}, wantMailUser: "u@pku.edu.cn,alice"},
		{name: "cli_overrides_script_mail_type", directive: "#CBATCH --mail-type=TIME_LIMIT_90\n", flags: []string{"--mail-type=END"}, wantMailType: "END"},
		{name: "cli_mail_type_preserves_script_mail_user", directive: "#CBATCH --mail-user=team@pku.edu.cn\n", flags: []string{"--mail-type=END"}, wantMailType: "END", wantMailUser: "team@pku.edu.cn"},
		{name: "cli_mail_user_preserves_script_mail_type", directive: "#CBATCH --mail-type=BEGIN\n", flags: []string{"--mail-user=team@pku.edu.cn"}, wantMailType: "BEGIN", wantMailUser: "team@pku.edu.cn"},
		{name: "strict_rejects_none_with_bogus", flags: []string{"--mail-type=NONE,BOGUS"}, wantError: "invalid --mail-type"},
		{name: "explicit_empty_mail_type_rejected", flags: []string{"--mail-type="}, wantError: "invalid --mail-type"},
		{name: "explicit_empty_mail_user_does_not_keep_script_user", directive: "#CBATCH --mail-user=team@pku.edu.cn\n", flags: []string{"--mail-user="}, wantError: "invalid --mail-user"},
		{name: "script_empty_mail_type_rejected", directive: "#CBATCH --mail-type=\n", wantError: "invalid --mail-type"},
		{name: "cli_null_mail_clears_script_mail_without_warning", directive: "#CBATCH --mail-type=TIME_LIMIT_90\n", flags: []string{`--extra-attr={"mail":null}`}},
		{name: "script_double_quoted_mail_user", directive: "#CBATCH --mail-user=\"team@example.com\"\n", wantMailUser: "team@example.com"},
		{name: "script_single_quoted_mail_user", directive: "#CBATCH --mail-user='team@example.com'\n", wantMailUser: "team@example.com"},
		{name: "script_space_quoted_mail_user", directive: "#CBATCH --mail-user \"team@example.com\"\n", wantMailUser: "team@example.com"},
		{name: "script_quoted_mail_type_with_space", directive: "#CBATCH --mail-type=\"BEGIN, END\"\n", wantMailType: "BEGIN,END"},
		{name: "script_internal_quoted_export_preserved", directive: "#CBATCH --export=ALL,FOO=\"bar baz\",BAZ='qux'\n#CBATCH --mail-user=team@example.com\n", wantMailUser: "team@example.com", wantExport: `ALL,FOO="bar baz",BAZ='qux'`},
		{name: "script_utf8_trailing_0xa0_and_ideographic_space", directive: "#CBATCH --comment=你\n#CBATCH\u3000--mail-user=team@example.com\n", wantMailUser: "team@example.com", wantComment: "你"},
		{name: "script_escaped_quote_in_unquoted_value", directive: "#CBATCH --comment=panel-17\\\"\n", wantComment: `panel-17\"`},
		{name: "script_quoted_prefix_with_attached_suffix", directive: "#CBATCH --comment=\"$HOME\"/bin/train\n", wantComment: `"$HOME"/bin/train`},
		{name: "script_quoted_value_with_trailing_field_rejected", directive: "#CBATCH --mail-user=\"team@example.com\" extra\n", wantError: "fields out of bound"},
		{name: "script_empty_quoted_mail_user_rejected", directive: "#CBATCH --mail-user=\"\"\n", wantError: "invalid --mail-user"},
		{name: "script_unmatched_quote_rejected", directive: "#CBATCH --mail-user=\"team@example.com\n", wantError: "unmatched quote"},
		{name: "script_trailing_unmatched_quote_rejected", directive: "#CBATCH --mail-user=team@example.com\"\n", wantError: "unmatched quote"},
		{name: "duplicate_extra_attr_keys_normalized", flags: []string{`--extra-attr={"mail":{"type":"END"},"mail":{"type":"NONE"}}`}, wantMailType: "NONE"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			FlagMailType, FlagMailUser, FlagExtraAttr = "", "", ""
			var stderr bytes.Buffer
			cmd := &cobra.Command{}
			cmd.SetErr(&stderr)
			cmd.Flags().StringVar(&FlagMailType, "mail-type", "", "")
			cmd.Flags().StringVar(&FlagMailUser, "mail-user", "", "")
			cmd.Flags().StringVar(&FlagExtraAttr, "extra-attr", "", "")
			if err := cmd.ParseFlags(tc.flags); err != nil {
				t.Fatal(err)
			}
			script := filepath.Join(t.TempDir(), "job.sh")
			if err := os.WriteFile(script, []byte("#!/bin/sh\n"+tc.directive+"true\n"), 0600); err != nil {
				t.Fatal(err)
			}
			job, err := BuildCbatchJob(cmd, []string{script}, &util.Config{})
			if tc.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantError) {
					t.Fatalf("got error %v, want %q", err, tc.wantError)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if tc.wantStderr == "" && stderr.Len() != 0 {
				t.Fatalf("unexpected stderr=%q", stderr.String())
			}
			if tc.wantStderr != "" && !strings.Contains(stderr.String(), tc.wantStderr) {
				t.Fatalf("stderr=%q missing %q", stderr.String(), tc.wantStderr)
			}
			if got := gjson.Get(job.ExtraAttr, "mail.type").String(); got != tc.wantMailType {
				t.Errorf("mail.type = %q, want %q", got, tc.wantMailType)
			}
			if got := gjson.Get(job.ExtraAttr, "mail.user").String(); got != tc.wantMailUser {
				t.Errorf("mail.user = %q, want %q", got, tc.wantMailUser)
			}
			if tc.wantExport != "" && job.Env["CRANE_EXPORT_ENV"] != tc.wantExport {
				t.Errorf("CRANE_EXPORT_ENV = %q, want %q", job.Env["CRANE_EXPORT_ENV"], tc.wantExport)
			}
			if tc.wantComment != "" {
				if got := gjson.Get(job.ExtraAttr, "comment").String(); got != tc.wantComment {
					t.Errorf("comment = %q, want %q", got, tc.wantComment)
				}
			}
		})
	}
}
