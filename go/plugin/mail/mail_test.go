// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package main

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/PKUHPC/CraneSched/go/api"
	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type capturedMail struct {
	args []string
	body string
}

func testJob(name, username, extraAttr string, status protos.JobStatus) *protos.JobInfo {
	now := time.Unix(1700000000, 0)
	return &protos.JobInfo{
		JobId:                     42,
		Name:                      name,
		Username:                  username,
		Cwd:                       "/work",
		Status:                    status,
		StartTime:                 timestamppb.New(now),
		EndTime:                   timestamppb.New(now.Add(10 * time.Second)),
		ElapsedTime:               durationpb.New(10 * time.Second),
		NodeNum:                   1,
		PendingReasonOrCranedList: &protos.JobInfo_CranedList{CranedList: "node1"},
		ExtraAttr:                 extraAttr,
	}
}

func installFakeMail(t *testing.T, scriptBody string) {
	t.Helper()
	binDir := t.TempDir()
	path := filepath.Join(binDir, "mail")
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"+scriptBody+"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	resolved, err := exec.LookPath("mail")
	if err != nil {
		t.Fatalf("exec.LookPath(mail) failed: %v", err)
	}
	if resolved != path {
		t.Fatalf("exec.LookPath(mail) = %q, want fake binary %q", resolved, path)
	}
}

func newTestPlugin(t *testing.T, sender string, subjectOnly bool) (*MailPlugin, func() []capturedMail) {
	t.Helper()
	captureDir := t.TempDir()
	t.Setenv("CRANE_FAKE_MAIL_DIR", captureDir)
	installFakeMail(t, `set -eu
dir="$CRANE_FAKE_MAIL_DIR"
i=0
while ! mkdir "$dir/$i.lock" 2>/dev/null; do
  i=$((i + 1))
done
for arg in "$@"; do
  printf '%s\0' "$arg"
done > "$dir/$i.args"
cat > "$dir/$i.body"`)
	p := &MailPlugin{
		config: config{SenderAddr: sender, SubjectOnly: subjectOnly},
	}
	readSent := func() []capturedMail {
		t.Helper()
		var out []capturedMail
		for i := 0; ; i++ {
			argsPath := filepath.Join(captureDir, fmt.Sprintf("%d.args", i))
			argsRaw, err := os.ReadFile(argsPath)
			if errors.Is(err, os.ErrNotExist) {
				break
			}
			if err != nil {
				t.Fatalf("read captured args %s: %v", argsPath, err)
			}
			bodyRaw, err := os.ReadFile(filepath.Join(captureDir, fmt.Sprintf("%d.body", i)))
			if err != nil {
				t.Fatalf("read captured body %d: %v", i, err)
			}
			var args []string
			if len(argsRaw) > 0 {
				parts := bytes.Split(argsRaw, []byte{0})
				for _, part := range parts[:len(parts)-1] {
					args = append(args, string(part))
				}
			}
			out = append(out, capturedMail{args: args, body: string(bodyRaw)})
		}
		return out
	}
	return p, readSent
}

func hookContext(t *testing.T, req proto.Message, hookType api.HookType) *api.PluginContext {
	t.Helper()
	var handlers []api.PluginHandler
	return api.NewContext(t.Context(), req, hookType, &handlers)
}

func TestMailPluginMultiEventAndDefaultUser(t *testing.T) {
	t.Run("comma_separated_events_match_start_and_end", func(t *testing.T) {
		p, readSent := newTestPlugin(t, "crane@pku.edu.cn", false)
		job := testJob("sim", "alice", `{"mail":{"type":"BEGIN,FAIL","user":"u@pku.edu.cn"}}`, protos.JobStatus_Running)

		p.StartHook(hookContext(t, &protos.StartHookRequest{JobInfoList: []*protos.JobInfo{job}}, api.StartHook))
		if sent := readSent(); len(sent) != 1 {
			t.Fatalf("StartHook sent %d mails, want 1", len(sent))
		}

		job.Status = protos.JobStatus_Completed
		p.EndHook(hookContext(t, &protos.EndHookRequest{JobInfoList: []*protos.JobInfo{job}}, api.EndHook))
		if sent := readSent(); len(sent) != 1 {
			t.Fatalf("EndHook(Completed) with BEGIN,FAIL sent %d mails, want 1", len(sent))
		}

		job.Status = protos.JobStatus_Failed
		p.EndHook(hookContext(t, &protos.EndHookRequest{JobInfoList: []*protos.JobInfo{job}}, api.EndHook))
		if sent := readSent(); len(sent) != 2 {
			t.Fatalf("EndHook(Failed) with BEGIN,FAIL sent %d mails, want 2", len(sent))
		}
	})

	t.Run("end_and_fail_sends_once_and_falls_back_to_username", func(t *testing.T) {
		p, readSent := newTestPlugin(t, "", true)
		job := testJob("sim", "alice", `{"mail":{"type":"END,FAIL"}}`, protos.JobStatus_Failed)

		p.EndHook(hookContext(t, &protos.EndHookRequest{JobInfoList: []*protos.JobInfo{job}}, api.EndHook))
		sent := readSent()
		if len(sent) != 1 {
			t.Fatalf("sent %d mails, want 1", len(sent))
		}
		got := sent[0]
		if got.body != "" {
			t.Fatalf("SubjectOnly body = %q, want empty", got.body)
		}
		if slices.Contains(got.args, "-r") {
			t.Fatalf("empty SenderAddr should omit -r: %v", got.args)
		}
		if slices.Contains(got.args, "--") {
			t.Fatalf("must not pass -- (breaks s-nail): %v", got.args)
		}
		if len(got.args) != 3 || got.args[0] != "-s" || got.args[2] != "alice" {
			t.Fatalf("args = %v, want [-s <subject> alice]", got.args)
		}
	})

	t.Run("timelimit_oom_none_untriggered_and_user_only", func(t *testing.T) {
		p, readSent := newTestPlugin(t, "crane@pku.edu.cn", false)
		jobs := []*protos.JobInfo{
			testJob("tl1", "alice", `{"mail":{"type":"TIME_LIMIT_90"}}`, protos.JobStatus_ExceedTimeLimit),
			testJob("oom", "alice", `{"mail":{"type":"OOM"}}`, protos.JobStatus_OutOfMemory),
			testJob("none", "alice", `{"mail":{"type":"END,NONE","user":"u@pku.edu.cn"}}`, protos.JobStatus_Completed),
			testJob("requeue-only", "alice", `{"mail":{"type":"REQUEUE,STAGE_OUT,INVALID_DEPEND,ARRAY_TASKS","user":"u@pku.edu.cn"}}`, protos.JobStatus_Failed),
			testJob("user-only", "alice", `{"mail":{"user":"u@pku.edu.cn"}}`, protos.JobStatus_Completed),
		}
		p.EndHook(hookContext(t, &protos.EndHookRequest{JobInfoList: jobs}, api.EndHook))
		sent := readSent()
		if len(sent) != 2 {
			t.Fatalf("sent %d mails, want 2 (TIME_LIMIT_90 + OOM)", len(sent))
		}
		for i, wantName := range []string{"Name=tl1", "Name=oom"} {
			args := sent[i].args
			sIdx := slices.Index(args, "-s")
			if sIdx < 0 || sIdx+1 >= len(args) || !strings.Contains(args[sIdx+1], wantName) || args[len(args)-1] != "alice" {
				t.Fatalf("sent[%d].args = %v, want subject containing %q and recipient alice", i, args, wantName)
			}
		}
	})

	t.Run("multiple_recipients_passed_directly_without_double_dash", func(t *testing.T) {
		p, readSent := newTestPlugin(t, "crane@pku.edu.cn", false)
		job := testJob("multi", "alice", `{"mail":{"type":"END","user":"a@pku.edu.cn,b@pku.edu.cn"}}`, protos.JobStatus_Completed)
		p.EndHook(hookContext(t, &protos.EndHookRequest{JobInfoList: []*protos.JobInfo{job}}, api.EndHook))
		sent := readSent()
		if len(sent) != 1 {
			t.Fatalf("sent %d mails, want 1", len(sent))
		}
		args := sent[0].args
		if len(args) != 6 || args[0] != "-r" || args[1] != "crane@pku.edu.cn" || args[2] != "-s" || !slices.Equal(args[4:], []string{"a@pku.edu.cn", "b@pku.edu.cn"}) {
			t.Fatalf("args = %v, want [-r crane@pku.edu.cn -s <subject> a@pku.edu.cn b@pku.edu.cn]", args)
		}
	})

	t.Run("duplicate_json_keys_use_last_value", func(t *testing.T) {
		p, readSent := newTestPlugin(t, "crane@pku.edu.cn", false)
		job := testJob("dup-none", "alice", `{"mail":{"type":"END","user":"a@pku.edu.cn"},"mail":{"type":"NONE"}}`, protos.JobStatus_Completed)
		p.EndHook(hookContext(t, &protos.EndHookRequest{JobInfoList: []*protos.JobInfo{job}}, api.EndHook))
		if sent := readSent(); len(sent) != 0 {
			t.Fatalf("duplicate key NONE still sent %d mails, want 0", len(sent))
		}
	})
}

func TestMailPluginInjectionDefense(t *testing.T) {
	t.Run("shell_metacharacters_and_line_breaks_not_executed_via_real_exec", func(t *testing.T) {
		p, readSent := newTestPlugin(t, "crane@pku.edu.cn", false)
		pwnMarker := filepath.Join(t.TempDir(), "pwned")
		payload := fmt.Sprintf("$(touch %s)", pwnMarker)
		job := testJob(payload+"\r\n~!id\u0085\u2028\u2029\nBcc: evil@x.com", "alice", `{"mail":{"type":"BEGIN","user":"u@pku.edu.cn"}}`, protos.JobStatus_Running)
		job.Cwd = "/work\n~!id\u0085\u2028\u2029"
		p.StartHook(hookContext(t, &protos.StartHookRequest{JobInfoList: []*protos.JobInfo{job}}, api.StartHook))

		if _, err := os.Stat(pwnMarker); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("shell command substitution executed unexpectedly: stat(%s) = %v", pwnMarker, err)
		}
		sent := readSent()
		if len(sent) != 1 {
			t.Fatalf("sent %d mails, want 1", len(sent))
		}
		args := sent[0].args
		sIdx := slices.Index(args, "-s")
		if sIdx < 0 || sIdx+1 >= len(args) {
			t.Fatalf("missing -s in args: %v", args)
		}
		subject := args[sIdx+1]
		if strings.ContainsAny(subject, "\r\n\u0085\u2028\u2029") {
			t.Fatalf("subject retained line-break characters: %q", subject)
		}
		if !strings.Contains(subject, payload) {
			t.Fatalf("subject lost literal job name: %q", subject)
		}
		body := sent[0].body
		if !strings.Contains(body, "Job ID: 42\n") || !strings.Contains(body, "Job Name: "+payload) || !strings.Contains(body, "Working Dir: /work") {
			t.Fatalf("body missing expected job metadata:\n%s", body)
		}
		if strings.ContainsAny(body, "\u0085\u2028\u2029") {
			t.Fatalf("body retained Unicode line separators: %q", body)
		}
		for line := range strings.SplitSeq(body, "\n") {
			if strings.HasPrefix(line, "~!") || strings.HasPrefix(line, "Bcc:") {
				t.Fatalf("body contains injected line %q in:\n%s", line, body)
			}
		}
	})

	t.Run("non_string_and_malicious_recipients_rejected", func(t *testing.T) {
		p, readSent := newTestPlugin(t, "crane@pku.edu.cn", false)
		jobs := []*protos.JobInfo{
			testJob("num-user", "alice", `{"mail":{"type":"END","user":123}}`, protos.JobStatus_Completed),
			testJob("num-type", "alice", `{"mail":{"type":123,"user":"u@pku.edu.cn"}}`, protos.JobStatus_Completed),
			testJob("opt-inject", "alice", `{"mail":{"type":"END","user":"-Ssendmail=/bin/sh"}}`, protos.JobStatus_Completed),
			testJob("pipe-fallback", "|/bin/sh", `{"mail":{"type":"END"}}`, protos.JobStatus_Completed),
		}
		p.EndHook(hookContext(t, &protos.EndHookRequest{JobInfoList: jobs}, api.EndHook))
		if sent := readSent(); len(sent) != 0 {
			t.Fatalf("invalid mail payloads sent %d mails, want 0", len(sent))
		}
	})

	t.Run("load_rejects_invalid_sender_addr_without_mutating_config", func(t *testing.T) {
		cfgPath := filepath.Join(t.TempDir(), "mail.yaml")
		if err := os.WriteFile(cfgPath, []byte("SenderAddr: \"-Ssendmail=/bin/sh\"\n"), 0600); err != nil {
			t.Fatal(err)
		}
		p := &MailPlugin{config: config{SenderAddr: "good@pku.edu.cn"}}
		if err := p.Load(api.PluginMeta{Config: cfgPath}); err == nil {
			t.Fatal("Load accepted malicious SenderAddr")
		}
		if p.SenderAddr != "good@pku.edu.cn" {
			t.Fatalf("failed Load mutated SenderAddr to %q", p.SenderAddr)
		}
	})
}

func TestMailPluginCommandLimits(t *testing.T) {
	t.Run("timeout_kills_hung_mail_command", func(t *testing.T) {
		installFakeMail(t, "sleep 30")
		p := &MailPlugin{}
		start := time.Now()
		err := p.sendWithLimits("subj", "body", "alice", 150*time.Millisecond, 100*time.Millisecond)
		if err == nil {
			t.Fatal("expected timeout error for hung mail command")
		}
		if elapsed := time.Since(start); elapsed > 2*time.Second {
			t.Fatalf("hung mail command took %s, expected fast timeout", elapsed)
		}
		if !strings.Contains(err.Error(), "timed out") {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("wait_delay_bounds_background_pipe_holder", func(t *testing.T) {
		installFakeMail(t, "(sleep 5) &\nexit 0")
		p := &MailPlugin{}
		start := time.Now()
		err := p.sendWithLimits("subj", "body", "alice", 2*time.Second, 150*time.Millisecond)
		if elapsed := time.Since(start); elapsed > 2*time.Second {
			t.Fatalf("background pipe holder blocked send for %s", elapsed)
		}
		if err == nil {
			t.Fatal("expected WaitDelay error when grandchild holds output pipe")
		}
	})

	t.Run("stderr_output_is_truncated", func(t *testing.T) {
		installFakeMail(t, "i=0\nwhile [ $i -lt 512 ]; do printf '0123456789abcdef' >&2; i=$((i+1)); done\nexit 1")
		p := &MailPlugin{}
		err := p.sendWithLimits("subj", "body", "alice", 2*time.Second, 200*time.Millisecond)
		if err == nil {
			t.Fatal("expected error when fake mail exits 1")
		}
		if !strings.Contains(err.Error(), "...(truncated)") {
			t.Fatalf("expected truncated marker in error, got: %v", err)
		}
		if len(err.Error()) > maxMailOutputBytes+256 {
			t.Fatalf("error length %d exceeded bounded output limit", len(err.Error()))
		}
	})
}
