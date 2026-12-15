// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package main

import (
	"os"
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

func newTestPlugin(sender string, subjectOnly bool) (*MailPlugin, *[]capturedMail) {
	var sent []capturedMail
	p := &MailPlugin{
		config: config{SenderAddr: sender, SubjectOnly: subjectOnly},
		runMail: func(args []string, body string) error {
			sent = append(sent, capturedMail{args: slices.Clone(args), body: body})
			return nil
		},
	}
	return p, &sent
}

func hookContext(t *testing.T, req proto.Message, hookType api.HookType) *api.PluginContext {
	t.Helper()
	var handlers []api.PluginHandler
	return api.NewContext(t.Context(), req, hookType, &handlers)
}

func TestMailPluginMultiEventAndDefaultUser(t *testing.T) {
	t.Run("comma_separated_events_match_start_and_end", func(t *testing.T) {
		p, sent := newTestPlugin("crane@pku.edu.cn", false)
		job := testJob("sim", "alice", `{"mail":{"type":"BEGIN,FAIL","user":"u@pku.edu.cn"}}`, protos.JobStatus_Running)

		p.StartHook(hookContext(t, &protos.StartHookRequest{JobInfoList: []*protos.JobInfo{job}}, api.StartHook))
		if len(*sent) != 1 {
			t.Fatalf("StartHook sent %d mails, want 1", len(*sent))
		}

		job.Status = protos.JobStatus_Completed
		p.EndHook(hookContext(t, &protos.EndHookRequest{JobInfoList: []*protos.JobInfo{job}}, api.EndHook))
		if len(*sent) != 1 {
			t.Fatalf("EndHook(Completed) with BEGIN,FAIL sent %d mails, want 1", len(*sent))
		}

		job.Status = protos.JobStatus_Failed
		p.EndHook(hookContext(t, &protos.EndHookRequest{JobInfoList: []*protos.JobInfo{job}}, api.EndHook))
		if len(*sent) != 2 {
			t.Fatalf("EndHook(Failed) with BEGIN,FAIL sent %d mails, want 2", len(*sent))
		}
	})

	t.Run("end_and_fail_sends_once_and_falls_back_to_username", func(t *testing.T) {
		p, sent := newTestPlugin("", true)
		job := testJob("sim", "alice", `{"mail":{"type":"END,FAIL"}}`, protos.JobStatus_Failed)

		p.EndHook(hookContext(t, &protos.EndHookRequest{JobInfoList: []*protos.JobInfo{job}}, api.EndHook))
		if len(*sent) != 1 {
			t.Fatalf("sent %d mails, want 1", len(*sent))
		}
		got := (*sent)[0]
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
		p, sent := newTestPlugin("crane@pku.edu.cn", false)
		jobs := []*protos.JobInfo{
			testJob("tl1", "alice", `{"mail":{"type":"TIME_LIMIT_90"}}`, protos.JobStatus_ExceedTimeLimit),
			testJob("oom", "alice", `{"mail":{"type":"OOM"}}`, protos.JobStatus_OutOfMemory),
			testJob("none", "alice", `{"mail":{"type":"END,NONE","user":"u@pku.edu.cn"}}`, protos.JobStatus_Completed),
			testJob("requeue-only", "alice", `{"mail":{"type":"REQUEUE,STAGE_OUT,INVALID_DEPEND,ARRAY_TASKS","user":"u@pku.edu.cn"}}`, protos.JobStatus_Failed),
			testJob("user-only", "alice", `{"mail":{"user":"u@pku.edu.cn"}}`, protos.JobStatus_Completed),
		}
		p.EndHook(hookContext(t, &protos.EndHookRequest{JobInfoList: jobs}, api.EndHook))
		if len(*sent) != 2 {
			t.Fatalf("sent %d mails, want 2 (TIME_LIMIT_90 + OOM)", len(*sent))
		}
		for i, wantName := range []string{"Name=tl1", "Name=oom"} {
			args := (*sent)[i].args
			sIdx := slices.Index(args, "-s")
			if sIdx < 0 || sIdx+1 >= len(args) || !strings.Contains(args[sIdx+1], wantName) || args[len(args)-1] != "alice" {
				t.Fatalf("sent[%d].args = %v, want subject containing %q and recipient alice", i, args, wantName)
			}
		}
	})

	t.Run("multiple_recipients_passed_directly_without_double_dash", func(t *testing.T) {
		p, sent := newTestPlugin("crane@pku.edu.cn", false)
		job := testJob("multi", "alice", `{"mail":{"type":"END","user":"a@pku.edu.cn,b@pku.edu.cn"}}`, protos.JobStatus_Completed)
		p.EndHook(hookContext(t, &protos.EndHookRequest{JobInfoList: []*protos.JobInfo{job}}, api.EndHook))
		if len(*sent) != 1 {
			t.Fatalf("sent %d mails, want 1", len(*sent))
		}
		args := (*sent)[0].args
		if slices.Contains(args, "--") {
			t.Fatalf("args = %v must not contain --", args)
		}
		if len(args) != 6 || args[0] != "-r" || args[1] != "crane@pku.edu.cn" || args[2] != "-s" || !slices.Equal(args[4:], []string{"a@pku.edu.cn", "b@pku.edu.cn"}) {
			t.Fatalf("args = %v, want [-r crane@pku.edu.cn -s <subject> a@pku.edu.cn b@pku.edu.cn]", args)
		}
	})
}

func TestMailPluginInjectionDefense(t *testing.T) {
	t.Run("shell_metacharacters_and_newlines_sanitized_in_subject_and_body", func(t *testing.T) {
		p, sent := newTestPlugin("crane@pku.edu.cn", false)
		job := testJob("$(touch /tmp/pwn)\r\n~!id\nBcc: evil@x.com", "alice", `{"mail":{"type":"BEGIN","user":"u@pku.edu.cn"}}`, protos.JobStatus_Running)
		job.Cwd = "/work\n~!id"
		p.StartHook(hookContext(t, &protos.StartHookRequest{JobInfoList: []*protos.JobInfo{job}}, api.StartHook))
		if len(*sent) != 1 {
			t.Fatalf("sent %d mails, want 1", len(*sent))
		}
		args := (*sent)[0].args
		sIdx := slices.Index(args, "-s")
		if sIdx < 0 || sIdx+1 >= len(args) {
			t.Fatalf("missing -s in args: %v", args)
		}
		subject := args[sIdx+1]
		if strings.ContainsAny(subject, "\r\n") {
			t.Fatalf("subject retained control characters: %q", subject)
		}
		if !strings.Contains(subject, "$(touch /tmp/pwn)") {
			t.Fatalf("subject lost literal job name: %q", subject)
		}
		body := (*sent)[0].body
		for line := range strings.SplitSeq(body, "\n") {
			if strings.HasPrefix(line, "~!") || strings.HasPrefix(line, "Bcc:") {
				t.Fatalf("body contains injected line %q in:\n%s", line, body)
			}
		}
	})

	t.Run("non_string_json_mail_fields_rejected", func(t *testing.T) {
		p, sent := newTestPlugin("crane@pku.edu.cn", false)
		jobs := []*protos.JobInfo{
			testJob("num-user", "alice", `{"mail":{"type":"END","user":123}}`, protos.JobStatus_Completed),
			testJob("bool-user", "alice", `{"mail":{"type":"END","user":true}}`, protos.JobStatus_Completed),
			testJob("num-type", "alice", `{"mail":{"type":123,"user":"u@pku.edu.cn"}}`, protos.JobStatus_Completed),
		}
		p.EndHook(hookContext(t, &protos.EndHookRequest{JobInfoList: jobs}, api.EndHook))
		if len(*sent) != 0 {
			t.Fatalf("non-string mail fields sent %d mails, want 0", len(*sent))
		}
	})

	t.Run("malicious_recipients_rejected", func(t *testing.T) {
		p, sent := newTestPlugin("crane@pku.edu.cn", false)
		for _, bad := range []string{
			"-Ssendmail=/bin/sh",
			"|/bin/sh",
			"/etc/cron.d/pwn",
			"+folder@pku.edu.cn",
			"u@pku.edu.cn; id",
			"u@pku.edu.cn\nBcc:evil@x.com",
		} {
			if err := p.send("sub", "body", bad, "", ""); err == nil {
				t.Fatalf("send accepted malicious recipient %q", bad)
			}
		}
		if len(*sent) != 0 {
			t.Fatalf("malicious recipients triggered %d executions", len(*sent))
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
