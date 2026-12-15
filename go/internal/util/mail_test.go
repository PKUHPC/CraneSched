// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package util

import (
	"bytes"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"github.com/tidwall/gjson"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestParseMailType(t *testing.T) {
	for _, tc := range []struct {
		name      string
		raw       string
		want      string
		wantWarns []string
		wantErr   bool
	}{
		{"single_core", "BEGIN", "BEGIN", nil, false},
		{"lowercase_multi", "end, fail, oom", "END,FAIL,OOM", nil, false},
		{"dedup_preserves_order", "END,FAIL,END,begin", "END,FAIL,BEGIN", nil, false},
		{"trailing_and_leading_commas", ",END,", "END", nil, false},
		{"time_limit_alias", "TIME_LIMIT", "TIMELIMIT", nil, false},
		{"time_limit_percentages_degrade", "TIME_LIMIT_90,TIME_LIMIT_80,TIME_LIMIT_50", "TIMELIMIT", []string{
			"--mail-type=TIME_LIMIT_90 is not supported as a percentage warning; degrading to TIMELIMIT",
			"--mail-type=TIME_LIMIT_80 is not supported as a percentage warning; degrading to TIMELIMIT",
			"--mail-type=TIME_LIMIT_50 is not supported as a percentage warning; degrading to TIMELIMIT",
		}, false},
		{"duplicate_warning_deduped", "time_limit_90,TIME_LIMIT_90", "TIMELIMIT", []string{
			"--mail-type=TIME_LIMIT_90 is not supported as a percentage warning; degrading to TIMELIMIT",
		}, false},
		{"untriggered_slurm_events_warn", "REQUEUE,STAGE_OUT,INVALID_DEPEND,ARRAY_TASKS,END", "REQUEUE,STAGE_OUT,INVALID_DEPEND,ARRAY_TASKS,END", []string{
			"--mail-type=REQUEUE notification is not supported and will be ignored",
			"--mail-type=STAGE_OUT notification is not supported and will be ignored",
			"--mail-type=INVALID_DEPEND notification is not supported and will be ignored",
			"--mail-type=ARRAY_TASKS notification is not supported and will be ignored",
		}, false},
		{"none_solo", "NONE", "NONE", nil, false},
		{"none_overrides_and_suppresses_warnings", "TIME_LIMIT_90,NONE,REQUEUE", "NONE", nil, false},
		{"none_with_invalid_still_fails", "NONE,BOGUS", "", nil, true},
		{"end_with_invalid_still_fails", "END,BOGUS", "", nil, true},
		{"empty_invalid", "", "", nil, true},
		{"commas_only_invalid", " , , ", "", nil, true},
		{"unknown_invalid", "BOGUS", "", nil, true},
		{"chinese_invalid", "中文", "", nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, warns, err := ParseMailType(tc.raw)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("ParseMailType(%q) = (%q, %v, nil), want error", tc.raw, got, warns)
				}
				if CheckMailType(tc.raw) {
					t.Fatalf("CheckMailType(%q) = true, want false", tc.raw)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseMailType(%q) unexpected error: %v", tc.raw, err)
			}
			if got != tc.want || !slices.Equal(warns, tc.wantWarns) {
				t.Fatalf("ParseMailType(%q) = (%q, %v), want (%q, %v)", tc.raw, got, warns, tc.want, tc.wantWarns)
			}
			if !CheckMailType(tc.raw) {
				t.Fatalf("CheckMailType(%q) = false, want true", tc.raw)
			}
		})
	}
}

func TestParseSlurmMailType(t *testing.T) {
	for _, tc := range []struct {
		name      string
		raw       string
		want      string
		wantWarns []string
		wantErr   bool
	}{
		{"none_with_bogus_after", "NONE,BOGUS", "NONE", nil, false},
		{"bogus_before_none", "BOGUS,NONE", "NONE", nil, false},
		{"end_with_bogus_drops_unknown", "END,BOGUS", "END", nil, false},
		{"bogus_before_end_drops_unknown", "BOGUS,END", "END", nil, false},
		{"time_limit_90_with_bogus_warns", "TIME_LIMIT_90,BOGUS", "TIMELIMIT", []string{
			"--mail-type=TIME_LIMIT_90 is not supported as a percentage warning; degrading to TIMELIMIT",
		}, false},
		{"time_limit_90_before_none_suppresses_warning", "TIME_LIMIT_90,NONE", "NONE", nil, false},
		{"only_bogus_fails", "BOGUS", "", nil, true},
		{"empty_fails", "", "", nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, warns, err := ParseSlurmMailType(tc.raw)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("ParseSlurmMailType(%q) = (%q, %v, nil), want error", tc.raw, got, warns)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseSlurmMailType(%q) unexpected error: %v", tc.raw, err)
			}
			if got != tc.want || !slices.Equal(warns, tc.wantWarns) {
				t.Fatalf("ParseSlurmMailType(%q) = (%q, %v), want (%q, %v)", tc.raw, got, warns, tc.want, tc.wantWarns)
			}
		})
	}
}

func TestParseMailUser(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		want []string
	}{
		{"alice", []string{"alice"}},
		{"_svc.user-01", []string{"_svc.user-01"}},
		{"u@pku.edu.cn", []string{"u@pku.edu.cn"}},
		{"alice.bob+hpc@stu.pku.edu.cn,admin@localhost", []string{"alice.bob+hpc@stu.pku.edu.cn", "admin@localhost"}},
	} {
		got, err := ParseMailUser(tc.raw)
		if err != nil || !slices.Equal(got, tc.want) {
			t.Fatalf("ParseMailUser(%q) = (%v, %v), want (%v, nil)", tc.raw, got, err, tc.want)
		}
		if !CheckMailUser(tc.raw) {
			t.Fatalf("CheckMailUser(%q) = false, want true", tc.raw)
		}
	}

	for _, bad := range []string{
		"",
		",",
		"u@pku.edu.cn,",
		",u@pku.edu.cn",
		"a@b.com,,c@d.com",
		"中文",
		"u@pku.edu.cn; id",
		"a@b.com b@c.com",
		"-Ssendmail=/tmp/evil",
		"|/bin/sh",
		"/etc/cron.d/pwn",
		".hidden",
		"+sent",
		"+folder@pku.edu.cn",
		"%leading@pku.edu.cn",
		"a@b.com\nBcc:evil@x.com",
		"a@b.com\r\n",
		"$(id)@b.com",
		"a..b@pku.edu.cn",
		"a.@pku.edu.cn",
		"@pku.edu.cn",
		"a@",
		"a@-bad.com",
		"a@bad-.com",
		"a@b..com",
		"a@b@c.com",
	} {
		if got, err := ParseMailUser(bad); err == nil {
			t.Fatalf("ParseMailUser(%q) = %v, want error", bad, got)
		}
	}
}

func TestExtraAttrMailValidationUnpairedAndNormalized(t *testing.T) {
	newJob := func(extra string) *protos.JobToCtld {
		return &protos.JobToCtld{
			Name:      "test",
			TimeLimit: durationpb.New(time.Minute),
			ExtraAttr: extra,
		}
	}
	newStep := func(extra string) *protos.StepToCtld {
		return &protos.StepToCtld{
			Name:      "step",
			TimeLimit: durationpb.New(time.Minute),
			ExtraAttr: extra,
		}
	}

	for _, attrs := range []JobExtraAttrs{
		{MailType: "NONE"},
		{MailType: "end,time_limit_90"},
		{MailUser: "u@pku.edu.cn,alice"},
		{MailType: "REQUEUE,END", MailUser: "u@pku.edu.cn"},
	} {
		var raw string
		if err := attrs.Marshal(&raw); err != nil {
			t.Fatalf("Marshal(%+v) failed: %v", attrs, err)
		}
		job := newJob(raw)
		if err := CheckJobArgs(job); err != nil {
			t.Fatalf("CheckJobArgs(%+v) failed: %v", attrs, err)
		}
		step := newStep(raw)
		if err := CheckStepArgs(step); err != nil {
			t.Fatalf("CheckStepArgs(%+v) failed: %v", attrs, err)
		}
	}

	jobRaw := newJob(`{"mail":{"type":"time_limit,end"}}`)
	if err := CheckJobArgs(jobRaw); err != nil {
		t.Fatalf("CheckJobArgs raw extra-attr failed: %v", err)
	}
	if got := gjson.Get(jobRaw.ExtraAttr, "mail.type").String(); got != "TIMELIMIT,END" {
		t.Fatalf("normalized mail.type = %q, want TIMELIMIT,END", got)
	}

	for _, badExtra := range []string{
		`[]`,
		`123`,
		`{"mail":{"type":"END"}}{"x":1}`,
		`{"mail":{"type":""}}`,
		`{"mail":{"type":123}}`,
		`{"mail":{"user":"中文"}}`,
		`{"mail":{"user":"-Ssendmail=/bin/sh"}}`,
		`{"mail":{"user":123}}`,
	} {
		if err := CheckJobArgs(newJob(badExtra)); err == nil {
			t.Fatalf("CheckJobArgs(%s) succeeded, want error", badExtra)
		}
		if err := CheckStepArgs(newStep(badExtra)); err == nil {
			t.Fatalf("CheckStepArgs(%s) succeeded, want error", badExtra)
		}
	}

	for _, badAttrs := range []JobExtraAttrs{
		{ExtraAttr: `[]`},
		{ExtraAttr: `{"a":1}{"b":2}`},
		{MailTypeSet: true},
		{MailUserSet: true},
	} {
		var raw string
		if err := badAttrs.Marshal(&raw); err == nil {
			t.Fatalf("Marshal(%+v) succeeded with %q, want error", badAttrs, raw)
		}
	}

	var buf bytes.Buffer
	WarnMailType(&buf, "Warning: ", "TIME_LIMIT_90,REQUEUE")
	if !strings.Contains(buf.String(), "Warning: --mail-type=TIME_LIMIT_90") || !strings.Contains(buf.String(), "Warning: --mail-type=REQUEUE") {
		t.Fatalf("WarnMailType output = %q", buf.String())
	}
}

func TestAmendJobExtraAttrsDeepMerge(t *testing.T) {
	merged := AmendJobExtraAttrs(
		`{"comment":"from-script","mail":{"type":"BEGIN","user":"team@pku.edu.cn"}}`,
		`{"mail":{"type":"END"}}`,
	)
	if gjson.Get(merged, "comment").String() != "from-script" ||
		gjson.Get(merged, "mail.type").String() != "END" ||
		gjson.Get(merged, "mail.user").String() != "team@pku.edu.cn" {
		t.Fatalf("merged = %s, want comment+END+team@pku.edu.cn", merged)
	}

	merged2 := AmendJobExtraAttrs(
		`{"mail":{"type":"TIMELIMIT"}}`,
		`{"mail":{"user":"team@pku.edu.cn"}}`,
	)
	if gjson.Get(merged2, "mail.type").String() != "TIMELIMIT" ||
		gjson.Get(merged2, "mail.user").String() != "team@pku.edu.cn" {
		t.Fatalf("merged2 = %s, want TIMELIMIT+team@pku.edu.cn", merged2)
	}

	if got := AmendJobExtraAttrs(`{"mail":{"type":"END"}}`, ""); got != `{"mail":{"type":"END"}}` {
		t.Fatalf("empty patch mutated origin to %q", got)
	}
	if got := AmendJobExtraAttrs(`{"mail":{"type":"END"}}`, `[]`); got != `{"mail":{"type":"END"}}` {
		t.Fatalf("non-object array patch mutated origin to %q", got)
	}
	if got := AmendJobExtraAttrs(`{"mail":{"type":"END"}}`, `{"a":1}{"b":2}`); got != `{"mail":{"type":"END"}}` {
		t.Fatalf("trailing JSON patch mutated origin to %q", got)
	}
	if got := AmendJobExtraAttrs("", `[]`); got != "" {
		t.Fatalf("empty origin accepted non-object patch %q", got)
	}
	if got := AmendJobExtraAttrs("", `{"a":1}{"b":2}`); got != "" {
		t.Fatalf("empty origin accepted trailing JSON patch %q", got)
	}
	if got := AmendJobExtraAttrs(`[]`, ""); got != "" {
		t.Fatalf("empty patch kept non-object origin %q", got)
	}
}
