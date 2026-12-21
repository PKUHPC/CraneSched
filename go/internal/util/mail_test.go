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
		{"lowercase_multi_and_dedup", " , end, fail, END, begin, oom , ", "END,FAIL,BEGIN,OOM", nil, false},
		{"time_limit_alias", "TIME_LIMIT", "TIMELIMIT", nil, false},
		{"time_limit_percentages_degrade_and_dedup", "time_limit_90,TIME_LIMIT_90,TIME_LIMIT_80,TIME_LIMIT_50", "TIMELIMIT", []string{
			"--mail-type=TIME_LIMIT_90 is not supported as a percentage warning; degrading to TIMELIMIT",
			"--mail-type=TIME_LIMIT_80 is not supported as a percentage warning; degrading to TIMELIMIT",
			"--mail-type=TIME_LIMIT_50 is not supported as a percentage warning; degrading to TIMELIMIT",
		}, false},
		{"untriggered_slurm_events_warn", "REQUEUE,STAGE_OUT,INVALID_DEPEND,ARRAY_TASKS,END", "REQUEUE,STAGE_OUT,INVALID_DEPEND,ARRAY_TASKS,END", []string{
			"--mail-type=REQUEUE notification is not supported and will be ignored",
			"--mail-type=STAGE_OUT notification is not supported and will be ignored",
			"--mail-type=INVALID_DEPEND notification is not supported and will be ignored",
			"--mail-type=ARRAY_TASKS notification is not supported and will be ignored",
		}, false},
		{"none_overrides_and_suppresses_warnings", "TIME_LIMIT_90,NONE,REQUEUE", "NONE", nil, false},
		{"none_with_invalid_still_fails", "NONE,BOGUS", "", nil, true},
		{"end_with_invalid_still_fails", "END,BOGUS", "", nil, true},
		{"empty_invalid", "", "", nil, true},
		{"commas_only_invalid", " , , ", "", nil, true},
		{"unknown_invalid", "BOGUS", "", nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, warns, err := ParseMailType(tc.raw)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("ParseMailType(%q) = (%q, %v, nil), want error", tc.raw, got, warns)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseMailType(%q) unexpected error: %v", tc.raw, err)
			}
			if got != tc.want || !slices.Equal(warns, tc.wantWarns) {
				t.Fatalf("ParseMailType(%q) = (%q, %v), want (%q, %v)", tc.raw, got, warns, tc.want, tc.wantWarns)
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
		{"time_limit_90_and_end_with_bogus", "BOGUS,TIME_LIMIT_90,END", "TIMELIMIT,END", []string{
			"--mail-type=TIME_LIMIT_90 is not supported as a percentage warning; degrading to TIMELIMIT",
		}, false},
		{"time_limit_90_before_none_suppresses_warning", "TIME_LIMIT_90,NONE", "NONE", nil, false},
		{"only_bogus_fails", "BOGUS", "", nil, true},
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
		{"alice.bob+hpc@stu.pku.edu.cn,admin@localhost", []string{"alice.bob+hpc@stu.pku.edu.cn", "admin@localhost"}},
	} {
		got, err := ParseMailUser(tc.raw)
		if err != nil || !slices.Equal(got, tc.want) {
			t.Fatalf("ParseMailUser(%q) = (%v, %v), want (%v, nil)", tc.raw, got, err, tc.want)
		}
	}

	for _, bad := range []string{
		"",
		"u@pku.edu.cn,",
		"a@b.com,,c@d.com",
		"中文",
		"a@b.com b@c.com",
		"a@b.com\nBcc:evil@x.com",
		"-Ssendmail=/tmp/evil",
		"|/bin/sh",
		"/etc/cron.d/pwn",
		".hidden",
		"+folder@pku.edu.cn",
		"%leading@pku.edu.cn",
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
	extra := `{"mail":{"type":"time_limit,end"}}`
	if err := ValidateJobExtraAttrMail(&extra); err != nil {
		t.Fatalf("ValidateJobExtraAttrMail failed: %v", err)
	}
	if got := gjson.Get(extra, "mail.type").String(); got != "TIMELIMIT,END" {
		t.Fatalf("normalized mail.type = %q, want TIMELIMIT,END", got)
	}

	for _, bad := range []string{
		`[]`,
		`{"mail":{"type":"END"}}{"x":1}`,
		`{"mail":{"type":""}}`,
		`{"mail":{"type":123}}`,
		`{"mail":{"user":"中文"}}`,
		`{"mail":{"user":123}}`,
	} {
		raw := bad
		if err := ValidateJobExtraAttrMail(&raw); err == nil {
			t.Fatalf("ValidateJobExtraAttrMail(%s) succeeded, want error", bad)
		}
	}

	// Verify CheckJobArgs and CheckStepArgs allow unpaired mail attrs and reject invalid ones.
	var marshaled string
	if err := (&JobExtraAttrs{MailType: "end,time_limit_90"}).Marshal(&marshaled); err != nil {
		t.Fatalf("Marshal unpaired MailType failed: %v", err)
	}
	if err := CheckJobArgs(&protos.JobToCtld{Name: "test", TimeLimit: durationpb.New(time.Minute), ExtraAttr: marshaled}); err != nil {
		t.Fatalf("CheckJobArgs unpaired failed: %v", err)
	}
	if err := CheckStepArgs(&protos.StepToCtld{Name: "step", TimeLimit: durationpb.New(time.Minute), ExtraAttr: `{"mail":{"user":"u@pku.edu.cn"}}`}); err != nil {
		t.Fatalf("CheckStepArgs unpaired failed: %v", err)
	}
	if err := CheckJobArgs(&protos.JobToCtld{Name: "test", TimeLimit: durationpb.New(time.Minute), ExtraAttr: `{"mail":{"user":"-Ssendmail=/bin/sh"}}`}); err == nil {
		t.Fatal("CheckJobArgs accepted invalid mail.user")
	}
	if err := CheckStepArgs(&protos.StepToCtld{Name: "step", TimeLimit: durationpb.New(time.Minute), ExtraAttr: `[]`}); err == nil {
		t.Fatal("CheckStepArgs accepted non-object extra-attr")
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

	if got := AmendJobExtraAttrs(`{"mail":{"type":"END"}}`, ""); got != `{"mail":{"type":"END"}}` {
		t.Fatalf("empty patch mutated origin to %q", got)
	}
	if got := AmendJobExtraAttrs(`{"mail":{"type":"END"}}`, `[]`); got != `{"mail":{"type":"END"}}` {
		t.Fatalf("non-object array patch mutated origin to %q", got)
	}
	if got := AmendJobExtraAttrs("", `{"a":1}{"b":2}`); got != "" {
		t.Fatalf("empty origin accepted trailing JSON patch %q", got)
	}
	if got := AmendJobExtraAttrs(`[]`, ""); got != "" {
		t.Fatalf("empty patch kept non-object origin %q", got)
	}

	dup := `{"mail":{"type":"END","user":"a@pku.edu.cn"},"mail":{"type":"NONE"}}`
	if got := EffectiveMailType("", dup); got != "NONE" {
		t.Fatalf("EffectiveMailType duplicate key = %q, want NONE", got)
	}
	if got := AmendJobExtraAttrs(dup, `{"comment":"x<y"}`); gjson.Get(got, "mail.type").String() != "NONE" || !strings.Contains(got, `"comment":"x<y"`) {
		t.Fatalf("AmendJobExtraAttrs duplicate key / html escape = %s", got)
	}
	normalized := dup
	if err := ValidateJobExtraAttrMail(&normalized); err != nil {
		t.Fatalf("ValidateJobExtraAttrMail duplicate key failed: %v", err)
	}
	if gjson.Get(normalized, "mail.type").String() != "NONE" {
		t.Fatalf("ValidateJobExtraAttrMail duplicate key = %s, want NONE", normalized)
	}
	var marshaled string
	if err := (&JobExtraAttrs{ExtraAttr: `{"mail":{"type":"END"},"mail":{"type":"BEGIN"}}`}).Marshal(&marshaled); err != nil {
		t.Fatalf("Marshal duplicate key failed: %v", err)
	}
	if gjson.Get(marshaled, "mail.type").String() != "BEGIN" {
		t.Fatalf("Marshal duplicate key = %s, want BEGIN", marshaled)
	}
}
