// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package squeue

import (
	"bytes"
	"encoding/json"
	"io"
	"strings"
	"testing"

	"github.com/PKUHPC/CraneSched/go/compat/utils"
	pb "github.com/PKUHPC/CraneSched/go/generated/protos"
	"gopkg.in/yaml.v3"
)

func TestJobReportKeepsKnownFalseAndFractionalBilling(t *testing.T) {
	job := &pb.JobInfo{
		Type: pb.JobType_Batch, Status: pb.JobStatus_Pending, Held: true,
		PendingReasonOrCranedList: &pb.JobInfo_PendingReason{PendingReason: "JobHeldAdmin"},
		RequeueEligible:           new(false), ReqTotalResView: &pb.ResourceView{CpuCount: 0.5},
	}
	o, err := parse([]string{"--json", "--sort=?"}, nil, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := o.rows(&pb.QueryJobsInfoReply{JobInfoList: []*pb.JobInfo{job}})
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := o.writeReport(&buf, utils.DataParserOptions{}, []string{"squeue", "--json"}, rows); err != nil {
		t.Fatal(err)
	}
	var data struct{ Jobs []map[string]json.RawMessage }
	if err := json.Unmarshal(buf.Bytes(), &data); err != nil || len(data.Jobs) != 1 {
		t.Fatalf("jobs: %v, err: %v", data.Jobs, err)
	}
	record := data.Jobs[0]
	for _, missing := range []string{"cpus", "command", "het_job_id", "submit_time"} {
		if _, ok := record[missing]; ok {
			t.Errorf("unexpected %s: %s", missing, record[missing])
		}
	}
	if string(record["state_reason"]) != `"JobHeldAdmin"` {
		t.Errorf("state_reason = %s", record["state_reason"])
	}
	if string(record["requeue"]) != "false" {
		t.Errorf("requeue = %s", record["requeue"])
	}
	var billing struct {
		Set    bool
		Number float64
	}
	if err := json.Unmarshal(record["billable_tres"], &billing); err != nil || !billing.Set || billing.Number != 0.5 {
		t.Errorf("billable_tres = %s, err %v", record["billable_tres"], err)
	}
}

// Decode using the selected serializer; Slurm JSON uses escaped slashes.
func decodeQueueReport(format string, data []byte, report any) error {
	if format == "json" {
		return json.Unmarshal(data, report)
	}
	return yaml.Unmarshal(data, report)
}

func TestSLUIDPathExpansion(t *testing.T) {
	meta := &pb.IoMeta{OutputFilePattern: "job-%4S.out", ErrorFilePattern: "err-%j-%%S", InputFilePattern: "/tmp/input"}
	job := &pb.JobInfo{JobId: 42, Type: pb.JobType_Batch, Cwd: "/work", IoMeta: meta, QueryVisibility: pb.QueryVisibility_QUERY_VISIBILITY_PUBLIC}
	step := &pb.StepInfo{Status: pb.JobStatus_Running, StepId: 2, StepType: pb.StepType_COMMON, Cwd: "/step", IoMeta: meta, QueryVisibility: pb.QueryVisibility_QUERY_VISIBILITY_PUBLIC}
	job.StepInfoList = []*pb.StepInfo{step}
	config := serveQueue(t, &referenceQueue{jobs: []*pb.JobInfo{job}})
	for _, tc := range []struct{ selector, key, rawKey, raw, errout string }{
		{"-hj42", "jobs", "standard_output", "/work/job-%4S.out", "/work/err-42-%S"},
		{"-hs42.0", "steps", "stdout", "job-%4S.out", "/step/err-42-%S"},
	} {
		run := func(args ...string) (int, string, string) {
			var out, diag bytes.Buffer
			rc := execute(t.Context(), config, append([]string{"squeue", tc.selector}, args...), nil, &out, &diag)
			return rc, out.String(), diag.String()
		}
		if rc, out, err := run("-O", "StdOut:0"); rc != 0 || out != tc.raw+"\n" || err != "" {
			t.Fatalf("raw %s: %d %q %q", tc.selector, rc, out, err)
		}
		if rc, out, err := run("--expand-patterns", "-O", "StdOut:0"); rc != 1 || out != "" || !strings.Contains(err, "%S (SLUID) in StdOut") {
			t.Fatalf("expanded %s: %d %q %q", tc.selector, rc, out, err)
		}
		if rc, out, err := run("--expand-patterns", "-O", "StdErr:0"); rc != 0 || out != tc.errout+"\n" || err != "" {
			t.Fatalf("escaped %%S %s: %d %q %q", tc.selector, rc, out, err)
		}
		for _, format := range []string{"json", "yaml"} {
			rc, out, diag := run("--" + format)
			var reply map[string]any
			if err := decodeQueueReport(format, []byte(out), &reply); rc != 0 || err != nil || diag != "" {
				t.Fatalf("%s %s: exit %d, parse %v, stderr %q", tc.selector, format, rc, err, diag)
			}
			rows, ok := reply[tc.key].([]any)
			if !ok || len(rows) != 1 {
				t.Fatalf("%s %s: expected one record, got %v", tc.selector, format, reply[tc.key])
			}
			record := rows[0].(map[string]any)
			_, present := record["stdout_expanded"]
			if present || record[tc.rawKey] != tc.raw || record["stderr_expanded"] != tc.errout {
				t.Fatalf("%s %s paths: %v, %v, %v", tc.selector, format, record[tc.rawKey], record["stdout_expanded"], record["stderr_expanded"])
			}
			if _, ok := record["stdin_expanded"]; !ok {
				t.Errorf("%s %s lost stdin_expanded", tc.selector, format)
			}
		}
	}
}

func TestEmptyStateStructuredReports(t *testing.T) {
	config := serveQueue(t, &referenceQueue{jobs: []*pb.JobInfo{{JobId: 42, QueryVisibility: pb.QueryVisibility_QUERY_VISIBILITY_PUBLIC}}})
	for _, tc := range []struct {
		format    string
		args, env []string
		want      int
	}{
		{"json", []string{"-t", ""}, nil, 0},
		{"json", []string{"--only-job-state", "-t", ""}, nil, 1},
		{"yaml", nil, []string{"SQUEUE_STATES="}, 0},
		{"yaml", []string{"--only-job-state"}, []string{"SQUEUE_STATES="}, 1},
	} {
		var out, diag bytes.Buffer
		rc := execute(t.Context(), config, append([]string{"squeue", "-j42", "--" + tc.format}, tc.args...), tc.env, &out, &diag)
		var data struct{ Jobs []map[string]any }
		if err := decodeQueueReport(tc.format, out.Bytes(), &data); rc != 0 || diag.Len() != 0 || err != nil || len(data.Jobs) != tc.want {
			t.Fatalf("%v %v: exit %d, jobs %d, error %v, stderr %q", tc.args, tc.env, rc, len(data.Jobs), err, &diag)
		}
	}
}
