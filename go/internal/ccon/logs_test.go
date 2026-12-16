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

package ccon

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"github.com/PKUHPC/CraneSched/go/internal/util"
)

func TestBuildLogPathPrefersPodJobCwd(t *testing.T) {
	tests := []struct {
		name     string
		jobCwd   string
		stepCwd  string
		wantPath string
	}{
		{
			name:     "prefers pod job cwd over different common step cwd",
			jobCwd:   "/work/pod-dir",
			stepCwd:  "/work/step-dir",
			wantPath: filepath.Join("/work/pod-dir", "42.out", "2.node0.log"),
		},
		{
			name:     "falls back to step cwd when job cwd is empty",
			jobCwd:   "",
			stepCwd:  "/work/step-dir",
			wantPath: filepath.Join("/work/step-dir", "42.out", "2.node0.log"),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := buildLogPath(tc.jobCwd, tc.stepCwd, "node0", 42, 2)
			if got != tc.wantPath {
				t.Fatalf("buildLogPath() = %q, want %q", got, tc.wantPath)
			}
		})
	}
}

func TestResolveLogTargetNode(t *testing.T) {
	origConfig := config
	t.Cleanup(func() { config = origConfig })
	config = &util.Config{
		CranedNodeList: []util.ConfigNodesList{
			{Name: "node01", NodeHostname: "host01.example.com"},
			{Name: "node02", NodeHostname: "host02.example.com"},
		},
	}

	jobWithNodes := func(jobID uint32, cranedList string) *protos.JobInfo {
		j := &protos.JobInfo{JobId: jobID}
		if cranedList != "" {
			j.PendingReasonOrCranedList = &protos.JobInfo_CranedList{CranedList: cranedList}
		}
		return j
	}

	tests := []struct {
		name           string
		job            *protos.JobInfo
		step           *protos.StepInfo
		targetNode     string
		wantNode       string
		wantErrCode    util.ExitCode
		wantErrSubstr  string
		forbidErrSubst string
	}{
		{
			name:     "running single node auto-resolves",
			job:      &protos.JobInfo{JobId: 10},
			step:     &protos.StepInfo{StepId: 1, Status: protos.JobStatus_Running, ExecutionNode: []string{"node01"}},
			wantNode: "node01",
		},
		{
			name:     "starting single node auto-resolves",
			job:      &protos.JobInfo{JobId: 10},
			step:     &protos.StepInfo{StepId: 1, Status: protos.JobStatus_Starting, ExecutionNode: []string{"node01"}},
			wantNode: "node01",
		},
		{
			name:     "completed single node auto-resolves and deduplicates",
			job:      &protos.JobInfo{JobId: 10},
			step:     &protos.StepInfo{StepId: 1, Status: protos.JobStatus_Completed, ExecutionNode: []string{"", "node01", "node01"}},
			wantNode: "node01",
		},
		{
			name:     "failed single node auto-resolves",
			job:      &protos.JobInfo{JobId: 10},
			step:     &protos.StepInfo{StepId: 2, StepType: protos.StepType_COMMON, Status: protos.JobStatus_Failed, ExecutionNode: []string{"node02"}},
			wantNode: "node02",
		},
		{
			name:     "cancelled single node falls back to step craned_list",
			job:      &protos.JobInfo{JobId: 10},
			step:     &protos.StepInfo{StepId: 2, StepType: protos.StepType_COMMON, Status: protos.JobStatus_Cancelled, CranedList: "node02"},
			wantNode: "node02",
		},
		{
			name:     "completed primary step falls back to job craned_list",
			job:      jobWithNodes(10, "node01"),
			step:     &protos.StepInfo{StepId: 1, StepType: protos.StepType_PRIMARY, Status: protos.JobStatus_Completed},
			wantNode: "node01",
		},
		{
			name:          "pending primary step with empty step nodes does not fall back to job craned_list",
			job:           jobWithNodes(10, "node01"),
			step:          &protos.StepInfo{StepId: 1, StepType: protos.StepType_PRIMARY, Status: protos.JobStatus_Pending, CranedList: ""},
			wantErrCode:   util.ErrorCmdArg,
			wantErrSubstr: "has not been assigned to any node yet",
		},
		{
			name:          "pending common step with empty step nodes does not fall back to job craned_list",
			job:           jobWithNodes(10, "node01"),
			step:          &protos.StepInfo{StepId: 2, StepType: protos.StepType_COMMON, Status: protos.JobStatus_Pending, CranedList: ""},
			wantErrCode:   util.ErrorCmdArg,
			wantErrSubstr: "has not been assigned to any node yet",
		},
		{
			name:          "completed common step with empty step nodes does not fall back to parent job craned_list",
			job:           jobWithNodes(10, "node[01-03]"),
			step:          &protos.StepInfo{StepId: 2, StepType: protos.StepType_COMMON, Status: protos.JobStatus_Completed, CranedList: ""},
			wantErrCode:   util.ErrorCmdArg,
			wantErrSubstr: "no execution node recorded",
		},
		{
			name:          "empty step and job craned_list does not return empty node name",
			job:           jobWithNodes(10, ""),
			step:          &protos.StepInfo{StepId: 1, StepType: protos.StepType_PRIMARY, Status: protos.JobStatus_Completed, CranedList: ""},
			wantErrCode:   util.ErrorCmdArg,
			wantErrSubstr: "no execution node recorded",
		},
		{
			name:          "active multi-node without target node uses present tense",
			job:           &protos.JobInfo{JobId: 10},
			step:          &protos.StepInfo{StepId: 1, Status: protos.JobStatus_Running, ExecutionNode: []string{"node01", "node02"}, CranedList: "node[01-02]"},
			wantErrCode:   util.ErrorCmdArg,
			wantErrSubstr: "container is running on multiple nodes: node[01-02]; please specify --target-node",
		},
		{
			name:           "completed multi-node via craned_list without target node uses past tense",
			job:            &protos.JobInfo{JobId: 10},
			step:           &protos.StepInfo{StepId: 1, Status: protos.JobStatus_Completed, CranedList: "node[01-03]"},
			wantErrCode:    util.ErrorCmdArg,
			wantErrSubstr:  "container ran on multiple nodes: node[01-03]; please specify --target-node",
			forbidErrSubst: "is running",
		},
		{
			name:       "multi-node with matching node alias resolves canonical name",
			job:        &protos.JobInfo{JobId: 10},
			step:       &protos.StepInfo{StepId: 1, Status: protos.JobStatus_Completed, ExecutionNode: []string{"node01", "node02"}, CranedList: "node[01-02]"},
			targetNode: "host02.example.com",
			wantNode:   "node02",
		},
		{
			name:           "completed multi-node with wrong target node reports past tense",
			job:            &protos.JobInfo{JobId: 10},
			step:           &protos.StepInfo{StepId: 1, Status: protos.JobStatus_Completed, ExecutionNode: []string{"node01", "node02"}, CranedList: "node[01-02]"},
			targetNode:     "node03",
			wantErrCode:    util.ErrorCmdArg,
			wantErrSubstr:  `container did not run on the target node "node03": node[01-02]`,
			forbidErrSubst: "is not running",
		},
		{
			name:          "running multi-node with wrong target node reports present tense",
			job:           &protos.JobInfo{JobId: 10},
			step:          &protos.StepInfo{StepId: 1, Status: protos.JobStatus_Starting, ExecutionNode: []string{"node01", "node02"}, CranedList: "node[01-02]"},
			targetNode:    "node03",
			wantErrCode:   util.ErrorCmdArg,
			wantErrSubstr: `container is not running on the target node "node03": node[01-02]`,
		},
		{
			name:       "empty candidates with explicit target node allows alias fallback",
			job:        &protos.JobInfo{JobId: 10},
			step:       &protos.StepInfo{StepId: 1, StepType: protos.StepType_PRIMARY, Status: protos.JobStatus_Completed},
			targetNode: "host01.example.com",
			wantNode:   "node01",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := resolveLogTargetNode(tc.job, tc.step, tc.targetNode)
			if tc.wantErrSubstr != "" {
				if err == nil {
					t.Fatalf("resolveLogTargetNode() = (%q, nil), want error containing %q", got, tc.wantErrSubstr)
				}
				if !strings.Contains(err.Error(), tc.wantErrSubstr) {
					t.Fatalf("error = %q, want substring %q", err.Error(), tc.wantErrSubstr)
				}
				if tc.forbidErrSubst != "" && strings.Contains(err.Error(), tc.forbidErrSubst) {
					t.Fatalf("error = %q, must not contain %q", err.Error(), tc.forbidErrSubst)
				}
				if craneErr, ok := errors.AsType[*util.CraneError](err); !ok || craneErr.Code != tc.wantErrCode {
					t.Fatalf("error type/code = (%T, %v), want CraneError code %d", err, err, tc.wantErrCode)
				}
				return
			}
			if err != nil {
				t.Fatalf("resolveLogTargetNode() unexpected error: %v", err)
			}
			if got != tc.wantNode {
				t.Fatalf("resolveLogTargetNode() = %q, want %q", got, tc.wantNode)
			}
		})
	}
}
