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
	"path/filepath"
	"testing"

	"github.com/PKUHPC/CraneSched/go/generated/protos"
)

func TestResolveLogCwdAndBuildLogPath(t *testing.T) {
	tests := []struct {
		name     string
		job      *protos.JobInfo
		step     *protos.StepInfo
		wantPath string
	}{
		{
			name:     "prefers pod job cwd over different common step cwd",
			job:      &protos.JobInfo{Cwd: "/work/pod-dir"},
			step:     &protos.StepInfo{Cwd: "/work/step-dir"},
			wantPath: filepath.Join("/work/pod-dir", "42.out", "2.node0.log"),
		},
		{
			name:     "falls back to step cwd when job cwd is empty",
			job:      &protos.JobInfo{},
			step:     &protos.StepInfo{Cwd: "/work/step-dir"},
			wantPath: filepath.Join("/work/step-dir", "42.out", "2.node0.log"),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cwd := resolveLogCwd(tc.job, tc.step)
			got, err := buildLogPath(cwd, "node0", 42, 2)
			if err != nil {
				t.Fatalf("buildLogPath() unexpected error: %v", err)
			}
			if got != tc.wantPath {
				t.Fatalf("buildLogPath() = %q, want %q", got, tc.wantPath)
			}
		})
	}
}
