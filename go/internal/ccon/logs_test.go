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
