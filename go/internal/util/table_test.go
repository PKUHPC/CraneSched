// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package util

import (
	"slices"
	"testing"
)

func TestFormatTablePreservesTruncationAndAlignment(t *testing.T) {
	header := []string{"JOBID", "JOBNAME", "STATE"}
	rows := [][]string{
		{"4930", "very_long_job_name", "Failed"},
		{"4931", "ok", "Running"},
	}

	gotHeader, gotRows := FormatTable(
		[]int{6, 5, -1},
		header,
		rows,
		[]bool{true, false, false},
	)

	wantHeader := []string{" JOBID", "JOBNA", "STATE"}
	if !slices.Equal(gotHeader, wantHeader) {
		t.Fatalf("header = %#v, want %#v", gotHeader, wantHeader)
	}
	wantRows := [][]string{
		{"  4930", "very_", "Failed"},
		{"  4931", "ok   ", "Running"},
	}
	for i := range wantRows {
		if !slices.Equal(gotRows[i], wantRows[i]) {
			t.Fatalf("row[%d] = %#v, want %#v", i, gotRows[i], wantRows[i])
		}
	}
}
