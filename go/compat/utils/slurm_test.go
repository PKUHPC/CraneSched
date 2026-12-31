// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package utils

import (
	"slices"
	"testing"
	"time"
)

func TestParseSlurmDateHandlesMultiByteUTF8AndUnicodeCaseFolding(t *testing.T) {
	now := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	// U+023A (Ⱥ, 2 UTF-8 bytes) lowercases to U+2C65 (ⱥ, 3 UTF-8 bytes);
	// verify byte-offset tracking stays safe without out-of-bounds indexing.
	if _, pos, err := ParseSlurmDate("2026-12-25 \u023A", now); err == nil || pos != 11 {
		t.Fatalf("ParseSlurmDate(2026-12-25 Ⱥ) = (pos=%d, err=%v), want error at pos 11", pos, err)
	}
	// U+0130 (İ) folds to ASCII 'i' under Go's Unicode simple lowercase,
	// preserving sbatch acceptance of "fİka" -> 15:00.
	got, _, err := ParseSlurmDate("f\u0130ka", now)
	if err != nil {
		t.Fatalf("ParseSlurmDate(fİka) failed: %v", err)
	}
	if got.Hour() != 15 || got.Minute() != 0 {
		t.Errorf("ParseSlurmDate(fİka) = %v, want 15:00", got)
	}
}

func TestParseSlurmTimeLimitRoundsUpToWholeMinutes(t *testing.T) {
	for _, tc := range []struct {
		in      string
		wantSec int64
	}{
		{"0:01", 60},
		{"0:05", 60},
		{"00:00:10", 60},
		{"0:60", 60},
		{"1:01", 120},
		{"5", 300},
		{"1-12", 36 * 3600},
	} {
		dur, err := ParseSlurmTimeLimit(tc.in)
		if err != nil {
			t.Fatalf("ParseSlurmTimeLimit(%q) error: %v", tc.in, err)
		}
		if dur.GetSeconds() != tc.wantSec {
			t.Errorf("ParseSlurmTimeLimit(%q) = %ds, want %ds", tc.in, dur.GetSeconds(), tc.wantSec)
		}
	}
}

func TestParseSlurmHostfileAndExportList(t *testing.T) {
	got, err := ParseSlurmHostfile([]byte("# comment\nh1\\#a # trailing\nnode[01-02]*2 # trailing\nnode03\n"), "nodefile")
	if err != nil {
		t.Fatalf("ParseSlurmHostfile failed: %v", err)
	}
	if got != "h1#a,node[01-02],node03" {
		t.Errorf("ParseSlurmHostfile = %q, want %q", got, "h1#a,node[01-02],node03")
	}

	items := SplitSlurmExportList(`ALL,FOO="a,b",BAR='c,d',BAZ`)
	want := []string{"ALL", `FOO="a,b"`, `BAR='c,d'`, "BAZ"}
	if !slices.Equal(items, want) {
		t.Errorf("SplitSlurmExportList = %q, want %q", items, want)
	}
}
