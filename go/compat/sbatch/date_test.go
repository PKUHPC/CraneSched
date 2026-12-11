// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package sbatch

import (
	"testing"
	"time"
)

func TestSubmissionDate(t *testing.T) {
	loc, err := time.LoadLocation("America/Los_Angeles")
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 3, 7, 12, 30, 0, 0, loc)
	for _, tc := range []struct {
		in   string
		want time.Time
	}{
		{"tomorrowTnoon", time.Date(2026, 3, 8, 12, 0, 0, 0, loc)},
		{"now+1day", now.AddDate(0, 0, 1)},
		{"now+24hours", now.Add(24 * time.Hour)},
		{"now+17", now.Add(17 * time.Second)},
		{"12/31/28-18:00", time.Date(2028, 12, 31, 18, 0, 0, 0, loc)},
		{"uts2000000000", time.Unix(2000000000, 0)},
		{"12:00", time.Date(2026, 3, 8, 12, 0, 0, 0, loc)},
		{"12:31", time.Date(2026, 3, 7, 12, 31, 0, 0, loc)},
	} {
		got, err := submissionDate("begin", tc.in, now)
		if err != nil || !got.Equal(tc.want) {
			t.Errorf("%q: got %v, %v; want %v", tc.in, got, err, tc.want)
		}
	}
	// Yearless leap-day dates must pick the rollover year before date normalization.
	preLeap := time.Date(2027, 3, 2, 12, 0, 0, 0, loc)
	if got, err := submissionDate("begin", "02/29", preLeap); err != nil || !got.Equal(time.Date(2028, 2, 29, 0, 0, 0, 0, loc)) {
		t.Errorf("02/29 from %v: got %v, %v; want 2028-02-29", preLeap, got, err)
	}
	beforeLeapDay := time.Date(2028, 2, 28, 12, 0, 0, 0, loc)
	if got, err := submissionDate("begin", "02/29", beforeLeapDay); err != nil || !got.Equal(time.Date(2028, 2, 29, 0, 0, 0, 0, loc)) {
		t.Errorf("02/29 from %v: got %v, %v; want 2028-02-29", beforeLeapDay, got, err)
	}
	for _, tc := range []struct{ in, want string }{
		{"garbage", "Invalid time specification (pos=0): garbage\nsbatch: error: Invalid --begin specification"},
		{"15:60", "Invalid time specification (pos=3): 15:60\nsbatch: error: Invalid --begin specification"},
		{"0000-01-01", "Invalid time specification (pos=0): 0000-01-01\nsbatch: error: Invalid --begin specification"},
		{"9999-12-31T16:00", "Invalid time specification (pos=0): 9999-12-31T16:00\nsbatch: error: Invalid --begin specification"},
		{"uts253402300800", "Invalid time specification (pos=0): uts253402300800\nsbatch: error: Invalid --begin specification"},
	} {
		_, err := submissionDate("begin", tc.in, now)
		if err == nil || err.Error() != tc.want {
			t.Errorf("%q: %v", tc.in, err)
		}
	}
	shanghai, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := submissionDate("begin", "0001-01-01", time.Date(2026, 3, 7, 12, 0, 0, 0, shanghai)); err == nil {
		t.Error("accepted 0001-01-01 in UTC+8 whose UTC timestamp falls in year 0")
	}
}
