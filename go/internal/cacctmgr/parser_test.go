// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package cacctmgr

import (
	"strings"
	"testing"
)

func TestParseNameAsKeyValueParam(t *testing.T) {
	tests := []struct {
		input   string
		wantID  string
		wantKey string
		wantVal string
	}{
		{"show account Name=acct1", "", "Name", "acct1"},
		{"show account name=acct1,acct2", "", "name", "acct1,acct2"},
		{"show user Account=acct1 Name=user1", "", "Name", "user1"},
		{"show qos Name=normal", "", "Name", "normal"},
		{"delete account Name=acct1", "", "Name", "acct1"},
		{"delete user Name=user1 Account=acct1", "", "Name", "user1"},
		{"delete qos Name=normal", "", "Name", "normal"},
		{"add account Name=acct1,acct2 Description=x", "", "Name", "acct1,acct2"},
		{"reset Name=user1", "", "Name", "user1"},
		{"show account acct1", "acct1", "", ""},
		{"add account acct1 Description=x", "acct1", "Description", "x"},
		{"block user user1 Account=acct1", "user1", "Account", "acct1"},
	}

	for _, tt := range tests {
		command, err := ParseCAcctMgrCommand(tt.input)
		if err != nil {
			t.Errorf("ParseCAcctMgrCommand(%q) returned error: %v", tt.input, err)
			continue
		}
		if got := command.GetID(); got != tt.wantID {
			t.Errorf("ParseCAcctMgrCommand(%q) ID = %q, want %q", tt.input, got, tt.wantID)
		}
		if tt.wantKey == "" {
			continue
		}
		if got := command.GetKVMaps()[tt.wantKey]; got != tt.wantVal {
			t.Errorf("ParseCAcctMgrCommand(%q) %s = %q, want %q", tt.input, tt.wantKey, got, tt.wantVal)
		}
	}
}

func TestGetFilterValueAcceptsKeyValueAndWhere(t *testing.T) {
	tests := []struct {
		input       string
		wantName    string
		wantAccount string
	}{
		{"show user Account=acct1 Name=user1", "user1", "acct1"},
		{"show user where Name=user1 Account=acct1", "user1", "acct1"},
		{"show account where name=acct1", "acct1", ""},
		{"show qos", "", ""},
	}

	for _, tt := range tests {
		command, err := ParseCAcctMgrCommand(tt.input)
		if err != nil {
			t.Fatalf("ParseCAcctMgrCommand(%q) returned error: %v", tt.input, err)
		}
		if got := command.GetFilterValue("name"); got != tt.wantName {
			t.Errorf("%q name filter = %q, want %q", tt.input, got, tt.wantName)
		}
		if got := command.GetFilterValue("account"); got != tt.wantAccount {
			t.Errorf("%q account filter = %q, want %q", tt.input, got, tt.wantAccount)
		}
	}
}

func TestParsePreservesHyphenatedTokensAndOperators(t *testing.T) {
	for _, tc := range []struct {
		input   string
		wantID  string
		wantKey string
		wantVal string
	}{
		{"add account teama-a", "teama-a", "", ""},
		{"add account Name=zzdash7-a", "", "Name", "zzdash7-a"},
		{"add user zz-nouser Account=rocky", "zz-nouser", "Account", "rocky"},
		{"add qos zzdashq-high", "zzdashq-high", "", ""},
		{"delete account zzdash1-zzz", "zzdash1-zzz", "", ""},
		{"show account zzdash1-a", "zzdash1-a", "", ""},
		{"add account 123-a", "123-a", "", ""},
		{`add account "zzdash6-a"`, "zzdash6-a", "", ""},
		{"add qos q1 MaxJobsPerAccount -1", "q1", "MaxJobsPerAccount", "-1"},
	} {
		t.Run(tc.input, func(t *testing.T) {
			command, err := ParseCAcctMgrCommand(tc.input)
			if err != nil {
				t.Fatalf("ParseCAcctMgrCommand(%q) returned error: %v", tc.input, err)
			}
			if got := command.GetID(); got != tc.wantID {
				t.Fatalf("ID = %q, want %q", got, tc.wantID)
			}
			if tc.wantKey != "" {
				if got := command.GetKVMaps()[tc.wantKey]; got != tc.wantVal {
					t.Fatalf("%s = %q, want %q", tc.wantKey, got, tc.wantVal)
				}
			}
		})
	}

	modCmd, err := ParseCAcctMgrCommand("modify account where name=acct1 set AllowedPartitions-=CPU MaxTimeLimitPerJob=1-00:00:00")
	if err != nil {
		t.Fatalf("modify command failed to parse: %v", err)
	}
	setMap, _, delMap := modCmd.GetSetParams()
	if delMap["AllowedPartitions"] != "CPU" {
		t.Fatalf("AllowedPartitions-= got %q, want CPU", delMap["AllowedPartitions"])
	}
	if setMap["MaxTimeLimitPerJob"] != "1-00:00:00" {
		t.Fatalf("MaxTimeLimitPerJob got %q, want 1-00:00:00", setMap["MaxTimeLimitPerJob"])
	}

	eventCmd, err := ParseCAcctMgrCommand("show event where StartTime=2026-12-01T00:00:00")
	if err != nil {
		t.Fatalf("show event failed to parse: %v", err)
	}
	if got := eventCmd.GetWhereParams()["StartTime"]; got != "2026-12-01T00:00:00" {
		t.Fatalf("StartTime = %q, want 2026-12-01T00:00:00", got)
	}
}

func TestParseRejectsUnknownFlagsAndTrailingDash(t *testing.T) {
	for _, input := range []string{
		"delete account zzdash1 -invalidOption",
		"add account teama-",
		"show account --invalidOption 123",
	} {
		if _, err := ParseCAcctMgrCommand(input); err == nil {
			t.Errorf("ParseCAcctMgrCommand(%q) succeeded, want error", input)
		}
	}

	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"show", "account", "-invalidOption", "123"}, "unknown flag: -invalidOption"},
		{[]string{"delete", "account", "acct1", "--invalidOption"}, "unknown flag: --invalidOption"},
		{[]string{"add", "account", "-leading"}, "unknown flag: -leading"},
		{[]string{"add", "qos", "q1", "MaxJobsPerAccount", "-inf"}, "unknown flag: -inf"},
		{[]string{"add", "qos", "q1", "MaxJobsPerAccount", "-nan"}, "unknown flag: -nan"},
		{[]string{"add", "qos", "q1", "MaxJobsPerAccount", "-0x1p2"}, "unknown flag: -0x1p2"},
		{[]string{"show", "account", "-C"}, "flag -C requires a value"},
	} {
		if _, err := preParseGlobalFlags(tc.args); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("preParseGlobalFlags(%v) = %v, want error containing %q", tc.args, err, tc.want)
		}
	}

	remaining, err := preParseGlobalFlags([]string{"add", "qos", "q1", "MaxJobsPerAccount", "-1"})
	if err != nil {
		t.Fatalf("preParseGlobalFlags negative number returned error: %v", err)
	}
	if len(remaining) != 5 || remaining[4] != "-1" {
		t.Fatalf("remaining = %v, want negative number preserved", remaining)
	}

	spacedDelete, err := preParseGlobalFlags([]string{"modify", "account", "acct1", "set", "AllowedQos", "-=q1"})
	if err != nil {
		t.Fatalf("preParseGlobalFlags spaced -= returned error: %v", err)
	}
	if len(spacedDelete) != 6 || spacedDelete[5] != "-=q1" {
		t.Fatalf("spacedDelete = %v, want -=q1 preserved", spacedDelete)
	}
}
