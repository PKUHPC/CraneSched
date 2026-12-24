// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package cacctmgr

import (
	"context"
	"errors"
	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

// Stop at the RPC boundary so these tests check command dispatch without a
// controller or any actual accounting mutations.
var errRecordedRequest = errors.New("request recorded")

type accountingRequestRecorder struct {
	protos.CraneCtldClient
	request proto.Message
}

func (c *accountingRequestRecorder) QueryAccountInfo(_ context.Context, req *protos.QueryAccountInfoRequest, _ ...grpc.CallOption) (*protos.QueryAccountInfoReply, error) {
	c.request = req
	return nil, errRecordedRequest
}
func (c *accountingRequestRecorder) QueryUserInfo(_ context.Context, req *protos.QueryUserInfoRequest, _ ...grpc.CallOption) (*protos.QueryUserInfoReply, error) {
	c.request = req
	return nil, errRecordedRequest
}
func (c *accountingRequestRecorder) QueryQosInfo(_ context.Context, req *protos.QueryQosInfoRequest, _ ...grpc.CallOption) (*protos.QueryQosInfoReply, error) {
	c.request = req
	return nil, errRecordedRequest
}
func (c *accountingRequestRecorder) DeleteAccount(_ context.Context, req *protos.DeleteAccountRequest, _ ...grpc.CallOption) (*protos.DeleteAccountReply, error) {
	c.request = req
	return nil, errRecordedRequest
}
func (c *accountingRequestRecorder) DeleteUser(_ context.Context, req *protos.DeleteUserRequest, _ ...grpc.CallOption) (*protos.DeleteUserReply, error) {
	c.request = req
	return nil, errRecordedRequest
}
func (c *accountingRequestRecorder) DeleteQos(_ context.Context, req *protos.DeleteQosRequest, _ ...grpc.CallOption) (*protos.DeleteQosReply, error) {
	c.request = req
	return nil, errRecordedRequest
}
func (c *accountingRequestRecorder) ResetUserCredential(_ context.Context, req *protos.ResetUserCredentialRequest, _ ...grpc.CallOption) (*protos.ResetUserCredentialReply, error) {
	c.request = req
	return nil, errRecordedRequest
}
func (c *accountingRequestRecorder) ModifyAccount(_ context.Context, req *protos.ModifyAccountRequest, _ ...grpc.CallOption) (*protos.ModifyAccountReply, error) {
	c.request = req
	return nil, errRecordedRequest
}
func (c *accountingRequestRecorder) ModifyUser(_ context.Context, req *protos.ModifyUserRequest, _ ...grpc.CallOption) (*protos.ModifyUserReply, error) {
	c.request = req
	return nil, errRecordedRequest
}
func (c *accountingRequestRecorder) ModifyQos(_ context.Context, req *protos.ModifyQosRequest, _ ...grpc.CallOption) (*protos.ModifyQosReply, error) {
	c.request = req
	return nil, errRecordedRequest
}
func (c *accountingRequestRecorder) ModifyDefaultWckey(_ context.Context, req *protos.ModifyDefaultWckeyRequest, _ ...grpc.CallOption) (*protos.ModifyDefaultWckeyReply, error) {
	c.request = req
	return nil, errRecordedRequest
}
func (c *accountingRequestRecorder) AddOrModifyLicenseResource(_ context.Context, req *protos.AddOrModifyLicenseResourceRequest, _ ...grpc.CallOption) (*protos.AddOrModifyLicenseResourceReply, error) {
	c.request = req
	return nil, errRecordedRequest
}

func TestNameFiltersReachAccountingRequests(t *testing.T) {
	oldStub, oldUid, oldForce := stub, userUid, FlagForce
	t.Cleanup(func() { stub, userUid, FlagForce = oldStub, oldUid, oldForce })
	userUid, FlagForce = 1234, false
	for _, tc := range []struct {
		input string
		want  proto.Message
	}{
		{"show account Name=acct1,acct2", &protos.QueryAccountInfoRequest{Uid: 1234, AccountList: []string{"acct1", "acct2"}}},
		{"show account acct1", &protos.QueryAccountInfoRequest{Uid: 1234, AccountList: []string{"acct1"}}},
		{"show account where Name=acct1", &protos.QueryAccountInfoRequest{Uid: 1234, AccountList: []string{"acct1"}}},
		{"show user Account=acct1 Name=user1,user2", &protos.QueryUserInfoRequest{Uid: 1234, UserList: []string{"user1", "user2"}, Account: "acct1"}},
		{"show user where Name=user1 Account=acct1", &protos.QueryUserInfoRequest{Uid: 1234, UserList: []string{"user1"}, Account: "acct1"}},
		{"show user user1 Account=acct1", &protos.QueryUserInfoRequest{Uid: 1234, UserList: []string{"user1"}, Account: "acct1"}},
		{"show qos Name=normal", &protos.QueryQosInfoRequest{Uid: 1234, QosList: []string{"normal"}}},
		{"show qos where Name=normal", &protos.QueryQosInfoRequest{Uid: 1234, QosList: []string{"normal"}}},
		{"delete account Name=acct1,acct2", &protos.DeleteAccountRequest{Uid: 1234, AccountList: []string{"acct1", "acct2"}}},
		{"delete user Name=user1 Account=acct1", &protos.DeleteUserRequest{Uid: 1234, UserList: []string{"user1"}, Account: "acct1"}},
		{"delete qos Name=normal", &protos.DeleteQosRequest{Uid: 1234, QosList: []string{"normal"}}},
	} {
		t.Run(tc.input, func(t *testing.T) {
			command, err := ParseCAcctMgrCommand(tc.input)
			if err != nil {
				t.Fatal(err)
			}
			recorder := &accountingRequestRecorder{}
			stub = recorder
			_ = actionToExecute[command.GetAction()](command)
			if !proto.Equal(recorder.request, tc.want) {
				t.Fatalf("request = %v, want %v", recorder.request, tc.want)
			}
		})
	}
}

func TestDeleteStillRequiresName(t *testing.T) {
	for _, entity := range []string{"account", "user", "qos"} {
		command, err := ParseCAcctMgrCommand("delete " + entity)
		if err != nil {
			t.Fatal(err)
		}
		if err := executeDeleteCommand(command); err == nil {
			t.Fatalf("delete %s without a name succeeded", entity)
		}
	}
}

func TestDashedNamesRejectedBeforeRpcAndNeverTruncated(t *testing.T) {
	oldStub, oldUid, oldForce := stub, userUid, FlagForce
	t.Cleanup(func() { stub, userUid, FlagForce = oldStub, oldUid, oldForce })
	userUid, FlagForce = 1234, false

	for _, input := range []string{
		"add account teama-a",
		"add account Name=zzdash7-a",
		"add qos zzdashq-high",
		"add user zz-nouser Account=rocky",
		"add wckey wk-1 user=rocky",
		"add resource res-1 server=srv1",
	} {
		t.Run(input, func(t *testing.T) {
			command, err := ParseCAcctMgrCommand(input)
			if err != nil {
				t.Fatalf("ParseCAcctMgrCommand(%q) returned error: %v", input, err)
			}
			recorder := &accountingRequestRecorder{}
			stub = recorder
			err = actionToExecute[command.GetAction()](command)
			if err == nil || !strings.Contains(err.Error(), "unsupported character '-'") {
				t.Fatalf("execute(%q) = %v, want unsupported character '-' error", input, err)
			}
			if recorder.request != nil {
				t.Fatalf("execute(%q) unexpectedly sent RPC %v", input, recorder.request)
			}
		})
	}

	for _, tc := range []struct {
		input string
		want  proto.Message
	}{
		{"delete account zzdash1-zzz", &protos.DeleteAccountRequest{Uid: 1234, AccountList: []string{"zzdash1-zzz"}}},
		{"show account zzdash1-a", &protos.QueryAccountInfoRequest{Uid: 1234, AccountList: []string{"zzdash1-a"}}},
	} {
		t.Run(tc.input, func(t *testing.T) {
			command, err := ParseCAcctMgrCommand(tc.input)
			if err != nil {
				t.Fatalf("ParseCAcctMgrCommand(%q) returned error: %v", tc.input, err)
			}
			recorder := &accountingRequestRecorder{}
			stub = recorder
			_ = actionToExecute[command.GetAction()](command)
			if !proto.Equal(recorder.request, tc.want) {
				t.Fatalf("request = %v, want %v", recorder.request, tc.want)
			}
		})
	}
}

func TestFullArgvPipelineGuardsDeleteAndPreservesNames(t *testing.T) {
	oldStub, oldUid, oldForce, oldFormat := stub, userUid, FlagForce, FlagFormat
	t.Cleanup(func() {
		stub, userUid, FlagForce, FlagFormat = oldStub, oldUid, oldForce, oldFormat
	})
	userUid, FlagForce = 1234, false

	runArgv := func(t *testing.T, args []string) (*accountingRequestRecorder, error) {
		t.Helper()
		FlagFormat = ""
		remaining, err := preParseGlobalFlags(args)
		if err != nil {
			return &accountingRequestRecorder{}, err
		}
		cmdStr := getCmdStringByArgs(remaining)
		command, err := ParseCAcctMgrCommand(cmdStr)
		if err != nil {
			return &accountingRequestRecorder{}, err
		}
		recorder := &accountingRequestRecorder{}
		stub = recorder
		return recorder, actionToExecute[command.GetAction()](command)
	}

	// Extra trailing/pre-where arguments, format= on write commands, and explicit
	// empty Account/Name parameters must fail without sending any write RPC.
	for _, args := range [][]string{
		{"delete", "account", "team", "123"},
		{"delete", "qos", "team", "123"},
		{"delete", "account", "team", "extra"},
		{"delete", "user", "alice", "format=Name"},
		{"delete", "user", "alice", "Format=Name"},
		{"delete", "user", "alice", "FORMAT=Name"},
		{"delete", "user", "alice", "Account", "Format=Name"},
		{"delete", "user", "alice", "Account"},
		{"delete", "user", "alice", "Account="},
		{"delete", "user", "alice", `Account=""`},
		{"delete", "account", "team", "Name="},
		{"reset", "all", "123-4"},
		{"reset", "all", "123"},
		{"reset", "all", "extra"},
		{"reset", "all", "Name=bob"},
		{"reset", "Name="},
		{"modify", "account", "123-4", "where", "Name=team", "set", "Description=updated"},
		{"modify", "account", "123", "where", "Name=team", "set", "Description=updated"},
		{"modify", "account", "extra", "where", "Name=team", "set", "Description=updated"},
		{"modify", "user", "123-4", "where", "Name=alice", "set", "AdminLevel=none"},
		{"modify", "qos", "123-4", "where", "Name=normal", "set", "Priority=10"},
		{"modify", "wckey", "123-4", "where", "User=alice", "set", "DefaultWckey=wk1"},
		{"modify", "resource", "123-4", "where", "Name=lic1", "Server=srv1", "set", "Count=10"},
	} {
		t.Run(strings.Join(args, " "), func(t *testing.T) {
			recorder, err := runArgv(t, args)
			if err == nil || errors.Is(err, errRecordedRequest) {
				t.Fatalf("argv %v unexpectedly succeeded or reached RPC: err=%v req=%v", args, err, recorder.request)
			}
			if recorder.request != nil {
				t.Fatalf("argv %v unexpectedly sent RPC %v", args, recorder.request)
			}
		})
	}

	// Digit-leading names, digit-leading hyphenated names, entity names
	// containing "format", show format= options, reset targets, duration values,
	// and modify resource key-value syntax must still reach their RPCs intact.
	for _, tc := range []struct {
		args       []string
		want       proto.Message
		wantFormat string
	}{
		{
			args: []string{"delete", "account", "123team"},
			want: &protos.DeleteAccountRequest{Uid: 1234, AccountList: []string{"123team"}},
		},
		{
			args: []string{"delete", "account", "Name=123-4abc"},
			want: &protos.DeleteAccountRequest{Uid: 1234, AccountList: []string{"123-4abc"}},
		},
		{
			args: []string{"show", "account", "Name=123-4abc"},
			want: &protos.QueryAccountInfoRequest{Uid: 1234, AccountList: []string{"123-4abc"}},
		},
		{
			args: []string{"delete", "account", "123-4-abc"},
			want: &protos.DeleteAccountRequest{Uid: 1234, AccountList: []string{"123-4-abc"}},
		},
		{
			args: []string{"delete", "user", "alice"},
			want: &protos.DeleteUserRequest{Uid: 1234, UserList: []string{"alice"}, Account: ""},
		},
		{
			args: []string{"delete", "user", "alice", "Account=a-format"},
			want: &protos.DeleteUserRequest{Uid: 1234, UserList: []string{"alice"}, Account: "a-format"},
		},
		{
			args: []string{"show", "account", "a-format"},
			want: &protos.QueryAccountInfoRequest{Uid: 1234, AccountList: []string{"a-format"}},
		},
		{
			args:       []string{"show", "account", "format=Name,Users"},
			want:       &protos.QueryAccountInfoRequest{Uid: 1234},
			wantFormat: "Name,Users",
		},
		{
			args:       []string{"show", "user", "Format=Account,UserName"},
			want:       &protos.QueryUserInfoRequest{Uid: 1234},
			wantFormat: "Account,UserName",
		},
		{
			args:       []string{"show", "qos", "FORMAT=Name,Priority"},
			want:       &protos.QueryQosInfoRequest{Uid: 1234},
			wantFormat: "Name,Priority",
		},
		{
			args: []string{"reset", "all"},
			want: &protos.ResetUserCredentialRequest{Uid: 1234},
		},
		{
			args: []string{"reset", "Name=alice"},
			want: &protos.ResetUserCredentialRequest{Uid: 1234, UserList: []string{"alice"}},
		},
		{
			args: []string{"modify", "account", "where", "Name=team", "set", "Description=updated"},
			want: &protos.ModifyAccountRequest{
				Uid:  1234,
				Name: "team",
				Operations: []*protos.ModifyFieldOperation{
					{ModifyField: protos.ModifyField_Description, Type: protos.OperationType_Overwrite, ValueList: []string{"updated"}},
				},
			},
		},
		{
			args: []string{"modify", "qos", "where", "Name=q1", "set", "MaxTimeLimitPerJob=1-00:00:00"},
			want: &protos.ModifyQosRequest{
				Uid:  1234,
				Name: "q1",
				Operations: []*protos.ModifyFieldOperation{
					{ModifyField: protos.ModifyField_MaxTimeLimitPerJob, ValueList: []string{"86400"}},
				},
			},
		},
		{
			args: []string{"modify", "resource", "Name=lic1", "Server=srv1", "set", "Count=10"},
			want: &protos.AddOrModifyLicenseResourceRequest{
				Uid:          1234,
				ResourceName: "lic1",
				Server:       "srv1",
				IsAdd:        false,
				Operators: []*protos.AddOrModifyLicenseResourceRequest_Operator{
					{OperatorField: protos.LicenseResource_Count, Value: "10"},
				},
			},
		},
	} {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			recorder, err := runArgv(t, tc.args)
			if recorder.request == nil {
				t.Fatalf("argv %v did not reach RPC (err = %v)", tc.args, err)
			}
			if !proto.Equal(recorder.request, tc.want) {
				t.Fatalf("argv %v request = %v, want %v", tc.args, recorder.request, tc.want)
			}
			if FlagFormat != tc.wantFormat {
				t.Fatalf("argv %v FlagFormat = %q, want %q", tc.args, FlagFormat, tc.wantFormat)
			}
		})
	}
}
