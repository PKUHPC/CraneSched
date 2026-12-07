package ccontrol

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"github.com/PKUHPC/CraneSched/go/internal/testutil"
	"github.com/tidwall/gjson"
	"google.golang.org/grpc"
)

type reservationClient struct {
	protos.CraneCtldClient
	requests []*protos.CreateReservationRequest
	updates  []*protos.UpdateReservationRequest
}

func (c *reservationClient) CreateReservation(_ context.Context, request *protos.CreateReservationRequest, _ ...grpc.CallOption) (*protos.CreateReservationReply, error) {
	c.requests = append(c.requests, request)
	return &protos.CreateReservationReply{Ok: true}, nil
}

func TestReservationFlexCreateOptions(t *testing.T) {
	oldStub, oldJSON := stub, FlagJson
	oldFlex, oldName := FlagReservationFlex, FlagReservationName
	oldStart, oldDuration := FlagStartTime, FlagDuration
	oldNodes, oldPartition := FlagNodes, FlagPartitionName
	oldAccount, oldUser, oldCount := FlagAccount, FlagUser, FlagNodeNum
	t.Cleanup(func() {
		stub, FlagJson = oldStub, oldJSON
		FlagReservationFlex, FlagReservationName = oldFlex, oldName
		FlagStartTime, FlagDuration = oldStart, oldDuration
		FlagNodes, FlagPartitionName = oldNodes, oldPartition
		FlagAccount, FlagUser, FlagNodeNum = oldAccount, oldUser, oldCount
	})
	client := &reservationClient{}
	stub, FlagJson = client, false
	FlagNodes, FlagPartitionName, FlagUser, FlagNodeNum = "", "", "", 0
	for _, tc := range []struct {
		option string
		want   bool
	}{
		{"--flex", true}, {"", false}, {"flex=true", true},
		{"--flex=false", false}, {"flex=false", false},
	} {
		args := []string{"create", "reservation", "class", "startTime=2030-01-01T10:00:00", "duration=02:00:00", "account=students", "nodes=n1"}
		if tc.option != "" {
			args = append(args, tc.option)
		}
		command, err := CControlParser.ParseString("", getCmdStringByArgs(preParseGlobalFlags(args)))
		if err != nil {
			t.Fatal(err)
		}
		_, err = testutil.CaptureStdout(t, func() error { return executeCreateReservationCommand(command) })
		if err != nil {
			t.Fatalf("option=%q: %v", tc.option, err)
		}
		request := client.requests[len(client.requests)-1]
		if request.Flex != tc.want || request.ReservationName != "class" || request.DurationSeconds != 7200 {
			t.Fatalf("option=%q request=%v", tc.option, request)
		}
	}
	command, err := CControlParser.ParseString("", "create reservation bad startTime=2030-01-01T10:00:00 duration=02:00:00 account=students nodes=n1 flex=invalid")
	if err != nil {
		t.Fatal(err)
	}
	before := len(client.requests)
	if err := executeCreateReservationCommand(command); err == nil || len(client.requests) != before {
		t.Fatalf("invalid option reached server: err=%v", err)
	}
}

type jobExtraAttrClient struct {
	protos.CraneCtldClient
	initialExtra string
	modified     []*protos.ModifyJobsExtraAttrsRequest
}

func (c *jobExtraAttrClient) QueryJobsInfo(_ context.Context, _ *protos.QueryJobsInfoRequest, _ ...grpc.CallOption) (*protos.QueryJobsInfoReply, error) {
	return &protos.QueryJobsInfoReply{
		Ok: true,
		JobInfoList: []*protos.JobInfo{{
			JobId:           42,
			ExtraAttr:       c.initialExtra,
			QueryVisibility: protos.QueryVisibility_QUERY_VISIBILITY_DETAILS,
		}},
	}, nil
}

func (c *jobExtraAttrClient) ModifyJobsExtraAttrs(_ context.Context, req *protos.ModifyJobsExtraAttrsRequest, _ ...grpc.CallOption) (*protos.ModifyJobsExtraAttrsReply, error) {
	c.modified = append(c.modified, req)
	return &protos.ModifyJobsExtraAttrsReply{ModifiedJobs: []uint32{42}}, nil
}

func TestUpdateJobMailOptions(t *testing.T) {
	oldStub, oldJSON, oldJobIds := stub, FlagJson, FlagJobIds
	t.Cleanup(func() {
		stub, FlagJson, FlagJobIds = oldStub, oldJSON, oldJobIds
	})
	client := &jobExtraAttrClient{initialExtra: `{"mail":{"type":"BEGIN","user":"old@pku.edu.cn"}}`}
	stub, FlagJson, FlagJobIds = client, false, "42"

	runUpdate := func(cmdLine string) error {
		cmd, err := CControlParser.ParseString("", cmdLine)
		if err != nil {
			t.Fatalf("parse %q: %v", cmdLine, err)
		}
		_, err = testutil.CaptureStdout(t, func() error { return executeUpdateJobCommand(cmd) })
		return err
	}

	if err := runUpdate(`update jobid=42 mailtype=time_limit,end mailuser=u@pku.edu.cn,alice`); err != nil && err.Error() != "" {
		t.Fatalf("valid update failed: %v", err)
	}
	if len(client.modified) != 1 {
		t.Fatalf("got %d modify requests, want 1", len(client.modified))
	}
	extra := client.modified[0].ExtraAttrsList[42]
	if gjson.Get(extra, "mail.type").String() != "TIMELIMIT,END" || gjson.Get(extra, "mail.user").String() != "u@pku.edu.cn,alice" {
		t.Fatalf("updated extra = %s", extra)
	}

	if err := runUpdate(`update jobid=42 mailuser=""`); err != nil && err.Error() != "" {
		t.Fatalf("clear mailuser failed: %v", err)
	}
	if len(client.modified) != 2 {
		t.Fatalf("got %d modify requests, want 2", len(client.modified))
	}
	cleared := client.modified[1].ExtraAttrsList[42]
	if gjson.Get(cleared, "mail.user").Exists() || gjson.Get(cleared, "mail.type").String() != "BEGIN" {
		t.Fatalf("cleared extra = %s, want mail.user deleted and mail.type preserved", cleared)
	}

	for _, bad := range []string{
		`update jobid=42 mailuser="-Ssendmail=/bin/sh"`,
		`update jobid=42 mailtype=bogus`,
	} {
		err := runUpdate(bad)
		if err == nil || !strings.Contains(err.Error(), "Invalid") {
			t.Fatalf("command %q: got err=%v, want Invalid error", bad, err)
		}
	}
	if len(client.modified) != 2 {
		t.Fatalf("invalid updates reached server: got %d requests, want 2", len(client.modified))
	}

	// Duplicate keys must be normalized before sjson.Delete/Set so the last key wins.
	client.initialExtra = `{"mail":{"user":"old1@pku.edu.cn","type":"END"},"mail":{"user":"old2@pku.edu.cn","type":"BEGIN"}}`
	if err := runUpdate(`update jobid=42 mailuser=""`); err != nil && err.Error() != "" {
		t.Fatalf("clear mailuser on duplicate keys failed: %v", err)
	}
	if len(client.modified) != 3 {
		t.Fatalf("got %d modify requests, want 3", len(client.modified))
	}
	dedup := client.modified[2].ExtraAttrsList[42]
	if gjson.Get(dedup, "mail.user").Exists() || gjson.Get(dedup, "mail.type").String() != "BEGIN" {
		t.Fatalf("deduped extra = %s, want mail.user deleted and mail.type BEGIN", dedup)
	}
	if got := getJobExtraAttr(`{"mail":{"type":"END"},"mail":{"type":"NONE"}}`, "mail.type"); got != "NONE" {
		t.Fatalf("getJobExtraAttr duplicate key = %q, want NONE", got)
	}
}

func (c *reservationClient) UpdateReservation(_ context.Context, request *protos.UpdateReservationRequest, _ ...grpc.CallOption) (*protos.UpdateReservationReply, error) {
	c.updates = append(c.updates, request)
	return &protos.UpdateReservationReply{Ok: true}, nil
}

func TestReservationUpdateOptions(t *testing.T) {
	oldStub, oldJSON := stub, FlagJson
	t.Cleanup(func() { stub, FlagJson = oldStub, oldJSON })
	client := &reservationClient{}
	stub, FlagJson = client, false
	for _, tc := range []struct {
		args []string
		want *protos.UpdateReservationRequest
	}{
		{[]string{"reservationName=class", "--flex"}, &protos.UpdateReservationRequest{Flex: proto.Bool(true)}},
		{[]string{"reservation=class", "flex=false"}, &protos.UpdateReservationRequest{Flex: proto.Bool(false)}},
		{[]string{"ReservationName=class", "--flex=false"}, &protos.UpdateReservationRequest{Flex: proto.Bool(false)}},
		{[]string{"reservationName=class", "Duration=02:00:00"}, &protos.UpdateReservationRequest{DurationSeconds: proto.Int64(7200)}},
		{[]string{"reservationName=class", "StartTime=2030-01-01T10:00:00Z", "EndTime=2030-01-01T12:00:00Z"}, &protos.UpdateReservationRequest{StartTimeUnixSeconds: proto.Int64(1893492000), EndTimeUnixSeconds: proto.Int64(1893499200)}},
		{[]string{"reservationName=class", "Accounts=students", "Users=-bob"}, &protos.UpdateReservationRequest{Accounts: &protos.UpdateReservationRequest_AccessList{Allowed: []string{"students"}}, Users: &protos.UpdateReservationRequest_AccessList{Denied: []string{"bob"}}}},
		{[]string{"reservationName=class", "user="}, &protos.UpdateReservationRequest{Users: &protos.UpdateReservationRequest_AccessList{}}},
		{[]string{"reservationName=class", "Nodes=n[1-2]"}, &protos.UpdateReservationRequest{CranedRegex: new("n[1-2]")}},
	} {
		t.Run(fmt.Sprint(tc.args), func(t *testing.T) {
			args := append([]string{"update"}, tc.args...)
			command, err := CControlParser.ParseString("", getCmdStringByArgs(preParseGlobalFlags(args)))
			if err != nil {
				t.Fatal(err)
			}
			_, err = testutil.CaptureStdout(t, func() error { return executeUpdateCommand(command) })
			if err != nil {
				t.Fatal(err)
			}
			got := client.updates[len(client.updates)-1]
			tc.want.ReservationName, tc.want.Uid = "class", uint32(os.Getuid())
			if !proto.Equal(got, tc.want) {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
	for _, option := range []string{"", "flex=invalid", "duration=00:00:00", "duration=01:00:00 endTime=2030-01-01T12:00:00", "duration+=0:10:0", "duration=-10", "users-=bob", "nodes=", "nodes+=n2", "nodes-=n2", "nodecnt=2", "partition=batch", "users=alice,-bob"} {
		args := append([]string{"update", "reservationName=class"}, strings.Fields(option)...)
		command, err := CControlParser.ParseString("", getCmdStringByArgs(preParseGlobalFlags(args)))
		if err != nil {
			t.Fatal(err)
		}
		before := len(client.updates)
		if err := executeUpdateCommand(command); err == nil || len(client.updates) != before {
			t.Fatalf("invalid update %q reached server: err=%v", option, err)
		}
	}
	for _, option := range []string{
		"reservation=other flex=true",
		"ReservationName=other flex=true",
		"account=students accounts=teachers",
		"user=alice users=bob",
		"Duration=01:00:00 duration=02:00:00",
		"flex=true flex=false",
		"--flex flex=false",
		"Nodes=n1 nodes=n2",
	} {
		args := append([]string{"update", "reservationName=class"}, strings.Fields(option)...)
		command, err := CControlParser.ParseString("", getCmdStringByArgs(preParseGlobalFlags(args)))
		if err != nil {
			t.Fatal(err)
		}
		before := len(client.updates)
		if err := executeUpdateCommand(command); err == nil || !strings.Contains(err.Error(), "duplicate reservation attribute") || len(client.updates) != before {
			t.Fatalf("duplicate update %q: err=%v, requests before=%d after=%d", option, err, before, len(client.updates))
		}
	}
}
