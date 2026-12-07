/**
 * Copyright (c) 2026 Peking University and Peking University
 * Changsha Institute for Computing and Digital Economy
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of the
 * License, or (at your option) any later version.
 */

package cfored

import (
	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"sync/atomic"
	"testing"
)

func TestTerminalResizeRequiresSupervisorCapability(t *testing.T) {
	keeper := NewCranedChannelKeeper()
	valid := &atomic.Bool{}
	valid.Store(true)
	requests := make(chan *protos.StreamCrunRequest, 1)
	attachments := make(chan *protos.StreamCattachRequest, 1)
	request := &protos.StreamCrunRequest{Type: protos.StreamCrunRequest_TERMINAL_RESIZE}

	keeper.supervisorUpAndSetMsgToSupervisorChannel(
		1, 0, "craned0", requests, attachments, valid, false,
	)
	keeper.forwardTerminalResizeToSingleSupervisor(1, 0, "craned0", request)
	select {
	case <-requests:
		t.Fatal("resize was forwarded to a supervisor without resize capability")
	default:
	}

	keeper.supervisorUpAndSetMsgToSupervisorChannel(
		1, 0, "craned0", requests, attachments, valid, true,
	)
	keeper.forwardTerminalResizeToSingleSupervisor(1, 0, "craned0", request)
	select {
	case got := <-requests:
		if got != request {
			t.Fatal("forwarded resize request does not match the original request")
		}
	default:
		t.Fatal("resize was not forwarded to a supervisor with resize capability")
	}
}

func TestWaitSupervisorChannelsReadyAggregatesHasStartedTasks(t *testing.T) {
	t.Run("all failed startup reports false", func(t *testing.T) {
		keeper := NewCranedChannelKeeper()
		valid1, valid2 := &atomic.Bool{}, &atomic.Bool{}
		valid1.Store(true)
		valid2.Store(true)
		keeper.supervisorUpAndSetMsgToSupervisorChannelWithStartup(
			10, 0, "node1", nil, nil, valid1, true, false)
		keeper.supervisorUpAndSetMsgToSupervisorChannelWithStartup(
			10, 0, "node2", nil, nil, valid2, true, false)

		readyCh := make(chan bool, 1)
		stop := atomic.Bool{}
		keeper.waitSupervisorChannelsReady([]string{"node1", "node2"}, readyCh, &stop, 10, 0)
		if got := <-readyCh; got {
			t.Fatal("expected anyStarted=false when all supervisors reported no started tasks")
		}
	})

	t.Run("mixed started and failed startup reports true", func(t *testing.T) {
		keeper := NewCranedChannelKeeper()
		valid1, valid2 := &atomic.Bool{}, &atomic.Bool{}
		valid1.Store(true)
		valid2.Store(true)
		keeper.supervisorUpAndSetMsgToSupervisorChannelWithStartup(
			11, 0, "node1", nil, nil, valid1, true, false)
		keeper.supervisorUpAndSetMsgToSupervisorChannelWithStartup(
			11, 0, "node2", nil, nil, valid2, true, true)

		readyCh := make(chan bool, 1)
		stop := atomic.Bool{}
		keeper.waitSupervisorChannelsReady([]string{"node1", "node2"}, readyCh, &stop, 11, 0)
		if got := <-readyCh; !got {
			t.Fatal("expected anyStarted=true when at least one supervisor started tasks")
		}
	})

	t.Run("legacy supervisor defaults to started", func(t *testing.T) {
		keeper := NewCranedChannelKeeper()
		valid := &atomic.Bool{}
		valid.Store(true)
		keeper.supervisorUpAndSetMsgToSupervisorChannel(12, 0, "node1", nil, nil, valid, false)

		readyCh := make(chan bool, 1)
		stop := atomic.Bool{}
		keeper.waitSupervisorChannelsReady([]string{"node1"}, readyCh, &stop, 12, 0)
		if got := <-readyCh; !got {
			t.Fatal("expected legacy supervisor without HasStartedTasks to default to true")
		}
	})
}

func TestHandleSupervisorRequestPropagatesStartupDiagnosticFlag(t *testing.T) {
	for _, wantDiag := range []bool{false, true} {
		msg := &protos.StreamStepIORequest{
			Type: protos.StreamStepIORequest_TASK_ERR_OUTPUT,
			Payload: &protos.StreamStepIORequest_PayloadTaskErrOutputReq{
				PayloadTaskErrOutputReq: &protos.StreamStepIORequest_TaskErrOutputReq{
					Msg:                 []byte("[Subprocess] Error: synthetic failure\n"),
					IsStartupDiagnostic: wantDiag,
				},
			},
		}
		var reply *protos.StreamCrunReply
		if err := HandleSupervisorRequest(99, 0, msg, &reply); err != nil {
			t.Fatalf("HandleSupervisorRequest returned err: %v", err)
		}
		if reply.Type != protos.StreamCrunReply_TASK_ERR_OUTPUT_FORWARD {
			t.Fatalf("reply type = %v, want TASK_ERR_OUTPUT_FORWARD", reply.Type)
		}
		payload := reply.GetPayloadTaskIoErrOutputForwardReply()
		if string(payload.GetMsg()) != "[Subprocess] Error: synthetic failure\n" {
			t.Fatalf("msg = %q", string(payload.GetMsg()))
		}
		if payload.GetIsStartupDiagnostic() != wantDiag {
			t.Fatalf("IsStartupDiagnostic = %v, want %v", payload.GetIsStartupDiagnostic(), wantDiag)
		}
	}
}
