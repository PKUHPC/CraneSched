// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package main

import (
	"context"
	"testing"
	"time"

	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"google.golang.org/grpc"
)

type fakePowerCtldClient struct {
	protos.CraneCtldClient
	calls   []*protos.PowerStateChangeRequest
	replies []*protos.PowerStateChangeReply
}

func (f *fakePowerCtldClient) PowerStateChange(_ context.Context, in *protos.PowerStateChangeRequest, _ ...grpc.CallOption) (*protos.PowerStateChangeReply, error) {
	f.calls = append(f.calls, in)
	idx := len(f.calls) - 1
	if idx < len(f.replies) {
		return f.replies[idx], nil
	}
	return &protos.PowerStateChangeReply{Ok: true}, nil
}

func TestNotifyCtldPowerStateChangeRetriesOnNotOkReply(t *testing.T) {
	origInterval := retryInterval
	retryInterval = time.Millisecond
	defer func() { retryInterval = origInterval }()

	client := &fakePowerCtldClient{
		replies: []*protos.PowerStateChangeReply{
			{Ok: false},
			{Ok: true},
		},
	}
	pm := &PowerManager{
		config:     &Config{},
		ctldClient: client,
	}

	pm.notifyCtldPowerStateChange("n1", PoweredOff)
	if len(client.calls) != 2 {
		t.Fatalf("expected 2 PowerStateChange attempts on Ok=false retry, got %d", len(client.calls))
	}
	if client.calls[1].State != protos.CranedPowerState_CRANE_POWER_POWEREDOFF {
		t.Fatalf("unexpected reported state: %v", client.calls[1].State)
	}
}

func TestRegisterNodeReconcilesAndReplaysExistingNodeState(t *testing.T) {
	client := &fakePowerCtldClient{}
	pm := &PowerManager{
		config:     &Config{},
		ctldClient: client,
	}
	pm.nodesInfo.Store("n1", &NodeInfo{
		Exclude: true,
		State:   PoweredOff,
		Jobs:    make(map[string]struct{}),
	})

	pm.RegisterNode("n1")

	val, ok := pm.nodesInfo.Load("n1")
	if !ok {
		t.Fatal("expected n1 in nodesInfo")
	}
	gotInfo := val.(*NodeInfo)
	if gotInfo.State != Idle {
		t.Fatalf("expected re-registered PoweredOff node to reconcile to Idle, got %s", gotInfo.State)
	}
	if !gotInfo.Exclude {
		t.Fatalf("expected re-registered excluded node to preserve Exclude=true")
	}
	if len(client.calls) != 1 || client.calls[0].State != protos.CranedPowerState_CRANE_POWER_IDLE {
		t.Fatalf("expected 1 reconciled Idle PowerStateChange RPC, got %+v", client.calls)
	}

	// Already-Idle node re-registering replays current Idle state to CraneCtld.
	pm.RegisterNode("n1")
	if len(client.calls) != 2 || client.calls[1].State != protos.CranedPowerState_CRANE_POWER_IDLE {
		t.Fatalf("expected replay Idle PowerStateChange RPC on re-registration, got %+v", client.calls)
	}
}
