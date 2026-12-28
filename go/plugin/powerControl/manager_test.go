// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package main

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fakePowerCtldClient struct {
	protos.CraneCtldClient
	calls   []*protos.PowerStateChangeRequest
	replies []*protos.PowerStateChangeReply
	closed  atomic.Int32
	onCall  func(ctx context.Context, req *protos.PowerStateChangeRequest) (*protos.PowerStateChangeReply, error)
}

func (f *fakePowerCtldClient) close() error {
	f.closed.Add(1)
	return nil
}

func (f *fakePowerCtldClient) PowerStateChange(ctx context.Context, req *protos.PowerStateChangeRequest, _ ...grpc.CallOption) (*protos.PowerStateChangeReply, error) {
	if f.closed.Load() > 0 {
		return nil, status.Error(codes.Canceled, "grpc: the client connection is closing")
	}
	if f.onCall != nil {
		return f.onCall(ctx, req)
	}
	f.calls = append(f.calls, req)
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
		ctldClient: &managedCtldClient{client: client, closeFn: client.close},
		stopChan:   make(chan struct{}),
		newCtldClient: func() (protos.CraneCtldClient, func() error) {
			t.Fatal("must not replace healthy ctld client on Ok=false retry")
			return nil, nil
		},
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
		ctldClient: &managedCtldClient{client: client, closeFn: client.close},
		stopChan:   make(chan struct{}),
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

func newTestPowerGate(t *testing.T) (<-chan struct{}, func()) {
	t.Helper()
	ch := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(ch) }) }
	t.Cleanup(release)
	return ch, release
}

func waitPowerSignal(t *testing.T, ch <-chan struct{}, desc string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for %s", desc)
	}
}

func TestPowerManagerStopDuringRetryDoesNotReopenOrSendRPC(t *testing.T) {
	t.Run("stop while sleeping between attempts", func(t *testing.T) {
		var dialCount atomic.Int32
		var rpcCount atomic.Int32
		retryStarted := make(chan struct{})
		neverTick := make(chan time.Time)

		client1 := &fakePowerCtldClient{
			onCall: func(context.Context, *protos.PowerStateChangeRequest) (*protos.PowerStateChangeReply, error) {
				rpcCount.Add(1)
				return nil, status.Error(codes.Unavailable, "temporary ctld outage")
			},
		}

		pm := &PowerManager{
			stopChan: make(chan struct{}),
			newCtldClient: func() (protos.CraneCtldClient, func() error) {
				dialCount.Add(1)
				return client1, client1.close
			},
			retryWait: func(time.Duration) <-chan time.Time {
				close(retryStarted)
				return neverTick
			},
		}

		done := make(chan struct{})
		go func() {
			defer close(done)
			pm.notifyCtldPowerStateChange("node1", Sleep)
		}()

		waitPowerSignal(t, retryStarted, "retry sleep to start")
		pm.StopAutoPowerManager()
		waitPowerSignal(t, done, "notification to exit on stop")

		if got := dialCount.Load(); got != 1 {
			t.Fatalf("expected 1 client dial before stop, got %d", got)
		}
		if got := rpcCount.Load(); got != 1 {
			t.Fatalf("expected 1 RPC attempt before stop, got %d", got)
		}
		if got := client1.closed.Load(); got != 1 {
			t.Fatalf("expected initial client to be closed once on stop, got %d", got)
		}

		// Subsequent notification after stop must neither dial nor send an RPC.
		pm.notifyCtldPowerStateChange("node2", Active)
		if got := dialCount.Load(); got != 1 || rpcCount.Load() != 1 {
			t.Fatalf("notification after stop reopened client: dials=%d rpcs=%d", dialCount.Load(), rpcCount.Load())
		}
	})

	t.Run("stop while dialing replacement client closes racing client and skips RPC", func(t *testing.T) {
		var (
			dialCount   atomic.Int32
			client2RPCs atomic.Int32
		)
		dial2Entered := make(chan struct{})
		releaseDial2, openDial2 := newTestPowerGate(t)

		client1 := &fakePowerCtldClient{
			onCall: func(context.Context, *protos.PowerStateChangeRequest) (*protos.PowerStateChangeReply, error) {
				return nil, status.Error(codes.Unavailable, "temporary outage")
			},
		}
		client2 := &fakePowerCtldClient{
			onCall: func(context.Context, *protos.PowerStateChangeRequest) (*protos.PowerStateChangeReply, error) {
				client2RPCs.Add(1)
				return &protos.PowerStateChangeReply{Ok: true}, nil
			},
		}

		pm := &PowerManager{
			stopChan: make(chan struct{}),
			newCtldClient: func() (protos.CraneCtldClient, func() error) {
				if dialCount.Add(1) == 1 {
					return client1, client1.close
				}
				close(dial2Entered)
				<-releaseDial2
				return client2, client2.close
			},
			retryWait: func(time.Duration) <-chan time.Time {
				ch := make(chan time.Time, 1)
				ch <- time.Now()
				return ch
			},
		}

		done := make(chan struct{})
		go func() {
			defer close(done)
			pm.notifyCtldPowerStateChange("node1", Sleep)
		}()

		waitPowerSignal(t, dial2Entered, "replacement dial to start")
		pm.StopAutoPowerManager()
		openDial2()
		waitPowerSignal(t, done, "notification to finish after stop")

		if got := client1.closed.Load(); got != 1 {
			t.Fatalf("expected client1 closed once, got %d", got)
		}
		if got := client2.closed.Load(); got != 1 {
			t.Fatalf("expected racing replacement client2 closed immediately on stop, got %d", got)
		}
		if got := client2RPCs.Load(); got != 0 {
			t.Fatalf("expected 0 RPCs on racing client2 after stop, got %d", got)
		}
		pm.ctldClientMu.Lock()
		installed := pm.ctldClient
		pm.ctldClientMu.Unlock()
		if installed != nil {
			t.Fatal("stopped PowerManager must not retain a replacement client")
		}
	})
}

func TestPowerManagerOverlappingNotificationsKeepBorrowedClientUsable(t *testing.T) {
	// Notification A fails attempts 1 and 2 on client1/client2, borrows client3
	// on its final attempt (attempt 3), and pauses before completing its RPC.
	// Notification B fails attempt 1 on client3 and replaces client3 with client4.
	// client3 must stay open until A's final attempt succeeds, then close once.
	var (
		dialCount                 atomic.Int32
		aAttempts                 atomic.Int32
		aDelivered                atomic.Bool
		bDelivered                atomic.Bool
		aFinalInCall              = make(chan struct{})
		releaseAFinal, openAFinal = newTestPowerGate(t)
		bReplacedDone             = make(chan struct{})
	)

	var client1, client2, client3, client4 *fakePowerCtldClient

	client1 = &fakePowerCtldClient{
		onCall: func(_ context.Context, req *protos.PowerStateChangeRequest) (*protos.PowerStateChangeReply, error) {
			if req.GetCranedId() == "nodeA" {
				aAttempts.Add(1)
				return nil, status.Error(codes.Unavailable, "attempt 1 failed")
			}
			return nil, status.Error(codes.Internal, "unexpected caller on client1")
		},
	}

	client2 = &fakePowerCtldClient{
		onCall: func(_ context.Context, req *protos.PowerStateChangeRequest) (*protos.PowerStateChangeReply, error) {
			if req.GetCranedId() == "nodeA" {
				aAttempts.Add(1)
				return nil, status.Error(codes.Unavailable, "attempt 2 failed")
			}
			return nil, status.Errorf(codes.Internal, "unexpected node %s on client2", req.GetCranedId())
		},
	}

	client3 = &fakePowerCtldClient{
		onCall: func(_ context.Context, req *protos.PowerStateChangeRequest) (*protos.PowerStateChangeReply, error) {
			switch req.GetCranedId() {
			case "nodeA":
				aAttempts.Add(1)
				close(aFinalInCall)
				<-releaseAFinal
				if client3.closed.Load() > 0 {
					return nil, status.Error(codes.Canceled, "client3 closed prematurely")
				}
				aDelivered.Store(true)
				return &protos.PowerStateChangeReply{Ok: true}, nil
			case "nodeB":
				return nil, status.Error(codes.Unavailable, "B attempt 1 failed on client3")
			default:
				return nil, status.Errorf(codes.Internal, "unexpected node %s on client3", req.GetCranedId())
			}
		},
	}

	client4 = &fakePowerCtldClient{
		onCall: func(_ context.Context, req *protos.PowerStateChangeRequest) (*protos.PowerStateChangeReply, error) {
			if req.GetCranedId() == "nodeB" {
				bDelivered.Store(true)
				return &protos.PowerStateChangeReply{Ok: true}, nil
			}
			return nil, status.Errorf(codes.Internal, "unexpected node %s on client4", req.GetCranedId())
		},
	}

	clients := []*fakePowerCtldClient{client1, client2, client3, client4}
	pm := &PowerManager{
		stopChan: make(chan struct{}),
		newCtldClient: func() (protos.CraneCtldClient, func() error) {
			idx := int(dialCount.Add(1)) - 1
			if idx >= len(clients) {
				t.Errorf("unexpected extra dial #%d", idx+1)
				extra := &fakePowerCtldClient{}
				return extra, extra.close
			}
			return clients[idx], clients[idx].close
		},
		retryWait: func(time.Duration) <-chan time.Time {
			ch := make(chan time.Time, 1)
			ch <- time.Now()
			return ch
		},
	}

	aDone := make(chan struct{})
	go func() {
		defer close(aDone)
		pm.notifyCtldPowerStateChange("nodeA", Sleep)
	}()

	// Wait until A is executing its final attempt (attempt 3) on client3.
	waitPowerSignal(t, aFinalInCall, "notification A to reach final attempt on client3")

	// Start B while A is borrowing client3: B fails attempt 1 on client3, replaces
	// client3 with client4, and delivers its update on client4.
	go func() {
		defer close(bReplacedDone)
		pm.notifyCtldPowerStateChange("nodeB", Active)
	}()
	waitPowerSignal(t, bReplacedDone, "notification B to replace client3 and complete on client4")

	if !bDelivered.Load() {
		t.Fatal("notification B did not deliver its update on replacement client4")
	}
	if got := client3.closed.Load(); got != 0 {
		t.Fatalf("client3 was closed while notification A still held it on its final attempt (closed=%d)", got)
	}

	// Resume A; its final attempt on client3 must succeed and then close client3 once.
	openAFinal()
	waitPowerSignal(t, aDone, "notification A to finish final attempt")

	if !aDelivered.Load() || aAttempts.Load() != 3 {
		t.Fatalf("notification A final attempt failed: delivered=%v attempts=%d", aDelivered.Load(), aAttempts.Load())
	}
	if got := client1.closed.Load(); got != 1 {
		t.Fatalf("expected client1 closed once, got %d", got)
	}
	if got := client2.closed.Load(); got != 1 {
		t.Fatalf("expected client2 closed once, got %d", got)
	}
	if got := client3.closed.Load(); got != 1 {
		t.Fatalf("expected retired client3 closed once after A returned, got %d", got)
	}
	if got := client4.closed.Load(); got != 0 {
		t.Fatalf("active client4 should remain open before stop, got closed=%d", got)
	}

	pm.StopAutoPowerManager()
	if got := client4.closed.Load(); got != 1 {
		t.Fatalf("active client4 should close once on stop, got %d", got)
	}
}
