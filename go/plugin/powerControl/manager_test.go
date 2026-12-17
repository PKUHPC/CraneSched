// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package main

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/PKUHPC/CraneSched/go/api"
	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

type fakePowerCtldClient struct {
	protos.CraneCtldClient
	mu           sync.Mutex
	onPowerState func(*protos.PowerStateChangeRequest) error
	powerStates  []*protos.PowerStateChangeRequest
}

func (c *fakePowerCtldClient) PowerStateChange(_ context.Context, req *protos.PowerStateChangeRequest, _ ...grpc.CallOption) (*protos.PowerStateChangeReply, error) {
	c.mu.Lock()
	hook := c.onPowerState
	c.mu.Unlock()
	if hook != nil {
		if err := hook(req); err != nil {
			return nil, err
		}
	}
	c.mu.Lock()
	c.powerStates = append(c.powerStates, proto.Clone(req).(*protos.PowerStateChangeRequest))
	c.mu.Unlock()
	return &protos.PowerStateChangeReply{Ok: true}, nil
}

func (c *fakePowerCtldClient) states() []protos.CranedPowerState {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]protos.CranedPowerState, 0, len(c.powerStates))
	for _, req := range c.powerStates {
		out = append(out, req.GetState())
	}
	return out
}

func installTestPowerManager(t *testing.T, excludeNodes []string) (*PowerManager, *fakePowerCtldClient) {
	t.Helper()
	client := &fakePowerCtldClient{}
	cfg := &Config{}
	cfg.IPMI.ExcludeNodes = excludeNodes
	pm := &PowerManager{
		config:     cfg,
		ctldClient: client,
		stopChan:   make(chan struct{}),
	}
	oldManager := manager
	manager = pm
	t.Cleanup(func() { manager = oldManager })
	return pm, client
}

func hookCtx(t *testing.T, req proto.Message, ht api.HookType) *api.PluginContext {
	t.Helper()
	var hs []api.PluginHandler
	return api.NewContext(t.Context(), req, ht, &hs)
}

func waitForNodeState(t *testing.T, pm *PowerManager, nodeID string, want NodeState) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if val, ok := pm.nodesInfo.Load(nodeID); ok && val.(*NodeInfo).State == want {
			return
		}
		time.Sleep(time.Millisecond)
	}
	val, _ := pm.nodesInfo.Load(nodeID)
	t.Fatalf("timed out waiting for %s state %s; got %+v", nodeID, want, val)
}

func TestPowerControlPreservesExcludeAcrossStartEndAndConcurrentStateUpdates(t *testing.T) {
	pm, _ := installTestPowerManager(t, []string{"protected-1"})
	pm.RegisterNode("protected-1")
	pm.RegisterNode("normal-1")

	plugin := PowerControlPlugin{}
	job := &protos.JobInfo{JobId: 101, ExecutionNode: []string{"protected-1", "normal-1"}}

	plugin.StartHook(hookCtx(t, &protos.StartHookRequest{JobInfoList: []*protos.JobInfo{job}}, api.StartHook))
	for _, nodeID := range []string{"protected-1", "normal-1"} {
		val, _ := pm.nodesInfo.Load(nodeID)
		info := val.(*NodeInfo)
		if info.State != Active {
			t.Fatalf("%s state = %s, want active", nodeID, info.State)
		}
		if wantExclude := nodeID == "protected-1"; info.Exclude != wantExclude {
			t.Fatalf("%s Exclude = %v after StartHook, want %v", nodeID, info.Exclude, wantExclude)
		}
	}

	plugin.EndHook(hookCtx(t, &protos.EndHookRequest{JobInfoList: []*protos.JobInfo{job}}, api.EndHook))
	val, _ := pm.nodesInfo.Load("protected-1")
	info := val.(*NodeInfo)
	if info.State != Idle || !info.Exclude {
		t.Fatalf("protected-1 after EndHook: state=%s exclude=%v, want idle/true", info.State, info.Exclude)
	}
	if allowed := pm.filterExcludedNodes([]string{"protected-1", "normal-1"}); !slices.Equal(allowed, []string{"normal-1"}) {
		t.Fatalf("filterExcludedNodes = %v, want [normal-1]", allowed)
	}

	// Flip Exclude false -> true while updateNodeState is actively racing to verify no lost update.
	for range 10 {
		if err := pm.SetNodeExclude("normal-1", false); err != nil {
			t.Fatal(err)
		}
		started := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			close(started)
			for range 10 {
				pm.updateNodeState("normal-1", Sleep)
				pm.updateNodeState("normal-1", Idle)
			}
		}()
		go func() {
			defer wg.Done()
			<-started
			if err := pm.SetNodeExclude("normal-1", true); err != nil {
				t.Errorf("SetNodeExclude failed: %v", err)
			}
		}()
		wg.Wait()
		nVal, _ := pm.nodesInfo.Load("normal-1")
		if !nVal.(*NodeInfo).Exclude {
			t.Fatalf("dynamic Exclude flip lost during concurrent updateNodeState: %+v", nVal.(*NodeInfo))
		}
	}
}

func TestPowerControlMultiNodeAndRequeueLifecycle(t *testing.T) {
	t.Run("multinode_batch_tracks_full_craned_list", func(t *testing.T) {
		pm, _ := installTestPowerManager(t, nil)
		for _, n := range []string{"n1", "n2", "n3"} {
			pm.RegisterNode(n)
		}
		plugin := PowerControlPlugin{}

		// Multi-node batch/calloc jobs carry only the head node in ExecutionNode,
		// while CranedList holds all allocated nodes.
		job := &protos.JobInfo{
			JobId:                     55,
			ExecutionNode:             []string{"n1"},
			PendingReasonOrCranedList: &protos.JobInfo_CranedList{CranedList: "n[1-3]"},
		}
		plugin.StartHook(hookCtx(t, &protos.StartHookRequest{JobInfoList: []*protos.JobInfo{job}}, api.StartHook))
		for _, n := range []string{"n1", "n2", "n3"} {
			val, _ := pm.nodesInfo.Load(n)
			if val.(*NodeInfo).State != Active {
				t.Fatalf("%s state = %s, want active for multi-node job", n, val.(*NodeInfo).State)
			}
		}

		plugin.EndHook(hookCtx(t, &protos.EndHookRequest{JobInfoList: []*protos.JobInfo{{JobId: 55}}}, api.EndHook))
		for _, n := range []string{"n1", "n2", "n3"} {
			val, _ := pm.nodesInfo.Load(n)
			if val.(*NodeInfo).State != Idle || len(val.(*NodeInfo).Jobs) != 0 {
				t.Fatalf("%s not released after EndHook: %+v", n, val.(*NodeInfo))
			}
		}
	})

	t.Run("cross_node_requeue_and_pending_cancel_release_previous_node", func(t *testing.T) {
		pm, _ := installTestPowerManager(t, nil)
		pm.RegisterNode("n1")
		pm.RegisterNode("n2")
		plugin := PowerControlPlugin{}

		plugin.StartHook(hookCtx(t, &protos.StartHookRequest{
			JobInfoList: []*protos.JobInfo{{
				JobId:                     42,
				ExecutionNode:             []string{"n1"},
				PendingReasonOrCranedList: &protos.JobInfo_CranedList{CranedList: "n1"},
			}},
		}, api.StartHook))
		plugin.StartHook(hookCtx(t, &protos.StartHookRequest{
			JobInfoList: []*protos.JobInfo{{
				JobId:                     42,
				ExecutionNode:             []string{"n2"},
				PendingReasonOrCranedList: &protos.JobInfo_CranedList{CranedList: "n2"},
			}},
		}, api.StartHook))

		n1Val, _ := pm.nodesInfo.Load("n1")
		n2Val, _ := pm.nodesInfo.Load("n2")
		if n1Val.(*NodeInfo).State != Idle || len(n1Val.(*NodeInfo).Jobs) != 0 {
			t.Fatalf("n1 stuck after cross-node requeue: %+v", n1Val.(*NodeInfo))
		}
		if n2Val.(*NodeInfo).State != Active || len(n2Val.(*NodeInfo).Jobs) != 1 {
			t.Fatalf("n2 not active after requeue restart: %+v", n2Val.(*NodeInfo))
		}

		plugin.EndHook(hookCtx(t, &protos.EndHookRequest{
			JobInfoList: []*protos.JobInfo{{JobId: 42}},
		}, api.EndHook))
		n2Val, _ = pm.nodesInfo.Load("n2")
		if n2Val.(*NodeInfo).State != Idle || len(n2Val.(*NodeInfo).Jobs) != 0 {
			t.Fatalf("n2 stuck after pending-cancel EndHook: %+v", n2Val.(*NodeInfo))
		}
	})
}

func TestPowerControlNotificationsPreserveCommitOrder(t *testing.T) {
	pm, client := installTestPowerManager(t, nil)
	pm.RegisterNode("n1")

	firstActiveEntered := make(chan struct{})
	releaseFirstActive := make(chan struct{})
	var blockedOnce sync.Once
	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() { close(releaseFirstActive) })
	}
	client.mu.Lock()
	client.onPowerState = func(req *protos.PowerStateChangeRequest) error {
		if req.GetState() == protos.CranedPowerState_CRANE_POWER_ACTIVE {
			blockedOnce.Do(func() {
				close(firstActiveEntered)
				<-releaseFirstActive
			})
		}
		return nil
	}
	client.mu.Unlock()

	var wg sync.WaitGroup
	t.Cleanup(func() {
		release()
		wg.Wait()
	})

	wg.Add(1)
	go func() {
		defer wg.Done()
		pm.SyncJobNodes("1", []string{"n1"})
	}()
	select {
	case <-firstActiveEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for first Active PowerStateChange RPC")
	}

	// While the first Active RPC is blocked, commit Idle then Active in memory.
	wg.Add(1)
	go func() {
		defer wg.Done()
		pm.RemoveJobFromAllNodes("1")
	}()
	waitForNodeState(t, pm, "n1", Idle)

	wg.Add(1)
	go func() {
		defer wg.Done()
		pm.SyncJobNodes("2", []string{"n1"})
	}()
	waitForNodeState(t, pm, "n1", Active)

	release()
	wg.Wait()

	want := []protos.CranedPowerState{
		protos.CranedPowerState_CRANE_POWER_IDLE,
		protos.CranedPowerState_CRANE_POWER_ACTIVE,
		protos.CranedPowerState_CRANE_POWER_IDLE,
		protos.CranedPowerState_CRANE_POWER_ACTIVE,
	}
	if got := client.states(); !slices.Equal(got, want) {
		t.Fatalf("PowerStateChange sequence = %v, want %v", got, want)
	}
}
