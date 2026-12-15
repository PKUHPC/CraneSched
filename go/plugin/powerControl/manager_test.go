// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package main

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"

	"github.com/PKUHPC/CraneSched/go/api"
	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type fakePowerCtldClient struct {
	protos.CraneCtldClient
	mu          sync.Mutex
	queryReply  *protos.QueryJobsInfoReply
	queryErr    error
	onQuery     func()
	lastQuery   *protos.QueryJobsInfoRequest
	powerStates []*protos.PowerStateChangeRequest
}

func (c *fakePowerCtldClient) PowerStateChange(_ context.Context, req *protos.PowerStateChangeRequest, _ ...grpc.CallOption) (*protos.PowerStateChangeReply, error) {
	c.mu.Lock()
	c.powerStates = append(c.powerStates, req)
	c.mu.Unlock()
	return &protos.PowerStateChangeReply{Ok: true}, nil
}

func (c *fakePowerCtldClient) QueryJobsInfo(_ context.Context, req *protos.QueryJobsInfoRequest, _ ...grpc.CallOption) (*protos.QueryJobsInfoReply, error) {
	// Mirror CraneCtldServiceImpl::QueryJobsInfo live-queue contract.
	if req.Uid == nil {
		return nil, status.Error(codes.InvalidArgument, "Caller UID is required")
	}
	if req.GetOmitSteps() && (req.GetMode() != protos.QueryJobsInfoMode_QUERY_JOBS_INFO_QUEUE || req.GetOptionIncludeCompletedJobs()) {
		return nil, status.Error(codes.InvalidArgument, "Live queue options require a live queue query")
	}
	c.mu.Lock()
	c.lastQuery = proto.Clone(req).(*protos.QueryJobsInfoRequest)
	onQuery := c.onQuery
	queryErr := c.queryErr
	queryReply := c.queryReply
	c.mu.Unlock()

	if onQuery != nil {
		onQuery()
	}
	if queryErr != nil {
		return nil, queryErr
	}
	if queryReply != nil {
		return queryReply, nil
	}
	return &protos.QueryJobsInfoReply{Ok: true}, nil
}

type stubPowerTool struct {
	mu         sync.Mutex
	slept      []string
	poweredOff []string
}

func (s *stubPowerTool) RegisterNode(string, []NetworkInterface) error { return nil }
func (s *stubPowerTool) GetPowerState(string) (bool, error)            { return true, nil }
func (s *stubPowerTool) CheckNodeAlive(string) bool                    { return true }
func (s *stubPowerTool) WakeUp(string) error                           { return nil }
func (s *stubPowerTool) Sleep(nodeID string) error {
	s.mu.Lock()
	s.slept = append(s.slept, nodeID)
	s.mu.Unlock()
	return nil
}
func (s *stubPowerTool) PowerOn(string) error { return nil }
func (s *stubPowerTool) PowerOff(nodeID string) error {
	s.mu.Lock()
	s.poweredOff = append(s.poweredOff, nodeID)
	s.mu.Unlock()
	return nil
}

func newTestPowerManager(excludeNodes []string, client *fakePowerCtldClient) (*PowerManager, *stubPowerTool) {
	cfg := &Config{}
	cfg.IPMI.ExcludeNodes = excludeNodes
	cfg.IPMI.MaxNodesPerBatch = 10
	cfg.IPMI.BatchIntervalSeconds = 1
	tool := &stubPowerTool{}
	pm := &PowerManager{
		config:     cfg,
		powerTool:  tool,
		ctldClient: client,
		stopChan:   make(chan struct{}),
	}
	return pm, tool
}

func hookCtx(t *testing.T, req proto.Message, ht api.HookType) *api.PluginContext {
	t.Helper()
	var hs []api.PluginHandler
	return api.NewContext(t.Context(), req, ht, &hs)
}

func TestPowerControlPreservesExcludeAcrossStartEndAndConcurrentStateUpdates(t *testing.T) {
	client := &fakePowerCtldClient{}
	pm, tool := newTestPowerManager([]string{"protected-1"}, client)
	oldManager := manager
	manager = pm
	t.Cleanup(func() { manager = oldManager })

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

	allowed := pm.filterExcludedNodes([]string{"protected-1", "normal-1"})
	if !slices.Equal(allowed, []string{"normal-1"}) {
		t.Fatalf("filterExcludedNodes = %v, want [normal-1]", allowed)
	}
	if err := pm.sleepNodes([]string{"protected-1"}); err != nil {
		t.Fatal(err)
	}
	if err := pm.powerOffNodes([]string{"protected-1"}); err != nil {
		t.Fatal(err)
	}
	if len(tool.slept) != 0 || len(tool.poweredOff) != 0 {
		t.Fatalf("excluded node received power actions: slept=%v poweredOff=%v", tool.slept, tool.poweredOff)
	}

	// Dynamic SetNodeExclude interleaved with concurrent monitor updateNodeState must never be lost.
	if err := pm.SetNodeExclude("normal-1", true); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for range 50 {
			pm.updateNodeState("normal-1", Sleep)
			pm.updateNodeState("normal-1", Idle)
		}
	}()
	go func() {
		defer wg.Done()
		for range 50 {
			_ = pm.SetNodeExclude("normal-1", true)
		}
	}()
	wg.Wait()
	nVal, _ := pm.nodesInfo.Load("normal-1")
	if !nVal.(*NodeInfo).Exclude {
		t.Fatalf("dynamic Exclude lost after concurrent updateNodeState: %+v", nVal.(*NodeInfo))
	}
}

func TestPowerControlMultiNodeAllocationAndReconciliation(t *testing.T) {
	t.Run("multinode_batch_tracks_full_craned_list_and_suspended_keeps_occupancy", func(t *testing.T) {
		client := &fakePowerCtldClient{}
		pm, _ := newTestPowerManager(nil, client)
		oldManager := manager
		manager = pm
		t.Cleanup(func() { manager = oldManager })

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

		// Suspended job still holds all allocated nodes during reconciliation.
		client.queryReply = &protos.QueryJobsInfoReply{
			Ok: true,
			JobInfoList: []*protos.JobInfo{{
				JobId:                     55,
				Status:                    protos.JobStatus_Suspended,
				ExecutionNode:             []string{"n1"},
				PendingReasonOrCranedList: &protos.JobInfo_CranedList{CranedList: "n[1-3]"},
				QueryVisibility:           protos.QueryVisibility_QUERY_VISIBILITY_PUBLIC,
			}},
		}
		pm.reconcileActiveJobs()
		if client.lastQuery == nil || client.lastQuery.GetMode() != protos.QueryJobsInfoMode_QUERY_JOBS_INFO_QUEUE || !client.lastQuery.GetOmitSteps() || client.lastQuery.GetOptionIncludeCompletedJobs() {
			t.Fatalf("unexpected reconcile QueryJobsInfoRequest: %+v", client.lastQuery)
		}
		for _, n := range []string{"n1", "n2", "n3"} {
			val, _ := pm.nodesInfo.Load(n)
			if val.(*NodeInfo).State != Active {
				t.Fatalf("%s released while job 55 is Suspended: %+v", n, val.(*NodeInfo))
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
		client := &fakePowerCtldClient{}
		pm, _ := newTestPowerManager(nil, client)
		oldManager := manager
		manager = pm
		t.Cleanup(func() { manager = oldManager })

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

	t.Run("reconcile_releases_pending_requeued_job_and_is_failsafe", func(t *testing.T) {
		client := &fakePowerCtldClient{}
		pm, _ := newTestPowerManager(nil, client)
		pm.RegisterNode("n1")
		pm.SyncJobNodes("77", []string{"n1"})

		// RPC error keeps existing occupancy.
		client.queryErr = errors.New("ctld restarting")
		pm.reconcileActiveJobs()
		n1Val, _ := pm.nodesInfo.Load("n1")
		if n1Val.(*NodeInfo).State != Active {
			t.Fatalf("query error cleared active node: %+v", n1Val.(*NodeInfo))
		}

		// Truncated reply keeps existing occupancy.
		client.queryErr = nil
		client.queryReply = &protos.QueryJobsInfoReply{Ok: true, HasMore: true}
		pm.reconcileActiveJobs()
		n1Val, _ = pm.nodesInfo.Load("n1")
		if n1Val.(*NodeInfo).State != Active {
			t.Fatalf("HasMore reply cleared active node: %+v", n1Val.(*NodeInfo))
		}

		// Concurrent StartHook during RPC is not clobbered by stale Pending snapshot.
		client.queryReply = &protos.QueryJobsInfoReply{
			Ok: true,
			JobInfoList: []*protos.JobInfo{{
				JobId:           77,
				Status:          protos.JobStatus_Pending,
				QueryVisibility: protos.QueryVisibility_QUERY_VISIBILITY_PUBLIC,
			}},
		}
		client.onQuery = func() { pm.SyncJobNodes("77", []string{"n1"}) }
		pm.reconcileActiveJobs()
		client.onQuery = nil
		n1Val, _ = pm.nodesInfo.Load("n1")
		if n1Val.(*NodeInfo).State != Active {
			t.Fatalf("concurrent StartHook clobbered by stale reconcile: %+v", n1Val.(*NodeInfo))
		}

		// Requeued job still Pending releases n1 back to Idle.
		pm.reconcileActiveJobs()
		n1Val, _ = pm.nodesInfo.Load("n1")
		if n1Val.(*NodeInfo).State != Idle || len(n1Val.(*NodeInfo).Jobs) != 0 {
			t.Fatalf("n1 not released when job 77 is Pending: %+v", n1Val.(*NodeInfo))
		}
	})
}
