// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package main

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/PKUHPC/CraneSched/go/api"
	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

type fakePowerCtldClient struct {
	protos.CraneCtldClient
	queryReply  *protos.QueryJobsInfoReply
	queryErr    error
	onQuery     func()
	powerStates []*protos.PowerStateChangeRequest
}

func (c *fakePowerCtldClient) PowerStateChange(_ context.Context, req *protos.PowerStateChangeRequest, _ ...grpc.CallOption) (*protos.PowerStateChangeReply, error) {
	c.powerStates = append(c.powerStates, req)
	return &protos.PowerStateChangeReply{Ok: true}, nil
}

func (c *fakePowerCtldClient) QueryJobsInfo(_ context.Context, _ *protos.QueryJobsInfoRequest, _ ...grpc.CallOption) (*protos.QueryJobsInfoReply, error) {
	if c.onQuery != nil {
		c.onQuery()
	}
	if c.queryErr != nil {
		return nil, c.queryErr
	}
	if c.queryReply != nil {
		return c.queryReply, nil
	}
	return &protos.QueryJobsInfoReply{Ok: true}, nil
}

type stubPowerTool struct {
	slept      []string
	poweredOff []string
}

func (s *stubPowerTool) RegisterNode(string, []NetworkInterface) error { return nil }
func (s *stubPowerTool) GetPowerState(string) (bool, error)            { return true, nil }
func (s *stubPowerTool) CheckNodeAlive(string) bool                    { return true }
func (s *stubPowerTool) WakeUp(string) error                           { return nil }
func (s *stubPowerTool) Sleep(nodeID string) error {
	s.slept = append(s.slept, nodeID)
	return nil
}
func (s *stubPowerTool) PowerOn(string) error { return nil }
func (s *stubPowerTool) PowerOff(nodeID string) error {
	s.poweredOff = append(s.poweredOff, nodeID)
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

func TestPowerControlPreservesExcludeAcrossStartAndEndHooks(t *testing.T) {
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
}

func TestPowerControlRequeueAndPendingReconciliation(t *testing.T) {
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
			JobInfoList: []*protos.JobInfo{{JobId: 42, ExecutionNode: []string{"n1"}}},
		}, api.StartHook))
		plugin.StartHook(hookCtx(t, &protos.StartHookRequest{
			JobInfoList: []*protos.JobInfo{{JobId: 42, ExecutionNode: []string{"n2"}}},
		}, api.StartHook))

		n1Val, _ := pm.nodesInfo.Load("n1")
		n2Val, _ := pm.nodesInfo.Load("n2")
		if n1Val.(*NodeInfo).State != Idle || len(n1Val.(*NodeInfo).Jobs) != 0 {
			t.Fatalf("n1 stuck after cross-node requeue: %+v", n1Val.(*NodeInfo))
		}
		if n2Val.(*NodeInfo).State != Active || len(n2Val.(*NodeInfo).Jobs) != 1 {
			t.Fatalf("n2 not active after requeue restart: %+v", n2Val.(*NodeInfo))
		}

		// Cancelled while Pending after another requeue: EndHook carries empty ExecutionNode.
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
