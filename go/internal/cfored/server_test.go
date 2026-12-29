// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package cfored

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/PKUHPC/CraneSched/go/generated/protos"
)

func TestSupervisorChannelKeeperFastNodeEarlyUnregister(t *testing.T) {
	k := NewCranedChannelKeeper()
	const jobID, stepID uint32 = 1001, 1
	ioCh := make(chan *protos.StreamStepIORequest, 4)
	k.registerActiveCrunStep(jobID, stepID)
	k.setRemoteIoToFrontChannel(0, jobID, stepID, ioCh)

	// Fast node registers and normally unregisters BEFORE expectedCranedIds is set.
	fastValid := &atomic.Bool{}
	fastValid.Store(true)
	k.supervisorUpAndSetMsgToSupervisorChannel(
		jobID, stepID, "node1",
		make(chan *protos.StreamCrunRequest, 1),
		make(chan *protos.StreamCattachRequest, 1),
		fastValid, false,
	)
	k.supervisorDownAndRemoveChannelToSupervisor(jobID, stepID, "node1", fastValid, true)

	// Slow node connects after fast node has already exited.
	slowValid := &atomic.Bool{}
	slowValid.Store(true)
	k.supervisorUpAndSetMsgToSupervisorChannel(
		jobID, stepID, "node2",
		make(chan *protos.StreamCrunRequest, 1),
		make(chan *protos.StreamCattachRequest, 1),
		slowValid, false,
	)

	// Now JOB_RES_ALLOC_REPLY arrives with both nodes.
	k.setExpectedCranedIds(jobID, stepID, []string{"node1", "node2"})

	// waitSupervisorChannelsReady must succeed immediately because node1
	// already normally unregistered and node2 is currently online.
	readyCh := make(chan bool, 1)
	stopWaiting := &atomic.Bool{}
	go k.waitSupervisorChannelsReady([]string{"node1", "node2"}, readyCh, stopWaiting, jobID, stepID)
	select {
	case ok := <-readyCh:
		if !ok {
			t.Fatalf("expected waitSupervisorChannelsReady to succeed with fast-node early unregister")
		}
	case <-time.After(time.Second):
		stopWaiting.Store(true)
		k.broadcastStopWaiting()
		t.Fatalf("waitSupervisorChannelsReady timed out")
	}

	// Done signal must not be closed yet while node2 is still online.
	doneSig := k.getStepDoneChannel(jobID, stepID)
	select {
	case <-doneSig:
		t.Fatalf("expected stepDoneSignal to remain open while node2 is still active")
	default:
	}

	// Once slow node unregisters normally, stepDoneSignal must close immediately.
	k.supervisorDownAndRemoveChannelToSupervisor(jobID, stepID, "node2", slowValid, true)
	select {
	case <-doneSig:
	case <-time.After(time.Second):
		t.Fatalf("expected stepDoneSignal to close after all expected nodes unregistered")
	}

	k.crunStepStopAndRemoveChannel(jobID, stepID)
}

func TestSupervisorChannelKeeperAllNodesEarlyUnregisterClosesDoneSignal(t *testing.T) {
	k := NewCranedChannelKeeper()
	const jobID, stepID uint32 = 1002, 1
	ioCh := make(chan *protos.StreamStepIORequest, 4)
	k.registerActiveCrunStep(jobID, stepID)
	k.setRemoteIoToFrontChannel(0, jobID, stepID, ioCh)

	valid := &atomic.Bool{}
	valid.Store(true)
	k.supervisorUpAndSetMsgToSupervisorChannel(
		jobID, stepID, "node1",
		make(chan *protos.StreamCrunRequest, 1),
		make(chan *protos.StreamCattachRequest, 1),
		valid, false,
	)
	k.supervisorDownAndRemoveChannelToSupervisor(jobID, stepID, "node1", valid, true)

	doneSig := k.getStepDoneChannel(jobID, stepID)
	// Setting expectedCranedIds when all expected nodes already unregistered
	// must close doneSig immediately without waiting for drainTimeout.
	k.setExpectedCranedIds(jobID, stepID, []string{"node1"})
	select {
	case <-doneSig:
	case <-time.After(time.Second):
		t.Fatalf("expected stepDoneSignal to close immediately when all expected nodes already unregistered")
	}

	k.crunStepStopAndRemoveChannel(jobID, stepID)
}

func TestSupervisorChannelKeeperAbnormalDisconnectDoesNotSatisfyReady(t *testing.T) {
	k := NewCranedChannelKeeper()
	const jobID, stepID uint32 = 1003, 1
	ioCh := make(chan *protos.StreamStepIORequest, 4)
	k.registerActiveCrunStep(jobID, stepID)
	k.setRemoteIoToFrontChannel(0, jobID, stepID, ioCh)

	valid := &atomic.Bool{}
	valid.Store(true)
	k.supervisorUpAndSetMsgToSupervisorChannel(
		jobID, stepID, "node1",
		make(chan *protos.StreamCrunRequest, 1),
		make(chan *protos.StreamCattachRequest, 1),
		valid, false,
	)
	// Abnormal disconnect (normalExit=false) must NOT count as normally
	// unregistered, nor satisfy waitSupervisorChannelsReady, nor close
	// stepDoneSignal.
	k.supervisorDownAndRemoveChannelToSupervisor(jobID, stepID, "node1", valid, false)
	k.setExpectedCranedIds(jobID, stepID, []string{"node1"})

	readyCh := make(chan bool, 1)
	stopWaiting := &atomic.Bool{}
	go k.waitSupervisorChannelsReady([]string{"node1"}, readyCh, stopWaiting, jobID, stepID)

	select {
	case ok := <-readyCh:
		t.Fatalf("expected waitSupervisorChannelsReady not to fire after abnormal disconnect, got %v", ok)
	case <-time.After(50 * time.Millisecond):
	}

	doneSig := k.getStepDoneChannel(jobID, stepID)
	select {
	case <-doneSig:
		t.Fatalf("expected stepDoneSignal to remain open after abnormal disconnect")
	default:
	}

	// Reconnecting with a fresh valid token must unblock waitSupervisorChannelsReady.
	reconnectValid := &atomic.Bool{}
	reconnectValid.Store(true)
	k.supervisorUpAndSetMsgToSupervisorChannel(
		jobID, stepID, "node1",
		make(chan *protos.StreamCrunRequest, 1),
		make(chan *protos.StreamCattachRequest, 1),
		reconnectValid, false,
	)
	select {
	case ok := <-readyCh:
		if !ok {
			t.Fatalf("expected waitSupervisorChannelsReady to succeed after reconnect")
		}
	case <-time.After(time.Second):
		stopWaiting.Store(true)
		k.broadcastStopWaiting()
		t.Fatalf("waitSupervisorChannelsReady timed out after reconnect")
	}

	k.crunStepStopAndRemoveChannel(jobID, stepID)
}

func TestSupervisorChannelKeeperLateUnregisterAfterStopDoesNotLeak(t *testing.T) {
	k := NewCranedChannelKeeper()
	const jobID, stepID uint32 = 1004, 1
	ioCh := make(chan *protos.StreamStepIORequest, 4)
	k.registerActiveCrunStep(jobID, stepID)
	k.setRemoteIoToFrontChannel(0, jobID, stepID, ioCh)
	k.crunStepStopAndRemoveChannel(jobID, stepID)

	// Late stream registering and normally unregistering AFTER stop must exercise
	// the activeCrunSteps guard without leaking normallyUnregisteredNodes or
	// toSupervisorChannels.
	lateValid := &atomic.Bool{}
	lateValid.Store(true)
	k.supervisorUpAndSetMsgToSupervisorChannel(
		jobID, stepID, "node1",
		make(chan *protos.StreamCrunRequest, 1),
		make(chan *protos.StreamCattachRequest, 1),
		lateValid, false,
	)
	k.supervisorDownAndRemoveChannelToSupervisor(jobID, stepID, "node1", lateValid, true)

	// Late stream registering and abnormally disconnecting AFTER stop must also
	// clean up its placeholder instead of leaking toSupervisorChannels.
	lateDropValid := &atomic.Bool{}
	lateDropValid.Store(true)
	k.supervisorUpAndSetMsgToSupervisorChannel(
		jobID, stepID, "node2",
		make(chan *protos.StreamCrunRequest, 1),
		make(chan *protos.StreamCattachRequest, 1),
		lateDropValid, false,
	)
	k.supervisorDownAndRemoveChannelToSupervisor(jobID, stepID, "node2", lateDropValid, false)

	stepIDKey := StepIdentifier{JobId: jobID, StepId: stepID}
	k.toSupervisorChannelMtx.Lock()
	_, unregExists := k.normallyUnregisteredNodes[stepIDKey]
	_, chanExists := k.toSupervisorChannels[stepIDKey]
	k.toSupervisorChannelMtx.Unlock()
	if unregExists {
		t.Fatalf("expected normallyUnregisteredNodes not to leak after crunStepStopAndRemoveChannel")
	}
	if chanExists {
		t.Fatalf("expected toSupervisorChannels not to leak after crunStepStopAndRemoveChannel")
	}
}
