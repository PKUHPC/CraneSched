/**
 * Copyright (c) 2024 Peking University and Peking University
 * Changsha Institute for Computing and Digital Economy
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of the
 * License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */

package cfored

import (
	"context"
	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"github.com/PKUHPC/CraneSched/go/internal/util"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"

	log "github.com/sirupsen/logrus"
)

type GrpcCtldClient struct {
	config           *util.Config
	ctldConn         *grpc.ClientConn
	ctldClientStub   protos.CraneCtldForInternalClient
	ctldReplyChannel chan *protos.StreamCtldReply
}

type StateOfCtldClient int

const (
	StartReg        StateOfCtldClient = 0
	WaitReg         StateOfCtldClient = 1
	WaitChannelReq  StateOfCtldClient = 2
	WaitAllFrontEnd StateOfCtldClient = 3
	GracefulExit    StateOfCtldClient = 4
)

// The channel belongs to this stream. An old receiver cannot publish a late
// reply or EOF into a subsequent registration attempt.
func (client *GrpcCtldClient) CtldReplyReceiveRoutine(ctx context.Context, stream protos.CraneCtldForInternal_CforedStreamClient, replies chan<- *protos.StreamCtldReply) {
	for {
		m, err := stream.Recv()
		if err != nil {
			log.Infof("CtlClientStreamError: %s. Exiting CtldReplyReceiveRoutine...", err)
			m = nil
		}
		select {
		case replies <- m:
		case <-ctx.Done():
			return
		}
		if err != nil {
			return
		}
	}
}

func deliverCtldReply(channel chan<- *protos.StreamCtldReply, reply *protos.StreamCtldReply) {
	select {
	case channel <- reply:
	case <-gVars.globalCtx.Done():
	}
}

// ctldStepAcceptAckProtocolSupported is true only when the connected Ctld
// acknowledged the persisted step-ID receipt handshake. Without it a new step
// submission could be accepted by Ctld without a receipt, leaving the frontend
// waiting for an allocation that may already have been discarded on restart.
var ctldStepAcceptAckProtocolSupported atomic.Bool

func stepAcceptAckRequest(step StepIdentifier) *protos.StreamCforedRequest {
	return &protos.StreamCforedRequest{
		Type: protos.StreamCforedRequest_STEP_ACCEPT_ACK,
		Payload: &protos.StreamCforedRequest_PayloadStepAcceptAck{
			PayloadStepAcceptAck: &protos.StreamCforedRequest_StepAcceptAck{
				JobId: step.JobId, StepId: step.StepId,
			},
		},
	}
}

func jobCancelReply(step StepIdentifier) *protos.StreamCtldReply {
	return &protos.StreamCtldReply{
		Type: protos.StreamCtldReply_JOB_CANCEL_REQUEST,
		Payload: &protos.StreamCtldReply_PayloadJobCancelRequest{
			PayloadJobCancelRequest: &protos.StreamCtldReply_JobCancelRequest{
				JobId: step.JobId, StepId: step.StepId,
			},
		},
	}
}

// Route replies without holding the map lock across channel sends. If Ctld
// cancels an already-removed session, return its completion to the caller;
// enqueueing it on our own input channel could deadlock when that queue is full.
func dispatchCtldReply(reply *protos.StreamCtldReply) *protos.StreamCforedRequest {
	var channels []chan *protos.StreamCtldReply
	var completion *protos.StreamCforedRequest
	gVars.ctldReplyChannelMapMtx.Lock()
	switch reply.Type {
	case protos.StreamCtldReply_JOB_ID_REPLY:
		if c := gVars.ctldReplyChannelMapByPid[reply.GetPayloadJobIdReply().Pid]; c != nil {
			channels = append(channels, c)
		}
	case protos.StreamCtldReply_STEP_META_REPLY:
		if c := gVars.ctldReplyChannelMapForCattachByPid[reply.GetPayloadStepMetaReply().CattachPid]; c != nil {
			channels = append(channels, c)
		}
	case protos.StreamCtldReply_JOB_RES_ALLOC_REPLY,
		protos.StreamCtldReply_JOB_CANCEL_REQUEST,
		protos.StreamCtldReply_JOB_COMPLETION_ACK_REPLY:
		var step StepIdentifier
		switch reply.Type {
		case protos.StreamCtldReply_JOB_RES_ALLOC_REPLY:
			p := reply.GetPayloadJobResAllocReply()
			step = StepIdentifier{JobId: p.JobId, StepId: p.StepId}
		case protos.StreamCtldReply_JOB_CANCEL_REQUEST:
			p := reply.GetPayloadJobCancelRequest()
			step = StepIdentifier{JobId: p.JobId, StepId: p.StepId}
		case protos.StreamCtldReply_JOB_COMPLETION_ACK_REPLY:
			p := reply.GetPayloadJobCompletionAck()
			step = StepIdentifier{JobId: p.JobId, StepId: p.StepId}
		}
		if c := gVars.ctldReplyChannelMapByStep[step]; c != nil {
			channels = append(channels, c)
		} else if reply.Type == protos.StreamCtldReply_JOB_CANCEL_REQUEST {
			completion = &protos.StreamCforedRequest{
				Type: protos.StreamCforedRequest_JOB_COMPLETION_REQUEST,
				Payload: &protos.StreamCforedRequest_PayloadJobCompleteReq{
					PayloadJobCompleteReq: &protos.StreamCforedRequest_JobCompleteReq{
						CforedName: gVars.hostName, JobId: step.JobId, StepId: step.StepId,
						InteractiveType: protos.InteractiveJobType_Crun,
					},
				},
			}
		}
		if reply.Type == protos.StreamCtldReply_JOB_COMPLETION_ACK_REPLY {
			for _, c := range gVars.ctldReplyChannelMapForCattachByStep[step] {
				channels = append(channels, c)
			}
		}
	default:
		log.Warnf("[Cfored<->Ctld] Unexpected reply %s", reply.Type)
	}
	gVars.ctldReplyChannelMapMtx.Unlock()

	for _, c := range channels {
		deliverCtldReply(c, reply)
	}
	return completion
}

func (client *GrpcCtldClient) StartCtldClientStream(wg *sync.WaitGroup) {
	defer wg.Done()
	defer gVars.ctldConnected.Store(false)
	defer ctldStepAcceptAckProtocolSupported.Store(false)

	var stream protos.CraneCtldForInternal_CforedStreamClient
	var cancelStream context.CancelFunc
	var writes chan *protos.StreamCforedRequest
	var writeErrors chan error
	var writerDone chan struct{}
	stopWriter := func() {
		if writes != nil {
			close(writes)
			<-writerDone
			writes = nil
			writeErrors = nil
		}
	}
	defer func() {
		if cancelStream != nil {
			cancelStream()
		}
		stopWriter()
		if client.ctldConn != nil {
			client.ctldConn.Close()
		}
	}()
	// Completion can be retried: Ctld suppresses repeated step termination and
	// acknowledges steps that have already gone. Keep it until the real ACK,
	// including when Send succeeds but the connection loses the reply.
	pendingCompletions := make(map[StepIdentifier]*protos.StreamCforedRequest)
	// Cancellation is idempotent. A frontend waiting for its client to finish
	// may not consume further Ctld replies; reconnect replay must not fill that
	// session's channel and stop dispatch for every other frontend.
	pendingCancellations := make(map[StepIdentifier]struct{})
	// Track only requests actually sent on this stream. Requests still in the
	// input queue can be sent once after reconnect; submissions must not be retried.
	type pendingSubmission struct {
		channel chan *protos.StreamCtldReply
		step    bool
	}
	pendingJobIDs := make(map[int32]pendingSubmission)
	pendingMetadata := make(map[int32]chan *protos.StreamCtldReply)
	pendingAllocations := make(map[StepIdentifier]pendingSubmission)
	pendingAcceptAcks := make(map[StepIdentifier]pendingSubmission)
	cancelPendingAllocation := func(step StepIdentifier, submission pendingSubmission) {
		pendingCancellations[step] = struct{}{}
		deliverCtldReply(submission.channel, jobCancelReply(step))
		delete(pendingAllocations, step)
		delete(pendingAcceptAcks, step)
	}
	// Only the event loop owns the outbox and pending maps. A request becomes
	// an attempted submission when handed to the stream's sole writer; unsent
	// requests remain queued across reconnects. Coalesce completion retries.
	var outbox []*protos.StreamCforedRequest
	enqueueRequest := func(request *protos.StreamCforedRequest) {
		if request.Type == protos.StreamCforedRequest_JOB_COMPLETION_REQUEST {
			p := request.GetPayloadJobCompleteReq()
			step := StepIdentifier{JobId: p.JobId, StepId: p.StepId}
			delete(pendingAllocations, step)
			delete(pendingAcceptAcks, step)
			if pendingCompletions[step] != nil {
				return
			}
			pendingCompletions[step] = request
		}
		outbox = append(outbox, request)
	}
	// A rejected receipt must not leave the frontend waiting. Cancel the
	// accepted step through the normal frontend cleanup path if its allocation
	// has not been delivered, or cancel the established session if it has.
	cancelAcceptedStep := func(step StepIdentifier, submission pendingSubmission) {
		if current, ok := pendingAllocations[step]; ok {
			cancelPendingAllocation(step, current)
			return
		}
		if _, delivered := pendingCancellations[step]; delivered {
			return
		}
		pendingCancellations[step] = struct{}{}
		gVars.ctldReplyChannelMapMtx.Lock()
		active := submission.channel != nil && gVars.ctldReplyChannelMapByStep[step] == submission.channel
		gVars.ctldReplyChannelMapMtx.Unlock()
		if active {
			deliverCtldReply(submission.channel, jobCancelReply(step))
			return
		}
		// The frontend session has gone; confirm through the removed-session
		// completion path so Ctld can release the unconfirmed acceptance.
		enqueueRequest(&protos.StreamCforedRequest{
			Type: protos.StreamCforedRequest_JOB_COMPLETION_REQUEST,
			Payload: &protos.StreamCforedRequest_PayloadJobCompleteReq{
				PayloadJobCompleteReq: &protos.StreamCforedRequest_JobCompleteReq{
					CforedName: gVars.hostName, JobId: step.JobId, StepId: step.StepId,
					InteractiveType: protos.InteractiveJobType_Crun,
				},
			},
		})
	}

	popRequest := func() {
		outbox[0] = nil
		outbox = outbox[1:]
		if len(outbox) == 0 {
			outbox = nil
		}
	}

	state := StartReg
	for {
		switch state {
		case StartReg:
			gVars.ctldConnected.Store(false)
			ctldStepAcceptAckProtocolSupported.Store(false)
			if gVars.globalCtx.Err() != nil {
				state = WaitAllFrontEnd
				continue
			}
			if cancelStream != nil {
				cancelStream()
				stopWriter()
				client.ctldConn.Close()
				// Ctld registration does not replay these replies. Fail only the
				// incomplete handshakes, keeping established I/O sessions alive.
				for pid, submission := range pendingJobIDs {
					deliverCtldReply(submission.channel, &protos.StreamCtldReply{
						Type: protos.StreamCtldReply_JOB_ID_REPLY,
						Payload: &protos.StreamCtldReply_PayloadJobIdReply{
							PayloadJobIdReply: &protos.StreamCtldReply_JobIdReply{
								Pid: pid, FailureReason: "Connection to CraneCtld lost before the submission result; the job or step may have been accepted.",
							},
						},
					})
				}
				clear(pendingJobIDs)
				for pid, channel := range pendingMetadata {
					deliverCtldReply(channel, &protos.StreamCtldReply{
						Type: protos.StreamCtldReply_STEP_META_REPLY,
						Payload: &protos.StreamCtldReply_PayloadStepMetaReply{
							PayloadStepMetaReply: &protos.StreamCtldReply_StepMetaReply{
								CattachPid: pid, FailureReason: "Connection to CraneCtld lost before the step metadata reply.",
							},
						},
					})
				}
				clear(pendingMetadata)
				for step, submission := range pendingAllocations {
					// Accepted COMMON steps are persisted and resumed by Ctld.
					// Keep their original route even before the handler moves it
					// from the PID map. Unacknowledged submissions still fail above.
					if submission.step {
						continue
					}
					// Job submission recovery retains its existing cancellation policy.
					cancelPendingAllocation(step, submission)
				}
				select {
				case <-gVars.globalCtx.Done():
					state = WaitAllFrontEnd
					continue
				case <-time.After(time.Second):
				}
			}
			// Rebuild completion retries from unacknowledged requests, preserving
			// only submissions that have not been handed to the previous writer.
			queued := outbox
			outbox = nil
			for _, request := range pendingCompletions {
				outbox = append(outbox, request)
			}
			for _, request := range queued {
				// Pending receipt acknowledgements are rebuilt from their map
				// after Ctld accepts the handshake.
				if request.Type != protos.StreamCforedRequest_JOB_COMPLETION_REQUEST &&
					request.Type != protos.StreamCforedRequest_STEP_ACCEPT_ACK {
					outbox = append(outbox, request)
				}
			}
			log.Trace("[Cfored<->Ctld] Enter START_REG state.")
			// Retain the pre-existing connection retry policy: each registration
			// attempt gets a fresh transport and backoff state. Sessions live above it.
			client.ctldConn, client.ctldClientStub = util.GetStubToCtldForInternalByConfig(client.config)
			ctx, cancel := context.WithCancel(context.Background())
			cancelStream = cancel
			// Opening a stream may wait for a transport; shutdown must interrupt it.
			stopCancel := context.AfterFunc(gVars.globalCtx, cancel)
			var err error
			stream, err = client.ctldClientStub.CforedStream(ctx)
			if err == nil {
				registration := &protos.StreamCforedRequest_CforedReg{
					CforedName: gVars.hostName, StepAcceptAckProtocol: true,
				}
				for step := range pendingAllocations {
					if registration.PendingSteps == nil {
						registration.PendingSteps = make(map[uint32]*protos.JobStepIds)
					}
					ids := registration.PendingSteps[step.JobId]
					if ids == nil {
						ids = &protos.JobStepIds{}
						registration.PendingSteps[step.JobId] = ids
					}
					ids.Steps = append(ids.Steps, step.StepId)
				}
				err = stream.Send(&protos.StreamCforedRequest{
					Type: protos.StreamCforedRequest_CFORED_REGISTRATION,
					Payload: &protos.StreamCforedRequest_PayloadCforedReg{
						PayloadCforedReg: registration,
					},
				})
			}
			stopCancel()
			if err != nil {
				log.Errorf("[Cfored<->Ctld] Cannot register with CraneCtld: %s. Retrying...", err)
				continue
			}
			client.ctldReplyChannel = make(chan *protos.StreamCtldReply, 8)
			go client.CtldReplyReceiveRoutine(ctx, stream, client.ctldReplyChannel)
			writes = make(chan *protos.StreamCforedRequest)
			writeErrors = make(chan error, 1)
			writerDone = make(chan struct{})
			go func(stream protos.CraneCtldForInternal_CforedStreamClient, cancel context.CancelFunc,
				requests <-chan *protos.StreamCforedRequest, errors chan<- error, done chan<- struct{}) {
				defer close(done)
				for request := range requests {
					// Flow control must never stop the event loop from draining
					// replies, and shutdown must interrupt a blocked Send.
					stopCancel := context.AfterFunc(gVars.globalCtx, cancel)
					err := stream.Send(request)
					stopCancel()
					if err != nil {
						errors <- err
						return
					}
				}
			}(stream, cancel, writes, writeErrors, writerDone)
			state = WaitReg

		case WaitReg, WaitChannelReq:
			// Keep established sessions and their routes across a transport failure.
			// Requests queued while disconnected are sent only after registration.
			var requests <-chan *protos.StreamCforedRequest
			if state == WaitChannelReq {
				requests = gVars.cforedRequestCtldChannel
			}
			var send chan<- *protos.StreamCforedRequest
			var next *protos.StreamCforedRequest
			var route chan *protos.StreamCtldReply
			var pid int32
			if state == WaitChannelReq && len(outbox) != 0 {
				next = outbox[0]
				valid := true
				switch next.Type {
				case protos.StreamCforedRequest_JOB_REQUEST, protos.StreamCforedRequest_STEP_REQUEST,
					protos.StreamCforedRequest_STEP_META_REQUEST:
					gVars.ctldReplyChannelMapMtx.Lock()
					switch next.Type {
					case protos.StreamCforedRequest_JOB_REQUEST:
						pid = next.GetPayloadJobReq().Pid
						route = gVars.ctldReplyChannelMapByPid[pid]
					case protos.StreamCforedRequest_STEP_REQUEST:
						pid = next.GetPayloadStepReq().Pid
						route = gVars.ctldReplyChannelMapByPid[pid]
					case protos.StreamCforedRequest_STEP_META_REQUEST:
						pid = next.GetPayloadStepMetaReq().CattachPid
						route = gVars.ctldReplyChannelMapForCattachByPid[pid]
					}
					gVars.ctldReplyChannelMapMtx.Unlock()
					valid = route != nil
				case protos.StreamCforedRequest_JOB_COMPLETION_REQUEST:
					p := next.GetPayloadJobCompleteReq()
					valid = pendingCompletions[StepIdentifier{JobId: p.JobId, StepId: p.StepId}] == next
				case protos.StreamCforedRequest_STEP_ACCEPT_ACK:
					p := next.GetPayloadStepAcceptAck()
					_, valid = pendingAcceptAcks[StepIdentifier{JobId: p.JobId, StepId: p.StepId}]
				}
				if !valid {
					popRequest()
					continue
				}
				send = writes
			}
			select {
			case <-gVars.globalCtx.Done():
				state = WaitAllFrontEnd
			case request := <-requests:
				enqueueRequest(request)
			case send <- next:
				// Record before the next select can consume a reply. The writer
				// never accesses these maps, even if Send finishes immediately.
				switch next.Type {
				case protos.StreamCforedRequest_JOB_REQUEST, protos.StreamCforedRequest_STEP_REQUEST:
					pendingJobIDs[pid] = pendingSubmission{
						channel: route, step: next.Type == protos.StreamCforedRequest_STEP_REQUEST,
					}
				case protos.StreamCforedRequest_STEP_META_REQUEST:
					pendingMetadata[pid] = route
				}
				popRequest()
			case err := <-writeErrors:
				log.Errorf("[Cfored<->Ctld] Failed to forward request: %s. Reconnecting...", err)
				state = StartReg
			case reply := <-client.ctldReplyChannel:
				if reply == nil {
					state = StartReg
					continue
				}
				if reply.Type == protos.StreamCtldReply_CFORED_REGISTRATION_ACK {
					ack := reply.GetPayloadCforedRegAck()
					if !ack.Ok {
						log.Errorf("[Cfored<->Ctld] Registration rejected: %s", ack.FailureReason)
						gVars.globalCtxCancel()
						state = WaitAllFrontEnd
					} else {
						supported := ack.PendingStepRecovery && ack.StepAcceptAckProtocol
						ctldStepAcceptAckProtocolSupported.Store(supported)
						// Drop receipt requests if this server did not accept the
						// handshake; they may only be replayed after acceptance.
						kept := outbox[:0]
						for _, request := range outbox {
							if request.Type != protos.StreamCforedRequest_STEP_ACCEPT_ACK {
								kept = append(kept, request)
							}
						}
						outbox = kept
						if !supported {
							// An older Ctld cannot reconcile retained accepted steps.
							// Explicitly cancel rather than wait forever or resubmit.
							for step, submission := range pendingAllocations {
								if submission.step {
									cancelPendingAllocation(step, submission)
								}
							}
							clear(pendingAcceptAcks)
						} else if len(pendingAcceptAcks) > 0 {
							// Re-send receipt acknowledgements after registration,
							// including replies lost across a reconnect.
							acks := make([]*protos.StreamCforedRequest, 0, len(pendingAcceptAcks))
							for step := range pendingAcceptAcks {
								acks = append(acks, stepAcceptAckRequest(step))
							}
							outbox = append(acks, outbox...)
						}
						log.Infof("[Cfored<->Ctld] Cfored %s successfully registered.", gVars.hostName)
						gVars.ctldConnected.Store(true)
						state = WaitChannelReq
					}
					continue
				}
				if reply.Type == protos.StreamCtldReply_STEP_ACCEPT_ACK_REPLY {
					p := reply.GetPayloadStepAcceptAckReply()
					step := StepIdentifier{JobId: p.JobId, StepId: p.StepId}
					submission, pending := pendingAcceptAcks[step]
					if !pending {
						log.Warnf("[Cfored<->Ctld][Step #%d.%d] Unexpected STEP_ACCEPT_ACK_REPLY", p.JobId, p.StepId)
						continue
					}
					delete(pendingAcceptAcks, step)
					if p.Ok {
						// Allocation remains pending until delivered or cancelled.
						continue
					}
					log.Warnf("[Cfored<->Ctld][Step #%d.%d] Step acceptance receipt rejected: %s", p.JobId, p.StepId, p.FailureReason)
					cancelAcceptedStep(step, submission)
					continue
				}
				if reply.Type == protos.StreamCtldReply_JOB_COMPLETION_ACK_REPLY {
					p := reply.GetPayloadJobCompletionAck()
					step := StepIdentifier{JobId: p.JobId, StepId: p.StepId}
					delete(pendingCompletions, step)
					delete(pendingCancellations, step)
				} else if reply.Type == protos.StreamCtldReply_JOB_CANCEL_REQUEST {
					p := reply.GetPayloadJobCancelRequest()
					step := StepIdentifier{JobId: p.JobId, StepId: p.StepId}
					if _, delivered := pendingCancellations[step]; delivered {
						gVars.ctldReplyChannelMapMtx.Lock()
						active := gVars.ctldReplyChannelMapByStep[step] != nil
						gVars.ctldReplyChannelMapMtx.Unlock()
						if active || pendingCompletions[step] != nil {
							continue
						}
						// The session may have left after an ACK raced a late
						// cancellation. Confirm it through the removed-session path.
					}
					pendingCancellations[step] = struct{}{}
				}
				// Keep the original channel until allocation is delivered: the
				// handler may not yet have moved its PID route to the step map.
				var waiting chan *protos.StreamCtldReply
				switch reply.Type {
				case protos.StreamCtldReply_JOB_ID_REPLY:
					p := reply.GetPayloadJobIdReply()
					submission := pendingJobIDs[p.Pid]
					waiting = submission.channel
					delete(pendingJobIDs, p.Pid)
					if p.Ok && waiting != nil {
						step := StepIdentifier{JobId: p.JobId, StepId: p.StepId}
						pendingAllocations[step] = submission
						if submission.step {
							pendingAcceptAcks[step] = submission
							outbox = append(outbox, stepAcceptAckRequest(step))
						}
					}
				case protos.StreamCtldReply_STEP_META_REPLY:
					p := reply.GetPayloadStepMetaReply()
					waiting = pendingMetadata[p.CattachPid]
					delete(pendingMetadata, p.CattachPid)
				case protos.StreamCtldReply_JOB_RES_ALLOC_REPLY, protos.StreamCtldReply_JOB_CANCEL_REQUEST, protos.StreamCtldReply_JOB_COMPLETION_ACK_REPLY:
					var step StepIdentifier
					switch reply.Type {
					case protos.StreamCtldReply_JOB_RES_ALLOC_REPLY:
						p := reply.GetPayloadJobResAllocReply()
						step = StepIdentifier{JobId: p.JobId, StepId: p.StepId}
					case protos.StreamCtldReply_JOB_CANCEL_REQUEST:
						p := reply.GetPayloadJobCancelRequest()
						step = StepIdentifier{JobId: p.JobId, StepId: p.StepId}
					case protos.StreamCtldReply_JOB_COMPLETION_ACK_REPLY:
						p := reply.GetPayloadJobCompletionAck()
						step = StepIdentifier{JobId: p.JobId, StepId: p.StepId}
					}
					waiting = pendingAllocations[step].channel
					delete(pendingAllocations, step)
					// Ctld replays allocations on reconnect because a successful
					// stream write is not a delivery acknowledgement. Established
					// or cancelled sessions must not receive a second allocation.
					if reply.Type == protos.StreamCtldReply_JOB_RES_ALLOC_REPLY && waiting == nil {
						continue
					}
				}
				if waiting != nil {
					deliverCtldReply(waiting, reply)
					continue
				}
				// Established sessions keep their routes across registrations.
				if request := dispatchCtldReply(reply); request != nil {
					enqueueRequest(request)
				}
			}

		case WaitAllFrontEnd:
			log.Trace("[Cfored<->Ctld] Enter WAIT_ALL_FRONT_END state.")
			gVars.ctldConnected.Store(false)
			// Only process shutdown reaches this state. Handlers observe globalCtx,
			// release their own maps/I/O channels, and then decrement the counter.
			stopWriter()
			waitFrontEnds()
			state = GracefulExit

		case GracefulExit:
			if stream == nil || stream.Context().Err() != nil {
				return
			}
			request := &protos.StreamCforedRequest{
				Type: protos.StreamCforedRequest_CFORED_GRACEFUL_EXIT,
				Payload: &protos.StreamCforedRequest_PayloadGracefulExitReq{
					PayloadGracefulExitReq: &protos.StreamCforedRequest_GracefulExitReq{CforedName: gVars.hostName},
				},
			}
			if err := stream.Send(request); err != nil {
				log.Errorf("[Cfored<->Ctld] Failed to notify CraneCtld of shutdown: %s", err)
				return
			}
			for reply := range client.ctldReplyChannel {
				if reply == nil || reply.Type == protos.StreamCtldReply_CFORED_GRACEFUL_EXIT_ACK {
					return
				}
				// Other session replies may already be queued ahead of the exit ACK.
			}
		}
	}
}
