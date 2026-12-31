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

package crun

import (
	"errors"
	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"github.com/PKUHPC/CraneSched/go/internal/util"
	"os/exec"
	"os/user"
	"path/filepath"
	"regexp"
	"strconv"

	"github.com/spf13/cobra"

	"golang.org/x/sys/unix"
	"golang.org/x/term"

	"bufio"
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	log "github.com/sirupsen/logrus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"gopkg.in/yaml.v3"
)

type StateOfCrun int

const (
	ConnectCfored StateOfCrun = 0
	ReqJobId      StateOfCrun = 1
	WaitRes       StateOfCrun = 2
	WaitForward   StateOfCrun = 3
	Forwarding    StateOfCrun = 4
	JobKilling    StateOfCrun = 5
	WaitAck       StateOfCrun = 6
	End           StateOfCrun = 7
)

const (
	FlagIOForwardALL  string = "all"
	FlagIOForwardNONE string = "none"

	MpiTypePmix string = "pmix"
	MpiTypePmi2 string = "pmi2"
)

type GlobalVariables struct {
	globalCtx       context.Context
	globalCtxCancel context.CancelFunc

	connectionBroken atomic.Bool
}

var gVars GlobalVariables

type ReplyReceiveItem struct {
	reply *protos.StreamCrunReply
	err   error
}

type StateMachineOfCrun struct {
	job    *protos.JobToCtld
	step   *protos.StepToCtld
	jobId  uint32 // This field will be set after ReqJobId state
	stepId uint32 // This field will be set after ReqJobId state

	cranedId      []string
	cranedTaskMap map[string][]uint32 // craned to task ids map
	ntasksTotal   uint32

	exec ExecutionSettings

	state            StateOfCrun
	err              util.ExitCode // Hold the final Crane error of the state machine if any
	errMsg           string        // Optional diagnostic for non-exiting callers
	localIOErr       atomic.Bool   // Whether a local output writer failed to open/write/flush/close
	taskExitCode     util.ExitCode // Hold the exit status reported by the user task
	taskExitSignaled bool          // Whether taskExitCode came from a signal termination
	closed           bool

	// Hold grpc resources and will be freed in Close.
	conn   *grpc.ClientConn
	client protos.CraneForeDClient
	stream grpc.BidiStreamingClient[protos.StreamCrunRequest, protos.StreamCrunReply]
	sender *crunStreamSender

	sigs               chan os.Signal
	cancelRequested    atomic.Bool
	savedTerminalState *term.State
	savedStdinFlags    int
	terminalConfigured bool
	stdinFd            int
	stdinFlagsSaved    bool

	cforedReplyReceiver *CforedReplyReceiver

	// I/O forwarding spans resource allocation through completion acknowledgement.
	stopStepCtx context.Context
	stopStepCb  context.CancelFunc
	//stop step will stop reading from local stdin/file/x11
	stopReadCtx             context.Context
	stopReadCb              context.CancelFunc
	stopWriteCtx            context.Context
	stopWriteCb             context.CancelFunc
	inputWg                 sync.WaitGroup
	writerWg                sync.WaitGroup
	outputForwardingStarted bool
	chanInputFromLocal      chan []byte
	chanOutputFromRemote    chan []byte
	chanErrOutputFromRemote chan []byte
	X11SessionMgr           *X11SessionMgr
	jobLifecycleHook        JobLifecycleHook
}
type CforedReplyReceiver struct {
	stream        protos.CraneForeD_CrunStreamClient
	replyChannel  chan ReplyReceiveItem
	expectedClose atomic.Bool
}

type JobLifecycleHook struct {
	CrunProlog          string
	CrunEpilog          string
	PrologTimeout       uint64
	EpilogTimeout       uint64
	PrologEpilogTimeout uint64
}

type RunCommandArgs struct {
	Program    string
	Args       []string
	Envs       map[string]string
	TimeoutSec uint64
}

func (r *CforedReplyReceiver) GetReplyChannel() chan ReplyReceiveItem {
	return r.replyChannel
}

func (r *CforedReplyReceiver) StartReplyReceiveRoutine(stream protos.CraneForeD_CrunStreamClient) {
	r.stream = stream
	r.replyChannel = make(chan ReplyReceiveItem, 8)
	go r.ReplyReceiveRoutine()
}

func (r *CforedReplyReceiver) MarkExpectedClose() {
	r.expectedClose.Store(true)
}

func (r *CforedReplyReceiver) ReplyReceiveRoutine() {
	for {
		cforedReply, err := r.stream.Recv()
		if err == nil && cforedReply.Type == protos.StreamCrunReply_STEP_COMPLETION_ACK_REPLY {
			r.MarkExpectedClose()
		}
		r.replyChannel <- ReplyReceiveItem{
			reply: cforedReply,
			err:   err,
		}
		if err != nil {
			if err != io.EOF && !r.expectedClose.Load() {
				log.Errorf("Failed to receive CforedReply: %s. "+
					"Connection to Cfored is broken. "+
					"ReplyReceiveRoutine is exiting...", err)
			}
			break
		}
	}
}

func (m *StateMachineOfCrun) Init(job *protos.JobToCtld, step *protos.StepToCtld) {
	m.job = job
	m.step = step
	m.state = ConnectCfored
	m.err = util.ErrorSuccess
	m.taskExitCode = 0
	m.initIOForwarding()

	m.sigs = make(chan os.Signal, 2)
	signal.Notify(m.sigs, syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP, syscall.SIGTTOU)
}

func (m *StateMachineOfCrun) Close() {
	if m.closed {
		return
	}
	m.closed = true
	if m.stopReadCb != nil {
		m.stopReadCb()
	}
	m.inputWg.Wait()
	if m.stopWriteCb != nil {
		m.stopWriteCb()
	}
	m.writerWg.Wait()

	if m.terminalConfigured {
		if err := term.Restore(int(os.Stdin.Fd()), m.savedTerminalState); err != nil {
			log.Errorf("Failed to restore stdin terminal state: %s", err)
		}
		if _, err := unix.FcntlInt(os.Stdin.Fd(), unix.F_SETFL, m.savedStdinFlags); err != nil {
			log.Errorf("Failed to restore stdin flags: %s", err)
		}
		m.terminalConfigured = false
	}

	if m.cforedReplyReceiver != nil {
		m.cforedReplyReceiver.MarkExpectedClose()
	}
	if gVars.globalCtxCancel != nil {
		gVars.globalCtxCancel()
	}
	if m.conn != nil {
		err := m.conn.Close()
		if err != nil {
			log.Errorf("Failed to close grpc conn: %s", err)
		}
	}
	if m.sender != nil {
		m.sender.Close()
	}
	signal.Stop(m.sigs)
}

func (m *StateMachineOfCrun) sendRequest(
	ctx context.Context,
	request *protos.StreamCrunRequest,
) error {
	if m.sender == nil {
		return errors.New("crun stream sender is not initialized")
	}
	return m.sender.Send(ctx, request)
}

func (m *StateMachineOfCrun) configureTerminal() error {
	if !m.exec.Pty || m.terminalConfigured {
		return nil
	}
	flags, err := unix.FcntlInt(os.Stdin.Fd(), unix.F_GETFL, 0)
	if err != nil {
		return fmt.Errorf("get stdin flags: %w", err)
	}
	state, err := term.MakeRaw(int(os.Stdin.Fd()))
	if err != nil {
		return fmt.Errorf("set stdin raw mode: %w", err)
	}
	m.savedStdinFlags = flags
	m.savedTerminalState = state
	m.terminalConfigured = true
	return nil
}

func loadCrunConfig(configFilePath string) (*util.Config, error) {
	confFile, err := os.ReadFile(configFilePath)
	if err != nil {
		return nil, fmt.Errorf("failed to read config file %s: %w", configFilePath, err)
	}
	config := &util.Config{
		Container: util.ContainerConfig{
			UserNsEnabledByDefault: util.DefaultUserNsEnabledByDefault,
		},
	}
	if err := yaml.Unmarshal(confFile, config); err != nil {
		return nil, fmt.Errorf("config syntax error in %s: %w", configFilePath, err)
	}
	if config.CraneBaseDir == "" {
		config.CraneBaseDir = util.DefaultCraneBaseDir
	}
	if config.CranedCforedSockPath == "" {
		config.CranedCforedSockPath = filepath.Join(config.CraneBaseDir, util.DefaultCforedSocketPath)
	} else {
		config.CranedCforedSockPath = filepath.Join(config.CraneBaseDir, config.CranedCforedSockPath)
	}
	if config.CraneCtldForInternalListenPort == "" {
		return nil, fmt.Errorf("CraneCtldForInternalListenPort is not set in config file %s", configFilePath)
	}
	return config, nil
}

func (m *StateMachineOfCrun) StateConnectCfored() {
	configPath := m.exec.ConfigFilePath
	if !m.exec.ConfigFilePathSet && configPath == "" {
		configPath = util.DefaultConfigPath
	}
	var config *util.Config
	if m.exec.ReturnConfigError {
		var err error
		config, err = loadCrunConfig(configPath)
		if err != nil {
			m.err = util.ErrorBackend
			m.errMsg = err.Error()
			m.state = End
			return
		}
	} else {
		config = util.ParseConfig(configPath)
	}

	var opts []grpc.DialOption
	opts = append(opts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	opts = append(opts, grpc.WithKeepaliveParams(util.ClientKeepAliveParams))
	opts = append(opts, grpc.WithConnectParams(util.ClientConnectParams))

	unixSocketPath := "unix:///" + config.CranedCforedSockPath

	var err error
	m.conn, err = grpc.NewClient(unixSocketPath, opts...)
	if err != nil {
		log.Errorf("Failed to connect to local unix socket %s: %s",
			unixSocketPath, err)

		m.err = util.ErrorBackend
		m.state = End
		return
	}
	m.jobLifecycleHook.CrunProlog = config.JobLifecycleHook.CrunProlog
	m.jobLifecycleHook.CrunEpilog = config.JobLifecycleHook.CrunEpilog
	m.jobLifecycleHook.PrologTimeout = config.JobLifecycleHook.PrologTimeout
	m.jobLifecycleHook.EpilogTimeout = config.JobLifecycleHook.EpilogTimeout
	m.jobLifecycleHook.PrologEpilogTimeout = config.JobLifecycleHook.PrologEpilogTimeout

	if m.exec.Prolog != "" {
		m.jobLifecycleHook.CrunProlog = m.exec.Prolog
	}
	if m.exec.Epilog != "" {
		m.jobLifecycleHook.CrunEpilog = m.exec.Epilog
	}

	if len(m.jobLifecycleHook.CrunProlog) > 0 {
		args := RunCommandArgs{
			Program:    m.jobLifecycleHook.CrunProlog,
			Args:       nil,
			TimeoutSec: 0,
		}
		if m.job != nil {
			args.Envs = m.job.Env
		} else {
			args.Envs = m.step.Env
		}
		if m.jobLifecycleHook.PrologTimeout > 0 {
			args.TimeoutSec = m.jobLifecycleHook.PrologTimeout
		}
		if m.jobLifecycleHook.PrologEpilogTimeout > 0 {
			args.TimeoutSec = m.jobLifecycleHook.PrologEpilogTimeout
		}
		ExitCode := m.RunCommand(args)
		if ExitCode != 0 {
			log.Errorf("Prolog '%s' failed (exit code %d).", m.jobLifecycleHook.CrunProlog, ExitCode)
			m.err = util.ErrorBackend
			m.state = End
			return
		}
		log.Tracef("Prolog '%s' finished successfully.", m.jobLifecycleHook.CrunProlog)
	}

	m.client = protos.NewCraneForeDClient(m.conn)

	log.Trace("Sending Job Req to Cfored")
	m.stream, err = m.client.CrunStream(gVars.globalCtx)
	if err != nil {
		log.Errorf("Failed to create CrunStream: %s.", err)
		m.err = util.ErrorNetwork
		m.state = End
		return
	}
	m.sender = newCrunStreamSender(gVars.globalCtx, m.stream)

	m.cforedReplyReceiver = new(CforedReplyReceiver)
	m.cforedReplyReceiver.StartReplyReceiveRoutine(m.stream)
	var request *protos.StreamCrunRequest
	if m.job != nil {
		request = &protos.StreamCrunRequest{
			Type: protos.StreamCrunRequest_JOB_REQUEST,
			Payload: &protos.StreamCrunRequest_PayloadJobReq{
				PayloadJobReq: &protos.StreamCrunRequest_JobReq{
					Job:     m.job,
					CrunPid: int32(os.Getpid()),
				},
			},
		}
	} else {
		request = &protos.StreamCrunRequest{
			Type: protos.StreamCrunRequest_STEP_REQUEST,
			Payload: &protos.StreamCrunRequest_PayloadStepReq{
				PayloadStepReq: &protos.StreamCrunRequest_StepReq{
					Step:    m.step,
					CrunPid: int32(os.Getpid()),
				},
			},
		}
	}

	if err := m.sendRequest(gVars.globalCtx, request); err != nil {
		log.Errorf("Failed to send Request to CrunStream: %s. "+
			"Connection to Crun is broken", err)
		gVars.connectionBroken.Store(true)

		m.state = End
		m.err = util.ErrorNetwork
		return
	}

	m.state = ReqJobId
}

func (m *StateMachineOfCrun) StateReqJobId() {
	log.Trace("Waiting JobId")
	select {
	case item := <-m.cforedReplyReceiver.GetReplyChannel():
		cforedReply, err := item.reply, item.err

		if err != nil {
			switch err {
			case io.EOF:
				fallthrough
			default:
				log.Errorf("Connection to Cfored broken when requesting "+
					"job id: %s. Exiting...", err)
				gVars.connectionBroken.Store(true)
				m.state = End
				m.err = util.ErrorNetwork
				return
			}
		}

		if cforedReply.Type != protos.StreamCrunReply_STEP_ID_REPLY {
			log.Errorln("Expect type JOB_ID_REPLY")
			m.state = End
			m.err = util.ErrorBackend
			return
		}
		payload := cforedReply.GetPayloadStepIdReply()

		if payload.Ok {
			m.jobId = payload.JobId
			m.stepId = payload.StepId
			if m.exec.SuppressProgress {
				if m.step == nil {
					log.Debugf("Job id allocated: %d, waiting resources.", m.jobId)
				} else {
					log.Debugf("Job %d step %d allocated, waiting resources.", m.jobId, m.stepId)
				}
			} else if !m.exec.Quiet {
				if m.step == nil {
					fmt.Printf("Job id allocated: %d, waiting resources.\n", m.jobId)
				} else {
					fmt.Printf("Job %d step %d allocated, waiting resources.\n", m.jobId, m.stepId)
				}
			}
			if m.cancelRequested.Load() {
				m.state = JobKilling
			} else {
				m.state = WaitRes
			}
		} else {
			if m.step == nil {
				_, _ = fmt.Fprintf(os.Stderr, "Failed to allocate job id: %s\n", payload.FailureReason)
			} else {
				_, _ = fmt.Fprintf(os.Stderr, "Failed to allocate step id: %s\n", payload.FailureReason)
			}
			m.state = End
			m.err = util.ErrorBackend
			return
		}
	case sig := <-m.sigs:
		switch sig {
		case syscall.SIGINT:
			log.Tracef("SIGINT Received. Not allowed to cancel job when ReqJobId")
		case syscall.SIGTERM, syscall.SIGHUP:
			log.Debugf("%s received while requesting job id; will cancel once allocated.", sig)
			m.cancelRequested.Store(true)
		default:
			log.Tracef("Unhandled sig %s", sig.String())
		}
	}
}

func (m *StateMachineOfCrun) StateWaitRes() {
	log.Trace("Waiting Res Alloc")
	select {
	case item := <-m.cforedReplyReceiver.GetReplyChannel():
		cforedReply, err := item.reply, item.err

		if err != nil { // Failure Edge
			switch err {
			case io.EOF:
				fallthrough
			default:
				log.Errorf("Connection to Cfored broken when waiting "+
					"resource allocated: %s. Exiting...", err)
				gVars.connectionBroken.Store(true)
				m.state = End
				m.err = util.ErrorNetwork
				return
			}
		}

		switch cforedReply.Type {
		case protos.StreamCrunReply_STEP_RES_ALLOC_REPLY:
			cforedPayload := cforedReply.GetPayloadStepAllocReply()
			Ok := cforedPayload.Ok

			if Ok {
				if m.exec.SuppressProgress {
					log.Debugf("Allocated nodes: %s", cforedPayload.AllocatedCranedRegex)
				} else if !m.exec.Quiet {
					nodeLabel := "craned nodes"
					if util.IsSlurmOutputMode() {
						nodeLabel = "nodes"
					}
					fmt.Printf("Allocated %s: %s\n", nodeLabel, cforedPayload.AllocatedCranedRegex)
				}
				m.cranedId = cforedPayload.CranedIds
				m.cranedTaskMap = make(map[string][]uint32)
				for craned, tasks := range cforedPayload.CranedTaskMap {
					m.cranedTaskMap[craned] = tasks.TaskIds
				}
				m.ntasksTotal = cforedPayload.NtasksTotal

				m.state = WaitForward
			} else {
				log.Errorln("Failed to allocate job resource. Exiting...")
				m.state = End
				m.err = util.ErrorBackend
				return
			}
		case protos.StreamCrunReply_STEP_CANCEL_REQUEST:
			log.Tracef("Received Job Cancel Request when wait res")
			m.state = JobKilling
		}

	case sig := <-m.sigs:
		switch sig {
		case syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP:
			log.Debugf("%s received while waiting for resources. Cancelling the job...", sig)
			m.cancelRequested.Store(true)
			m.state = JobKilling
		default:
			log.Tracef("Ignored signal %s in WaitRes", sig.String())
		}
	}
}

func (m *StateMachineOfCrun) StateWaitForward() {
	select {
	case item := <-m.cforedReplyReceiver.GetReplyChannel():
		cforedReply, err := item.reply, item.err
		if err != nil { // Failure Edge
			switch err {
			case io.EOF:
				fallthrough
			default:
				log.Errorf("Connection to Cfored broken when waiting for forwarding user i/o "+
					"%s. Exiting...", err)
				gVars.connectionBroken.Store(true)
				m.state = End
				m.err = util.ErrorNetwork
				return
			}
		}
		switch cforedReply.Type {
		case protos.StreamCrunReply_TASK_IO_FORWARD_READY:
			cforedPayload := cforedReply.GetPayloadTaskIoForwardReadyReply()
			Ok := cforedPayload.Ok
			if Ok {
				if m.exec.SuppressProgress {
					log.Debug("Job io forward ready, waiting input.")
				} else if !m.exec.Quiet {
					fmt.Println("Job io forward ready, waiting input.")
				}
				m.state = Forwarding
				return
			} else {
				log.Errorln("Failed to wait for job io forward ready. Exiting...")
				m.state = End
				m.err = util.ErrorBackend
				return
			}
		case protos.StreamCrunReply_STEP_CANCEL_REQUEST:
			m.startOutputForwarding()
			m.state = JobKilling
		case protos.StreamCrunReply_STEP_COMPLETION_ACK_REPLY:
			// Job launch failed !
			if m.exec.SuppressProgress {
				fmt.Fprintln(os.Stderr, "srun: error: Job failed")
			} else {
				fmt.Println("Job failed ")
			}
			m.state = End
			m.err = util.ErrorBackend
			return
		default:
			log.Errorf("Received unhandeled msg type %s", cforedReply.Type.String())
			m.startOutputForwarding()
			m.state = JobKilling
		}

	case sig := <-m.sigs:
		switch sig {
		case syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP:
			log.Debugf("%s received while waiting for I/O forwarding. Cancelling the job...", sig)
			m.cancelRequested.Store(true)
			m.startOutputForwarding()
			m.state = JobKilling
		default:
			log.Tracef("Ignored signal %s in WaitForward", sig.String())
		}
	}
}

func (m *StateMachineOfCrun) StateForwarding() {
	var request *protos.StreamCrunRequest
	var taskIdWithInput *uint32

	if err := m.configureTerminal(); err != nil {
		log.Errorf("Failed to initialize local terminal: %s; killing", err)
		m.state = JobKilling
		m.err = util.ErrorSystem
		return
	}

	m.startInputForwarding()
	m.startOutputForwarding()

	parsedId, err := strconv.ParseUint(m.exec.Input, 10, 32)
	if err == nil {
		if parsedId < uint64(m.ntasksTotal) {
			taskIdWithInput = new(uint32)
			*taskIdWithInput = uint32(parsedId)
		} else {
			log.Tracef("The task id %d specified in --input is out of range [0, %d), "+
				"consider it a file path, input is broadcasted.", parsedId, m.ntasksTotal)
		}
	}

	m.startInputRoutine(func() { m.forwardLocalRequests(taskIdWithInput) })
	if m.exec.Pty {
		m.startInputRoutine(m.forwardTerminalResize)
	}

	for m.state == Forwarding {
		select {
		case <-m.stopStepCtx.Done():
			if m.cancelRequested.Load() {
				m.state = JobKilling
				break
			}
			request = &protos.StreamCrunRequest{
				Type: protos.StreamCrunRequest_STEP_COMPLETION_REQUEST,
				Payload: &protos.StreamCrunRequest_PayloadStepCompleteReq{
					PayloadStepCompleteReq: &protos.StreamCrunRequest_StepCompleteReq{
						Status: protos.JobStatus_Completed,
					},
				},
			}

			log.Debug("Sending JOB_COMPLETION_REQUEST with COMPLETED state...")
			if err := m.sendRequest(gVars.globalCtx, request); err != nil {
				log.Errorf("The connection to Cfored was broken: %s. "+
					"Exiting...", err)
				gVars.connectionBroken.Store(true)
				m.state = JobKilling
				m.err = util.ErrorNetwork
			} else {
				m.state = WaitAck
			}

		case item := <-m.cforedReplyReceiver.replyChannel:
			cforedReply, err := item.reply, item.err
			if err != nil {
				switch err {
				case io.EOF:
					fallthrough
				default:
					log.Errorf("The connection to Cfored was broken: %s. "+
						"Killing job...", err)
					gVars.connectionBroken.Store(true)
					m.err = util.ErrorNetwork
					m.state = JobKilling
				}
			} else {
				switch cforedReply.Type {
				case protos.StreamCrunReply_TASK_IO_FORWARD:
					select {
					case m.chanOutputFromRemote <- cforedReply.GetPayloadTaskIoForwardReply().Msg:
					case <-m.stopWriteCtx.Done():
					}
				case protos.StreamCrunReply_TASK_ERR_OUTPUT_FORWARD:
					select {
					case m.chanErrOutputFromRemote <- cforedReply.GetPayloadTaskIoErrOutputForwardReply().Msg:
					case <-m.stopWriteCtx.Done():
					}

				case protos.StreamCrunReply_STEP_X11_CONN:
					fallthrough
				case protos.StreamCrunReply_STEP_X11_FORWARD:
					fallthrough
				case protos.StreamCrunReply_STEP_X11_EOF:
					if m.X11SessionMgr != nil {
						m.X11SessionMgr.X11ReplyChan <- cforedReply
					} else {
						log.Warningf("Received %s but X11 forwarding is not enabled, ignoring.",
							cforedReply.Type.String())
					}

				case protos.StreamCrunReply_TASK_EXIT_STATUS:
					m.handleTaskExitStatus(cforedReply.GetPayloadTaskExitStatusReply())

				case protos.StreamCrunReply_STEP_CANCEL_REQUEST:
					m.stopStepCb()
					log.Trace("Received JOB_CANCEL_REQUEST")
					m.state = JobKilling

				case protos.StreamCrunReply_STEP_COMPLETION_ACK_REPLY:
					m.applyStepCompletionAck(cforedReply.GetPayloadStepCompletionAckReply())
					m.cforedReplyReceiver.MarkExpectedClose()
					m.state = End
				}
			}
		}
	}

}

func (m *StateMachineOfCrun) forwardLocalRequests(taskIdWithInput *uint32) {
	stdinInput := m.chanInputFromLocal
	var x11Requests <-chan *protos.StreamCrunRequest
	if m.X11SessionMgr != nil {
		x11Requests = m.X11SessionMgr.X11RequestChan
	}

	for stdinInput != nil || x11Requests != nil {
		select {
		case <-m.stopReadCtx.Done():
			return
		case msg, ok := <-stdinInput:
			eof := !ok || msg == nil
			request := &protos.StreamCrunRequest{
				Type: protos.StreamCrunRequest_TASK_IO_FORWARD,
				Payload: &protos.StreamCrunRequest_PayloadTaskIoForwardReq{
					PayloadTaskIoForwardReq: &protos.StreamCrunRequest_TaskIOForwardReq{
						Msg:    msg,
						Eof:    eof,
						TaskId: taskIdWithInput,
					},
				},
			}
			if err := m.sendRequest(m.stopReadCtx, request); err != nil {
				if m.stopReadCtx.Err() == nil {
					log.Errorf("Failed to send task input to Cfored: %s", err)
					gVars.connectionBroken.Store(true)
					m.stopStepCb()
				}
				return
			}
			if eof {
				// Stdin EOF must not stop independent X11 traffic. Disable this
				// input after its EOF has been sent, leaving X11 active until
				// the step ends or forwarding is cancelled.
				stdinInput = nil
			}
		case request := <-x11Requests:
			if err := m.sendRequest(m.stopReadCtx, request); err != nil {
				if m.stopReadCtx.Err() == nil {
					log.Errorf("Failed to send X11 input to Cfored: %s", err)
					gVars.connectionBroken.Store(true)
					m.stopStepCb()
				}
				return
			}
		}
	}
}

func (m *StateMachineOfCrun) forwardTerminalResize() {
	resizeSignals := make(chan os.Signal, 1)
	signal.Notify(resizeSignals, syscall.SIGWINCH)
	defer signal.Stop(resizeSignals)

	var previousRows, previousColumns uint32
	var interactiveMeta *protos.InteractiveJobAdditionalMeta
	if m.job != nil {
		interactiveMeta = m.job.GetInteractiveMeta()
	} else {
		interactiveMeta = m.step.GetInteractiveMeta()
	}
	if initialSize := interactiveMeta.GetTerminalSize(); initialSize != nil {
		previousRows = initialSize.GetRows()
		previousColumns = initialSize.GetColumns()
	}

	for {
		select {
		case <-m.stopReadCtx.Done():
			return
		case <-resizeSignals:
			// A one-element signal channel already coalesces bursts. Drain any signal
			// queued while GetSize was running before publishing the newest size.
			select {
			case <-resizeSignals:
			default:
			}
			columns, rows, err := term.GetSize(int(os.Stdin.Fd()))
			if err != nil {
				log.Warningf("Failed to read resized terminal dimensions: %s", err)
				continue
			}
			if !validTerminalSize(rows, columns) {
				log.Warningf("Ignoring invalid resized terminal dimensions %dx%d", rows, columns)
				continue
			}
			if uint32(rows) == previousRows && uint32(columns) == previousColumns {
				continue
			}

			request := &protos.StreamCrunRequest{
				Type: protos.StreamCrunRequest_TERMINAL_RESIZE,
				Payload: &protos.StreamCrunRequest_PayloadTerminalResizeReq{
					PayloadTerminalResizeReq: &protos.StreamCrunRequest_TerminalResizeReq{
						TerminalSize: &protos.TerminalSize{
							Rows:    uint32(rows),
							Columns: uint32(columns),
						},
						TaskId: 0,
					},
				},
			}
			if err := m.sendRequest(m.stopReadCtx, request); err != nil {
				if m.stopReadCtx.Err() == nil {
					log.Errorf("Failed to send terminal resize to Cfored: %s", err)
					gVars.connectionBroken.Store(true)
					m.stopStepCb()
				}
				return
			}
			previousRows, previousColumns = uint32(rows), uint32(columns)
		}
	}
}

func validTerminalSize(rows, columns int) bool {
	const maxTerminalDimension = int(^uint16(0))
	return rows > 0 && rows <= maxTerminalDimension &&
		columns > 0 && columns <= maxTerminalDimension
}

func (m *StateMachineOfCrun) handleTaskExitStatus(exitStatus *protos.StreamCrunReply_TaskExitStatusReply) {
	if exitStatus.ExitCode == 0 && !exitStatus.Signaled {
		return
	}
	if exitStatus.Signaled {
		fmt.Fprintf(os.Stderr, "error: task %d: Terminated\n", exitStatus.TaskId)
	} else {
		fmt.Fprintf(os.Stderr, "error: task %d: Exited with exit code %d\n",
			exitStatus.TaskId, exitStatus.ExitCode)
	}
	code := int(exitStatus.ExitCode)
	if !m.exec.SlurmExitAggregation {
		m.taskExitCode = code
		return
	}
	// Match Slurm src/srun/launch.c:391-421 and srun(1): signaled exits
	// (128+sig) take precedence over ordinary exits, and within each class
	// the highest exit status / signal number wins regardless of arrival order.
	if exitStatus.Signaled {
		if code < 128 {
			code += 128
		}
		if !m.taskExitSignaled || code > m.taskExitCode {
			m.taskExitCode = code
			m.taskExitSignaled = true
		}
		return
	}
	if !m.taskExitSignaled && code > m.taskExitCode {
		m.taskExitCode = code
	}
}

func (m *StateMachineOfCrun) applyStepCompletionAck(ack *protos.StreamCrunReply_StepCompletionAckReply) {
	if !ack.GetOk() {
		log.Errorln("Failed to notify server of job completion")
		m.err = util.ErrorBackend
		return
	}
	// Preserve the main process's zero exit code when a job ends due to
	// signal-based termination (Cancelled / ExceedTimeLimit / Deadline) whose
	// main task handled SIGTERM cleanly. Only step-level runtime failures
	// (JobStatus_Failed) override an all-zero task exit code; in Slurm exit
	// aggregation mode, confirmed OutOfMemory takes terminal precedence and
	// maps to process exit 1 (Slurm src/srun/launch.c:374, src/srun/srun.c:238).
	if ack.Status != nil {
		switch ack.GetStatus() {
		case protos.JobStatus_OutOfMemory:
			if m.exec.SlurmExitAggregation {
				fmt.Fprintln(os.Stderr, "error: Out Of Memory")
				m.taskExitCode = 1
				m.taskExitSignaled = false
				return
			}
		case protos.JobStatus_Failed:
			if m.taskExitCode == 0 {
				log.Errorf("Step ended with status %s (exit code %d).",
					ack.GetStatus().String(), ack.GetExitCode())
				m.err = util.ErrorBackend
			}
			return
		}
	}
	log.Debug("Job completed.")
}

func (m *StateMachineOfCrun) resultError() error {
	if m.err != util.ErrorSuccess {
		return &util.CraneError{Code: m.err, Message: m.errMsg}
	}
	if m.localIOErr.Load() && m.exec.FailOnLocalIOError {
		return &util.CraneError{Code: util.ErrorSystem}
	}
	if m.taskExitCode != 0 {
		return &util.CommandExitError{Code: m.taskExitCode}
	}
	return nil
}

func (m *StateMachineOfCrun) StateJobKilling() {
	request := &protos.StreamCrunRequest{
		Type: protos.StreamCrunRequest_STEP_COMPLETION_REQUEST,
		Payload: &protos.StreamCrunRequest_PayloadStepCompleteReq{
			PayloadStepCompleteReq: &protos.StreamCrunRequest_StepCompleteReq{
				Status: protos.JobStatus_Cancelled,
			},
		},
	}

	if gVars.connectionBroken.Load() {
		log.Errorf("The connection to Cfored was broken. Exiting...")
		m.err = util.ErrorNetwork
		m.state = End
		return
	}

	log.Debug("Sending JOB_COMPLETION_REQUEST with CANCELLED state...")
	if err := m.sendRequest(gVars.globalCtx, request); err != nil {
		log.Errorf("The connection to Cfored was broken: %s. Exiting...", err)
		gVars.connectionBroken.Store(true)
		m.err = util.ErrorNetwork
		m.state = End
		return
	} else {
		m.state = WaitAck
	}
}

func (m *StateMachineOfCrun) StateWaitAck() {
	log.Debug("Waiting Ctld JOB_COMPLETION_ACK_REPLY")
	item := <-m.cforedReplyReceiver.replyChannel
	cforedReply, err := item.reply, item.err

	if err != nil {
		switch err {
		case io.EOF:
			fallthrough
		default:
			log.Errorf("The connection to Cfored was broken: %s. "+
				"Exiting...", err)
			gVars.connectionBroken.Store(true)
			m.err = util.ErrorNetwork
			m.state = End
			return
		}
	}

	switch cforedReply.Type {
	case protos.StreamCrunReply_TASK_IO_FORWARD:
		if !m.outputForwardingStarted {
			return
		}
		select {
		case m.chanOutputFromRemote <- cforedReply.GetPayloadTaskIoForwardReply().Msg:
		case <-m.stopWriteCtx.Done():
		}
		return // Still in WaitAck state
	case protos.StreamCrunReply_TASK_ERR_OUTPUT_FORWARD:
		if !m.outputForwardingStarted {
			return
		}
		select {
		case m.chanErrOutputFromRemote <- cforedReply.GetPayloadTaskIoErrOutputForwardReply().Msg:
		case <-m.stopWriteCtx.Done():
		}
		return

	case protos.StreamCrunReply_STEP_X11_CONN:
		fallthrough
	case protos.StreamCrunReply_STEP_X11_FORWARD:
		fallthrough
	case protos.StreamCrunReply_STEP_X11_EOF:
		if m.X11SessionMgr != nil {
			m.X11SessionMgr.X11ReplyChan <- cforedReply
		} else {
			log.Warningf("Received %s but X11 forwarding is not enabled, ignoring.",
				cforedReply.Type.String())
		}
		return // Still in WaitAck state

	case protos.StreamCrunReply_TASK_EXIT_STATUS:
		m.handleTaskExitStatus(cforedReply.GetPayloadTaskExitStatusReply())
		return // Still in WaitAck state

	case protos.StreamCrunReply_STEP_CANCEL_REQUEST,
		protos.StreamCrunReply_STEP_RES_ALLOC_REPLY,
		protos.StreamCrunReply_TASK_IO_FORWARD_READY:
		log.Debugf("Received %s in WaitAck state, ignoring.", cforedReply.Type.String())
		return

	case protos.StreamCrunReply_STEP_COMPLETION_ACK_REPLY:
		m.applyStepCompletionAck(cforedReply.GetPayloadStepCompletionAckReply())
		m.cforedReplyReceiver.MarkExpectedClose()
		m.state = End
	default:
		log.Errorf("Unexpected message type %s in WaitAck state.", cforedReply.Type.String())
		m.err = util.ErrorBackend
		m.state = End
		return
	}

	if len(m.jobLifecycleHook.CrunEpilog) > 0 {
		args := RunCommandArgs{
			Program:    m.jobLifecycleHook.CrunEpilog,
			Args:       nil,
			TimeoutSec: 0,
		}
		if m.job != nil {
			args.Envs = m.job.Env
		} else {
			args.Envs = m.step.Env
		}
		if m.jobLifecycleHook.EpilogTimeout > 0 {
			args.TimeoutSec = m.jobLifecycleHook.EpilogTimeout
		}
		if m.jobLifecycleHook.PrologEpilogTimeout > 0 {
			args.TimeoutSec = m.jobLifecycleHook.PrologEpilogTimeout
		}
		ExitCode := m.RunCommand(args)
		if ExitCode != 0 {
			log.Errorf("Epilog '%s' failed (exit code %d).", m.jobLifecycleHook.CrunEpilog, ExitCode)
			m.err = util.ErrorBackend
			m.state = End
			return
		}
		log.Tracef("Epilog '%s' finished successfully.", m.jobLifecycleHook.CrunEpilog)
	}

	m.state = End
}

func (m *StateMachineOfCrun) Run() {
CrunStateMachineLoop:
	for {
		switch m.state {
		case ConnectCfored:
			m.StateConnectCfored()

		case ReqJobId:
			m.StateReqJobId()

		case WaitRes:
			m.StateWaitRes()

		case WaitForward:
			m.StateWaitForward()

		case Forwarding:
			m.StateForwarding()

		case JobKilling:
			m.StateJobKilling()

		case WaitAck:
			m.StateWaitAck()
		case End:
			{
				break CrunStateMachineLoop
			}
		}
	}
}

func (m *StateMachineOfCrun) forwardingSigHandlerRoutine() {
	signal.Ignore(syscall.SIGTTOU, syscall.SIGTTIN)

	lastSigint := time.Now().Add(-2 * time.Second)
loop:
	for {
		select {
		case <-m.stopReadCtx.Done():
			break loop
		case sig := <-m.sigs:
			switch sig {
			/*
				multiple sigint will cancel this job
			*/
			case syscall.SIGINT:
				log.Tracef("Recv signal: %v", sig)
				if m.exec.QuitOnInterrupt {
					m.stopStepCb()
					break loop
				}
				now := time.Now()
				if lastSigint.Add(time.Second).After(now) {
					m.cancelRequested.Store(true)
					m.stopStepCb()
					break loop
				} else {
					lastSigint = now
					if m.exec.SuppressProgress {
						fmt.Fprintln(os.Stderr, "Send interrupt once more in 1s to abort.")
					} else {
						fmt.Println("Send interrupt once more in 1s to abort.")
					}
				}

			case syscall.SIGTERM, syscall.SIGHUP:
				log.Debugf("Recv signal: %v; cancelling step.", sig)
				m.cancelRequested.Store(true)
				m.stopStepCb()
				break loop

			default:
				log.Tracef("Ignored signal: %v", sig)
			}
		}
	}
	log.Tracef("Signal processing goroutine exit.")
}

func (m *StateMachineOfCrun) writeStandardStream(dst *os.File, name string, src <-chan []byte) {
	writer := bufio.NewWriter(dst)
	writeAndFlush := func(msg []byte) bool {
		if _, err := writer.Write(msg); err != nil {
			fmt.Fprintf(os.Stderr, "Failed to write to %s: %v\n", name, err)
			return false
		}
		if err := writer.Flush(); err != nil {
			fmt.Fprintf(os.Stderr, "Failed to flush to %s: %v\n", name, err)
			return false
		}
		return true
	}

	for {
		select {
		case msg := <-src:
			if !writeAndFlush(msg) {
				if m.exec.FailOnLocalIOError {
					m.failLocalOutputWriter(src, nil)
				} else {
					m.DiscardRoutine(src, name)
				}
				return
			}
		case <-m.stopWriteCtx.Done():
			// Drain remaining messages before exiting
			for {
				select {
				case msg := <-src:
					if !writeAndFlush(msg) {
						m.localIOErr.Store(true)
						return
					}
				default:
					if err := writer.Flush(); err != nil {
						fmt.Fprintf(os.Stderr, "Failed to flush to %s: %v\n", name, err)
						m.localIOErr.Store(true)
					}
					return
				}
			}
		}
	}
}

func (m *StateMachineOfCrun) StdoutWriterRoutine() {
	log.Trace("Starting StdoutWriterRoutine")
	m.writeStandardStream(os.Stdout, "stdout", m.chanOutputFromRemote)
}

func (m *StateMachineOfCrun) StderrWriterRoutine() {
	log.Trace("Starting StderrWriterRoutine")
	m.writeStandardStream(os.Stderr, "stderr", m.chanErrOutputFromRemote)
}

func (m *StateMachineOfCrun) DiscardRoutine(src <-chan []byte, name string) {
	log.Tracef("Starting DiscardRoutine(%s)", name)
	for {
		select {
		case <-src:
		case <-m.stopWriteCtx.Done():
			return
		}
	}
}

func (m *StateMachineOfCrun) openLocalOutputFile(filePath string) (*os.File, error) {
	if dir := filepath.Dir(filePath); dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("create output dir %s: %w", dir, err)
		}
	}
	openFlags := os.O_WRONLY | os.O_CREATE | os.O_TRUNC
	if m.exec.LocalFileAppend {
		openFlags = os.O_WRONLY | os.O_CREATE | os.O_APPEND
	}
	return os.OpenFile(filePath, openFlags, 0o644)
}

func (m *StateMachineOfCrun) FileWriterRoutine(filePath string, src <-chan []byte) {
	m.CombinedFileWriterRoutine(filePath, src, nil)
}

// failLocalOutputWriter records a local output failure, cancels the step, and
// drains the output channels until stopWriteCtx is cancelled so forwarding in
// StateForwarding / StateWaitAck cannot deadlock on full channels.
func (m *StateMachineOfCrun) failLocalOutputWriter(stdoutSrc, stderrSrc <-chan []byte) {
	m.localIOErr.Store(true)
	if m.stopStepCb != nil {
		m.stopStepCb()
	}
	if m.stopWriteCtx == nil {
		return
	}
	for stdoutSrc != nil || stderrSrc != nil {
		select {
		case _, ok := <-stdoutSrc:
			if !ok {
				stdoutSrc = nil
			}
		case _, ok := <-stderrSrc:
			if !ok {
				stderrSrc = nil
			}
		case <-m.stopWriteCtx.Done():
			return
		}
	}
}

// CombinedFileWriterRoutine writes both stdout and stderr to a single open file
// handle so shared output/error paths do not race on O_TRUNC or file offsets.
func (m *StateMachineOfCrun) CombinedFileWriterRoutine(filePath string, stdoutSrc, stderrSrc <-chan []byte) {
	if filePath == "" {
		return
	}
	file, err := m.openLocalOutputFile(filePath)
	if err != nil {
		log.Errorf("Failed to open file %s: %s", filePath, err)
		m.failLocalOutputWriter(stdoutSrc, stderrSrc)
		return
	}
	defer func() {
		if err := file.Close(); err != nil {
			log.Errorf("Failed to close file %s: %s", filePath, err)
			m.localIOErr.Store(true)
		}
	}()

	writer := bufio.NewWriter(file)
	writeMessage := func(msg []byte) bool {
		if _, err := writer.Write(msg); err != nil {
			log.Errorf("Failed to write to file %s: %s", filePath, err)
			return false
		}
		if err := writer.Flush(); err != nil {
			log.Errorf("Failed to flush file %s: %s", filePath, err)
			return false
		}
		return true
	}

	for {
		select {
		case msg := <-stdoutSrc:
			if !writeMessage(msg) {
				m.failLocalOutputWriter(stdoutSrc, stderrSrc)
				return
			}
		case msg := <-stderrSrc:
			if !writeMessage(msg) {
				m.failLocalOutputWriter(stdoutSrc, stderrSrc)
				return
			}
		case <-m.stopWriteCtx.Done():
			for {
				select {
				case msg := <-stdoutSrc:
					if !writeMessage(msg) {
						m.localIOErr.Store(true)
						return
					}
				case msg := <-stderrSrc:
					if !writeMessage(msg) {
						m.localIOErr.Store(true)
						return
					}
				default:
					return
				}
			}
		}
	}
}

// failLocalInputReader records a local input failure and immediately cancels
// the step without blocking on chanInputFromLocal backpressure.
func (m *StateMachineOfCrun) failLocalInputReader() {
	m.localIOErr.Store(true)
	if m.stopStepCb != nil {
		m.stopStepCb()
	}
	if m.chanInputFromLocal != nil {
		select {
		case m.chanInputFromLocal <- nil:
		default:
		}
	}
}

func setFileNonblocking(fd int) (int, error) {
	originalFlags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFL, 0)
	if err != nil {
		return 0, err
	}
	if _, err := unix.FcntlInt(uintptr(fd), unix.F_SETFL, originalFlags|unix.O_NONBLOCK); err != nil {
		return 0, err
	}
	return originalFlags, nil
}

func restoreFileStatusFlags(fd int, flags int) error {
	_, err := unix.FcntlInt(uintptr(fd), unix.F_SETFL, flags)
	return err
}

func (m *StateMachineOfCrun) startStdinReader() {
	fd := int(os.Stdin.Fd())
	m.stdinFd = fd
	go m.StdinReaderRoutine()
}

func (m *StateMachineOfCrun) StdinReaderRoutine() {
	defer close(m.chanInputFromLocal)
	fd := m.stdinFd
	// poll supports regular files and /dev/null as well as pipes and terminals.
	// Keep a bounded wait so cancellation can stop an idle stdin reader.
	events := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
	buf := make([]byte, 4096)
	for {
		select {
		case <-m.stopReadCtx.Done():
			return
		default:
		}

		_, err := unix.Poll(events, 100)
		if err != nil {
			if errors.Is(err, syscall.EINTR) {
				log.Trace("Poll interrupted by signal, retrying")
				continue
			}
			log.Tracef("Poll: %v", err)
			return
		}
		if events[0].Revents&unix.POLLNVAL != 0 {
			log.Trace("Stdin fd is no longer valid")
			return
		}
		if events[0].Revents&(unix.POLLIN|unix.POLLHUP|unix.POLLERR) == 0 {
			continue
		}
		// HUP can arrive with unread data. Keep reading until EOF so buffered
		// bytes are forwarded before the input channel is closed.
		nr, err := syscall.Read(fd, buf)
		if err != nil {
			if errors.Is(err, syscall.EAGAIN) || errors.Is(err, syscall.EINTR) {
				continue
			}
			if errors.Is(err, syscall.EIO) && events[0].Revents&unix.POLLHUP == 0 {
				log.Trace("Read EIO.")
				continue
			}
			log.Tracef("Read stdin: %v", err)
			return
		}
		if nr == 0 {
			log.Trace("Read 0 bytes (EOF), closing channel and exiting goroutine")
			return
		}
		data := append([]byte(nil), buf[:nr]...)
		select {
		case m.chanInputFromLocal <- data:
		case <-m.stopReadCtx.Done():
			return
		}
		log.Tracef("Sent %d bytes to channel", nr)
	}
}

func (m *StateMachineOfCrun) ParseFilePattern(pattern string) (string, bool, error) {
	log.Tracef("Parsefile pattern: %s", pattern)
	if pattern == "" {
		return pattern, true, nil
	}
	var uid uint32
	var name string
	if m.job != nil {
		uid = m.job.Uid
		name = m.job.Name
	} else {
		uid = m.step.Uid
		name = m.step.Name
	}
	currentUser, err := user.LookupId(fmt.Sprintf("%d", uid))
	if err != nil {
		return pattern, true, fmt.Errorf("failed to lookup user by uid %d: %s", uid, err)
	}
	// User input two backslash , but we will only get one.
	if strings.Contains(pattern, "\\") {
		return strings.ReplaceAll(pattern, "\\", ""), true, nil
	}

	remoteReplacements := map[string]struct{}{
		//Job array's master job allocation number.
		"%A": {},
		//Job array ID (index) number.
		"%a": {},
		//short hostname
		"%N": {},
		//Node identifier relative to current job (e.g. "0" is the first node of the running job)
		"%n": {},
		// task id in step
		"%t": {},
	}

	localReplacements := map[string]string{
		"%%": "%",
		//Job array's master job allocation number.
		//"%A": "",
		//Job array ID (index) number.
		//"%a": "",
		//jobid.stepid of the running job (e.g. "128.0")
		"%J": fmt.Sprintf("%d.%d", m.jobId, m.stepId),
		// job id
		"%j": fmt.Sprintf("%d", m.jobId),
		// step id
		"%s": fmt.Sprintf("%d", m.stepId),
		//User name
		"%u": currentUser.Username,
		// Job name
		"%x": name,
	}

	re := regexp.MustCompile(`%%|%(\d*)([AajJsNntuUx])`)

	isLocalFile := true

	result := re.ReplaceAllStringFunc(pattern, func(match string) string {
		parts := re.FindStringSubmatch(match)
		if parts[0] == "%%" {
			return "%"
		}
		if len(parts) < 3 {
			return match // fallback
		}

		padding := parts[1]   // '5' in '%5j'
		specifier := parts[2] // 'j' in '%5j'

		_, foundInRemote := remoteReplacements["%"+specifier]
		if foundInRemote {
			isLocalFile = false
		}

		value, found := localReplacements["%"+specifier]
		if !found {
			return match // fallback
		}

		if specifier == "j" || specifier == "s" {
			if padding == "" {
				return value
			}
			_, err := strconv.Atoi(padding)
			if err != nil {
				return value
			}
			paddedFormat := "%0" + padding + "v"
			return fmt.Sprintf(paddedFormat, value)
		}

		return value
	})
	if !isLocalFile {
		return "", false, nil
	} else {
		return result, true, nil
	}
}

func (m *StateMachineOfCrun) FileReaderRoutine(filePattern string) {
	defer func() {
		// File input producer owns closing the input channel.
		// The forwarder goroutine must handle channel close gracefully.
		close(m.chanInputFromLocal)
	}()

	parsedFilePath, isLocalFile, err := m.ParseFilePattern(filePattern)
	if err != nil {
		log.Errorf("Failed to parse file pattern %s: %s", filePattern, err)
		m.failLocalInputReader()
		return
	}
	if !isLocalFile {
		log.Debugf("Input file is not a local file: %s", filePattern)
		if m.stopStepCb != nil {
			m.stopStepCb()
		}
		select {
		case m.chanInputFromLocal <- nil:
		default:
		}
		return
	}
	// Open with O_NONBLOCK so an unopened FIFO cannot block Close()/inputWg.Wait().
	fd, err := unix.Open(parsedFilePath, unix.O_RDONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		log.Errorf("Failed to open file %s: %s", parsedFilePath, err)
		m.failLocalInputReader()
		return
	}
	defer func() {
		if err := unix.Close(fd); err != nil {
			log.Errorf("Failed to close stdin file: %s.", err)
		}
	}()
	log.Debugf("Reading from file %s", parsedFilePath)

	events := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
	buf := make([]byte, 4096)
	for {
		select {
		case <-m.stopReadCtx.Done():
			return
		default:
		}

		_, err := unix.Poll(events, 100)
		if err != nil {
			if errors.Is(err, syscall.EINTR) {
				continue
			}
			log.Errorf("Failed to poll file %s: %v", parsedFilePath, err)
			m.failLocalInputReader()
			return
		}
		if events[0].Revents&unix.POLLNVAL != 0 {
			log.Errorf("Input file fd for %s is no longer valid", parsedFilePath)
			m.failLocalInputReader()
			return
		}
		if events[0].Revents&(unix.POLLIN|unix.POLLHUP|unix.POLLERR) == 0 {
			continue
		}

		nr, err := syscall.Read(fd, buf)
		if err != nil {
			if errors.Is(err, syscall.EAGAIN) || errors.Is(err, syscall.EINTR) {
				continue
			}
			log.Errorf("Failed to read from file %s: %v", parsedFilePath, err)
			m.failLocalInputReader()
			return
		}
		if nr == 0 {
			return
		}
		data := append([]byte(nil), buf[:nr]...)
		select {
		case m.chanInputFromLocal <- data:
		case <-m.stopReadCtx.Done():
			return
		}
	}
}

func (m *StateMachineOfCrun) initIOForwarding() {
	m.stopStepCtx, m.stopStepCb = context.WithCancel(context.Background())
	m.stopReadCtx, m.stopReadCb = context.WithCancel(m.stopStepCtx)
	// stopWriteCtx is independent of stopStepCtx: it is only cancelled after
	// Run() returns, at which point no more data will be written to the output
	// channels.  This avoids a race where stopStepCtx is cancelled inside
	// StateForwarding (e.g. by TASK_CANCEL_REQUEST) while stderr data is still
	// sitting in the channel unread.  Writer goroutines drain the channel on
	// Done and then exit, guaranteeing all forwarded output reaches the terminal.
	m.stopWriteCtx, m.stopWriteCb = context.WithCancel(context.Background())

	m.chanInputFromLocal = make(chan []byte, 100)
	m.chanOutputFromRemote = make(chan []byte, 20)
	m.chanErrOutputFromRemote = make(chan []byte, 20)
}

type outputTargetKind uint8

const (
	outputTargetStream outputTargetKind = iota
	outputTargetDiscard
	outputTargetLocalFile
	outputTargetRemoteOnly
	outputTargetError
)

type resolvedOutputTarget struct {
	kind outputTargetKind
	path string
	err  error
}

func (m *StateMachineOfCrun) classifyOutputTarget(flag string) resolvedOutputTarget {
	if strings.EqualFold(flag, FlagIOForwardALL) {
		return resolvedOutputTarget{kind: outputTargetStream}
	}
	if strings.EqualFold(flag, FlagIOForwardNONE) {
		return resolvedOutputTarget{kind: outputTargetDiscard}
	}
	if taskId, err := strconv.ParseUint(flag, 10, 32); err == nil && taskId < uint64(m.ntasksTotal) {
		return resolvedOutputTarget{kind: outputTargetStream}
	}
	parsedPath, isLocal, err := m.ParseFilePattern(flag)
	if err != nil {
		return resolvedOutputTarget{kind: outputTargetError, err: err}
	}
	if !isLocal {
		return resolvedOutputTarget{kind: outputTargetRemoteOnly}
	}
	return resolvedOutputTarget{kind: outputTargetLocalFile, path: parsedPath}
}

func (m *StateMachineOfCrun) startOutputForwarding() {
	if m.outputForwardingStarted {
		return
	}
	m.outputForwardingStarted = true
	startWriter := func(f func()) {
		m.writerWg.Add(1)
		go func() {
			defer m.writerWg.Done()
			f()
		}()
	}

	outTarget := m.classifyOutputTarget(m.exec.Output)
	errTarget := m.classifyOutputTarget(m.exec.Err)
	// Match Slurm src/srun/launch.c:1259 (!xstrcmp(ofname, efname)): share one
	// file handle when expanded output and error paths are identical strings.
	if outTarget.kind == outputTargetLocalFile && errTarget.kind == outputTargetLocalFile && outTarget.path == errTarget.path {
		log.Debugf("Combined stdout and stderr to local file %s", outTarget.path)
		startWriter(func() { m.CombinedFileWriterRoutine(outTarget.path, m.chanOutputFromRemote, m.chanErrOutputFromRemote) })
		return
	}

	dispatchSingle := func(name, flag string, target resolvedOutputTarget, ch <-chan []byte, streamWriter func()) {
		switch target.kind {
		case outputTargetStream:
			log.Debugf("%s forwarded to terminal stream", name)
			startWriter(streamWriter)
		case outputTargetDiscard:
			log.Debugf("%s discarded", name)
			startWriter(func() { m.DiscardRoutine(ch, name) })
		case outputTargetLocalFile:
			log.Debugf("Writing %s to file %s", name, target.path)
			startWriter(func() { m.FileWriterRoutine(target.path, ch) })
		case outputTargetRemoteOnly:
			log.Debugf("%s file pattern is remote-only, skip: %s", name, flag)
		case outputTargetError:
			log.Errorf("Failed to parse %s file pattern %s: %s", name, flag, target.err)
			startWriter(func() { m.failLocalOutputWriter(ch, nil) })
		}
	}

	dispatchSingle("stdout", m.exec.Output, outTarget, m.chanOutputFromRemote, m.StdoutWriterRoutine)
	dispatchSingle("stderr", m.exec.Err, errTarget, m.chanErrOutputFromRemote, m.StderrWriterRoutine)
}

func (m *StateMachineOfCrun) startInputForwarding() {
	go m.forwardingSigHandlerRoutine()
	if strings.ToLower(m.exec.Input) == FlagIOForwardALL {
		log.Debugf("Input from stdin to all tasks")
		m.startStdinReader()
	} else if strings.ToLower(m.exec.Input) == FlagIOForwardNONE {
		log.Debugf("No input forwarding")
	} else {
		taskId, err := strconv.ParseUint(m.exec.Input, 10, 32)
		if err != nil {
			log.Debugf("Input from file %s, filepath is not a number", m.exec.Input)
			m.startInputRoutine(func() { m.FileReaderRoutine(m.exec.Input) })
		} else {
			if taskId < uint64(m.ntasksTotal) {
				log.Debugf("Input from stdin to %d", taskId)
				m.startStdinReader()
			} else {
				log.Debugf("Input from file %s, num but greater than ntasksTotal %d", m.exec.Input, m.ntasksTotal)
				m.startInputRoutine(func() { m.FileReaderRoutine(m.exec.Input) })
			}
		}
	}

	var iaMeta *protos.InteractiveJobAdditionalMeta
	if m.job != nil {
		iaMeta = m.job.GetInteractiveMeta()
	} else {
		iaMeta = m.step.GetInteractiveMeta()
	}
	if iaMeta.X11 && iaMeta.GetX11Meta().EnableForwarding {
		m.X11SessionMgr = NewX11SessionMgr(iaMeta.GetX11Meta(), &m.stopReadCtx)
		m.startInputRoutine(m.X11SessionMgr.SessionMgrRoutine)
	}
}

func (m *StateMachineOfCrun) startInputRoutine(routine func()) {
	m.inputWg.Add(1)
	go func() {
		defer m.inputWg.Done()
		routine()
	}()
}

func (m *StateMachineOfCrun) RunCommand(runCommandArgs RunCommandArgs) int {
	ExitCode := 127

	ctx := context.Background()
	if runCommandArgs.TimeoutSec > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(runCommandArgs.TimeoutSec)*time.Second)
		defer cancel()
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	defer signal.Stop(sigCh)

	cmd := exec.CommandContext(ctx, runCommandArgs.Program, runCommandArgs.Args...)

	if len(runCommandArgs.Envs) > 0 {
		envs := os.Environ()
		for k, v := range runCommandArgs.Envs {
			envs = append(envs, fmt.Sprintf("%s=%s", k, v))
		}
		cmd.Env = envs
	}

	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	if err := cmd.Start(); err != nil {
		log.Errorf("Failed to start command: %v", err.Error())
		return -1
	}

	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()

	select {
	case <-ctx.Done():
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)

	case <-sigCh:
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)

	case err := <-done:
		if err != nil {
			log.Errorf("Failed to execute command: %v", err.Error())
		}
	}

	if cmd.ProcessState != nil {
		if status, ok := cmd.ProcessState.Sys().(syscall.WaitStatus); ok {
			if status.Exited() {
				ExitCode = status.ExitStatus()
			}
		}
	}

	return ExitCode
}

// shellJoinArgs serializes argv so a POSIX shell reconstructs each argument exactly.
func shellJoinArgs(args []string) string {
	quoted := make([]string, len(args))
	for i, arg := range args {
		quoted[i] = "'" + strings.ReplaceAll(arg, "'", "'\"'\"'") + "'"
	}
	return strings.Join(quoted, " ")
}

func parseCpuBinding(value string) (*protos.CpuBinding, error) {
	binding := &protos.CpuBinding{}
	modeSet, modifierSet := false, false
	for _, part := range strings.Split(value, ",") {
		switch token := strings.TrimSpace(part); token {
		case "none", "threads":
			if modeSet {
				return nil, fmt.Errorf("--cpu-bind requires exactly one mode: none or threads")
			}
			modeSet = true
			binding.Mode = protos.CpuBinding_THREADS
			if token == "none" {
				binding.Mode = protos.CpuBinding_NONE
			}
		case "quiet", "verbose":
			if modifierSet {
				return nil, fmt.Errorf("--cpu-bind accepts only one quiet or verbose modifier")
			}
			modifierSet = true
			binding.Verbose = token == "verbose"
		default:
			return nil, fmt.Errorf("unsupported --cpu-bind value %q; use none or threads, optionally with quiet or verbose", token)
		}
	}
	if !modeSet {
		return nil, fmt.Errorf("--cpu-bind requires a mode: none or threads")
	}
	return binding, nil
}

func gresRequestFromCommand(cmd *cobra.Command) (*protos.GresMap, error) {
	var gresValue, gpuValue *string
	if cmd.Flags().Changed("gres") {
		value, _ := cmd.Flags().GetString("gres")
		gresValue = &value
	}
	if cmd.Flags().Changed("gpus-per-node") {
		value, _ := cmd.Flags().GetString("gpus-per-node")
		gpuValue = &value
	}
	return util.BuildGresRequest(gresValue, gpuValue)
}

func MainCrun(cmd *cobra.Command, args []string) error {
	util.InitDiagLogger(FlagDebugLevel)

	defaultRemoteAppend := true
	opts := RunOptions{
		ExecutionSettings: ExecutionSettings{
			ConfigFilePath:    FlagConfigFilePath,
			ConfigFilePathSet: cmd.Flags().Changed("config"),
			Input:             FlagInput,
			Output:            FlagOutput,
			Err:               FlagErr,
			Pty:               FlagPty,
			Prolog:            FlagProlog,
			Epilog:            FlagEpilog,
			Quiet:             FlagQuiet,
		},
		DebugLevel:       FlagDebugLevel,
		NodesMin:         FlagNodes,
		NodesMax:         FlagNodes,
		NodesSet:         cmd.Flags().Changed(NodesOptionStr),
		CpusPerTask:      FlagCpuPerTask,
		CpusPerTaskSet:   cmd.Flags().Changed(CpuPerTaskOptionStr),
		Ntasks:           FlagNtasks,
		NtasksSet:        cmd.Flags().Changed(NtasksOptionStr),
		NtasksPerNode:    FlagNtasksPerNode,
		NtasksPerNodeSet: cmd.Flags().Changed(NtasksPerNodeOptionStr),
		Partition:        FlagPartition,
		JobName:          FlagJob,
		Account:          FlagAccount,
		Qos:              FlagQos,
		Cwd:              FlagCwd,
		Nodelist:         FlagNodelist,
		Excludes:         FlagExcludes,
		Reservation:      FlagReservation,
		GetUserEnv:       FlagGetUserEnv,
		Export:           FlagExport,
		ExternalLauncher: FlagExternalLauncher,
		InputSet:         cmd.Flags().Changed("input"),
		OutputSet:        cmd.Flags().Changed("output"),
		ErrSet:           cmd.Flags().Changed("err"),
		IoOpenModeAppend: &defaultRemoteAppend,
		X11:              FlagX11,
		X11Fwd:           FlagX11Fwd,
		ExtraAttr:        FlagExtraAttr,
		MailType:         FlagMailType,
		MailTypeSet:      cmd.Flags().Changed("mail-type") || FlagMailType != "",
		MailUser:         FlagMailUser,
		MailUserSet:      cmd.Flags().Changed("mail-user") || FlagMailUser != "",
		Comment:          FlagComment,
		Exclusive:        FlagExclusive,
		Hold:             FlagHold,
		Mpi:              FlagMpi,
		TaskProlog:       FlagTaskProlog,
		TaskEpilog:       FlagTaskEpilog,
	}

	if cmd.Flags().Changed("cpu-bind") {
		cpuBinding, err := parseCpuBinding(FlagCpuBind)
		if err != nil {
			return util.WrapCraneErr(util.ErrorCmdArg, "%v", err)
		}
		for _, flag := range []string{"distribution", "extra-node-info", "ntasks-per-core"} {
			if cmd.Flags().Changed(flag) {
				return util.NewCraneErr(util.ErrorCmdArg, "--cpu-bind is not supported with --"+flag)
			}
		}
		opts.CpuBinding = cpuBinding
	}
	if cmd.Flags().Changed("signal") {
		signals, err := util.ParseInteractiveSignalParamString(FlagSignal)
		if err != nil {
			return util.WrapCraneErr(util.ErrorCmdArg, "invalid argument: --signal: %v", err)
		}
		opts.Signals = signals
	}
	prep, err := prepareSubmissionEnv(opts, args)
	if err != nil {
		return err
	}
	jobMode := !prep.stepMode
	if opts.NodesSet && opts.NodesMin == 0 {
		return util.NewCraneErr(util.ErrorCmdArg, "Invalid argument: --nodes must be > 0")
	}
	if opts.NtasksPerNodeSet && opts.NtasksPerNode == 0 {
		return util.NewCraneErr(util.ErrorCmdArg, "Invalid argument: --ntasks-per-node must be > 0")
	}
	if opts.NtasksSet && opts.Ntasks == 0 {
		return util.NewCraneErr(util.ErrorCmdArg, "Invalid argument: --ntasks must be > 0")
	}

	if FlagTime != "" {
		seconds, err := util.ParseDurationStrToSeconds(FlagTime)
		if err != nil {
			return util.NewCraneErr(util.ErrorCmdArg, fmt.Sprintf("Invalid argument: --time value '%s'.", FlagTime))
		}
		opts.TimeLimit = &durationpb.Duration{Seconds: seconds}
	}
	if FlagMem != "" {
		memInByte, err := util.ParseMemStringAsByte(FlagMem)
		if err != nil {
			return util.NewCraneErr(util.ErrorCmdArg, fmt.Sprintf("Invalid argument: --mem value '%s'.", FlagMem))
		}
		opts.MemPerNode = &memInByte
	}
	if FlagMemPerCpu != "" {
		memInBytePerCpu, err := util.ParseMemStringAsByte(FlagMemPerCpu)
		if err != nil {
			return util.NewCraneErr(util.ErrorCmdArg, fmt.Sprintf("Invalid argument: --mem-per-cpu value '%s'.", FlagMemPerCpu))
		}
		opts.MemPerCpu = &memInBytePerCpu
	}
	gresRequest, gresErr := gresRequestFromCommand(cmd)
	if gresErr != nil {
		return util.NewCraneErr(util.ErrorCmdArg, gresErr.Error())
	}
	opts.Gres = gresRequest
	if !jobMode {
		if FlagPartition != "" {
			return util.NewCraneErr(util.ErrorCmdArg, "Invalid argument: --partition is not supported in step.")
		}
		if FlagJob != "" {
			return util.NewCraneErr(util.ErrorCmdArg, "Invalid argument: --job is not supported in step.")
		}
		if FlagQos != "" {
			return util.NewCraneErr(util.ErrorCmdArg, "Invalid argument: --qos is not supported in step.")
		}
		if FlagAccount != "" {
			return util.NewCraneErr(util.ErrorCmdArg, "Invalid argument: --account is not supported in step.")
		}
		if FlagReservation != "" {
			return util.NewCraneErr(util.ErrorCmdArg, "Invalid argument: --reservation is not supported in step.")
		}
		if FlagExclusive {
			return util.NewCraneErr(util.ErrorCmdArg, "Invalid argument: --exclusive is not supported in step.")
		}
		if FlagHold {
			return util.NewCraneErr(util.ErrorCmdArg, "Invalid argument: --hold is not supported in step.")
		}
	}
	if cmd.Flags().Changed("wckey") {
		wckey := FlagWckey
		opts.Wckey = &wckey
	}
	if FlagDependency != "" && jobMode {
		tmp := &protos.JobToCtld{}
		if err := util.SetJobDependencies(tmp, FlagDependency); err != nil {
			return util.NewCraneErr(util.ErrorCmdArg, fmt.Sprintf("Invalid argument: %s.", err))
		}
		opts.Dependencies = tmp.Dependencies
	}
	if FlagLicenses != "" {
		licCount, isLicenseOr, err := util.ParseLicensesString(FlagLicenses)
		if err != nil {
			return util.WrapCraneErr(util.ErrorCmdArg, "Invalid argument: %s.", err)
		}
		opts.Licenses = licCount
		opts.IsLicensesOr = isLicenseOr
	}
	if FlagDeadlineTime != "" {
		deadlineTime, err := util.ParseTime(FlagDeadlineTime)
		if err != nil {
			return &util.CraneError{
				Code:    util.ErrorCmdArg,
				Message: fmt.Sprintf("Invalid argument: --deadline: %s", err),
			}
		}
		opts.DeadlineTime = timestamppb.New(deadlineTime)
	}
	return runPreparedOptions(opts, args, prep)
}
