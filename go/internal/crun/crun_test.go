/**
 * Copyright (c) 2026 Peking University and Peking University
 * Changsha Institute for Computing and Digital Economy
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of the
 * License, or (at your option) any later version.
 */

package crun

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"github.com/PKUHPC/CraneSched/go/internal/util"
	"github.com/spf13/cobra"
	"golang.org/x/sys/unix"
	"google.golang.org/protobuf/proto"
)

func TestCrunGresRequestSources(t *testing.T) {
	empty := &protos.GresMap{NameGresMap: map[string]*protos.GresCount{}}
	fpga := &protos.GresMap{NameGresMap: map[string]*protos.GresCount{
		"fpga": {Total: 2},
	}}
	gpu := &protos.GresMap{NameGresMap: map[string]*protos.GresCount{
		"gpu": {Total: 3, Specified: map[string]uint64{"2080ti": 3}},
	}}
	fpgaGPU := &protos.GresMap{NameGresMap: map[string]*protos.GresCount{
		"fpga": {Total: 2},
		"gpu":  {Total: 3, Specified: map[string]uint64{"2080ti": 3}},
	}}
	for _, tc := range []struct {
		name    string
		args    []string
		want    *protos.GresMap
		wantErr string
	}{
		{name: "omitted"},
		{name: "gres", args: []string{"--gres=fpga:2"}, want: fpga},
		{name: "gpu", args: []string{"--gpus-per-node=2080ti:3"}, want: gpu},
		{name: "combined", args: []string{"--gres=fpga:2", "--gpus-per-node=2080ti:3"}, want: fpgaGPU},
		{
			name: "last-cli-options-override-invalid",
			args: []string{"--gres=gpu:1,shard:1", "--gres=fpga:2", "--gpus-per-node=invalid", "--gpus-per-node=2080ti:3"},
			want: fpgaGPU,
		},
		{name: "last-cli-gres-none", args: []string{"--gres=shard:9", "--gres", "none"}, want: empty},
		{name: "empty-cli-gres", args: []string{"--gres="}, wantErr: "invalid --gres value \"\""},
		{name: "empty-cli-gpu", args: []string{"--gpus-per-node="}, wantErr: "invalid --gpus-per-node value \"\""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmd := &cobra.Command{}
			cmd.Flags().String("gres", "", "")
			cmd.Flags().String("gpus-per-node", "", "")
			if err := cmd.ParseFlags(tc.args); err != nil {
				t.Fatal(err)
			}
			got, err := gresRequestFromCommand(cmd)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("resources=%v error=%v, want error containing %q", got, err, tc.wantErr)
				}
				return
			}
			if err != nil || (got == nil) != (tc.want == nil) || !proto.Equal(got, tc.want) {
				t.Fatalf("resources=%v error=%v, want %v", got, err, tc.want)
			}
		})
	}
}

func TestMainCrunRejectsInvalidSignal(t *testing.T) {
	oldSignal := FlagSignal
	t.Cleanup(func() { FlagSignal = oldSignal })

	for _, tt := range []struct {
		input string
		why   string
	}{
		{"", "empty signal"},
		{"R:USR1@65536", "invalid signal time"},
		{"B:USR1@1", "B: is only supported for batch submissions"},
	} {
		t.Run(tt.input, func(t *testing.T) {
			cmd := &cobra.Command{}
			cmd.Flags().StringVar(&FlagSignal, "signal", "", "")
			if err := cmd.ParseFlags([]string{"--signal=" + tt.input}); err != nil {
				t.Fatal(err)
			}
			err := MainCrun(cmd, []string{"true"})
			argErr, ok := errors.AsType[*util.CraneError](err)
			if !ok || argErr.Code != util.ErrorCmdArg || !strings.Contains(argErr.Message, "--signal: "+tt.why) {
				t.Fatalf("got %v, want a --signal argument error containing %q", err, tt.why)
			}
		})
	}
}

type stdinTestStream struct {
	requests chan *protos.StreamCrunRequest
}

func (s *stdinTestStream) Send(request *protos.StreamCrunRequest) error {
	s.requests <- request
	return nil
}

func testInputFile(t *testing.T, data []byte) *os.File {
	t.Helper()
	path := filepath.Join(t.TempDir(), "input")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { file.Close() })
	return file
}

func testInputPipe(t *testing.T) (*os.File, *os.File) {
	t.Helper()
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { reader.Close(); writer.Close() })
	return reader, writer
}

func testInputForwarder(t *testing.T, input *os.File) (*StateMachineOfCrun, <-chan struct{}, *stdinTestStream) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	stream := &stdinTestStream{requests: make(chan *protos.StreamCrunRequest, 8)}
	sender := newCrunStreamSender(ctx, stream)
	machine := &StateMachineOfCrun{
		stdinFd:            int(input.Fd()),
		stopReadCtx:        ctx,
		stopStepCb:         cancel,
		chanInputFromLocal: make(chan []byte, 2),
		sender:             sender,
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		machine.forwardLocalRequests(nil)
	}()
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		machine.StdinReaderRoutine()
	}()
	t.Cleanup(func() {
		cancel()
		for _, finished := range []<-chan struct{}{readerDone, done} {
			select {
			case <-finished:
			case <-time.After(time.Second):
				t.Error("stdin goroutine did not stop")
			}
		}
		sender.Close()
	})
	return machine, done, stream
}

func waitStdinRequest(t *testing.T, requests <-chan *protos.StreamCrunRequest, eof bool) *protos.StreamCrunRequest {
	t.Helper()
	select {
	case request := <-requests:
		input := request.GetPayloadTaskIoForwardReq()
		if request.Type != protos.StreamCrunRequest_TASK_IO_FORWARD || input == nil || input.Eof != eof {
			t.Fatalf("stdin EOF=%t, got request %v", eof, request)
		}
		return request
	case <-time.After(time.Second):
		t.Fatalf("no stdin request with EOF=%t", eof)
		return nil
	}
}

func TestCrunStdinFileAndPipeEOF(t *testing.T) {
	payload := bytes.Repeat([]byte("stdin data\n"), 512)
	t.Run("regular file at current offset", func(t *testing.T) {
		file := testInputFile(t, append([]byte("skip"), payload...))
		if _, err := file.Seek(4, 0); err != nil {
			t.Fatal(err)
		}
		_, done, stream := testInputForwarder(t, file)
		assertForwardedInput(t, stream.requests, done, payload, false, nil)
	})

	t.Run("pipe data before EOF", func(t *testing.T) {
		for _, closeAfterRead := range []bool{false, true} {
			name := "writer closes after write"
			if closeAfterRead {
				name = "writer closes after read"
			}
			t.Run(name, func(t *testing.T) {
				reader, writer := testInputPipe(t)
				if _, err := writer.Write(payload); err != nil {
					t.Fatal(err)
				}
				if !closeAfterRead {
					if err := writer.Close(); err != nil {
						t.Fatal(err)
					}
				}
				_, done, stream := testInputForwarder(t, reader)
				assertForwardedInput(t, stream.requests, done, payload, closeAfterRead, func() {
					if err := writer.Close(); err != nil {
						t.Fatal(err)
					}
				})
			})
		}
	})
}

func assertForwardedInput(t *testing.T, requests <-chan *protos.StreamCrunRequest, done <-chan struct{},
	want []byte, closeAfterRead bool, closeWriter func()) {
	t.Helper()
	var got []byte
	writerClosed := false
	deadline := time.NewTimer(time.Second)
	defer deadline.Stop()
	for {
		select {
		case request := <-requests:
			input := request.GetPayloadTaskIoForwardReq()
			if request.Type != protos.StreamCrunRequest_TASK_IO_FORWARD || input == nil {
				t.Fatalf("unexpected request %v", request)
			}
			if input.Eof {
				if !bytes.Equal(got, want) {
					t.Fatalf("forwarded %d bytes, want %d", len(got), len(want))
				}
				select {
				case <-done:
				case <-deadline.C:
					t.Fatal("forwarder did not exit after stdin EOF")
				}
				return
			}
			got = append(got, input.Msg...)
			if closeAfterRead && !writerClosed && len(got) > 0 {
				closeWriter()
				writerClosed = true
			}
		case <-deadline.C:
			t.Fatal("timed out waiting for stdin EOF")
		}
	}
}

func TestCrunStdinReaderStopsOnCancellation(t *testing.T) {
	reader, writer := testInputPipe(t)
	ctx, cancel := context.WithCancel(context.Background())
	machine := &StateMachineOfCrun{stdinFd: int(reader.Fd()), stopReadCtx: ctx, chanInputFromLocal: make(chan []byte)}
	done := make(chan struct{})
	go func() {
		defer close(done)
		machine.StdinReaderRoutine()
	}()
	if _, err := writer.Write([]byte("first\n")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-machine.chanInputFromLocal:
	case <-time.After(time.Second):
		t.Fatal("reader did not forward input")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("reader did not stop after cancellation")
	}
	if _, ok := <-machine.chanInputFromLocal; ok {
		t.Fatal("reader did not close its input channel")
	}
}

func TestCrunX11ForwardingContinuesAfterStdinEOF(t *testing.T) {
	t.Run("nil EOF message", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		stream := &stdinTestStream{requests: make(chan *protos.StreamCrunRequest, 2)}
		sender := newCrunStreamSender(ctx, stream)
		machine := &StateMachineOfCrun{
			stopReadCtx: ctx, stopStepCb: cancel, sender: sender,
			chanInputFromLocal: make(chan []byte),
			X11SessionMgr:      NewX11SessionMgr(&protos.X11Meta{}, &ctx),
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			machine.forwardLocalRequests(nil)
		}()
		t.Cleanup(func() {
			cancel()
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Error("forwarder did not stop after cancellation")
			}
			sender.Close()
		})

		machine.chanInputFromLocal <- []byte("input")
		if input := waitStdinRequest(t, stream.requests, false).GetPayloadTaskIoForwardReq(); string(input.Msg) != "input" {
			t.Fatalf("forwarded stdin = %q", input.Msg)
		}
		machine.chanInputFromLocal <- nil
		waitStdinRequest(t, stream.requests, true)
		request := &protos.StreamCrunRequest{
			Type: protos.StreamCrunRequest_STEP_X11_FORWARD,
			Payload: &protos.StreamCrunRequest_PayloadStepX11ForwardReq{
				PayloadStepX11ForwardReq: &protos.StreamCrunRequest_StepX11ForwardReq{
					CranedId: "node1", Msg: []byte("X11 request"),
				},
			},
		}
		machine.X11SessionMgr.X11RequestChan <- request
		select {
		case got := <-stream.requests:
			if got != request {
				t.Fatalf("forwarded request = %v, want X11 request %v", got, request)
			}
		case <-done:
			t.Fatal("X11 forwarding stopped after stdin EOF")
		case <-time.After(time.Second):
			t.Fatal("X11 request was not forwarded")
		}
		cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("forwarder did not stop after cancellation")
		}
	})

	t.Run("without X11 EOF ends forwarding", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		stream := &stdinTestStream{requests: make(chan *protos.StreamCrunRequest, 2)}
		sender := newCrunStreamSender(ctx, stream)
		machine := &StateMachineOfCrun{
			stopReadCtx: ctx, stopStepCb: cancel, sender: sender,
			chanInputFromLocal: make(chan []byte),
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			machine.forwardLocalRequests(nil)
		}()
		t.Cleanup(sender.Close)
		machine.chanInputFromLocal <- nil
		waitStdinRequest(t, stream.requests, true)
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("forwarder did not exit after EOF without X11")
		}
	})
}

func TestApplyStepCompletionAckPropagatesRuntimeFailure(t *testing.T) {
	completed := protos.JobStatus_Completed
	failed := protos.JobStatus_Failed
	timedOut := protos.JobStatus_ExceedTimeLimit
	oom := protos.JobStatus_OutOfMemory
	deadline := protos.JobStatus_Deadline
	cancelled := protos.JobStatus_Cancelled
	zeroCode := uint32(0)
	mpiErr := uint32(331)

	t.Run("normal completed step exits 0", func(t *testing.T) {
		m := &StateMachineOfCrun{}
		m.applyStepCompletionAck(&protos.StreamCrunReply_StepCompletionAckReply{
			Ok:       true,
			Status:   &completed,
			ExitCode: &zeroCode,
		})
		if err := m.resultError(); err != nil {
			t.Fatalf("resultError() = %v, want nil", err)
		}
	})

	t.Run("runtime failed overrides zero task exit", func(t *testing.T) {
		m := &StateMachineOfCrun{}
		m.applyStepCompletionAck(&protos.StreamCrunReply_StepCompletionAckReply{
			Ok:       true,
			Status:   &failed,
			ExitCode: &mpiErr,
		})
		var craneErr *util.CraneError
		if err := m.resultError(); !errors.As(err, &craneErr) || craneErr.Code != util.ErrorBackend {
			t.Fatalf("resultError() = %v, want CraneError(%d)", err, util.ErrorBackend)
		}
	})

	for _, tc := range []struct {
		name   string
		status *protos.JobStatus
	}{
		{"exceed_time_limit", &timedOut},
		{"out_of_memory", &oom},
		{"deadline", &deadline},
		{"cancelled", &cancelled},
	} {
		t.Run("termination "+tc.name+" preserves clean zero main-task exit", func(t *testing.T) {
			m := &StateMachineOfCrun{}
			m.applyStepCompletionAck(&protos.StreamCrunReply_StepCompletionAckReply{
				Ok:       true,
				Status:   tc.status,
				ExitCode: &zeroCode,
			})
			if err := m.resultError(); err != nil {
				t.Fatalf("resultError() = %v, want nil", err)
			}
		})
	}

	t.Run("preserves non-zero task exit code on failed step", func(t *testing.T) {
		m := &StateMachineOfCrun{taskExitCode: 42}
		m.applyStepCompletionAck(&protos.StreamCrunReply_StepCompletionAckReply{
			Ok:       true,
			Status:   &failed,
			ExitCode: &mpiErr,
		})
		var cmdErr *util.CommandExitError
		if err := m.resultError(); !errors.As(err, &cmdErr) || cmdErr.Code != 42 {
			t.Fatalf("resultError() = %v, want CommandExitError(42)", err)
		}
	})

	t.Run("ack ok false sets backend error", func(t *testing.T) {
		m := &StateMachineOfCrun{}
		m.applyStepCompletionAck(&protos.StreamCrunReply_StepCompletionAckReply{Ok: false})
		var craneErr *util.CraneError
		if err := m.resultError(); !errors.As(err, &craneErr) || craneErr.Code != util.ErrorBackend {
			t.Fatalf("resultError() = %v, want CraneError(%d)", err, util.ErrorBackend)
		}
	})
}

func openTestPty(t *testing.T) (*os.File, *os.File) {
	t.Helper()
	master, err := os.OpenFile("/dev/ptmx", os.O_RDWR, 0)
	if err != nil {
		t.Skipf("unable to open /dev/ptmx: %v", err)
	}
	t.Cleanup(func() { master.Close() })

	ptyNum, err := unix.IoctlGetInt(int(master.Fd()), unix.TIOCGPTN)
	if err != nil {
		t.Fatalf("TIOCGPTN: %v", err)
	}
	if err := unix.IoctlSetPointerInt(int(master.Fd()), unix.TIOCSPTLCK, 0); err != nil {
		t.Fatalf("TIOCSPTLCK: %v", err)
	}
	slave, err := os.OpenFile(fmt.Sprintf("/dev/pts/%d", ptyNum), os.O_RDWR|unix.O_NOCTTY, 0)
	if err != nil {
		t.Fatalf("open /dev/pts/%d: %v", ptyNum, err)
	}
	t.Cleanup(func() { slave.Close() })
	return master, slave
}

func newTestWaitAckMachine() *StateMachineOfCrun {
	m := &StateMachineOfCrun{
		state: WaitAck,
		sigs:  make(chan os.Signal, 2),
		cforedReplyReceiver: &CforedReplyReceiver{
			replyChannel: make(chan ReplyReceiveItem, 128),
		},
	}
	m.initIOForwarding()
	return m
}

func TestStateWaitAckInterruptAndSignals(t *testing.T) {
	t.Cleanup(func() { signal.Reset(syscall.SIGTTOU, syscall.SIGTTIN) })

	t.Run("drains stale SIGINT on entry and exits on fresh SIGINT without epilog", func(t *testing.T) {
		epilogMarker := filepath.Join(t.TempDir(), "epilog-ran")
		epilogScript := filepath.Join(t.TempDir(), "epilog.sh")
		if err := os.WriteFile(epilogScript, []byte("#!/bin/sh\ntouch '"+epilogMarker+"'\n"), 0700); err != nil {
			t.Fatal(err)
		}

		m := newTestWaitAckMachine()
		m.job = &protos.JobToCtld{
			Payload: &protos.JobToCtld_InteractiveMeta{
				InteractiveMeta: &protos.InteractiveJobAdditionalMeta{},
			},
		}
		m.inputFlag = FlagIOForwardNONE
		m.jobLifecycleHook.CrunEpilog = epilogScript
		// Start forwardingSigHandlerRoutine to confirm stopInputForWaitAck joins it
		// before draining stale signals and selecting on m.sigs.
		m.startInputForwarding()

		// A stale SIGINT queued before WaitAck (e.g. rapid Ctrl-C during cancel)
		// must be drained on entry rather than aborting a healthy WaitAck.
		m.sigs <- syscall.SIGINT
		m.cforedReplyReceiver.replyChannel <- ReplyReceiveItem{
			reply: &protos.StreamCrunReply{
				Type: protos.StreamCrunReply_STEP_CANCEL_REQUEST,
			},
		}
		m.StateWaitAck()
		if m.state != WaitAck || m.err != util.ErrorSuccess {
			t.Fatalf("after stale SIGINT: state=%v err=%v, want WaitAck/ErrorSuccess", m.state, m.err)
		}

		// A fresh SIGINT arriving while in WaitAck exits immediately and skips epilog.
		m.sigs <- syscall.SIGINT
		m.StateWaitAck()

		if m.state != End {
			t.Fatalf("state = %v, want End", m.state)
		}
		if m.err != util.ErrorNetwork {
			t.Fatalf("err = %v, want ErrorNetwork", m.err)
		}
		if _, err := os.Stat(epilogMarker); !os.IsNotExist(err) {
			t.Fatalf("epilog should not run when WaitAck is interrupted by SIGINT")
		}
	})

	t.Run("drains stale SIGINT without signal handler and completes on ACK", func(t *testing.T) {
		m := newTestWaitAckMachine()
		m.sigs <- syscall.SIGINT
		m.cforedReplyReceiver.replyChannel <- ReplyReceiveItem{
			reply: &protos.StreamCrunReply{
				Type: protos.StreamCrunReply_STEP_COMPLETION_ACK_REPLY,
				Payload: &protos.StreamCrunReply_PayloadStepCompletionAckReply{
					PayloadStepCompletionAckReply: &protos.StreamCrunReply_StepCompletionAckReply{Ok: true},
				},
			},
		}
		m.StateWaitAck()
		if m.state != End || m.err != util.ErrorSuccess {
			t.Fatalf("after stale SIGINT + ACK: state=%v err=%v, want End/ErrorSuccess", m.state, m.err)
		}
	})

	t.Run("ignores SIGTTOU and completes on ACK", func(t *testing.T) {
		m := newTestWaitAckMachine()
		m.stopInputForWaitAck()
		m.sigs <- syscall.SIGTTOU
		m.StateWaitAck()
		if m.state != WaitAck {
			t.Fatalf("state after SIGTTOU = %v, want WaitAck", m.state)
		}

		m.cforedReplyReceiver.replyChannel <- ReplyReceiveItem{
			reply: &protos.StreamCrunReply{
				Type: protos.StreamCrunReply_STEP_COMPLETION_ACK_REPLY,
				Payload: &protos.StreamCrunReply_PayloadStepCompletionAckReply{
					PayloadStepCompletionAckReply: &protos.StreamCrunReply_StepCompletionAckReply{Ok: true},
				},
			},
		}
		m.StateWaitAck()
		if m.state != End || m.err != util.ErrorSuccess {
			t.Fatalf("after ACK: state=%v err=%v, want End/ErrorSuccess", m.state, m.err)
		}
	})
}

func TestStateWaitAckDuplicateCancelAndUnstartedOutput(t *testing.T) {
	t.Run("drops unstarted output and late X11 without blocking on inputWg", func(t *testing.T) {
		m := newTestWaitAckMachine()
		m.X11SessionMgr = NewX11SessionMgr(&protos.X11Meta{EnableForwarding: true}, &m.stopReadCtx)
		m.startInputRoutine(m.X11SessionMgr.SessionMgrRoutine)
		t.Cleanup(func() {
			m.stopReadCb()
			m.inputWg.Wait()
		})

		// Simulate another stalled inputWg routine (such as a blocked X11 session)
		// to verify WaitAck does not block on inputWg.Wait().
		m.inputWg.Add(1)
		defer m.inputWg.Done()

		// Send >20 stdout, >20 stderr, >64 X11, and duplicate STEP_CANCEL_REQUEST
		// without starting output writer goroutines.
		for i := 0; i < 25; i++ {
			m.cforedReplyReceiver.replyChannel <- ReplyReceiveItem{
				reply: &protos.StreamCrunReply{
					Type: protos.StreamCrunReply_TASK_IO_FORWARD,
					Payload: &protos.StreamCrunReply_PayloadTaskIoForwardReply{
						PayloadTaskIoForwardReply: &protos.StreamCrunReply_TaskIOForwardReply{Msg: []byte("out\n")},
					},
				},
			}
			m.cforedReplyReceiver.replyChannel <- ReplyReceiveItem{
				reply: &protos.StreamCrunReply{
					Type: protos.StreamCrunReply_TASK_ERR_OUTPUT_FORWARD,
					Payload: &protos.StreamCrunReply_PayloadTaskIoErrOutputForwardReply{
						PayloadTaskIoErrOutputForwardReply: &protos.StreamCrunReply_TaskIOErrOutputForwardReply{Msg: []byte("err\n")},
					},
				},
			}
		}
		for i := 0; i < 70; i++ {
			m.cforedReplyReceiver.replyChannel <- ReplyReceiveItem{
				reply: &protos.StreamCrunReply{
					Type: protos.StreamCrunReply_STEP_X11_FORWARD,
					Payload: &protos.StreamCrunReply_PayloadStepX11ForwardReply{
						PayloadStepX11ForwardReply: &protos.StreamCrunReply_StepX11ForwardReply{Msg: []byte("x11")},
					},
				},
			}
		}
		m.cforedReplyReceiver.replyChannel <- ReplyReceiveItem{
			reply: &protos.StreamCrunReply{
				Type: protos.StreamCrunReply_STEP_CANCEL_REQUEST,
			},
		}
		m.cforedReplyReceiver.replyChannel <- ReplyReceiveItem{
			reply: &protos.StreamCrunReply{
				Type: protos.StreamCrunReply_STEP_COMPLETION_ACK_REPLY,
				Payload: &protos.StreamCrunReply_PayloadStepCompletionAckReply{
					PayloadStepCompletionAckReply: &protos.StreamCrunReply_StepCompletionAckReply{Ok: true},
				},
			},
		}

		done := make(chan struct{})
		go func() {
			defer close(done)
			for m.state == WaitAck {
				m.StateWaitAck()
			}
		}()

		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("StateWaitAck blocked on unstarted output/X11/inputWg or failed on duplicate cancel")
		}
		if m.state != End || m.err != util.ErrorSuccess {
			t.Fatalf("final state=%v err=%v, want End/ErrorSuccess", m.state, m.err)
		}
	})

	t.Run("forwards trailing stdout and stderr while waiting for ACK", func(t *testing.T) {
		m := newTestWaitAckMachine()
		m.outputForwardingStarted = true

		m.cforedReplyReceiver.replyChannel <- ReplyReceiveItem{
			reply: &protos.StreamCrunReply{
				Type: protos.StreamCrunReply_TASK_IO_FORWARD,
				Payload: &protos.StreamCrunReply_PayloadTaskIoForwardReply{
					PayloadTaskIoForwardReply: &protos.StreamCrunReply_TaskIOForwardReply{Msg: []byte("trailing-out\n")},
				},
			},
		}
		m.cforedReplyReceiver.replyChannel <- ReplyReceiveItem{
			reply: &protos.StreamCrunReply{
				Type: protos.StreamCrunReply_TASK_ERR_OUTPUT_FORWARD,
				Payload: &protos.StreamCrunReply_PayloadTaskIoErrOutputForwardReply{
					PayloadTaskIoErrOutputForwardReply: &protos.StreamCrunReply_TaskIOErrOutputForwardReply{Msg: []byte("trailing-err\n")},
				},
			},
		}
		m.cforedReplyReceiver.replyChannel <- ReplyReceiveItem{
			reply: &protos.StreamCrunReply{
				Type: protos.StreamCrunReply_STEP_COMPLETION_ACK_REPLY,
				Payload: &protos.StreamCrunReply_PayloadStepCompletionAckReply{
					PayloadStepCompletionAckReply: &protos.StreamCrunReply_StepCompletionAckReply{Ok: true},
				},
			},
		}

		for m.state == WaitAck {
			m.StateWaitAck()
		}

		if m.state != End || m.err != util.ErrorSuccess {
			t.Fatalf("final state=%v err=%v, want End/ErrorSuccess", m.state, m.err)
		}
		if m.stopWriteCtx.Err() != nil {
			t.Fatalf("stopWriteCtx was cancelled during WaitAck: %v", m.stopWriteCtx.Err())
		}
		if got := string(<-m.chanOutputFromRemote); got != "trailing-out\n" {
			t.Fatalf("stdout = %q, want %q", got, "trailing-out\n")
		}
		if got := string(<-m.chanErrOutputFromRemote); got != "trailing-err\n" {
			t.Fatalf("stderr = %q, want %q", got, "trailing-err\n")
		}
	})
}

func TestStateWaitAckRestoresPtyTerminalAndAcceptsCtrlC(t *testing.T) {
	if os.Getenv("CRUN_TEST_PTY_WAITACK_HELPER") == "1" {
		FlagPty = true

		m := &StateMachineOfCrun{}
		m.Init(&protos.JobToCtld{
			Payload: &protos.JobToCtld_InteractiveMeta{
				InteractiveMeta: &protos.InteractiveJobAdditionalMeta{},
			},
		}, nil)

		m.state = WaitAck
		m.inputFlag = "0"
		m.ntasksTotal = 1
		m.cforedReplyReceiver = &CforedReplyReceiver{
			replyChannel: make(chan ReplyReceiveItem, 1),
		}
		if err := m.configureTerminal(); err != nil {
			fmt.Fprintf(os.Stderr, "configureTerminal failed: %v\n", err)
			m.Close()
			os.Exit(11)
		}
		m.startInputForwarding()
		m.startInputRoutine(m.forwardTerminalResize)

		rawTermios, err := unix.IoctlGetTermios(int(os.Stdin.Fd()), unix.TCGETS)
		if err != nil || rawTermios.Lflag&unix.ISIG != 0 {
			fmt.Fprintf(os.Stderr, "expected ISIG cleared in raw mode: err=%v lflag=%#x\n", err, rawTermios.Lflag)
			m.Close()
			os.Exit(12)
		}

		// Enter StateWaitAck: it must stop forwardingSigHandlerRoutine and restore
		// ISIG immediately while waiting.
		done := make(chan struct{})
		go func() {
			defer close(done)
			m.StateWaitAck()
		}()

		// Wait until WaitAck has restored ISIG, then signal parent via stdout.
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			cur, err := unix.IoctlGetTermios(int(os.Stdin.Fd()), unix.TCGETS)
			if err == nil && cur.Lflag&unix.ISIG != 0 {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		cur, err := unix.IoctlGetTermios(int(os.Stdin.Fd()), unix.TCGETS)
		if err != nil || cur.Lflag&unix.ISIG == 0 {
			fmt.Fprintf(os.Stderr, "expected ISIG restored during WaitAck: err=%v lflag=%#x\n", err, cur.Lflag)
			m.Close()
			os.Exit(13)
		}
		fmt.Fprintln(os.Stdout, "WAITACK_READY")

		select {
		case <-done:
		case <-time.After(3 * time.Second):
			fmt.Fprintln(os.Stderr, "timed out waiting for PTY Ctrl-C SIGINT in WaitAck")
			m.Close()
			os.Exit(14)
		}
		if m.state != End || m.err != util.ErrorNetwork {
			fmt.Fprintf(os.Stderr, "unexpected final state=%v err=%v\n", m.state, m.err)
			m.Close()
			os.Exit(15)
		}
		m.Close()
		os.Exit(0)
	}

	master, slave := openTestPty(t)
	readyR, readyW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer readyR.Close()

	var stderr bytes.Buffer
	cmd := exec.Command(os.Args[0], "-test.run=^TestStateWaitAckRestoresPtyTerminalAndAcceptsCtrlC$")
	cmd.Env = append(os.Environ(), "CRUN_TEST_PTY_WAITACK_HELPER=1")
	cmd.Stdin = slave
	cmd.Stdout = readyW
	cmd.Stderr = &stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Setsid:  true,
		Setctty: true,
		Ctty:    0,
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start helper: %v", err)
	}
	readyW.Close()

	readyCh := make(chan string, 1)
	go func() {
		buf := make([]byte, 64)
		n, _ := readyR.Read(buf)
		readyCh <- strings.TrimSpace(string(buf[:n]))
	}()

	select {
	case msg := <-readyCh:
		if msg != "WAITACK_READY" {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			t.Fatalf("helper ready message = %q, stderr=%q", msg, stderr.String())
		}
	case <-time.After(3 * time.Second):
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatalf("helper did not reach WaitAck ready state, stderr=%q", stderr.String())
	}

	// Send literal Ctrl-C (0x03) over the PTY master. Because WaitAck restored
	// the controlling terminal out of raw mode (ISIG=1), the kernel delivers
	// SIGINT to the child process.
	if _, err := master.Write([]byte{0x03}); err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatalf("write Ctrl-C to PTY master: %v", err)
	}

	if err := cmd.Wait(); err != nil {
		t.Fatalf("helper failed: %v, stderr=%q", err, stderr.String())
	}
	if !strings.Contains(stderr.String(), "Interrupted while waiting for completion acknowledgement") {
		t.Fatalf("stderr = %q, want WaitAck interrupt notice", stderr.String())
	}
}
