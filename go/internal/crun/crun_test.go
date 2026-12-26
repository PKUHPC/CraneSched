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
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"github.com/PKUHPC/CraneSched/go/internal/util"
	"github.com/spf13/cobra"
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
		{name: "cli-zero", args: []string{"--gres=gpu:0"}, want: empty},
		{name: "none-does-not-clear-other-option", args: []string{"--gres=none", "--gpus-per-node=2080ti:3"}, want: gpu},
		{name: "zero-does-not-conflict-with-alias", args: []string{"--gres=gpu:0", "--gpus-per-node=2080ti:3"}, want: gpu},
		{name: "empty-cli-gres", args: []string{"--gres="}, wantErr: "invalid --gres value \"\""},
		{name: "empty-cli-gpu", args: []string{"--gpus-per-node="}, wantErr: "invalid --gpus-per-node value \"\""},
		{name: "duplicate-gpu", args: []string{"--gres=gpu:1", "--gpus-per-node=2080ti:3"}, wantErr: "GPU requested both through --gres and a GPU option"},
		{name: "shard-conflict", args: []string{"--gres=shard:1", "--gpus-per-node=2080ti:3"}, wantErr: "gpu and shard cannot be requested together"},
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
