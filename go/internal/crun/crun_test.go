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
	"syscall"
	"testing"
	"time"

	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"github.com/PKUHPC/CraneSched/go/internal/util"
	log "github.com/sirupsen/logrus"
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

func TestFileWriterRoutineHonorsLocalFileAppend(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "out.log")
	if err := os.WriteFile(path, []byte("initial\n"), 0644); err != nil {
		t.Fatal(err)
	}

	writeOnce := func(appendMode bool, payload string) string {
		t.Helper()
		ctx, cancel := context.WithCancel(context.Background())
		src := make(chan []byte, 1)
		m := &StateMachineOfCrun{
			stopWriteCtx: ctx,
			exec:         ExecutionSettings{LocalFileAppend: appendMode},
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			m.FileWriterRoutine(path, src)
		}()
		src <- []byte(payload)
		cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("FileWriterRoutine did not exit")
		}
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return string(data)
	}

	if got := writeOnce(true, "appended\n"); got != "initial\nappended\n" {
		t.Fatalf("append mode content = %q, want %q", got, "initial\nappended\n")
	}
	if got := writeOnce(false, "truncated\n"); got != "truncated\n" {
		t.Fatalf("truncate mode content = %q, want %q", got, "truncated\n")
	}
}

func TestForwardingSigHandlerQuitOnInterrupt(t *testing.T) {
	stepCtx, stepCancel := context.WithCancel(context.Background())
	readCtx, readCancel := context.WithCancel(stepCtx)
	defer readCancel()

	m := &StateMachineOfCrun{
		stopStepCtx: stepCtx,
		stopStepCb:  stepCancel,
		stopReadCtx: readCtx,
		sigs:        make(chan os.Signal, 1),
		exec:        ExecutionSettings{QuitOnInterrupt: true},
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		m.forwardingSigHandlerRoutine()
	}()

	m.sigs <- syscall.SIGINT
	select {
	case <-stepCtx.Done():
	case <-time.After(time.Second):
		t.Fatal("single SIGINT did not cancel step with quitOnInterrupt=true")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("signal handler did not exit")
	}
}

func TestStartOutputForwardingSharedLocalFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "combined.log")

	ctx, cancel := context.WithCancel(context.Background())
	m := &StateMachineOfCrun{
		job:                     &protos.JobToCtld{Name: "test"},
		stopWriteCtx:            ctx,
		chanOutputFromRemote:    make(chan []byte, 4),
		chanErrOutputFromRemote: make(chan []byte, 4),
		exec: ExecutionSettings{
			Output: path,
			Err:    path,
		},
	}
	m.startOutputForwarding()
	m.chanOutputFromRemote <- []byte("stdout-line\n")
	m.chanErrOutputFromRemote <- []byte("stderr-line\n")
	cancel()
	m.writerWg.Wait()

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	got := string(data)
	if !strings.Contains(got, "stdout-line\n") || !strings.Contains(got, "stderr-line\n") {
		t.Fatalf("combined local output lost data: %q", got)
	}
}

func TestMainCrunPreservesNativeValidationOrder(t *testing.T) {
	oldTime, oldNodes, oldPty, oldX11, oldMpi := FlagTime, FlagNodes, FlagPty, FlagX11, FlagMpi
	t.Cleanup(func() {
		FlagTime = oldTime
		FlagNodes = oldNodes
		FlagPty = oldPty
		FlagX11 = oldX11
		FlagMpi = oldMpi
	})

	cmd := &cobra.Command{}
	cmd.Flags().StringVar(&FlagTime, "time", "", "")
	cmd.Flags().Uint32VarP(&FlagNodes, NodesOptionStr, "N", 0, "")
	cmd.Flags().BoolVar(&FlagPty, "pty", false, "")
	cmd.Flags().BoolVar(&FlagX11, "x11", false, "")
	cmd.Flags().StringVar(&FlagMpi, "mpi", "", "")
	if err := cmd.ParseFlags([]string{"--time=bad"}); err != nil {
		t.Fatal(err)
	}
	err := MainCrun(cmd, nil)
	argErr, ok := errors.AsType[*util.CraneError](err)
	if !ok || argErr.Code != util.ErrorCmdArg || argErr.Message != "Please specify program to run" {
		t.Fatalf("MainCrun(--time=bad, no args) = %v, want missing-program error", err)
	}

	// Native step env validation (exit 5) runs before --time parsing (exit 2).
	t.Setenv("CRANE_JOB_ID", "10")
	t.Setenv("CRANE_NTASKS", "bad")
	err = MainCrun(cmd, []string{"true"})
	fmtErr, ok := errors.AsType[*util.CraneError](err)
	if !ok || fmtErr.Code != util.ErrorInvalidFormat || !strings.Contains(fmtErr.Message, "CRANE_NTASKS") {
		t.Fatalf("MainCrun(CRANE_NTASKS=bad --time=bad) = %v, want ErrorInvalidFormat for CRANE_NTASKS", err)
	}

	// Native -N0 validation runs before --time parsing.
	if err := os.Unsetenv("CRANE_JOB_ID"); err != nil {
		t.Fatal(err)
	}
	if err := os.Unsetenv("CRANE_NTASKS"); err != nil {
		t.Fatal(err)
	}
	if err := cmd.ParseFlags([]string{"-N", "0", "--time=bad"}); err != nil {
		t.Fatal(err)
	}
	err = MainCrun(cmd, []string{"true"})
	nodeErr, ok := errors.AsType[*util.CraneError](err)
	if !ok || nodeErr.Code != util.ErrorCmdArg || !strings.Contains(nodeErr.Message, "--nodes must be > 0") {
		t.Fatalf("MainCrun(-N0 --time=bad) = %v, want --nodes must be > 0", err)
	}

	// Native PTY and X11 runtime checks (exit 6) run before --mpi validation (exit 2).
	devNull, err := os.Open(os.DevNull)
	if err != nil {
		t.Fatal(err)
	}
	origStdin := os.Stdin
	os.Stdin = devNull
	t.Cleanup(func() {
		os.Stdin = origStdin
		_ = devNull.Close()
	})
	FlagTime, FlagNodes, FlagPty, FlagX11, FlagMpi = "", 0, false, false, ""
	ptyCmd := &cobra.Command{}
	ptyCmd.Flags().BoolVar(&FlagPty, "pty", false, "")
	ptyCmd.Flags().StringVar(&FlagMpi, "mpi", "", "")
	if err := ptyCmd.ParseFlags([]string{"--pty", "--mpi=bogus"}); err != nil {
		t.Fatal(err)
	}
	err = MainCrun(ptyCmd, []string{"true"})
	if ce, ok := errors.AsType[*util.CraneError](err); !ok || ce.Code != util.ErrorSystem || !strings.Contains(ce.Message, "terminal size") {
		t.Fatalf("MainCrun(--pty --mpi=bogus on /dev/null) = %v, want ErrorSystem (terminal size)", err)
	}

	t.Setenv("DISPLAY", "")
	if err := os.Unsetenv("DISPLAY"); err != nil {
		t.Fatal(err)
	}
	FlagPty, FlagX11, FlagMpi = false, false, ""
	x11Cmd := &cobra.Command{}
	x11Cmd.Flags().BoolVar(&FlagX11, "x11", false, "")
	x11Cmd.Flags().StringVar(&FlagMpi, "mpi", "", "")
	if err := x11Cmd.ParseFlags([]string{"--x11", "--mpi=bogus"}); err != nil {
		t.Fatal(err)
	}
	err = MainCrun(x11Cmd, []string{"true"})
	if ce, ok := errors.AsType[*util.CraneError](err); !ok || ce.Code != util.ErrorSystem || !strings.Contains(ce.Message, "DISPLAY") {
		t.Fatalf("MainCrun(--x11 --mpi=bogus without DISPLAY) = %v, want ErrorSystem (DISPLAY)", err)
	}
}

func TestLoadCrunConfigErrors(t *testing.T) {
	dir := t.TempDir()
	if _, err := loadCrunConfig(filepath.Join(dir, "missing.yaml")); err == nil {
		t.Error("loadCrunConfig(missing.yaml) = nil, want error")
	}
	badPath := filepath.Join(dir, "bad.yaml")
	if err := os.WriteFile(badPath, []byte(":\n\t[broken"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadCrunConfig(badPath); err == nil {
		t.Error("loadCrunConfig(bad.yaml) = nil, want error")
	}
}

func TestHandleTaskExitStatusSlurmAggregation(t *testing.T) {
	for _, tc := range []struct {
		name      string
		slurmMode bool
		events    []*protos.StreamCrunReply_TaskExitStatusReply
		want      util.ExitCode
	}{
		{
			name:      "Slurm ordinary 17->3",
			slurmMode: true,
			events: []*protos.StreamCrunReply_TaskExitStatusReply{
				{TaskId: 0, ExitCode: 17},
				{TaskId: 1, ExitCode: 3},
			},
			want: 17,
		},
		{
			name:      "Slurm ordinary 3->17",
			slurmMode: true,
			events: []*protos.StreamCrunReply_TaskExitStatusReply{
				{TaskId: 0, ExitCode: 3},
				{TaskId: 1, ExitCode: 17},
			},
			want: 17,
		},
		{
			name:      "Slurm ordinary 200->raw sig 9",
			slurmMode: true,
			events: []*protos.StreamCrunReply_TaskExitStatusReply{
				{TaskId: 0, ExitCode: 200},
				{TaskId: 1, ExitCode: 9, Signaled: true},
			},
			want: 137,
		},
		{
			name:      "Slurm sig 137->ordinary 200",
			slurmMode: true,
			events: []*protos.StreamCrunReply_TaskExitStatusReply{
				{TaskId: 0, ExitCode: 137, Signaled: true},
				{TaskId: 1, ExitCode: 200},
			},
			want: 137,
		},
		{
			name:      "Slurm sig 143->sig 137",
			slurmMode: true,
			events: []*protos.StreamCrunReply_TaskExitStatusReply{
				{TaskId: 0, ExitCode: 143, Signaled: true},
				{TaskId: 1, ExitCode: 137, Signaled: true},
			},
			want: 143,
		},
		{
			name:      "Slurm sig 9->sig 15",
			slurmMode: true,
			events: []*protos.StreamCrunReply_TaskExitStatusReply{
				{TaskId: 0, ExitCode: 9, Signaled: true},
				{TaskId: 1, ExitCode: 15, Signaled: true},
			},
			want: 143,
		},
		{
			name:      "native crun 17->3 preserves last nonzero",
			slurmMode: false,
			events: []*protos.StreamCrunReply_TaskExitStatusReply{
				{TaskId: 0, ExitCode: 17},
				{TaskId: 1, ExitCode: 3},
			},
			want: 3,
		},
	} {
		m := &StateMachineOfCrun{exec: ExecutionSettings{SlurmExitAggregation: tc.slurmMode}}
		for _, ev := range tc.events {
			m.handleTaskExitStatus(ev)
		}
		if m.taskExitCode != tc.want {
			t.Errorf("%s = %d, want %d", tc.name, m.taskExitCode, tc.want)
		}
	}
}

func TestApplyStepCompletionAckOutOfMemory(t *testing.T) {
	oom := protos.JobStatus_OutOfMemory
	ack := &protos.StreamCrunReply_StepCompletionAckReply{Ok: true, Status: &oom}

	t.Run("standalone srun OOM overrides zero and signaled exits with exit 1", func(t *testing.T) {
		mZero := &StateMachineOfCrun{exec: ExecutionSettings{SlurmExitAggregation: true}}
		mZero.applyStepCompletionAck(ack)
		var cmdErr *util.CommandExitError
		if !errors.As(mZero.resultError(), &cmdErr) || cmdErr.Code != 1 {
			t.Fatalf("OOM after zero exit: err=%v, want CommandExitError(1)", mZero.resultError())
		}

		mSig := &StateMachineOfCrun{exec: ExecutionSettings{SlurmExitAggregation: true}}
		mSig.handleTaskExitStatus(&protos.StreamCrunReply_TaskExitStatusReply{TaskId: 0, ExitCode: 137, Signaled: true})
		mSig.applyStepCompletionAck(ack)
		if !errors.As(mSig.resultError(), &cmdErr) || cmdErr.Code != 1 {
			t.Fatalf("OOM after signal 137: err=%v, want CommandExitError(1)", mSig.resultError())
		}
	})

	t.Run("native crun preserves existing behavior on OOM completion", func(t *testing.T) {
		mZero := &StateMachineOfCrun{}
		mZero.applyStepCompletionAck(ack)
		if err := mZero.resultError(); err != nil {
			t.Fatalf("native crun OOM after zero exit: err=%v, want nil", err)
		}

		mSig := &StateMachineOfCrun{}
		mSig.handleTaskExitStatus(&protos.StreamCrunReply_TaskExitStatusReply{TaskId: 0, ExitCode: 137, Signaled: true})
		mSig.applyStepCompletionAck(ack)
		var cmdErr *util.CommandExitError
		if !errors.As(mSig.resultError(), &cmdErr) || cmdErr.Code != 137 {
			t.Fatalf("native crun OOM after signal 137: err=%v, want CommandExitError(137)", mSig.resultError())
		}
	})
}

func TestMainCrunInvalidDebugLevelLogsOnce(t *testing.T) {
	oldDebug, oldMem, oldMemPerCpu := FlagDebugLevel, FlagMem, FlagMemPerCpu
	oldOut := log.StandardLogger().Out
	oldFmt := log.StandardLogger().Formatter
	oldLevel := log.GetLevel()
	oldCaller := log.StandardLogger().ReportCaller
	t.Cleanup(func() {
		FlagDebugLevel = oldDebug
		FlagMem = oldMem
		FlagMemPerCpu = oldMemPerCpu
		log.SetOutput(oldOut)
		log.SetFormatter(oldFmt)
		log.SetLevel(oldLevel)
		log.SetReportCaller(oldCaller)
	})

	t.Setenv("CRANE_JOB_ID", "")
	if err := os.Unsetenv("CRANE_JOB_ID"); err != nil {
		t.Fatal(err)
	}

	var buf bytes.Buffer
	log.SetOutput(&buf)
	log.SetFormatter(&log.TextFormatter{})

	cmd := &cobra.Command{}
	cmd.Flags().StringVar(&FlagDebugLevel, "debug-level", "info", "")
	cmd.Flags().StringVar(&FlagMem, "mem", "", "")
	cmd.Flags().StringVar(&FlagMemPerCpu, "mem-per-cpu", "", "")
	if err := cmd.ParseFlags([]string{"--debug-level=中文", "--mem=1G", "--mem-per-cpu=1G"}); err != nil {
		t.Fatal(err)
	}
	err := MainCrun(cmd, []string{"true"})
	if argErr, ok := errors.AsType[*util.CraneError](err); !ok || argErr.Code != util.ErrorCmdArg || !strings.Contains(argErr.Message, "mutually exclusive") {
		t.Fatalf("MainCrun(--debug-level=中文 --mem=1G --mem-per-cpu=1G) = %v, want mutual-exclusion ErrorCmdArg after reaching runPreparedOptions", err)
	}
	if count := strings.Count(buf.String(), "Invalid log level 中文"); count != 1 {
		t.Fatalf("logged %d invalid debug-level warnings, want 1:\n%s", count, buf.String())
	}
}

func TestCombinedFileWriterRoutineErrorDrainsAndReportsSystemError(t *testing.T) {
	unwritableDir := t.TempDir()
	stepCtx, stepCancel := context.WithCancel(context.Background())
	writeCtx, writeCancel := context.WithCancel(context.Background())

	stdoutCh := make(chan []byte, 1)
	stderrCh := make(chan []byte, 1)
	m := &StateMachineOfCrun{
		stopStepCtx:  stepCtx,
		stopStepCb:   stepCancel,
		stopWriteCtx: writeCtx,
		stopWriteCb:  writeCancel,
		exec:         ExecutionSettings{FailOnLocalIOError: true},
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		m.CombinedFileWriterRoutine(unwritableDir, stdoutCh, stderrCh)
	}()

	select {
	case <-stepCtx.Done():
	case <-time.After(time.Second):
		t.Fatal("open error did not cancel step context")
	}

	// Send well past channel capacity on both streams to prove the failed writer drains without deadlocking.
	for i := range 32 {
		select {
		case stdoutCh <- []byte("stdout-chunk\n"):
		case <-time.After(time.Second):
			t.Fatalf("deadlocked sending stdout chunk %d after open error", i)
		}
		select {
		case stderrCh <- []byte("stderr-chunk\n"):
		case <-time.After(time.Second):
			t.Fatalf("deadlocked sending stderr chunk %d after open error", i)
		}
	}

	writeCancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("CombinedFileWriterRoutine did not exit after stopWriteCtx cancellation")
	}

	var craneErr *util.CraneError
	if err := m.resultError(); !errors.As(err, &craneErr) || craneErr.Code != util.ErrorSystem {
		t.Fatalf("resultError() = %v, want CraneError(%d)", err, util.ErrorSystem)
	}
}

func TestWriteStandardStreamErrorPolicy(t *testing.T) {
	fullDev, err := os.OpenFile("/dev/full", os.O_WRONLY, 0)
	if err != nil {
		t.Skipf("/dev/full unavailable: %v", err)
	}
	defer fullDev.Close()

	for _, tc := range []struct {
		name           string
		failOnLocalIO  bool
		wantStepCancel bool
		wantErrCode    util.ExitCode
	}{
		{
			name:           "native drain-only does not cancel step or fail result",
			failOnLocalIO:  false,
			wantStepCancel: false,
			wantErrCode:    util.ErrorSuccess,
		},
		{
			name:           "standalone srun cancels step and reports system error",
			failOnLocalIO:  true,
			wantStepCancel: true,
			wantErrCode:    util.ErrorSystem,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stepCtx, stepCancel := context.WithCancel(context.Background())
			defer stepCancel()
			writeCtx, writeCancel := context.WithCancel(context.Background())

			ch := make(chan []byte, 1)
			m := &StateMachineOfCrun{
				stopStepCtx:  stepCtx,
				stopStepCb:   stepCancel,
				stopWriteCtx: writeCtx,
				stopWriteCb:  writeCancel,
				exec:         ExecutionSettings{FailOnLocalIOError: tc.failOnLocalIO},
			}

			done := make(chan struct{})
			go func() {
				defer close(done)
				m.writeStandardStream(fullDev, "stdout", ch)
			}()

			// Send well past channel capacity so both policies must keep draining.
			for i := range 32 {
				select {
				case ch <- []byte("chunk\n"):
				case <-time.After(time.Second):
					t.Fatalf("deadlocked sending chunk %d", i)
				}
			}

			if tc.wantStepCancel {
				select {
				case <-stepCtx.Done():
				case <-time.After(time.Second):
					t.Fatal("expected step cancellation on write failure")
				}
			} else if stepCtx.Err() != nil {
				t.Fatal("native drain-only unexpectedly cancelled step context")
			}

			writeCancel()
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("writeStandardStream did not exit after stopWriteCtx cancellation")
			}

			if tc.wantErrCode == util.ErrorSuccess {
				if err := m.resultError(); err != nil {
					t.Fatalf("resultError() = %v, want nil", err)
				}
			} else {
				var craneErr *util.CraneError
				if err := m.resultError(); !errors.As(err, &craneErr) || craneErr.Code != tc.wantErrCode {
					t.Fatalf("resultError() = %v, want CraneError(%d)", err, tc.wantErrCode)
				}
			}
		})
	}
}

func TestFileReaderRoutineErrorsReportLocalIOErr(t *testing.T) {
	dir := t.TempDir()
	for _, tc := range []struct {
		name string
		path string
	}{
		{"missing file", filepath.Join(dir, "absent.in")},
		{"directory read error", dir},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stepCtx, stepCancel := context.WithCancel(context.Background())
			readCtx, readCancel := context.WithCancel(stepCtx)
			defer readCancel()

			m := &StateMachineOfCrun{
				job:                &protos.JobToCtld{Name: "test"},
				stopStepCtx:        stepCtx,
				stopStepCb:         stepCancel,
				stopReadCtx:        readCtx,
				stopReadCb:         readCancel,
				chanInputFromLocal: make(chan []byte, 4),
				exec:               ExecutionSettings{FailOnLocalIOError: true},
			}
			m.startInputRoutine(func() { m.FileReaderRoutine(tc.path) })
			m.inputWg.Wait()

			if stepCtx.Err() == nil {
				t.Fatal("input failure did not cancel step context")
			}
			var craneErr *util.CraneError
			if err := m.resultError(); !errors.As(err, &craneErr) || craneErr.Code != util.ErrorSystem {
				t.Fatalf("resultError() = %v, want CraneError(%d)", err, util.ErrorSystem)
			}
			// Native mode preserves historical exit 0 behavior when FailOnLocalIOError is false.
			m.exec.FailOnLocalIOError = false
			if err := m.resultError(); err != nil {
				t.Fatalf("native mode resultError() = %v, want nil", err)
			}
		})
	}

	t.Run("full input channel does not block step cancellation on read failure", func(t *testing.T) {
		stepCtx, stepCancel := context.WithCancel(context.Background())
		readCtx, readCancel := context.WithCancel(stepCtx)
		defer readCancel()

		ch := make(chan []byte, 1)
		ch <- []byte("buffered")
		m := &StateMachineOfCrun{
			stopStepCtx:        stepCtx,
			stopStepCb:         stepCancel,
			stopReadCtx:        readCtx,
			stopReadCb:         readCancel,
			chanInputFromLocal: ch,
			exec:               ExecutionSettings{FailOnLocalIOError: true},
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			m.failLocalInputReader()
		}()
		select {
		case <-stepCtx.Done():
		case <-time.After(time.Second):
			t.Fatal("failLocalInputReader blocked on full chanInputFromLocal before cancelling step")
		}
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("failLocalInputReader did not return promptly")
		}
	})

	t.Run("FIFO input stops promptly on cancellation (unopened and idle-open) and forwards ordinary EOF", func(t *testing.T) {
		// 1. Unopened FIFO must not block open() or inputWg.Wait() after cancellation.
		unopenedFifo := filepath.Join(dir, "unopened.fifo")
		if err := syscall.Mkfifo(unopenedFifo, 0600); err != nil {
			t.Fatal(err)
		}
		readCtx1, cancel1 := context.WithCancel(context.Background())
		m1 := &StateMachineOfCrun{
			job:                &protos.JobToCtld{Name: "test"},
			stopReadCtx:        readCtx1,
			chanInputFromLocal: make(chan []byte, 4),
		}
		m1.startInputRoutine(func() { m1.FileReaderRoutine(unopenedFifo) })
		time.Sleep(30 * time.Millisecond)
		cancel1()
		done1 := make(chan struct{})
		go func() { m1.inputWg.Wait(); close(done1) }()
		select {
		case <-done1:
		case <-time.After(time.Second):
			t.Fatal("unopened FIFO FileReaderRoutine hung after stopReadCtx cancellation")
		}

		// 2. Open-but-idle FIFO forwards marker and exits promptly when cancelled while writer stays open.
		idleFifo := filepath.Join(dir, "idle.fifo")
		if err := syscall.Mkfifo(idleFifo, 0600); err != nil {
			t.Fatal(err)
		}
		readCtx2, cancel2 := context.WithCancel(context.Background())
		m2 := &StateMachineOfCrun{
			job:                &protos.JobToCtld{Name: "test"},
			stopReadCtx:        readCtx2,
			chanInputFromLocal: make(chan []byte, 4),
		}
		m2.startInputRoutine(func() { m2.FileReaderRoutine(idleFifo) })
		writer, err := os.OpenFile(idleFifo, os.O_WRONLY, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer writer.Close()
		if _, err := writer.Write([]byte("marker\n")); err != nil {
			t.Fatal(err)
		}
		select {
		case got := <-m2.chanInputFromLocal:
			if string(got) != "marker\n" {
				t.Fatalf("idle FIFO chunk = %q, want marker\\n", got)
			}
		case <-time.After(time.Second):
			t.Fatal("idle FIFO did not forward marker")
		}
		cancel2()
		done2 := make(chan struct{})
		go func() { m2.inputWg.Wait(); close(done2) }()
		select {
		case <-done2:
		case <-time.After(time.Second):
			t.Fatal("idle open FIFO FileReaderRoutine hung after stopReadCtx cancellation")
		}

		// 3. Ordinary FIFO forwards payload and closes channel cleanly on writer EOF.
		eofFifo := filepath.Join(dir, "eof.fifo")
		if err := syscall.Mkfifo(eofFifo, 0600); err != nil {
			t.Fatal(err)
		}
		readCtx3, cancel3 := context.WithCancel(context.Background())
		defer cancel3()
		m3 := &StateMachineOfCrun{
			job:                &protos.JobToCtld{Name: "test"},
			stopReadCtx:        readCtx3,
			chanInputFromLocal: make(chan []byte, 4),
		}
		m3.startInputRoutine(func() { m3.FileReaderRoutine(eofFifo) })
		eofWriter, err := os.OpenFile(eofFifo, os.O_WRONLY, 0)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := eofWriter.Write([]byte("eof-data\n")); err != nil {
			t.Fatal(err)
		}
		if err := eofWriter.Close(); err != nil {
			t.Fatal(err)
		}
		var received []byte
		for chunk := range m3.chanInputFromLocal {
			received = append(received, chunk...)
		}
		if string(received) != "eof-data\n" {
			t.Fatalf("ordinary FIFO received %q, want eof-data\\n", received)
		}
		m3.inputWg.Wait()
	})
}

func TestCrunSignalTransitionsToJobKillingAndSendsCancelled(t *testing.T) {
	oldGlobalCtx := gVars.globalCtx
	gVars.globalCtx = context.Background()
	t.Cleanup(func() {
		gVars.globalCtx = oldGlobalCtx
		gVars.connectionBroken.Store(false)
	})

	for _, sig := range []syscall.Signal{syscall.SIGTERM, syscall.SIGHUP} {
		t.Run("StateWaitRes_"+sig.String(), func(t *testing.T) {
			m := &StateMachineOfCrun{
				state:               WaitRes,
				sigs:                make(chan os.Signal, 2),
				cforedReplyReceiver: &CforedReplyReceiver{replyChannel: make(chan ReplyReceiveItem, 1)},
			}
			m.sigs <- sig
			m.StateWaitRes()
			if m.state != JobKilling || !m.cancelRequested.Load() {
				t.Fatalf("after %s in WaitRes: state=%v cancelRequested=%v, want JobKilling/true",
					sig, m.state, m.cancelRequested.Load())
			}
		})

		t.Run("StateReqJobId_defers_until_id_allocated_"+sig.String(), func(t *testing.T) {
			oldQuiet := FlagQuiet
			FlagQuiet = true
			t.Cleanup(func() { FlagQuiet = oldQuiet })

			replyCh := make(chan ReplyReceiveItem, 1)
			m := &StateMachineOfCrun{
				state:               ReqJobId,
				sigs:                make(chan os.Signal, 2),
				cforedReplyReceiver: &CforedReplyReceiver{replyChannel: replyCh},
			}
			m.sigs <- sig
			m.StateReqJobId()
			if m.state != ReqJobId || !m.cancelRequested.Load() {
				t.Fatalf("after %s in ReqJobId: state=%v cancelRequested=%v, want ReqJobId/true",
					sig, m.state, m.cancelRequested.Load())
			}
			replyCh <- ReplyReceiveItem{
				reply: &protos.StreamCrunReply{
					Type: protos.StreamCrunReply_STEP_ID_REPLY,
					Payload: &protos.StreamCrunReply_PayloadStepIdReply{
						PayloadStepIdReply: &protos.StreamCrunReply_StepIdReply{
							Ok:     true,
							JobId:  101,
							StepId: 2,
						},
					},
				},
			}
			m.StateReqJobId()
			if m.state != JobKilling {
				t.Fatalf("after STEP_ID_REPLY with pending cancel: state=%v, want JobKilling", m.state)
			}
		})

		t.Run("Forwarding_sends_cancelled_"+sig.String(), func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			stream := &stdinTestStream{requests: make(chan *protos.StreamCrunRequest, 4)}
			sender := newCrunStreamSender(ctx, stream)
			defer sender.Close()

			m := &StateMachineOfCrun{
				step: &protos.StepToCtld{
					Payload: &protos.StepToCtld_InteractiveMeta{
						InteractiveMeta: &protos.InteractiveJobAdditionalMeta{},
					},
				},
				state:               Forwarding,
				sigs:                make(chan os.Signal, 2),
				sender:              sender,
				cforedReplyReceiver: &CforedReplyReceiver{replyChannel: make(chan ReplyReceiveItem, 1)},
				exec: ExecutionSettings{
					Input:  FlagIOForwardNONE,
					Output: FlagIOForwardNONE,
					Err:    FlagIOForwardNONE,
				},
			}
			m.initIOForwarding()
			defer func() {
				m.stopReadCb()
				m.inputWg.Wait()
				m.stopWriteCb()
				m.writerWg.Wait()
			}()

			// Drive StateForwarding directly so forwardingSigHandlerRoutine and
			// the cancelRequested -> JobKilling transition are exercised end-to-end.
			forwardingDone := make(chan struct{})
			go func() {
				defer close(forwardingDone)
				m.StateForwarding()
			}()
			m.sigs <- sig
			select {
			case <-forwardingDone:
			case <-time.After(time.Second):
				t.Fatalf("StateForwarding did not exit on %s", sig)
			}
			if !m.cancelRequested.Load() {
				t.Fatalf("cancelRequested = false after %s", sig)
			}
			if m.state != JobKilling {
				t.Fatalf("StateForwarding state = %v, want JobKilling", m.state)
			}
			m.StateJobKilling()
			if m.state != WaitAck {
				t.Fatalf("StateJobKilling state = %v, want WaitAck", m.state)
			}
			select {
			case req := <-stream.requests:
				if req.Type != protos.StreamCrunRequest_STEP_COMPLETION_REQUEST ||
					req.GetPayloadStepCompleteReq().GetStatus() != protos.JobStatus_Cancelled {
					t.Fatalf("sent request = %+v, want STEP_COMPLETION_REQUEST(Cancelled)", req)
				}
			case <-time.After(time.Second):
				t.Fatal("timed out waiting for STEP_COMPLETION_REQUEST")
			}
		})
	}

	t.Run("SIGTTOU_in_WaitRes_does_not_cancel", func(t *testing.T) {
		m := &StateMachineOfCrun{
			state:               WaitRes,
			sigs:                make(chan os.Signal, 2),
			cforedReplyReceiver: &CforedReplyReceiver{replyChannel: make(chan ReplyReceiveItem, 1)},
		}
		m.sigs <- syscall.SIGTTOU
		m.StateWaitRes()
		if m.state != WaitRes || m.cancelRequested.Load() {
			t.Fatalf("SIGTTOU in WaitRes changed state=%v cancelRequested=%v", m.state, m.cancelRequested.Load())
		}
	})
}

func TestCrunWaitAckIgnoresConcurrentStepCancelRequest(t *testing.T) {
	replyCh := make(chan ReplyReceiveItem, 4)
	m := &StateMachineOfCrun{
		state:               WaitAck,
		cforedReplyReceiver: &CforedReplyReceiver{replyChannel: replyCh},
	}
	for _, msgType := range []protos.StreamCrunReply_CforedCrunReplyType{
		protos.StreamCrunReply_STEP_CANCEL_REQUEST,
		protos.StreamCrunReply_STEP_RES_ALLOC_REPLY,
		protos.StreamCrunReply_TASK_IO_FORWARD_READY,
	} {
		replyCh <- ReplyReceiveItem{
			reply: &protos.StreamCrunReply{Type: msgType},
		}
		m.StateWaitAck()
		if m.state != WaitAck || m.err != util.ErrorSuccess {
			t.Fatalf("after %s in WaitAck: state=%v err=%v, want WaitAck/ErrorSuccess",
				msgType, m.state, m.err)
		}
	}
	cancelled := protos.JobStatus_Cancelled
	code := uint32(271)
	replyCh <- ReplyReceiveItem{
		reply: &protos.StreamCrunReply{
			Type: protos.StreamCrunReply_STEP_COMPLETION_ACK_REPLY,
			Payload: &protos.StreamCrunReply_PayloadStepCompletionAckReply{
				PayloadStepCompletionAckReply: &protos.StreamCrunReply_StepCompletionAckReply{
					Ok:       true,
					Status:   &cancelled,
					ExitCode: &code,
				},
			},
		},
	}
	m.StateWaitAck()
	if m.state != End || m.err != util.ErrorSuccess {
		t.Fatalf("state after completion ack = %v err=%v, want End/ErrorSuccess", m.state, m.err)
	}
}

func TestCrunWaitAckDiscardsOutputWhenForwardingNotStarted(t *testing.T) {
	const chunks = 25 // exceeds chanOutputFromRemote / chanErrOutputFromRemote buffer (20)
	replyCh := make(chan ReplyReceiveItem, chunks*2+1)
	m := &StateMachineOfCrun{
		state:               WaitAck,
		cforedReplyReceiver: &CforedReplyReceiver{replyChannel: replyCh},
	}
	m.initIOForwarding()
	defer func() {
		m.stopReadCb()
		m.stopWriteCb()
	}()

	for i := 0; i < chunks; i++ {
		replyCh <- ReplyReceiveItem{
			reply: &protos.StreamCrunReply{
				Type: protos.StreamCrunReply_TASK_IO_FORWARD,
				Payload: &protos.StreamCrunReply_PayloadTaskIoForwardReply{
					PayloadTaskIoForwardReply: &protos.StreamCrunReply_TaskIOForwardReply{
						Msg: []byte("stdout-chunk\n"),
					},
				},
			},
		}
		replyCh <- ReplyReceiveItem{
			reply: &protos.StreamCrunReply{
				Type: protos.StreamCrunReply_TASK_ERR_OUTPUT_FORWARD,
				Payload: &protos.StreamCrunReply_PayloadTaskIoErrOutputForwardReply{
					PayloadTaskIoErrOutputForwardReply: &protos.StreamCrunReply_TaskIOErrOutputForwardReply{
						Msg: []byte("stderr-chunk\n"),
					},
				},
			},
		}
	}
	cancelled := protos.JobStatus_Cancelled
	replyCh <- ReplyReceiveItem{
		reply: &protos.StreamCrunReply{
			Type: protos.StreamCrunReply_STEP_COMPLETION_ACK_REPLY,
			Payload: &protos.StreamCrunReply_PayloadStepCompletionAckReply{
				PayloadStepCompletionAckReply: &protos.StreamCrunReply_StepCompletionAckReply{
					Ok:     true,
					Status: &cancelled,
				},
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
	case <-time.After(time.Second):
		t.Fatal("StateWaitAck deadlocked on unread output chunks when output forwarding was never started")
	}
	if m.state != End || m.err != util.ErrorSuccess {
		t.Fatalf("final state = %v err = %v, want End/ErrorSuccess", m.state, m.err)
	}
}

func TestCrunRunCommandHandlesSIGHUP(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "started")
	m := &StateMachineOfCrun{}

	done := make(chan int, 1)
	go func() {
		done <- m.RunCommand(RunCommandArgs{
			Program: "/bin/sh",
			Args:    []string{"-c", `touch "$1"; exec sleep 30`, "_", marker},
		})
	}()

	deadline := time.Now().Add(2 * time.Second)
	for {
		if _, err := os.Stat(marker); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for RunCommand child to start")
		}
		time.Sleep(10 * time.Millisecond)
	}

	if err := syscall.Kill(os.Getpid(), syscall.SIGHUP); err != nil {
		t.Fatalf("failed to send SIGHUP: %v", err)
	}

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("RunCommand did not return promptly after SIGHUP")
	}
}
