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
	"github.com/spf13/cobra"
)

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

func TestCrunWaitForwardCancelPreservesExistingOutputFiles(t *testing.T) {
	for _, tc := range []struct {
		name    string
		trigger func(m *StateMachineOfCrun)
	}{
		{
			name: "step cancel request before forward ready",
			trigger: func(m *StateMachineOfCrun) {
				m.cforedReplyReceiver.replyChannel <- ReplyReceiveItem{
					reply: &protos.StreamCrunReply{
						Type: protos.StreamCrunReply_STEP_CANCEL_REQUEST,
					},
				}
			},
		},
		{
			name: "signal before forward ready",
			trigger: func(m *StateMachineOfCrun) {
				m.sigs <- syscall.SIGINT
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			existingOut := filepath.Join(dir, "existing.out")
			existingErr := filepath.Join(dir, "existing.err")
			if err := os.WriteFile(existingOut, []byte("keep-stdout\n"), 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(existingErr, []byte("keep-stderr\n"), 0600); err != nil {
				t.Fatal(err)
			}

			m := &StateMachineOfCrun{
				job: &protos.JobToCtld{
					Uid:  uint32(os.Getuid()),
					Name: "cancel-test",
				},
				jobId:               42,
				stepId:              0,
				ntasksTotal:         1,
				outputFlag:          existingOut,
				errorFlag:           existingErr,
				state:               WaitForward,
				sigs:                make(chan os.Signal, 1),
				cforedReplyReceiver: &CforedReplyReceiver{replyChannel: make(chan ReplyReceiveItem, 2)},
			}
			m.initIOForwarding()
			tc.trigger(m)

			m.StateWaitForward()
			if m.state != JobKilling {
				t.Fatalf("state = %v, want JobKilling", m.state)
			}
			// Simulate a late message arriving before Close drains writers.
			m.chanOutputFromRemote <- []byte("late-data\n")
			m.chanErrOutputFromRemote <- remoteErrOutput{data: []byte("late-err\n")}
			m.stopWriteCb()
			m.writerWg.Wait()

			gotOut, err := os.ReadFile(existingOut)
			if err != nil {
				t.Fatal(err)
			}
			if string(gotOut) != "keep-stdout\n" {
				t.Fatalf("stdout = %q, want %q", string(gotOut), "keep-stdout\n")
			}
			gotErr, err := os.ReadFile(existingErr)
			if err != nil {
				t.Fatal(err)
			}
			if string(gotErr) != "keep-stderr\n" {
				t.Fatalf("stderr = %q, want %q", string(gotErr), "keep-stderr\n")
			}

			// Also confirm non-existent directories are not created on pre-ready cancel.
			missingDir := filepath.Join(dir, "never_created_dir")
			m2 := &StateMachineOfCrun{
				job: &protos.JobToCtld{
					Uid:  uint32(os.Getuid()),
					Name: "cancel-dir-test",
				},
				jobId:               43,
				stepId:              0,
				ntasksTotal:         1,
				outputFlag:          filepath.Join(missingDir, "out.log"),
				errorFlag:           filepath.Join(missingDir, "err.log"),
				state:               WaitForward,
				sigs:                make(chan os.Signal, 1),
				cforedReplyReceiver: &CforedReplyReceiver{replyChannel: make(chan ReplyReceiveItem, 2)},
			}
			m2.initIOForwarding()
			tc.trigger(m2)
			m2.StateWaitForward()
			m2.stopWriteCb()
			m2.writerWg.Wait()

			if _, err := os.Stat(missingDir); !os.IsNotExist(err) {
				t.Fatalf("expected %s not to exist, stat err = %v", missingDir, err)
			}
		})
	}
}

func TestCrunSubmitOutputSilentJobAndSharedTarget(t *testing.T) {
	newMachine := func(outFlag, errFlag string) *StateMachineOfCrun {
		m := &StateMachineOfCrun{
			job: &protos.JobToCtld{
				Uid:  uint32(os.Getuid()),
				Name: "output-test",
			},
			jobId:               101,
			stepId:              0,
			ntasksTotal:         1,
			outputFlag:          outFlag,
			errorFlag:           errFlag,
			state:               WaitForward,
			sigs:                make(chan os.Signal, 1),
			cforedReplyReceiver: &CforedReplyReceiver{replyChannel: make(chan ReplyReceiveItem, 2)},
		}
		m.initIOForwarding()
		return m
	}

	t.Run("normal silent job creates new file and truncates existing file", func(t *testing.T) {
		dir := t.TempDir()
		existingOut := filepath.Join(dir, "existing.out")
		if err := os.WriteFile(existingOut, []byte("stale-stdout\n"), 0600); err != nil {
			t.Fatal(err)
		}
		newErr := filepath.Join(dir, "sub", "silent.err")

		hasStarted := true
		m := newMachine(existingOut, newErr)
		m.cforedReplyReceiver.replyChannel <- ReplyReceiveItem{
			reply: &protos.StreamCrunReply{
				Type: protos.StreamCrunReply_TASK_IO_FORWARD_READY,
				Payload: &protos.StreamCrunReply_PayloadTaskIoForwardReadyReply{
					PayloadTaskIoForwardReadyReply: &protos.StreamCrunReply_TaskIOForwardReadyReply{
						Ok:              true,
						HasStartedTasks: &hasStarted,
					},
				},
			},
		}
		m.StateWaitForward()
		if m.state != Forwarding || m.noTasksStarted {
			t.Fatalf("state=%v noTasksStarted=%v, want Forwarding/false", m.state, m.noTasksStarted)
		}

		m.startOutputForwarding()
		m.stopWriteCb()
		m.writerWg.Wait()

		gotOut, err := os.ReadFile(existingOut)
		if err != nil {
			t.Fatal(err)
		}
		if len(gotOut) != 0 {
			t.Fatalf("silent job stdout = %q, want empty", string(gotOut))
		}
		gotErr, err := os.ReadFile(newErr)
		if err != nil {
			t.Fatalf("expected silent job to create %s: %v", newErr, err)
		}
		if len(gotErr) != 0 {
			t.Fatalf("silent job stderr = %q, want empty", string(gotErr))
		}
	})

	t.Run("legacy nil HasStartedTasks preserves silent job behavior", func(t *testing.T) {
		dir := t.TempDir()
		existingOut := filepath.Join(dir, "legacy.out")
		if err := os.WriteFile(existingOut, []byte("stale-legacy\n"), 0600); err != nil {
			t.Fatal(err)
		}

		m := newMachine(existingOut, FlagIOForwardNONE)
		m.cforedReplyReceiver.replyChannel <- ReplyReceiveItem{
			reply: &protos.StreamCrunReply{
				Type: protos.StreamCrunReply_TASK_IO_FORWARD_READY,
				Payload: &protos.StreamCrunReply_PayloadTaskIoForwardReadyReply{
					PayloadTaskIoForwardReadyReply: &protos.StreamCrunReply_TaskIOForwardReadyReply{
						Ok: true,
					},
				},
			},
		}
		m.StateWaitForward()
		if m.noTasksStarted {
			t.Fatal("legacy TASK_IO_FORWARD_READY without HasStartedTasks should default to started")
		}
		m.startOutputForwarding()
		m.stopWriteCb()
		m.writerWg.Wait()

		got, err := os.ReadFile(existingOut)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 0 {
			t.Fatalf("legacy silent job stdout = %q, want empty", string(got))
		}
	})

	t.Run("shared stdout and stderr target truncates once and preserves both streams", func(t *testing.T) {
		dir := t.TempDir()
		combined := filepath.Join(dir, "combined.log")
		if err := os.WriteFile(combined, []byte("stale-combined\n"), 0600); err != nil {
			t.Fatal(err)
		}
		symlinkErr := filepath.Join(dir, "combined-link.log")
		if err := os.Symlink(combined, symlinkErr); err != nil {
			t.Fatal(err)
		}
		hardlinkErr := filepath.Join(dir, "combined-hardlink.log")
		if err := os.Link(combined, hardlinkErr); err != nil {
			t.Fatal(err)
		}

		for _, tc := range []struct {
			name    string
			outFlag string
			errFlag string
		}{
			{name: "identical path", outFlag: combined, errFlag: combined},
			{name: "uncleaned alias", outFlag: combined, errFlag: dir + "/./combined.log"},
			{name: "symlink alias", outFlag: combined, errFlag: symlinkErr},
			{name: "hardlink alias", outFlag: combined, errFlag: hardlinkErr},
		} {
			t.Run(tc.name, func(t *testing.T) {
				if err := os.WriteFile(combined, []byte("stale-combined\n"), 0600); err != nil {
					t.Fatal(err)
				}
				m := newMachine(tc.outFlag, tc.errFlag)
				m.startOutputForwarding()

				// Write stdout first and give it time to flush before stderr arrives.
				m.chanOutputFromRemote <- []byte("stdout-first\n")
				deadline := time.Now().Add(2 * time.Second)
				for {
					data, _ := os.ReadFile(combined)
					if string(data) == "stdout-first\n" {
						break
					}
					if time.Now().After(deadline) {
						t.Fatalf("timed out waiting for stdout flush, got %q", string(data))
					}
					time.Sleep(5 * time.Millisecond)
				}

				m.chanErrOutputFromRemote <- remoteErrOutput{data: []byte("stderr-second\n")}
				m.chanOutputFromRemote <- []byte("stdout-third\n")
				m.chanErrOutputFromRemote <- remoteErrOutput{data: []byte("stderr-fourth\n")}
				m.stopWriteCb()
				m.writerWg.Wait()

				gotBytes, err := os.ReadFile(combined)
				if err != nil {
					t.Fatal(err)
				}
				got := string(gotBytes)
				if strings.Contains(got, "stale-combined") {
					t.Fatalf("stale content was not truncated: %q", got)
				}
				for _, want := range []string{"stdout-first\n", "stderr-second\n", "stdout-third\n", "stderr-fourth\n"} {
					if !strings.Contains(got, want) {
						t.Fatalf("shared output missing %q; full content = %q", want, got)
					}
				}
			})
		}
	})

	t.Run("directory symlink with parent component stays distinct from lexical match", func(t *testing.T) {
		dir := t.TempDir()
		realSub := filepath.Join(dir, "real", "sub")
		if err := os.MkdirAll(realSub, 0o755); err != nil {
			t.Fatal(err)
		}
		subLink := filepath.Join(dir, "sublink")
		if err := os.Symlink(realSub, subLink); err != nil {
			t.Fatal(err)
		}
		outFile := filepath.Join(dir, "out.log")
		realErrFile := filepath.Join(dir, "real", "out.log")
		symlinkParentErr := subLink + "/../out.log"

		if err := os.WriteFile(outFile, []byte("stale-out\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(realErrFile, []byte("stale-err\n"), 0o600); err != nil {
			t.Fatal(err)
		}

		m := newMachine(outFile, symlinkParentErr)
		m.startOutputForwarding()
		m.chanOutputFromRemote <- []byte("only-stdout\n")
		m.chanErrOutputFromRemote <- remoteErrOutput{data: []byte("only-stderr\n")}
		m.stopWriteCb()
		m.writerWg.Wait()

		gotOut, err := os.ReadFile(outFile)
		if err != nil {
			t.Fatal(err)
		}
		gotErr, err := os.ReadFile(realErrFile)
		if err != nil {
			t.Fatal(err)
		}
		if string(gotOut) != "only-stdout\n" {
			t.Fatalf("stdout file = %q, want %q", string(gotOut), "only-stdout\n")
		}
		if string(gotErr) != "only-stderr\n" {
			t.Fatalf("stderr file = %q, want %q", string(gotErr), "only-stderr\n")
		}
	})

	t.Run("second stream open failure preserves existing stdout and cancels step", func(t *testing.T) {
		dir := t.TempDir()
		existingOut := filepath.Join(dir, "existing.out")
		if err := os.WriteFile(existingOut, []byte("keep-prior-stdout\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		blocker := filepath.Join(dir, "not-a-dir")
		if err := os.WriteFile(blocker, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		invalidErr := filepath.Join(blocker, "child.err")

		m := newMachine(existingOut, invalidErr)
		m.startOutputForwarding()
		if m.stopStepCtx.Err() == nil {
			t.Fatal("expected step cancellation when stderr file fails to open")
		}
		m.stopWriteCb()
		m.writerWg.Wait()

		gotOut, err := os.ReadFile(existingOut)
		if err != nil {
			t.Fatal(err)
		}
		if string(gotOut) != "keep-prior-stdout\n" {
			t.Fatalf("existing stdout was modified on stderr open failure: got %q, want %q", string(gotOut), "keep-prior-stdout\n")
		}
	})

	t.Run("second stream open failure rolls back newly created stdout and parent dir", func(t *testing.T) {
		dir := t.TempDir()
		newOutDir := filepath.Join(dir, "new_out_dir")
		newOut := filepath.Join(newOutDir, "fresh.out")
		blocker := filepath.Join(dir, "not-a-dir")
		if err := os.WriteFile(blocker, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		invalidErr := filepath.Join(blocker, "child.err")

		m := newMachine(newOut, invalidErr)
		m.startOutputForwarding()
		if m.stopStepCtx.Err() == nil {
			t.Fatal("expected step cancellation when stderr file fails to open")
		}
		m.stopWriteCb()
		m.writerWg.Wait()

		if _, err := os.Stat(newOut); !os.IsNotExist(err) {
			t.Fatalf("expected newly created stdout %s to be rolled back, err=%v", newOut, err)
		}
		if _, err := os.Stat(newOutDir); !os.IsNotExist(err) {
			t.Fatalf("expected newly created parent dir %s to be rolled back, err=%v", newOutDir, err)
		}
	})

	t.Run("non-regular stderr device does not fail truncation", func(t *testing.T) {
		dir := t.TempDir()
		existingOut := filepath.Join(dir, "devnull-test.out")
		if err := os.WriteFile(existingOut, []byte("stale\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		m := newMachine(existingOut, "/dev/null")
		m.startOutputForwarding()
		if m.stopStepCtx.Err() != nil {
			t.Fatal("unexpected step cancellation with /dev/null stderr")
		}
		m.stopWriteCb()
		m.writerWg.Wait()

		gotOut, err := os.ReadFile(existingOut)
		if err != nil {
			t.Fatal(err)
		}
		if len(gotOut) != 0 {
			t.Fatalf("stdout = %q, want empty", string(gotOut))
		}
	})
}

func TestCrunStartupDiagnosticPreservesExistingSubmitOutputs(t *testing.T) {
	newStartupFailedMachine := func(outFlag, errFlag string, fallback *bytes.Buffer) *StateMachineOfCrun {
		hasStarted := false
		m := &StateMachineOfCrun{
			job: &protos.JobToCtld{
				Uid:  uint32(os.Getuid()),
				Name: "diag-test",
			},
			jobId:               202,
			stepId:              0,
			ntasksTotal:         1,
			outputFlag:          outFlag,
			errorFlag:           errFlag,
			state:               WaitForward,
			sigs:                make(chan os.Signal, 1),
			diagFallbackWriter:  fallback,
			cforedReplyReceiver: &CforedReplyReceiver{replyChannel: make(chan ReplyReceiveItem, 2)},
		}
		m.initIOForwarding()
		m.cforedReplyReceiver.replyChannel <- ReplyReceiveItem{
			reply: &protos.StreamCrunReply{
				Type: protos.StreamCrunReply_TASK_IO_FORWARD_READY,
				Payload: &protos.StreamCrunReply_PayloadTaskIoForwardReadyReply{
					PayloadTaskIoForwardReadyReply: &protos.StreamCrunReply_TaskIOForwardReadyReply{
						Ok:              true,
						HasStartedTasks: &hasStarted,
					},
				},
			},
		}
		m.StateWaitForward()
		return m
	}

	t.Run("separate existing stdout and stderr preserve prior content and append diagnostic", func(t *testing.T) {
		dir := t.TempDir()
		existingOut := filepath.Join(dir, "existing.out")
		existingErr := filepath.Join(dir, "existing.err")
		if err := os.WriteFile(existingOut, []byte("keep-stdout\n"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(existingErr, []byte("keep-stderr\n"), 0600); err != nil {
			t.Fatal(err)
		}
		var fallback bytes.Buffer
		m := newStartupFailedMachine(existingOut, existingErr, &fallback)
		if !m.noTasksStarted {
			t.Fatal("expected noTasksStarted=true")
		}
		m.startOutputForwarding()
		m.chanErrOutputFromRemote <- remoteErrOutput{
			data:              []byte("[Subprocess] Error: Failed to change working directory '/missing': No such file or directory\n"),
			startupDiagnostic: true,
		}
		m.stopWriteCb()
		m.writerWg.Wait()

		gotOut, err := os.ReadFile(existingOut)
		if err != nil {
			t.Fatal(err)
		}
		if string(gotOut) != "keep-stdout\n" {
			t.Fatalf("stdout = %q, want %q", string(gotOut), "keep-stdout\n")
		}
		gotErr, err := os.ReadFile(existingErr)
		if err != nil {
			t.Fatal(err)
		}
		wantErr := "keep-stderr\n[Subprocess] Error: Failed to change working directory '/missing': No such file or directory\n"
		if string(gotErr) != wantErr {
			t.Fatalf("stderr = %q, want %q", string(gotErr), wantErr)
		}
		if fallback.Len() != 0 {
			t.Fatalf("unexpected fallback stderr: %q", fallback.String())
		}
	})

	t.Run("shared stdout and stderr file stays intact and diagnostic falls back to stderr", func(t *testing.T) {
		dir := t.TempDir()
		shared := filepath.Join(dir, "shared.out")
		if err := os.WriteFile(shared, []byte("keep-shared\n"), 0600); err != nil {
			t.Fatal(err)
		}
		var fallback bytes.Buffer
		m := newStartupFailedMachine(shared, shared, &fallback)
		m.startOutputForwarding()
		m.chanErrOutputFromRemote <- remoteErrOutput{
			data:              []byte("[Subprocess] Error: CPU binding failed\n"),
			startupDiagnostic: true,
		}
		m.stopWriteCb()
		m.writerWg.Wait()

		got, err := os.ReadFile(shared)
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != "keep-shared\n" {
			t.Fatalf("shared file = %q, want %q", string(got), "keep-shared\n")
		}
		if fallback.String() != "[Subprocess] Error: CPU binding failed\n" {
			t.Fatalf("fallback stderr = %q", fallback.String())
		}
	})

	t.Run("missing output and error parent dirs are not created on startup failure", func(t *testing.T) {
		dir := t.TempDir()
		missingOutDir := filepath.Join(dir, "no_out_dir")
		missingErrDir := filepath.Join(dir, "no_err_dir")
		var fallback bytes.Buffer
		m := newStartupFailedMachine(
			filepath.Join(missingOutDir, "job.out"),
			filepath.Join(missingErrDir, "job.err"),
			&fallback,
		)
		m.startOutputForwarding()
		m.chanErrOutputFromRemote <- remoteErrOutput{
			data:              []byte("[Subprocess] Error: missing workdir\n"),
			startupDiagnostic: true,
		}
		m.stopWriteCb()
		m.writerWg.Wait()

		if _, err := os.Stat(missingOutDir); !os.IsNotExist(err) {
			t.Fatalf("expected %s not to exist, err=%v", missingOutDir, err)
		}
		if _, err := os.Stat(missingErrDir); !os.IsNotExist(err) {
			t.Fatalf("expected %s not to exist, err=%v", missingErrDir, err)
		}
		if fallback.String() != "[Subprocess] Error: missing workdir\n" {
			t.Fatalf("fallback stderr = %q", fallback.String())
		}
	})

	t.Run("directory symlink with parent traversal is not misclassified as shared on startup failure", func(t *testing.T) {
		dir := t.TempDir()
		realSub := filepath.Join(dir, "real", "sub")
		if err := os.MkdirAll(realSub, 0o755); err != nil {
			t.Fatal(err)
		}
		subLink := filepath.Join(dir, "sublink")
		if err := os.Symlink(realSub, subLink); err != nil {
			t.Fatal(err)
		}
		outFile := filepath.Join(dir, "out.log")
		realErrFile := filepath.Join(dir, "real", "out.log")
		if err := os.WriteFile(outFile, []byte("keep-out\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(realErrFile, []byte("keep-real-err\n"), 0o600); err != nil {
			t.Fatal(err)
		}

		var fallback bytes.Buffer
		m := newStartupFailedMachine(outFile, subLink+"/../out.log", &fallback)
		m.startOutputForwarding()
		m.chanErrOutputFromRemote <- remoteErrOutput{
			data:              []byte("[Subprocess] Error: task prolog failed\n"),
			startupDiagnostic: true,
		}
		m.stopWriteCb()
		m.writerWg.Wait()

		gotOut, err := os.ReadFile(outFile)
		if err != nil {
			t.Fatal(err)
		}
		gotErr, err := os.ReadFile(realErrFile)
		if err != nil {
			t.Fatal(err)
		}
		if string(gotOut) != "keep-out\n" {
			t.Fatalf("stdout = %q, want %q", string(gotOut), "keep-out\n")
		}
		wantErr := "keep-real-err\n[Subprocess] Error: task prolog failed\n"
		if string(gotErr) != wantErr {
			t.Fatalf("real stderr = %q, want %q", string(gotErr), wantErr)
		}
		if fallback.Len() != 0 {
			t.Fatalf("unexpected fallback stderr: %q", fallback.String())
		}
	})
}
