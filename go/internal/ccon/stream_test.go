/**
 * Copyright (c) 2025 Peking University and Peking University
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

package ccon

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/PKUHPC/CraneSched/go/internal/util"
	k8sexec "k8s.io/client-go/util/exec"
)

// TestDetachOnPQ_SameRead verifies the canonical P-then-Q sequence delivered
// in a single Read triggers detach and the leading bytes are forwarded.
func TestDetachOnPQ_SameRead(t *testing.T) {
	inner := bytes.NewReader([]byte{'a', DetachFirstKey, DetachSecondKey, 'b'})
	d := NewDetachDetector(inner)

	buf := make([]byte, 16)
	n, err := d.Read(buf)
	if err != nil {
		t.Fatalf("Read returned error: %v", err)
	}
	if got := string(buf[:n]); got != "a" {
		t.Fatalf("forwarded bytes = %q, want %q", got, "a")
	}
	select {
	case <-d.Detached():
	case <-time.After(100 * time.Millisecond):
		t.Fatal("Detached() did not close after P-Q")
	}
}

// TestDetachAcrossReads verifies the state machine survives the cross-Read
// case: a raw TTY typically returns Ctrl-P in one Read and Ctrl-Q in the
// next, separated by a short interval within DetachKeyTimeout.
func TestDetachAcrossReads(t *testing.T) {
	// First call yields the prefix including Ctrl-P.
	inner := &stepReader{
		chunks: [][]byte{
			{'a', DetachFirstKey},
			{DetachSecondKey, 'b'},
		},
	}
	d := NewDetachDetector(inner)

	buf := make([]byte, 16)
	n, err := d.Read(buf)
	if err != nil {
		t.Fatalf("first Read error: %v", err)
	}
	if got := string(buf[:n]); got != "a" {
		t.Fatalf("first forwarded = %q, want %q", got, "a")
	}

	// Second Read should observe the held P timed out... but we are still
	// within DetachKeyTimeout, so it stays armed and triggers on Q.
	n, err = d.Read(buf)
	if err != io.EOF {
		t.Fatalf("second Read err = %v, want io.EOF", err)
	}
	if n != 0 {
		t.Fatalf("second Read n = %d, want 0", n)
	}
	select {
	case <-d.Detached():
	case <-time.After(100 * time.Millisecond):
		t.Fatal("Detached() did not close across reads")
	}
}

// TestTimeoutFlushesCtrlP verifies an armed P that does not see Q within
// DetachKeyTimeout is re-emitted on the next Read. This protects ordinary
// Ctrl-P usage (e.g. readline history) when no Q follows.
func TestTimeoutFlushesCtrlP(t *testing.T) {
	inner := &stepReader{
		chunks: [][]byte{
			{DetachFirstKey},
			{'x'},
		},
	}
	d := NewDetachDetector(inner)

	buf := make([]byte, 16)
	if _, err := d.Read(buf); err != nil {
		t.Fatalf("first Read error: %v", err)
	}

	// Wait long enough for the armed P to expire.
	time.Sleep(DetachKeyTimeout + 100*time.Millisecond)

	n, err := d.Read(buf)
	if err != nil {
		t.Fatalf("second Read error: %v", err)
	}
	if got := string(buf[:n]); got != string([]byte{DetachFirstKey, 'x'}) {
		t.Fatalf("timeout flush output = %q, want %q", got, string([]byte{DetachFirstKey, 'x'}))
	}
	select {
	case <-d.Detached():
		t.Fatal("Detached() should not have closed on a single P")
	default:
	}
}

// TestPendingCtrlPFlushesOnEOF verifies a held Ctrl-P is not lost when the
// underlying input closes before a matching Ctrl-Q or timeout-triggering byte.
func TestPendingCtrlPFlushesOnEOF(t *testing.T) {
	inner := &stepReader{
		chunks: [][]byte{
			{DetachFirstKey},
		},
	}
	d := NewDetachDetector(inner)

	buf := make([]byte, 16)
	if _, err := d.Read(buf); err != nil {
		t.Fatalf("first Read error: %v", err)
	}

	n, err := d.Read(buf)
	if err != nil {
		t.Fatalf("second Read error: %v", err)
	}
	if got := string(buf[:n]); got != string([]byte{DetachFirstKey}) {
		t.Fatalf("EOF flush output = %q, want %q", got, string([]byte{DetachFirstKey}))
	}
}

// TestRepeatedCtrlPForwardsPreviousKey verifies a second Ctrl-P releases the
// first held Ctrl-P and keeps the second Ctrl-P armed for the next byte.
func TestRepeatedCtrlPForwardsPreviousKey(t *testing.T) {
	inner := bytes.NewReader([]byte{DetachFirstKey, DetachFirstKey, 'x'})
	d := NewDetachDetector(inner)

	buf := make([]byte, 16)
	n, err := d.Read(buf)
	if err != nil {
		t.Fatalf("Read error: %v", err)
	}
	if got := string(buf[:n]); got != string([]byte{DetachFirstKey, DetachFirstKey, 'x'}) {
		t.Fatalf("forwarded bytes = %q, want %q", got, string([]byte{DetachFirstKey, DetachFirstKey, 'x'}))
	}
	select {
	case <-d.Detached():
		t.Fatal("Detached() should not close on Ctrl-P Ctrl-P x")
	default:
	}
}

// TestRepeatedCtrlPThenQDetaches verifies Ctrl-P Ctrl-P Ctrl-Q forwards the
// first Ctrl-P, then treats the second Ctrl-P plus Ctrl-Q as the detach key.
func TestRepeatedCtrlPThenQDetaches(t *testing.T) {
	inner := bytes.NewReader([]byte{'a', DetachFirstKey, DetachFirstKey, DetachSecondKey, 'b'})
	d := NewDetachDetector(inner)

	buf := make([]byte, 16)
	n, err := d.Read(buf)
	if err != nil {
		t.Fatalf("Read returned error: %v", err)
	}
	if got := string(buf[:n]); got != string([]byte{'a', DetachFirstKey}) {
		t.Fatalf("forwarded bytes = %q, want %q", got, string([]byte{'a', DetachFirstKey}))
	}
	select {
	case <-d.Detached():
	case <-time.After(100 * time.Millisecond):
		t.Fatal("Detached() did not close after second Ctrl-P plus Ctrl-Q")
	}
}

// TestPostDetachEOF verifies subsequent Reads after detach return EOF
// without consulting the inner reader.
func TestPostDetachEOF(t *testing.T) {
	inner := bytes.NewReader([]byte{DetachFirstKey, DetachSecondKey})
	d := NewDetachDetector(inner)

	buf := make([]byte, 16)
	if _, err := d.Read(buf); err != io.EOF {
		t.Fatalf("first Read err = %v, want io.EOF", err)
	}

	// A second call must also return EOF cleanly.
	n, err := d.Read(buf)
	if n != 0 || err != io.EOF {
		t.Fatalf("post-detach Read = (%d, %v), want (0, io.EOF)", n, err)
	}
}

func TestShouldEnableDetachRequiresStdinTTYAndTerminal(t *testing.T) {
	tests := []struct {
		name             string
		opts             StreamOptions
		stdinIsTerminal  bool
		wantEnableDetach bool
	}{
		{
			name: "interactive TTY terminal",
			opts: StreamOptions{
				Stdin: true,
				Tty:   true,
			},
			stdinIsTerminal:  true,
			wantEnableDetach: true,
		},
		{
			name: "stdin disabled",
			opts: StreamOptions{
				Stdin: false,
				Tty:   true,
			},
			stdinIsTerminal:  true,
			wantEnableDetach: false,
		},
		{
			name: "tty disabled",
			opts: StreamOptions{
				Stdin: true,
				Tty:   false,
			},
			stdinIsTerminal:  true,
			wantEnableDetach: false,
		},
		{
			name: "piped stdin",
			opts: StreamOptions{
				Stdin: true,
				Tty:   true,
			},
			stdinIsTerminal:  false,
			wantEnableDetach: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := shouldEnableDetach(tt.opts, tt.stdinIsTerminal); got != tt.wantEnableDetach {
				t.Fatalf("shouldEnableDetach() = %t, want %t", got, tt.wantEnableDetach)
			}
		})
	}
}

func TestStreamWithRunnerExitErrorAndRetry(t *testing.T) {
	t.Run("exec ExitError stops on first attempt without retry and forwards exit code", func(t *testing.T) {
		attempts := 0
		var sleeps []time.Duration
		detached, err := streamWithRunner(
			t.Context(),
			"http://node01/exec/one-shot",
			StreamOptions{Stdout: true, Stderr: true, Transport: "spdy"},
			100, 1,
			nil, false, &bytes.Buffer{},
			func(ctx context.Context, streamURL string, opts StreamOptions, stdin io.Reader) error {
				attempts++
				if attempts > 1 {
					return errors.New("404 Not Found")
				}
				return k8sexec.CodeExitError{
					Err:  errors.New("command terminated with exit code 37"),
					Code: 37,
				}
			},
			func(ctx context.Context, d time.Duration) error {
				sleeps = append(sleeps, d)
				return nil
			},
		)
		if detached {
			t.Fatal("detached = true, want false")
		}
		if attempts != 1 {
			t.Fatalf("attempts = %d, want 1 (must not retry ExitError)", attempts)
		}
		if len(sleeps) != 0 {
			t.Fatalf("sleeps = %v, want none", sleeps)
		}
		wrapped := wrapStreamError(err)
		cmdExitErr, ok := wrapped.(*util.CommandExitError)
		if !ok || cmdExitErr.Code != 37 {
			t.Fatalf("wrapStreamError(err) = (%T, %v), want direct *util.CommandExitError(37)", wrapped, wrapped)
		}
	})

	t.Run("wrapped exec ExitError with code 0 returns nil without retry", func(t *testing.T) {
		attempts := 0
		detached, err := streamWithRunner(
			t.Context(),
			"http://node01/exec/zero",
			StreamOptions{Stdout: true, Transport: "spdy"},
			100, 1,
			nil, false, &bytes.Buffer{},
			func(ctx context.Context, streamURL string, opts StreamOptions, stdin io.Reader) error {
				attempts++
				return fmt.Errorf("remotecommand: %w", k8sexec.CodeExitError{
					Err:  errors.New("command exited with code 0"),
					Code: 0,
				})
			},
			func(ctx context.Context, d time.Duration) error {
				t.Fatal("must not sleep on ExitError")
				return nil
			},
		)
		if detached || err != nil || attempts != 1 {
			t.Fatalf("got (detached=%v, err=%v, attempts=%d), want (false, nil, 1)", detached, err, attempts)
		}
	})

	t.Run("ordinary stream errors retry 3 times and wrap into backend stream-lost error", func(t *testing.T) {
		attempts := 0
		var sleeps []time.Duration
		detached, err := streamWithRunner(
			t.Context(),
			"http://node01/exec/flaky",
			StreamOptions{Stdout: true, Transport: "spdy"},
			100, 1,
			nil, false, &bytes.Buffer{},
			func(ctx context.Context, streamURL string, opts StreamOptions, stdin io.Reader) error {
				attempts++
				return errors.New("connection reset by peer")
			},
			func(ctx context.Context, d time.Duration) error {
				sleeps = append(sleeps, d)
				return nil
			},
		)
		if detached {
			t.Fatal("detached = true, want false")
		}
		if attempts != 3 {
			t.Fatalf("attempts = %d, want 3", attempts)
		}
		wantSleeps := []time.Duration{1 * time.Second, 2 * time.Second}
		if !slices.Equal(sleeps, wantSleeps) {
			t.Fatalf("sleeps = %v, want %v", sleeps, wantSleeps)
		}
		wrapped := wrapStreamError(err)
		craneErr, ok := errors.AsType[*util.CraneError](wrapped)
		if !ok || craneErr.Code != util.ErrorBackend || !strings.Contains(craneErr.Error(), "Stream connection lost") || !strings.Contains(craneErr.Error(), "connection reset by peer") {
			t.Fatalf("wrapStreamError(err) = (%T, %v), want ErrorBackend with Stream connection lost", wrapped, wrapped)
		}
	})

	t.Run("Ctrl-P Ctrl-Q returns detached=true without retry", func(t *testing.T) {
		attempts := 0
		var detachOut bytes.Buffer
		detached, err := streamWithRunner(
			t.Context(),
			"http://node01/attach/1",
			StreamOptions{Stdin: true, Stdout: true, Tty: true, Transport: "spdy"},
			100, 1,
			bytes.NewReader([]byte{DetachFirstKey, DetachSecondKey}), true, &detachOut,
			func(ctx context.Context, streamURL string, opts StreamOptions, stdin io.Reader) error {
				attempts++
				buf := make([]byte, 16)
				_, _ = stdin.Read(buf)
				<-ctx.Done()
				return ctx.Err()
			},
			func(ctx context.Context, d time.Duration) error {
				t.Fatal("must not retry after detach")
				return nil
			},
		)
		if !detached || err != nil || attempts != 1 {
			t.Fatalf("got (detached=%v, err=%v, attempts=%d), want (true, nil, 1)", detached, err, attempts)
		}
		if !strings.Contains(detachOut.String(), "Detached from container 100.1") {
			t.Fatalf("detachOut = %q, want detach notice", detachOut.String())
		}
	})

	t.Run("parent context cancellation stops immediately without retry even on raw transport error", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		attempts := 0
		detached, err := streamWithRunner(
			ctx,
			"http://node01/attach/2",
			StreamOptions{Stdout: true, Transport: "spdy"},
			100, 1,
			nil, false, &bytes.Buffer{},
			func(runCtx context.Context, streamURL string, opts StreamOptions, stdin io.Reader) error {
				attempts++
				cancel()
				return errors.New("use of closed network connection")
			},
			func(ctx context.Context, d time.Duration) error {
				t.Fatal("must not sleep or retry after parent cancellation")
				return nil
			},
		)
		if detached {
			t.Fatal("detached = true, want false")
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
		if attempts != 1 {
			t.Fatalf("attempts = %d, want 1", attempts)
		}
	})
}

// stepReader hands out its chunks one at a time, simulating a TTY that
// returns a small number of bytes per Read call.
type stepReader struct {
	chunks [][]byte
	idx    int
}

func (s *stepReader) Read(p []byte) (int, error) {
	if s.idx >= len(s.chunks) {
		return 0, io.EOF
	}
	c := s.chunks[s.idx]
	s.idx++
	if len(c) > len(p) {
		c = c[:len(p)]
	}
	copy(p, c)
	return len(c), nil
}
