package calloc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/PKUHPC/CraneSched/go/internal/util"
	"github.com/pkg/term/termios"
	"golang.org/x/sys/unix"
)

func waitForShellPID(t *testing.T, path string) int {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		data, err := os.ReadFile(path)
		if err == nil {
			pid, err := strconv.Atoi(strings.TrimSpace(string(data)))
			if err == nil && pid > 0 {
				return pid
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("shell did not become ready: %s", path)
	return 0
}

func TestTerminalCancellationCleansProcessGroup(t *testing.T) {
	for _, name := range []string{"server_cancel", "sigterm", "sighup"} {
		t.Run(name, func(t *testing.T) {
			oldStdin := os.Stdin
			defer func() { os.Stdin = oldStdin }()
			input, writer, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			defer input.Close()
			defer writer.Close()
			os.Stdin = input
			dir := t.TempDir()
			parentFile, childFile := filepath.Join(dir, "parent"), filepath.Join(dir, "child")
			script := fmt.Sprintf("echo $$ > '%s'\n/bin/sh -c 'trap \"\" HUP TERM; echo $$ > \"%s\"; exec sleep 30'\n", parentFile, childFile)
			if _, err := writer.WriteString(script); err != nil {
				t.Fatal(err)
			}
			writer.Close()
			terminal, err := prepareTerminal()
			if err != nil {
				t.Fatal(err)
			}
			cancel := make(chan bool, 1)
			done := make(chan struct{})
			var runErr error
			go func() { runErr = terminal.run("/bin/sh", 42, cancel); close(done) }()
			defer func() {
				if data, err := os.ReadFile(parentFile); err == nil {
					if pid, err := strconv.Atoi(strings.TrimSpace(string(data))); err == nil && pid > 0 {
						_ = syscall.Kill(-pid, syscall.SIGKILL)
					}
				}
				select {
				case cancel <- true:
				default:
				}
				<-done
			}()
			child := waitForShellPID(t, childFile)
			switch name {
			case "server_cancel":
				cancel <- true
			case "sigterm":
				err = syscall.Kill(os.Getpid(), syscall.SIGTERM)
			case "sighup":
				err = syscall.Kill(os.Getpid(), syscall.SIGHUP)
			}
			if err != nil {
				t.Fatal(err)
			}
			select {
			case <-done:
			case <-time.After(4 * time.Second):
				t.Fatal("cancelled shell did not exit")
			}
			if runErr == nil {
				t.Fatal("cancellation reported success")
			}
			assertProcessExited(t, child)
		})
	}
}

func TestTerminalPTYHelper(t *testing.T) {
	shell := os.Getenv("CALLOC_TEST_SHELL")
	if shell == "" {
		return
	}
	terminal, err := prepareTerminal()
	if err != nil || terminal.attr == nil {
		t.Fatalf("prepare terminal: %v", err)
	}
	err = terminal.run(shell, 42, make(chan bool))
	if (err != nil) != (shell != "/bin/sh") {
		t.Fatalf("shell result: %v", err)
	}
	group, err := util.TcGetpgrp(0)
	if err != nil || group != terminal.foreground {
		t.Fatalf("foreground not restored: %d, %v", group, err)
	}
	attr := new(unix.Termios)
	if err := termios.Tcgetattr(os.Stdin.Fd(), attr); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(attr, terminal.attr) {
		t.Fatal("terminal attributes not restored")
	}
}

func TestTerminalPTYRestoresState(t *testing.T) {
	for _, shell := range []string{"/bin/sh", "/nonexistent-calloc-shell"} {
		t.Run(shell, func(t *testing.T) {
			master, slave, err := termios.Pty()
			if err != nil {
				t.Fatal(err)
			}
			defer master.Close()
			defer slave.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			helper := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestTerminalPTYHelper$")
			helper.Env = append(os.Environ(), "CALLOC_TEST_SHELL="+shell)
			helper.Stdin, helper.Stdout, helper.Stderr = slave, slave, slave
			// This also covers calloc being launched as a session leader.
			helper.SysProcAttr = &syscall.SysProcAttr{Setsid: true, Setctty: true, Ctty: 0}
			if err := helper.Start(); err != nil {
				t.Fatal(err)
			}
			slave.Close()
			var output bytes.Buffer
			copied := make(chan struct{})
			go func() { _, _ = io.Copy(&output, master); close(copied) }()
			if _, err := master.WriteString("printf 'job=%s\\n' \"$CRANE_JOB_ID\"; exit\n"); err != nil {
				t.Fatal(err)
			}
			err = helper.Wait()
			<-copied
			if err != nil {
				t.Fatalf("terminal helper: %v\n%s", err, output.String())
			}
			if shell == "/bin/sh" && !strings.Contains(output.String(), "job=42") {
				t.Fatalf("interactive shell did not execute: %s", output.String())
			}
		})
	}
}

func assertProcessExited(t *testing.T, child int) {
	t.Helper()
	// A killed orphan may remain a zombie until PID 1 reaps it.
	deadline := time.Now().Add(time.Second)
	for {
		data, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", child))
		if os.IsNotExist(err) || errors.Is(err, syscall.ESRCH) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		fields := strings.Fields(string(data))
		if len(fields) > 2 && fields[2] == "Z" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("child survived cancellation: %s", data)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
