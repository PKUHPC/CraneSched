package calloc

import (
	"bytes"
	"context"
	"io"
	"os"
	"os/exec"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/PKUHPC/CraneSched/go/internal/util"
	"github.com/pkg/term/termios"
	"golang.org/x/sys/unix"
)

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
