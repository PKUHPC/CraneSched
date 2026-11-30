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

package calloc

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"syscall"
	"time"

	"github.com/PKUHPC/CraneSched/go/internal/util"
	"github.com/pkg/term/termios"
	"golang.org/x/sys/unix"
)

type terminal struct {
	attr       *unix.Termios
	foreground int
}

// Inspect stdin before requesting an allocation. Pipes and redirected files
// run a non-interactive shell without terminal ioctls or foreground job control.
func prepareTerminal() (*terminal, error) {
	attr := new(unix.Termios)
	if err := termios.Tcgetattr(os.Stdin.Fd(), attr); err != nil {
		if errors.Is(err, unix.ENOTTY) {
			return &terminal{}, nil
		}
		return nil, fmt.Errorf("tcgetattr: %w", err)
	}
	foreground, err := util.TcGetpgrp(int(os.Stdin.Fd()))
	if err != nil {
		return nil, fmt.Errorf("tcgetpgrp: %w", err)
	}
	return &terminal{attr: attr, foreground: foreground}, nil
}

// Always return to the stream state machine so it can release the allocation,
// including when starting the shell or restoring the terminal fails.
func (t *terminal) run(shellPath string, jobID uint32, cancel <-chan bool) (err error) {
	var args []string
	process := exec.Command(shellPath)
	process.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if t.attr != nil {
		args = []string{"-i"}
		process.SysProcAttr.Foreground = true
		process.SysProcAttr.Ctty = 0
		var reset []os.Signal
		for _, sig := range []os.Signal{syscall.SIGTSTP, syscall.SIGTTIN, syscall.SIGTTOU} {
			if !signal.Ignored(sig) {
				reset = append(reset, sig)
			}
			signal.Ignore(sig)
		}
		defer func() {
			if len(reset) != 0 {
				signal.Reset(reset...)
			}
		}()
		defer func() {
			err = errors.Join(err, util.TcSetpgrp(int(os.Stdin.Fd()), t.foreground),
				termios.Tcsetattr(os.Stdin.Fd(), termios.TCSANOW, t.attr))
		}()
	}
	process.Args = append(process.Args, args...)
	process.Stdin, process.Stdout, process.Stderr = os.Stdin, os.Stdout, os.Stderr
	process.Env = append(os.Environ(), fmt.Sprintf("CRANE_JOB_ID=%d", jobID))

	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGHUP, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(signals)
	if err := process.Start(); err != nil {
		return fmt.Errorf("start shell: %w", err)
	}
	exited := make(chan error, 1)
	go func() { exited <- process.Wait() }()
	var killTimer *time.Timer
	var killDeadline <-chan time.Time
	var cancellationErr error
	startCancellation := func(sig syscall.Signal) {
		_ = syscall.Kill(-process.Process.Pid, sig)
		if killTimer == nil {
			cancellationErr = fmt.Errorf("shell cancelled by %s", sig)
			killTimer = time.NewTimer(2 * time.Second)
			killDeadline = killTimer.C
		}
	}
	defer func() {
		if killTimer != nil {
			killTimer.Stop()
		}
	}()
	for {
		select {
		case err := <-exited:
			if cancellationErr != nil {
				// The shell can exit before descendants that ignored the signal.
				// Finish cancelling its process group before stopping the timer.
				_ = syscall.Kill(-process.Process.Pid, syscall.SIGKILL)
			}
			return errors.Join(err, cancellationErr)
		case <-cancel:
			cancel = nil
			// Include commands running under a non-interactive shell. Bound
			// cancellation even if the shell ignores SIGHUP.
			startCancellation(syscall.SIGHUP)
		case sig := <-signals:
			switch sig {
			case syscall.SIGHUP, syscall.SIGTERM:
				startCancellation(sig.(syscall.Signal))
			default:
				_ = syscall.Kill(-process.Process.Pid, sig.(syscall.Signal))
			}
		case <-killDeadline:
			_ = syscall.Kill(-process.Process.Pid, syscall.SIGKILL)
			killDeadline = nil
		}
	}
}
