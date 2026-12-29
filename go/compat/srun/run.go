// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package srun

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/PKUHPC/CraneSched/go/compat/utils"
	"github.com/PKUHPC/CraneSched/go/internal/crun"
	"github.com/PKUHPC/CraneSched/go/internal/util"
)

type srunPlan struct {
	earlyExit   bool
	testOnly    bool
	earlyOutput string
	earlyErrors []string
	warnings    []string
	opts        crun.RunOptions
	commandArgs []string
}

type srunGetoptError struct {
	err error
}

func (e *srunGetoptError) Error() string { return e.err.Error() }
func (e *srunGetoptError) Unwrap() error { return e.err }

func srunArgErr(format string, a ...any) error {
	return util.NewCraneErr(util.ErrorCmdArg, fmt.Sprintf(format, a...))
}

func formatSrunError(err error) string {
	if ce, ok := errors.AsType[*util.CraneError](err); ok {
		return ce.Message
	}
	return err.Error()
}

// Main executes the process-bound standalone Slurm-compatible srun command
// using the current process environment, working directory, standard streams,
// and signal handlers. argv includes the invocation name.
func Main(argv []string) int {
	return runWithConfig(utils.DefaultConfigPath, argv)
}

func runWithConfig(configPath string, argv []string) int {
	prog := "srun"
	var args []string
	if len(argv) > 0 {
		if argv[0] != "" {
			prog = argv[0]
		}
		args = argv[1:]
	}
	environ := os.Environ()
	envMap := utils.EnvironMap(environ)

	// Match Slurm src/srun/srun.c:684: SLURM_EXIT_ERROR overrides the runtime error exit code.
	errorExit := 1
	if val, ok := envMap["SLURM_EXIT_ERROR"]; ok {
		if n, err := strconv.Atoi(strings.TrimSpace(val)); err == nil && n != 0 {
			errorExit = n
		} else {
			fmt.Fprintln(os.Stderr, "srun: error: SLURM_EXIT_ERROR has zero value")
		}
	}

	cwd, err := os.Getwd()
	if err != nil {
		fmt.Fprintf(os.Stderr, "srun: error: Failed to get working directory: %s.\n", err)
		return errorExit
	}
	now := time.Now().In(utils.CommandTimezone(envMap))

	plan, err := parseSrun(args, environ, cwd, now)
	if err != nil {
		var getoptErr *srunGetoptError
		if errors.As(err, &getoptErr) {
			fmt.Fprintf(os.Stderr, "%s: %s\nTry \"srun --help\" for more information\n", prog, getoptErr.err)
			return 255
		}
		fmt.Fprintf(os.Stderr, "srun: error: %s\n", formatSrunError(err))
		return 1
	}
	if plan.testOnly {
		testArgs := plan.commandArgs
		if len(testArgs) == 0 {
			testArgs = []string{"true"}
		}
		if err := crun.ValidateOptions(plan.opts, testArgs); err != nil {
			fmt.Fprintf(os.Stderr, "srun: error: %s\n", formatSrunError(err))
			return 1
		}
	}
	for _, e := range plan.earlyErrors {
		fmt.Fprintf(os.Stderr, "srun: error: %s\n", e)
	}
	for _, w := range plan.warnings {
		fmt.Fprintf(os.Stderr, "srun: warning: %s\n", w)
	}
	if plan.earlyExit {
		fmt.Fprint(os.Stdout, plan.earlyOutput)
		return 0
	}

	plan.opts.ConfigFilePath = configPath
	plan.opts.ConfigFilePathSet = configPath != utils.DefaultConfigPath

	util.DetectNetworkProxy()
	if err := crun.RunWithOptions(plan.opts, plan.commandArgs); err != nil {
		var cmdExitErr *util.CommandExitError
		if errors.As(err, &cmdExitErr) {
			return int(cmdExitErr.Code)
		}
		if msg := strings.TrimSpace(formatSrunError(err)); msg != "" {
			fmt.Fprintf(os.Stderr, "srun: error: %s\n", msg)
		}
		if ce, ok := errors.AsType[*util.CraneError](err); ok && ce.Code == util.ErrorCmdArg {
			return 1
		}
		return errorExit
	}
	return 0
}
