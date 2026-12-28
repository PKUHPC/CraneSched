// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package srun

import (
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/PKUHPC/CraneSched/go/compat/utils"
	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"github.com/PKUHPC/CraneSched/go/internal/crun"
	"github.com/PKUHPC/CraneSched/go/internal/util"
	"golang.org/x/term"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const slurmVersionText = "slurm 26.11.0\n"

// srunSpecs matches Slurm 26.11.0 srun CLI options (common_options +
// runtime/oci --container), plus --container-type (Slurm 26.05 compatibility).
var srunSpecs = []utils.OptionSpec{
	{Name: "accel-bind", Argument: utils.RequiredArgument},
	{Name: "account", Short: 'A', Argument: utils.RequiredArgument},
	{Name: "acctg-freq", Argument: utils.RequiredArgument},
	{Name: "async"},
	{Name: "autocomplete", Argument: utils.RequiredArgument},
	{Name: "bb", Argument: utils.RequiredArgument},
	{Name: "bbf", Argument: utils.RequiredArgument},
	{Name: "bcast", Argument: utils.OptionalArgument},
	{Name: "bcast-exclude", Argument: utils.RequiredArgument},
	{Name: "begin", Short: 'b', Argument: utils.RequiredArgument},
	{Name: "chdir", Short: 'D', Argument: utils.RequiredArgument},
	{Name: "cluster", Argument: utils.RequiredArgument},
	{Name: "cluster-constraint", Argument: utils.RequiredArgument},
	{Name: "clusters", Short: 'M', Argument: utils.RequiredArgument},
	{Name: "comment", Argument: utils.RequiredArgument},
	{Name: "compress", Argument: utils.OptionalArgument},
	{Name: "consolidate-segments"},
	{Name: "constraint", Short: 'C', Argument: utils.RequiredArgument},
	{Name: "container", Argument: utils.OptionalArgument},
	{Name: "container-id", Argument: utils.RequiredArgument},
	{Name: "container-type", Argument: utils.RequiredArgument},
	{Name: "context", Argument: utils.RequiredArgument},
	{Name: "contiguous"},
	{Name: "core-spec", Short: 'S', Argument: utils.RequiredArgument},
	{Name: "cores-per-socket", Argument: utils.RequiredArgument},
	{Name: "cpu-bind", Argument: utils.RequiredArgument},
	{Name: "cpu-freq", Argument: utils.RequiredArgument},
	{Name: "cpu_bind", Argument: utils.RequiredArgument},
	{Name: "cpus-per-gpu", Argument: utils.RequiredArgument},
	{Name: "cpus-per-task", Short: 'c', Argument: utils.RequiredArgument},
	{Name: "deadline", Argument: utils.RequiredArgument},
	{Name: "debugger-test"},
	{Name: "delay-boot", Argument: utils.RequiredArgument},
	{Name: "dependency", Short: 'd', Argument: utils.RequiredArgument},
	{Name: "disable-status", Short: 'X'},
	{Name: "distribution", Short: 'm', Argument: utils.RequiredArgument},
	{Name: "epilog", Argument: utils.RequiredArgument},
	{Name: "error", Short: 'e', Argument: utils.RequiredArgument},
	{Name: "exact"},
	{Name: "exclude", Short: 'x', Argument: utils.RequiredArgument},
	{Name: "exclusive", Argument: utils.OptionalArgument},
	{Name: "export", Argument: utils.RequiredArgument},
	{Name: "external-launcher", Argument: utils.OptionalArgument},
	{Name: "extra", Argument: utils.RequiredArgument},
	{Name: "extra-node-info", Short: 'B', Argument: utils.RequiredArgument},
	{Name: "gpu-bind", Argument: utils.RequiredArgument},
	{Name: "gpu-freq", Argument: utils.RequiredArgument},
	{Name: "gpus", Short: 'G', Argument: utils.RequiredArgument},
	{Name: "gpus-per-node", Argument: utils.RequiredArgument},
	{Name: "gpus-per-socket", Argument: utils.RequiredArgument},
	{Name: "gpus-per-task", Argument: utils.RequiredArgument},
	{Name: "gres", Argument: utils.RequiredArgument},
	{Name: "gres-flags", Argument: utils.RequiredArgument},
	{Name: "help", Short: 'h'},
	{Name: "het-group", Argument: utils.RequiredArgument},
	{Name: "hint", Argument: utils.RequiredArgument},
	{Name: "hold", Short: 'H'},
	{Name: "ignore-signals", Argument: utils.RequiredArgument},
	{Name: "immediate", Short: 'I', Argument: utils.OptionalArgument},
	{Name: "input", Short: 'i', Argument: utils.RequiredArgument},
	{Name: "interactive"},
	{Name: "job-name", Short: 'J', Argument: utils.RequiredArgument},
	{Name: "jobid", Argument: utils.RequiredArgument},
	{Name: "kill-on-bad-exit", Short: 'K', Argument: utils.OptionalArgument},
	{Name: "kv", Argument: utils.RequiredArgument},
	{Name: "label", Short: 'l'},
	{Name: "layout", Argument: utils.RequiredArgument},
	{Name: "licenses", Short: 'L', Argument: utils.RequiredArgument},
	{Name: "mail-type", Argument: utils.RequiredArgument},
	{Name: "mail-user", Argument: utils.RequiredArgument},
	{Name: "max-pids", Argument: utils.RequiredArgument},
	{Name: "mcs-label", Argument: utils.RequiredArgument},
	{Name: "mem", Argument: utils.RequiredArgument},
	{Name: "mem-bind", Argument: utils.RequiredArgument},
	{Name: "mem-per-cpu", Argument: utils.RequiredArgument},
	{Name: "mem-per-gpu", Argument: utils.RequiredArgument},
	{Name: "mem-update", Argument: utils.RequiredArgument},
	{Name: "mincpus", Argument: utils.RequiredArgument},
	{Name: "mpi", Argument: utils.RequiredArgument},
	{Name: "msg-timeout", Argument: utils.RequiredArgument},
	{Name: "multi-prog"},
	{Name: "network", Argument: utils.RequiredArgument},
	{Name: "nice", Argument: utils.OptionalArgument},
	{Name: "no-allocate", Short: 'Z'},
	{Name: "no-kill", Short: 'k', Argument: utils.OptionalArgument},
	{Name: "nodefile", Short: 'F', Argument: utils.RequiredArgument},
	{Name: "nodelist", Short: 'w', Argument: utils.RequiredArgument},
	{Name: "nodes", Short: 'N', Argument: utils.RequiredArgument},
	{Name: "ntasks", Short: 'n', Argument: utils.RequiredArgument},
	{Name: "ntasks-per-core", Argument: utils.RequiredArgument},
	{Name: "ntasks-per-gpu", Argument: utils.RequiredArgument},
	{Name: "ntasks-per-node", Argument: utils.RequiredArgument},
	{Name: "ntasks-per-socket", Argument: utils.RequiredArgument},
	{Name: "ntasks-per-tres", Argument: utils.RequiredArgument},
	{Name: "oom-kill-step", Argument: utils.OptionalArgument},
	{Name: "open-mode", Argument: utils.RequiredArgument},
	{Name: "output", Short: 'o', Argument: utils.RequiredArgument},
	{Name: "overcommit", Short: 'O'},
	{Name: "overlap", Argument: utils.OptionalArgument},
	{Name: "oversubscribe", Short: 's'},
	{Name: "pack-group", Argument: utils.RequiredArgument},
	{Name: "parsable"},
	{Name: "partition", Short: 'p', Argument: utils.RequiredArgument},
	{Name: "prefer", Argument: utils.RequiredArgument},
	{Name: "preserve-env", Short: 'E'},
	{Name: "priority", Argument: utils.RequiredArgument},
	{Name: "profile", Argument: utils.RequiredArgument},
	{Name: "prolog", Argument: utils.RequiredArgument},
	{Name: "propagate", Argument: utils.OptionalArgument},
	{Name: "pty", Argument: utils.OptionalArgument},
	{Name: "qos", Short: 'q', Argument: utils.RequiredArgument},
	{Name: "quiet", Short: 'Q'},
	{Name: "quit-on-interrupt"},
	{Name: "reboot"},
	{Name: "relative", Short: 'r', Argument: utils.RequiredArgument},
	{Name: "relay-io", Argument: utils.RequiredArgument},
	{Name: "reservation", Argument: utils.RequiredArgument},
	{Name: "resources", Argument: utils.RequiredArgument},
	{Name: "resv-ports", Argument: utils.OptionalArgument},
	{Name: "runtime", Argument: utils.RequiredArgument},
	{Name: "segment", Argument: utils.RequiredArgument},
	{Name: "send-libs", Argument: utils.OptionalArgument},
	{Name: "signal", Argument: utils.RequiredArgument},
	{Name: "slurmd-debug", Argument: utils.RequiredArgument},
	{Name: "sockets-per-node", Argument: utils.RequiredArgument},
	{Name: "spread-job"},
	{Name: "spread-segments"},
	{Name: "step-dependency", Argument: utils.RequiredArgument},
	{Name: "stepmgr"},
	{Name: "switches", Argument: utils.RequiredArgument},
	{Name: "task-epilog", Argument: utils.RequiredArgument},
	{Name: "task-prolog", Argument: utils.RequiredArgument},
	{Name: "tasks-per-node", Argument: utils.RequiredArgument},
	{Name: "test-only"},
	{Name: "thread-spec", Argument: utils.RequiredArgument},
	{Name: "threads", Short: 'T', Argument: utils.RequiredArgument},
	{Name: "threads-per-core", Argument: utils.RequiredArgument},
	{Name: "time", Short: 't', Argument: utils.RequiredArgument},
	{Name: "time-min", Argument: utils.RequiredArgument},
	{Name: "tmp", Argument: utils.RequiredArgument},
	{Name: "treewidth", Argument: utils.RequiredArgument},
	{Name: "tres-bind", Argument: utils.RequiredArgument},
	{Name: "tres-per-task", Argument: utils.RequiredArgument},
	{Name: "unbuffered", Short: 'u'},
	{Name: "usage"},
	{Name: "use-min-nodes"},
	{Name: "verbose", Short: 'v'},
	{Name: "version", Short: 'V'},
	{Name: "wait", Short: 'W', Argument: utils.RequiredArgument},
	{Name: "wait-for-children"},
	{Name: "wckey", Argument: utils.RequiredArgument},
	{Name: "whole"},
	{Name: "x11", Argument: utils.OptionalArgument},
}

// srunUnsupportedOptions lists Slurm srun options whose underlying features
// are not implemented in CraneSched. They are accepted with a warning without
// modifying the submitted RPC payload.
var srunUnsupportedOptions = map[string]struct{}{
	"accel-bind":           {},
	"acctg-freq":           {},
	"async":                {},
	"bb":                   {},
	"bbf":                  {},
	"bcast":                {},
	"bcast-exclude":        {},
	"cluster":              {},
	"cluster-constraint":   {},
	"clusters":             {},
	"compress":             {},
	"consolidate-segments": {},
	"constraint":           {},
	"container":            {},
	"container-id":         {},
	"container-type":       {},
	"context":              {},
	"contiguous":           {},
	"core-spec":            {},
	"cores-per-socket":     {},
	"cpu-freq":             {},
	"cpus-per-gpu":         {},
	"debugger-test":        {},
	"delay-boot":           {},
	"disable-status":       {},
	"distribution":         {},
	"epilog":               {},
	"extra":                {},
	"extra-node-info":      {},
	"gpu-bind":             {},
	"gpu-freq":             {},
	"gpus-per-socket":      {},
	"gpus-per-task":        {},
	"gres-flags":           {},
	"het-group":            {},
	"hint":                 {},
	"ignore-signals":       {},
	"immediate":            {},
	"interactive":          {},
	"kill-on-bad-exit":     {},
	"kv":                   {},
	"label":                {},
	"layout":               {},
	"max-pids":             {},
	"mcs-label":            {},
	"mem-bind":             {},
	"mem-per-gpu":          {},
	"mem-update":           {},
	"mincpus":              {},
	"msg-timeout":          {},
	"multi-prog":           {},
	"network":              {},
	"nice":                 {},
	"no-allocate":          {},
	"no-kill":              {},
	"ntasks-per-core":      {},
	"ntasks-per-gpu":       {},
	"ntasks-per-socket":    {},
	"ntasks-per-tres":      {},
	"oom-kill-step":        {},
	"overcommit":           {},
	"overlap":              {},
	"oversubscribe":        {},
	"pack-group":           {},
	"parsable":             {},
	"prefer":               {},
	"preserve-env":         {},
	"priority":             {},
	"profile":              {},
	"prolog":               {},
	"propagate":            {},
	"reboot":               {},
	"relative":             {},
	"relay-io":             {},
	"resources":            {},
	"resv-ports":           {},
	"runtime":              {},
	"segment":              {},
	"send-libs":            {},
	"signal":               {},
	"slurmd-debug":         {},
	"sockets-per-node":     {},
	"spread-job":           {},
	"spread-segments":      {},
	"step-dependency":      {},
	"stepmgr":              {},
	"switches":             {},
	"test-only":            {},
	"thread-spec":          {},
	"threads":              {},
	"threads-per-core":     {},
	"time-min":             {},
	"tmp":                  {},
	"treewidth":            {},
	"tres-bind":            {},
	"use-min-nodes":        {},
	"wait":                 {},
	"wait-for-children":    {},
	"whole":                {},
}

const srunHelpText = `Allocate resource and run executable interactive

Usage:
  srun [flags] executable

Flags:
  -A, --account string              charge job to specified account
  -b, --begin string                defer job until specified time
  -D, --chdir string                change remote current working directory
      --comment string              arbitrary comment
      --cpu-bind string             bind tasks to CPUs (threads or none, optionally with quiet/verbose)
  -c, --cpus-per-task number        number of CPUs required per task
      --deadline string             remove the job if no ending possible before this deadline
  -d, --dependency string           defer job until condition on jobid is satisfied
  -e, --error string                location of stderr redirection
      --exact                       use only the resources requested for the step
  -x, --exclude string              exclude a specific list of hosts
      --exclusive[=type]            allocate nodes in exclusive mode
      --export string               environment variables passed to launcher (ALL, NONE, or list)
      --external-launcher           create an external launcher step reusing parent allocation
  -G, --gpus string                 count of GPUs required for single-node job
      --gpus-per-node string        GPUs required per allocated node
      --gres string                 required generic resources per node
  -h, --help                        show this help message
  -H, --hold                        submit job in held state
  -i, --input string                location of stdin redirection
  -J, --job-name string             name of job or step
      --jobid uint                  run under already allocated job
  -L, --licenses string             required licenses
      --mail-type string            notify on state change
      --mail-user string            email notification recipient
      --mem string                  minimum amount of real memory per node
      --mem-per-cpu string          minimum amount of real memory per allocated CPU
      --mpi string                  type of MPI being used (none, pmix, pmi2, list)
  -F, --nodefile string             file containing list of hosts to allocate
  -w, --nodelist string             request a specific list of hosts
  -N, --nodes string                number of nodes on which to run (min[-max])
  -n, --ntasks uint                 number of tasks to run
      --ntasks-per-node uint        number of tasks to invoke on each node
      --open-mode string            open output/error files in append or truncate mode
  -o, --output string               location of stdout redirection
  -p, --partition string            partition requested
      --pty                         run task zero in pseudo terminal
  -q, --qos string                  quality of service
  -Q, --quiet                       quiet mode (suppress informational messages)
      --quit-on-interrupt           quit on single Ctrl-C
      --reservation string          allocate resources from named reservation
      --task-epilog string          run program after each task
      --task-prolog string          run program before each task
  -t, --time string                 time limit
      --tres-per-task string        list of TRES required per task (cpu=<n> supported)
      --usage                       display brief usage message
  -v, --verbose                     verbose mode (multiple -v's increase verbosity)
  -V, --version                     output version information and exit
      --wckey string                wckey to run job under
      --x11[=mode]                  enable X11 forwarding

Other standard Slurm srun options not yet implemented by CraneSched are
accepted with a warning and ignored so existing scripts can still run.
`

const srunUsageText = `Usage: srun [-N nnodes] [-n ntasks] [-i in] [-o out] [-e err]
            [-c ncpus] [-p partition] [--hold] [-t minutes]
            [-D path] [-J jobname] [--jobid=id] [--verbose]
            [--gres=list] [--licenses=names] [--qos=qos]
            [--mem=MB] [--mem-per-cpu=MB] [--mpi=type]
            [--account=name] [--dependency=type:jobid[+time]]
            [--comment=name] [--cpu-bind=...] [--ntasks-per-node=n]
            [--reservation=name] [--exact] [--exclusive]
            [--mail-type=type] [--mail-user=user] [--open-mode=append|truncate]
            [--prolog=fname] [--epilog=fname]
            [--task-prolog=fname] [--task-epilog=fname]
            [--begin=time] [--deadline=time] [--signal=[R:]num[@time]]
            [--gpus=n] [--gpus-per-node=n] [--pty] [--x11]
            [-F nodefile] [-w hosts...] [-x hosts...]
            [--wckey=wckey] [--quiet] [--unbuffered] [--quit-on-interrupt]
            executable [args...]
`

const srunCpuBindHelpText = `CPU bind options supported by CraneSched:
    --cpu-bind=         Bind tasks to CPUs
        q[uiet]         quietly bind before task runs (default)
        v[erbose]       verbosely report binding before task runs
        no[ne]          don't bind tasks to CPUs
        threads         auto-generated masks bind to threads
        help            show this help message
`

const srunMpiListText = `MPI plugin types are...
	none
	pmi2
	pmix
`

type srunOptionValue struct {
	value    string
	attached bool
	fromCLI  bool
}

type srunPlan struct {
	earlyExit   bool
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

func scanSrunCLI(args []string, now time.Time) ([]utils.Option, []string, string, bool, error) {
	scanner := utils.NewOptionScanner(args, srunSpecs, true)
	var cliFlags []utils.Option
	for {
		opt, err := scanner.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, nil, "", false, &srunGetoptError{err: err}
		}
		// Match Slurm's left-to-right getopt_long callbacks: options that exit
		// immediately short-circuit subsequent flags, while any preceding
		// invalid option fails before reaching them.
		switch opt.Name {
		case "help":
			return nil, nil, srunHelpText, true, nil
		case "usage":
			return nil, nil, srunUsageText, true, nil
		case "version":
			return nil, nil, slurmVersionText, true, nil
		case "autocomplete":
			return nil, nil, utils.CompleteOptions(srunSpecs, opt.Value), true, nil
		case "gres":
			if strings.EqualFold(opt.Value, "help") || strings.EqualFold(opt.Value, "list") {
				return nil, nil, "Generic resource (gres) specifications follow name[:type][:count] (e.g. gpu:1, gpu:a100:2).\n", true, nil
			}
		case "runtime":
			if strings.EqualFold(opt.Value, "list") {
				return nil, nil, "Container runtimes are not supported by CraneSched.\n", true, nil
			}
		case "mem-bind":
			if hasCommaTokenFold(opt.Value, "help") {
				return nil, nil, "Memory bind options are not supported by CraneSched.\n", true, nil
			}
		}
		if err := validateSrunCLIOccurrence(opt, now); err != nil {
			return nil, nil, "", false, err
		}
		cliFlags = append(cliFlags, opt)
	}
	return cliFlags, scanner.Operands(), "", false, nil
}

func hasCommaTokenFold(value, target string) bool {
	for tok := range strings.SplitSeq(value, ",") {
		if strings.EqualFold(strings.TrimSpace(tok), target) {
			return true
		}
	}
	return false
}

func parseSrun(args []string, environ []string, cwd string, now time.Time) (srunPlan, error) {
	cliFlags, operands, earlyOutput, earlyExit, err := scanSrunCLI(args, now)
	if err != nil {
		return srunPlan{}, err
	}
	if earlyExit {
		return srunPlan{earlyExit: true, earlyOutput: earlyOutput}, nil
	}

	env := utils.EnvironMap(environ)

	// Match Slurm src/srun/opt.c:854: --mpi=list (or SLURM_MPI_TYPE=list) exits
	// after CLI option scanning and before the missing-command check.
	effectiveMpi := strings.TrimSpace(env["SLURM_MPI_TYPE"])
	hasTestOnly := false
	for _, opt := range cliFlags {
		switch opt.Name {
		case "mpi":
			effectiveMpi = strings.TrimSpace(opt.Value)
		case "test-only":
			hasTestOnly = true
		}
	}
	if strings.EqualFold(effectiveMpi, "list") {
		return srunPlan{earlyExit: true, earlyOutput: srunMpiListText}, nil
	}
	if len(operands) == 0 && !hasTestOnly {
		return srunPlan{}, util.NewCraneErr(util.ErrorCmdArg, "Please specify program to run")
	}

	var warnings []string
	seenWarnings := make(map[string]struct{})
	warn := func(msg string) {
		if _, ok := seenWarnings[msg]; ok {
			return
		}
		seenWarnings[msg] = struct{}{}
		warnings = append(warnings, msg)
	}

	chosen := make(map[string]srunOptionValue)
	verboseCount := 0
	var memCLI, memPerCpuCLI bool
	var inputCLI, outputCLI bool
	var pendingEnvRemoteInput, pendingEnvRemoteOutput string

	recordOpt := func(name, val string, attached, fromCLI bool) {
		switch name {
		case "exact":
			// CraneSched already allocates exact step resources.
			return
		case "tasks-per-node":
			name = "ntasks-per-node"
		case "cpu_bind":
			name = "cpu-bind"
		case "cluster":
			name = "clusters"
		case "nodelist":
			delete(chosen, "nodefile")
		case "nodefile":
			delete(chosen, "nodelist")
		case "verbose":
			if fromCLI {
				verboseCount++
			} else if n, err := strconv.Atoi(strings.TrimSpace(val)); err == nil && n > 0 {
				verboseCount = n
			}
			chosen[name] = srunOptionValue{value: strconv.Itoa(verboseCount), attached: attached, fromCLI: fromCLI}
			return
		case "mem", "mem-per-cpu":
			if fromCLI {
				if name == "mem" {
					memCLI = true
				} else {
					memPerCpuCLI = true
				}
				// Discard warning-only --mem=0 / --mem-per-cpu=0 before replacing
				// any existing effective value from env or an earlier CLI flag.
				if b, err := utils.ParseSlurmMemory(strings.TrimSpace(val)); err == nil && b == 0 {
					warn(fmt.Sprintf("The feature --%s=0 (all memory on each allocated node) is not yet supported by Crane, the use is ignored.", name))
					return
				}
			}
		case "input", "output":
			normalized := normalizeSrunIOFlag(val)
			if fromCLI {
				if name == "input" {
					inputCLI = true
				} else {
					outputCLI = true
				}
				if isRemoteIOPattern(normalized) {
					warn(fmt.Sprintf("Remote file pattern in --%s=%s is not supported by Crane in interactive mode; the option is ignored.", name, val))
					return
				}
			} else if isRemoteIOPattern(normalized) {
				// Defer warning until after CLI overrides so a later supported env alias
				// or CLI local path overrides silently, while preserving any earlier
				// supported destination.
				if name == "input" {
					pendingEnvRemoteInput = val
				} else {
					pendingEnvRemoteOutput = val
				}
				return
			}
			if name == "input" {
				pendingEnvRemoteInput = ""
			} else {
				pendingEnvRemoteOutput = ""
			}
		}
		chosen[name] = srunOptionValue{value: val, attached: attached, fromCLI: fromCLI}
	}

	inCraneJob := env["CRANE_JOB_ID"] != ""
	explicitJobID, stepMode, inheritCurrentCraneJob, crossJobTarget, err := resolveSrunJobMode(cliFlags, env, inCraneJob)
	if err != nil {
		return srunPlan{}, err
	}

	applySrunEnvironment(env, inCraneJob, inheritCurrentCraneJob, stepMode, crossJobTarget, chosen, recordOpt)

	cliVerboseSeen := false
	for _, opt := range cliFlags {
		if opt.Name == "verbose" && !cliVerboseSeen {
			verboseCount = 0
			cliVerboseSeen = true
		}
		recordOpt(opt.Name, opt.Value, opt.Attached, true)
	}

	opts := crun.RunOptions{
		ExecutionSettings: crun.ExecutionSettings{
			ConfigFilePath:       util.DefaultConfigPath,
			SuppressProgress:     true,
			SlurmExitAggregation: true,
			ReturnConfigError:    true,
		},
		DebugLevel:       "info",
		JobID:            explicitJobID,
		AllowStepJobName: true,
		SkipMailWarning:  true,
	}

	// Match Slurm src/srun/opt.c:687, :980-982 and src/common/slurm_opt.c:5207,
	// :5309, :5493: an eligible SLURM_GPUS_PER_NODE (even empty) sets set_by_env
	// provenance, and step-mode CLI --gpus (-G) resets only the effective value
	// for resource construction while _validate_gres_vs_gpus_per_node still sees
	// the preserved CLI/env provenance bit.
	_, gpusPerNodeSet := chosen["gpus-per-node"]
	if !crossJobTarget {
		if _, ok := env["SLURM_GPUS_PER_NODE"]; ok {
			gpusPerNodeSet = true
		}
	}
	if stepMode {
		if gpusOpt, hasGpus := chosen["gpus"]; hasGpus && gpusOpt.fromCLI {
			if gpnOpt, hasGpn := chosen["gpus-per-node"]; hasGpn && !gpnOpt.fromCLI {
				delete(chosen, "gpus-per-node")
			}
		}
	}

	// Match Slurm src/srun/opt.c:984 (validate_options_salloc_sbatch_srun) ->
	// :1027 (-Q/-v) -> :1121 (--cpu-bind=help) -> :1134 (validate_hint_option /
	// --hint=help): run only the shared conflict checks that precede deferred
	// help exits without eagerly parsing later GPU payloads.
	if err := resolveSrunMemory(chosen, &opts, memCLI, memPerCpuCLI, warn); err != nil {
		return srunPlan{}, err
	}
	if err := resolveSrunCpusAndTres(chosen, &opts, inheritCurrentCraneJob, warn); err != nil {
		return srunPlan{}, err
	}
	if err := validateSrunGresVsGpusPerNode(chosen, gpusPerNodeSet); err != nil {
		return srunPlan{}, err
	}
	hostCount, err := resolveSrunNodelist(chosen, &opts, env, cwd, warn)
	if err != nil {
		return srunPlan{}, err
	}

	// Match Slurm src/srun/opt.c:1027 -> :1121 -> :1134: -Q/-v records a
	// verification error rather than exiting immediately, so --cpu-bind=help
	// and non-conflicting --hint=help still emit the diagnostic, print help,
	// and exit 0 without submitting.
	var earlyErrors []string
	if _, hasQuiet := chosen["quiet"]; hasQuiet && verboseCount > 0 {
		earlyErrors = append(earlyErrors, "don't specify both --verbose (-v) and --quiet (-Q)")
	}

	if v, ok := chosen["cpu-bind"]; ok && hasCommaTokenFold(v.value, "help") {
		return srunPlan{earlyExit: true, earlyOutput: srunCpuBindHelpText, earlyErrors: earlyErrors}, nil
	}
	if v, ok := chosen["hint"]; ok && strings.EqualFold(strings.TrimSpace(v.value), "help") {
		if isHintSuppressedByConflict(chosen) {
			delete(chosen, "hint")
		} else {
			return srunPlan{
				earlyExit:   true,
				earlyOutput: "Application hint options are not supported by CraneSched.\n",
				earlyErrors: earlyErrors,
			}, nil
		}
	}
	if len(earlyErrors) > 0 {
		return srunPlan{}, srunArgErr("%s", earlyErrors[0])
	}

	if pendingEnvRemoteInput != "" && !inputCLI {
		warn(fmt.Sprintf("Remote file pattern in --input=%s is not supported by Crane in interactive mode; the option is ignored.", pendingEnvRemoteInput))
	}
	if pendingEnvRemoteOutput != "" && !outputCLI {
		warn(fmt.Sprintf("Remote file pattern in --output=%s is not supported by Crane in interactive mode; the option is ignored.", pendingEnvRemoteOutput))
	}

	if verboseCount >= 2 {
		opts.DebugLevel = "trace"
	} else if verboseCount == 1 {
		opts.DebugLevel = "debug"
	}
	if _, ok := chosen["quiet"]; ok {
		opts.Quiet = true
	}
	if _, ok := chosen["quit-on-interrupt"]; ok {
		opts.QuitOnInterrupt = true
	}

	for _, name := range slices.Sorted(maps.Keys(chosen)) {
		if _, unsupported := srunUnsupportedOptions[name]; unsupported {
			warn(fmt.Sprintf("The feature --%s is not yet supported by Crane, the use is ignored.", name))
		}
	}

	if err := applySrunResourceOptions(chosen, &opts, stepMode, inheritCurrentCraneJob, hostCount, env, cwd, warn); err != nil {
		return srunPlan{}, err
	}
	if err := applySrunJobOnlyOptions(chosen, &opts, stepMode, now, warn); err != nil {
		return srunPlan{}, err
	}
	if err := applySrunExecutionOptions(chosen, &opts, stepMode, inputCLI, outputCLI, env, cwd, warn); err != nil {
		return srunPlan{}, err
	}
	if len(operands) == 0 {
		// --test-only without an executable: warn and exit without launching work.
		return srunPlan{
			earlyExit: true,
			warnings:  warnings,
		}, nil
	}

	return srunPlan{
		warnings:    warnings,
		opts:        opts,
		commandArgs: operands,
	}, nil
}

func resolveSrunJobMode(cliFlags []utils.Option, env map[string]string, inCraneJob bool) (*uint32, bool, bool, bool, error) {
	var jobIDOpt *utils.Option
	var parsedID uint32
	for i := range cliFlags {
		if cliFlags[i].Name == "jobid" {
			id, err := utils.ParseSlurmPositiveUint32(strings.TrimSpace(cliFlags[i].Value))
			if err != nil {
				return nil, false, false, false, srunArgErr("Invalid --jobid value %q: %v", cliFlags[i].Value, err)
			}
			jobIDOpt = &cliFlags[i]
			parsedID = id
		}
	}
	parseEnvJobID := func(raw string) (uint32, bool) {
		v, err := strconv.ParseUint(strings.TrimSpace(raw), 10, 32)
		if err != nil || v == 0 {
			return 0, false
		}
		return uint32(v), true
	}
	hasParentJob := inCraneJob || env["SLURM_JOB_ID"] != ""
	if jobIDOpt != nil {
		craneID, hasCraneID := parseEnvJobID(env["CRANE_JOB_ID"])
		slurmID, hasSlurmID := parseEnvJobID(env["SLURM_JOB_ID"])
		sameCraneJob := inCraneJob && hasCraneID && craneID == parsedID
		sameSlurmJob := !inCraneJob && hasSlurmID && slurmID == parsedID
		crossJobTarget := hasParentJob && !sameCraneJob && !sameSlurmJob
		return &parsedID, true, sameCraneJob, crossJobTarget, nil
	}
	if inCraneJob {
		return nil, true, true, false, nil
	}
	if v, ok := env["SLURM_JOB_ID"]; ok && v != "" {
		id, err := utils.ParseSlurmPositiveUint32(strings.TrimSpace(v))
		if err != nil {
			return nil, false, false, false, srunArgErr("Invalid SLURM_JOB_ID value %q: %v", v, err)
		}
		return &id, true, false, false, nil
	}
	return nil, false, false, false, nil
}

// validateSrunCLIOccurrence validates options whose Slurm getopt_long setters
// validate immediately (Slurm src/common/slurm_opt.c). String-stored options
// (COMMON_STRING_OPTION such as --dependency, --licenses, --gres, --nodelist,
// --nodefile, --exclude) are validated on the winning value in the verify phase.
func validateSrunCLIOccurrence(opt utils.Option, now time.Time) error {
	name := opt.Name
	switch name {
	case "tasks-per-node":
		name = "ntasks-per-node"
	case "cpu_bind":
		name = "cpu-bind"
	}
	switch name {
	case "jobid":
		if _, err := utils.ParseSlurmPositiveUint32(strings.TrimSpace(opt.Value)); err != nil {
			return srunArgErr("Invalid --jobid value %q: %v", opt.Value, err)
		}
	case "ntasks", "ntasks-per-node":
		if _, err := utils.ParseSlurmPositiveUint32(strings.TrimSpace(opt.Value)); err != nil {
			return srunArgErr("Invalid --%s value %q: %v", name, opt.Value, err)
		}
	case "cpus-per-task":
		if _, err := parseSrunPositiveInt32(strings.TrimSpace(opt.Value)); err != nil {
			return srunArgErr("Invalid --cpus-per-task value %q.", opt.Value)
		}
	case "nodes":
		if _, _, _, err := parseSrunNodes(strings.TrimSpace(opt.Value)); err != nil {
			return util.WrapCraneErr(util.ErrorCmdArg, "%v", err)
		}
	case "time":
		if _, err := utils.ParseSlurmTimeLimit(strings.TrimSpace(opt.Value)); err != nil {
			return srunArgErr("Invalid --time value %q: %v", opt.Value, err)
		}
	case "mem", "mem-per-cpu":
		if _, err := utils.ParseSlurmMemory(strings.TrimSpace(opt.Value)); err != nil {
			return srunArgErr("Invalid --%s value %q: %v", name, opt.Value, err)
		}
	case "begin", "deadline":
		if _, _, err := utils.ParseSlurmDate(strings.TrimSpace(opt.Value), now); err != nil {
			return srunArgErr("Invalid --%s specification %q.", name, opt.Value)
		}
	case "mail-type":
		if _, _, err := util.ParseSlurmMailType(opt.Value); err != nil {
			return srunArgErr("Invalid --mail-type value %q: %v", opt.Value, err)
		}
	case "exclusive":
		switch strings.ToLower(strings.TrimSpace(opt.Value)) {
		case "", "exclusive", "allocation", "user", "mcs", "topo", "oversubscribe":
		default:
			return srunArgErr("Invalid --exclusive value %q.", opt.Value)
		}
	case "x11":
		switch strings.ToLower(strings.TrimSpace(opt.Value)) {
		case "", "all", "first", "last", "batch":
		default:
			return srunArgErr("Invalid --x11 value %q.", opt.Value)
		}
	case "pty":
		if opt.Attached && opt.Value != "" {
			fd, err := strconv.Atoi(strings.TrimSpace(opt.Value))
			if err != nil || fd < 0 {
				return srunArgErr("Invalid --pty value %q.", opt.Value)
			}
		}
	case "open-mode":
		if _, err := utils.ParseSlurmOpenMode(strings.TrimSpace(opt.Value)); err != nil {
			return util.WrapCraneErr(util.ErrorCmdArg, "%v", err)
		}
	}
	return nil
}

func parseSrunPositiveInt32(s string) (uint32, error) {
	v, err := strconv.ParseUint(s, 10, 32)
	if err != nil || v == 0 || v > math.MaxInt32 {
		return 0, fmt.Errorf("expected positive integer, got %q", s)
	}
	return uint32(v), nil
}

func parseSrunFirstCSV(raw, flagName string) (string, bool, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", false, srunArgErr("Invalid --%s value %q.", flagName, raw)
	}
	if !strings.Contains(trimmed, ",") {
		return trimmed, false, nil
	}
	for p := range strings.SplitSeq(trimmed, ",") {
		if item := strings.TrimSpace(p); item != "" {
			return item, true, nil
		}
	}
	return "", false, srunArgErr("Invalid --%s value %q.", flagName, raw)
}

func resolveSrunCpusAndTres(
	chosen map[string]srunOptionValue,
	opts *crun.RunOptions,
	inheritCurrentCraneJob bool,
	warn func(string),
) error {
	if v, ok := chosen["cpus-per-task"]; ok {
		trimmed := strings.TrimSpace(v.value)
		if !v.fromCLI && inheritCurrentCraneJob {
			// Crane's JobManager may export fractional SLURM_CPUS_PER_TASK for parent native jobs.
			c, err := strconv.ParseFloat(trimmed, 64)
			if err != nil || math.IsNaN(c) || math.IsInf(c, 0) || c <= 0 {
				return srunArgErr("Invalid --cpus-per-task value %q.", v.value)
			}
			opts.CpusPerTask = c
			opts.CpusPerTaskSet = true
		} else {
			n, err := parseSrunPositiveInt32(trimmed)
			if err != nil {
				return srunArgErr("Invalid --cpus-per-task value %q.", v.value)
			}
			opts.CpusPerTask = float64(n)
			opts.CpusPerTaskSet = true
		}
	}
	if v, ok := chosen["tres-per-task"]; ok {
		cpuCount, err := parseSrunTresPerTask(v.value, warn)
		if err != nil {
			return srunArgErr("Invalid --tres-per-task value %q: %v", v.value, err)
		}
		if cpuCount > 0 {
			cpusOpt, hasCpus := chosen["cpus-per-task"]
			switch {
			case hasCpus && cpusOpt.fromCLI && v.fromCLI:
				// Slurm src/common/slurm_opt.c:5790 rejects both on the CLI even when counts match.
				return srunArgErr("You can not have --tres-per-task=cpu= and --cpus-per-task; please use one or the other.")
			case hasCpus && cpusOpt.fromCLI && !v.fromCLI:
				// CLI --cpus-per-task takes precedence over SLURM_TRES_PER_TASK.
			case hasCpus && !cpusOpt.fromCLI && v.fromCLI:
				// CLI --tres-per-task=cpu= takes precedence over SLURM_CPUS_PER_TASK.
				opts.CpusPerTask = float64(cpuCount)
				opts.CpusPerTaskSet = true
			case hasCpus && !cpusOpt.fromCLI && !v.fromCLI:
				if opts.CpusPerTask != float64(cpuCount) {
					return srunArgErr("cpus-per-task set by two different environment variables SLURM_CPUS_PER_TASK=%v != SLURM_TRES_PER_TASK=cpu=%d.", opts.CpusPerTask, cpuCount)
				}
			default:
				opts.CpusPerTask = float64(cpuCount)
				opts.CpusPerTaskSet = true
			}
		}
	}
	return nil
}

func resolveSrunNodelist(
	chosen map[string]srunOptionValue,
	opts *crun.RunOptions,
	env map[string]string,
	cwd string,
	warn func(string),
) (uint32, error) {
	if v, ok := chosen["nodelist"]; ok {
		hosts, err := parseSrunHostArg(v.value, "nodelist", cwd, false)
		if err != nil {
			return 0, err
		}
		opts.Nodelist = strings.Join(hosts, ",")
		return uint32(len(hosts)), nil
	}
	if v, ok := chosen["nodefile"]; ok {
		hosts, err := parseSrunHostArg(v.value, "nodefile", cwd, true)
		if err != nil {
			return 0, err
		}
		opts.Nodelist = strings.Join(hosts, ",")
		return uint32(len(hosts)), nil
	}
	if env["SLURM_HOSTFILE"] != "" {
		warn("The feature SLURM_HOSTFILE (arbitrary distribution) is not yet supported by Crane, the use is ignored.")
	}
	return 0, nil
}

func applySrunResourceOptions(
	chosen map[string]srunOptionValue,
	opts *crun.RunOptions,
	stepMode bool,
	inheritCurrentCraneJob bool,
	hostCount uint32,
	env map[string]string,
	cwd string,
	warn func(string),
) error {
	if v, ok := chosen["ntasks"]; ok {
		n, err := utils.ParseSlurmPositiveUint32(strings.TrimSpace(v.value))
		if err != nil {
			return srunArgErr("Invalid --ntasks value %q: %v", v.value, err)
		}
		opts.Ntasks = n
		opts.NtasksSet = true
	}
	if v, ok := chosen["ntasks-per-node"]; ok {
		n, err := utils.ParseSlurmPositiveUint32(strings.TrimSpace(v.value))
		if err != nil {
			return srunArgErr("Invalid --ntasks-per-node value %q: %v", v.value, err)
		}
		opts.NtasksPerNode = n
		opts.NtasksPerNodeSet = true
	}

	var nc srunNodeConstraint
	if v, ok := chosen["nodes"]; ok {
		minN, maxN, sparse, err := parseSrunNodes(strings.TrimSpace(v.value))
		if err != nil {
			return util.WrapCraneErr(util.ErrorCmdArg, "%v", err)
		}
		nc = srunNodeConstraint{
			set:     true,
			raw:     v.value,
			minN:    minN,
			maxN:    maxN,
			allowed: sparse,
		}
	}

	if hostCount > 0 && nc.set && nc.maxN < hostCount {
		return srunArgErr("Requested node count (%d) is fewer than nodes in --nodelist/--nodefile (%d).", nc.maxN, hostCount)
	}

	if v, ok := chosen["exclude"]; ok {
		hosts, err := parseSrunHostArg(v.value, "exclude", cwd, false)
		if err != nil {
			return err
		}
		opts.Excludes = strings.Join(hosts, ",")
	}

	if v, ok := chosen["time"]; ok {
		dur, err := utils.ParseSlurmTimeLimit(strings.TrimSpace(v.value))
		if err != nil {
			return srunArgErr("Invalid --time value %q: %v", v.value, err)
		}
		opts.TimeLimit = dur
	}

	gresInputs, err := parseSrunGresInputs(chosen, stepMode, env, warn)
	if err != nil {
		return err
	}
	gresMap, err := finalizeSrunNodesAndGpus(chosen, gresInputs, opts, &nc, hostCount, stepMode, inheritCurrentCraneJob, env, warn)
	if err != nil {
		return err
	}
	if gresMap != nil && len(gresMap.NameGresMap) > 0 {
		opts.Gres = gresMap
	}
	return nil
}

func resolveSrunMemory(
	chosen map[string]srunOptionValue,
	opts *crun.RunOptions,
	memCLI bool,
	memPerCpuCLI bool,
	warn func(string),
) error {
	memOpt, hasMem := chosen["mem"]
	memPerCpuOpt, hasMemPerCpu := chosen["mem-per-cpu"]

	var memVal, memPerCpuVal uint64
	if hasMem {
		b, err := utils.ParseSlurmMemory(strings.TrimSpace(memOpt.value))
		if err != nil {
			return srunArgErr("Invalid --mem value %q: %v", memOpt.value, err)
		}
		memVal = b
	}
	if hasMemPerCpu {
		b, err := utils.ParseSlurmMemory(strings.TrimSpace(memPerCpuOpt.value))
		if err != nil {
			return srunArgErr("Invalid --mem-per-cpu value %q: %v", memPerCpuOpt.value, err)
		}
		memPerCpuVal = b
	}

	if memCLI && memPerCpuCLI {
		return util.NewCraneErr(util.ErrorCmdArg, "--mem and --mem-per-cpu are mutually exclusive.")
	}

	// Determine representability before resolving CLI-vs-env conflicts so an
	// ignored --mem=0 / --mem-per-cpu=0 never wipes an existing env memory request.
	if hasMem && memVal == 0 {
		warn("The feature --mem=0 (all memory on each allocated node) is not yet supported by Crane, the use is ignored.")
		hasMem = false
	}
	if hasMemPerCpu && memPerCpuVal == 0 {
		warn("The feature --mem-per-cpu=0 (all memory on each allocated node) is not yet supported by Crane, the use is ignored.")
		hasMemPerCpu = false
	}

	if hasMem && hasMemPerCpu {
		switch {
		case memOpt.fromCLI && !memPerCpuOpt.fromCLI:
			hasMemPerCpu = false
		case memPerCpuOpt.fromCLI && !memOpt.fromCLI:
			hasMem = false
		default:
			return util.NewCraneErr(util.ErrorCmdArg, "--mem and --mem-per-cpu are mutually exclusive.")
		}
	}

	if hasMem {
		opts.MemPerNode = &memVal
	} else if hasMemPerCpu {
		opts.MemPerCpu = &memPerCpuVal
	}
	return nil
}

func applySrunJobOnlyOptions(
	chosen map[string]srunOptionValue,
	opts *crun.RunOptions,
	stepMode bool,
	now time.Time,
	warn func(string),
) error {
	if v, ok := chosen["partition"]; ok {
		if stepMode {
			warn("The option --partition/-p is ignored in step mode because nodes are already allocated.")
		} else {
			part, multi, err := parseSrunFirstCSV(v.value, "partition")
			if err != nil {
				return err
			}
			if multi {
				warn(fmt.Sprintf("Multiple partitions in --partition=%s are not supported by Crane; using first partition %q.", v.value, part))
			}
			opts.Partition = part
		}
	}
	if v, ok := chosen["account"]; ok && v.value != "" {
		if stepMode {
			warn("The option --account/-A is ignored in step mode because nodes are already allocated.")
		} else {
			opts.Account = v.value
		}
	}
	if v, ok := chosen["qos"]; ok && v.value != "" {
		if stepMode {
			warn("The option --qos/-q is ignored in step mode because nodes are already allocated.")
		} else {
			opts.Qos = v.value
		}
	}
	if v, ok := chosen["reservation"]; ok {
		if stepMode {
			warn("The option --reservation is ignored in step mode because nodes are already allocated.")
		} else {
			resv, multi, err := parseSrunFirstCSV(v.value, "reservation")
			if err != nil {
				return err
			}
			if multi {
				warn(fmt.Sprintf("Multiple reservations in --reservation=%s are not supported by Crane; using first reservation %q.", v.value, resv))
			}
			opts.Reservation = resv
		}
	}
	if _, ok := chosen["hold"]; ok {
		if stepMode {
			warn("The option --hold/-H is ignored in step mode because nodes are already allocated.")
		} else {
			opts.Hold = true
		}
	}
	if v, ok := chosen["wckey"]; ok {
		if stepMode {
			warn("The option --wckey is ignored in step mode because nodes are already allocated.")
		} else {
			w := v.value
			opts.Wckey = &w
		}
	}
	if v, ok := chosen["begin"]; ok {
		if stepMode {
			warn("The option --begin/-b is ignored in step mode because nodes are already allocated.")
		} else {
			t, _, err := utils.ParseSlurmDate(strings.TrimSpace(v.value), now)
			if err != nil {
				return srunArgErr("Invalid --begin specification %q.", v.value)
			}
			opts.BeginTime = timestamppb.New(t)
		}
	}
	if v, ok := chosen["deadline"]; ok {
		if stepMode {
			warn("The option --deadline is ignored in step mode because nodes are already allocated.")
		} else {
			t, _, err := utils.ParseSlurmDate(strings.TrimSpace(v.value), now)
			if err != nil {
				return srunArgErr("Invalid --deadline specification %q.", v.value)
			}
			opts.DeadlineTime = timestamppb.New(t)
		}
	}
	if opts.BeginTime != nil && opts.DeadlineTime != nil && opts.DeadlineTime.AsTime().Before(opts.BeginTime.AsTime()) {
		return srunArgErr("Incompatible --begin and --deadline time specification.")
	}
	if v, ok := chosen["licenses"]; ok {
		if stepMode {
			warn("The option --licenses/-L is ignored in step mode because nodes are already allocated.")
		} else {
			lics, isOr, err := parseSrunLicenses(v.value, warn)
			if err != nil {
				return srunArgErr("Invalid --licenses value %q: %v", v.value, err)
			}
			opts.Licenses = lics
			opts.IsLicensesOr = isOr
		}
	}
	if v, ok := chosen["dependency"]; ok && v.value != "" {
		if stepMode {
			warn("The option --dependency/-d is ignored in step mode because nodes are already allocated.")
		} else {
			deps, err := parseSrunDependencies(v.value, warn)
			if err != nil {
				return srunArgErr("Invalid --dependency value %q: %v", v.value, err)
			}
			opts.Dependencies = deps
		}
	}
	if v, ok := chosen["mail-type"]; ok {
		if stepMode {
			warn("The option --mail-type is ignored in step mode because nodes are already allocated.")
		} else {
			normalized, mailWarns, err := util.ParseSlurmMailType(v.value)
			if err != nil {
				return srunArgErr("Invalid --mail-type value %q: %v", v.value, err)
			}
			for _, mw := range mailWarns {
				warn(mw)
			}
			if kept := filterSupportedMailTypes(normalized); kept != "" {
				opts.MailType = kept
				opts.MailTypeSet = true
			}
		}
	}
	if v, ok := chosen["mail-user"]; ok {
		if stepMode {
			warn("The option --mail-user is ignored in step mode because nodes are already allocated.")
		} else {
			if _, err := util.ParseMailUser(v.value); err != nil {
				return srunArgErr("Invalid --mail-user value %q: %v", v.value, err)
			}
			opts.MailUser = v.value
			opts.MailUserSet = true
		}
	}
	return nil
}

func filterSupportedMailTypes(normalized string) string {
	var kept []string
	for tok := range strings.SplitSeq(normalized, ",") {
		switch tok {
		case "", "REQUEUE", "STAGE_OUT", "INVALID_DEPEND", "ARRAY_TASKS":
			continue
		default:
			kept = append(kept, tok)
		}
	}
	return strings.Join(kept, ",")
}

func normalizeSrunIOFlag(val string) string {
	switch strings.ToLower(strings.TrimSpace(val)) {
	case "all", "-":
		return "all"
	case "none":
		return "none"
	default:
		return val
	}
}

func applySrunExecutionOptions(
	chosen map[string]srunOptionValue,
	opts *crun.RunOptions,
	stepMode bool,
	inputCLI bool,
	outputCLI bool,
	env map[string]string,
	cwd string,
	warn func(string),
) error {
	if v, ok := chosen["job-name"]; ok && v.value != "" {
		opts.JobName = v.value
	}
	if v, ok := chosen["chdir"]; ok && v.value != "" {
		opts.Cwd = utils.JoinSlurmPath(cwd, v.value)
	}
	if v, ok := chosen["comment"]; ok && v.value != "" {
		opts.Comment = v.value
	}

	if v, ok := chosen["exclusive"]; ok {
		switch strings.ToLower(strings.TrimSpace(v.value)) {
		case "", "exclusive", "allocation":
			if stepMode {
				warn("The option --exclusive is ignored in step mode because nodes are already allocated.")
			} else {
				opts.Exclusive = true
			}
		case "user", "mcs", "topo", "oversubscribe":
			warn(fmt.Sprintf("The feature --exclusive=%s is not yet supported by Crane, the use is ignored.", v.value))
		default:
			return srunArgErr("Invalid --exclusive value %q.", v.value)
		}
	}

	if v, ok := chosen["external-launcher"]; ok {
		lower := strings.ToLower(strings.TrimSpace(v.value))
		if lower != "0" && lower != "false" && lower != "no" {
			if !stepMode {
				warn("The option --external-launcher only applies to step mode; ignored in standalone job mode.")
			} else {
				if v.attached && lower != "" && lower != "1" && lower != "true" && lower != "yes" {
					warn(fmt.Sprintf("Custom value --external-launcher=%s is not supported by Crane; enabling standard external launcher.", v.value))
				}
				opts.ExternalLauncher = true
			}
		}
	}

	if v, ok := chosen["cpu-bind"]; ok && v.value != "" {
		opts.CpuBinding = parseSrunCpuBind(v.value, warn)
	}
	if v, ok := chosen["mpi"]; ok && v.value != "" {
		opts.Mpi = parseSrunMpi(v.value, warn)
	}

	if v, ok := chosen["x11"]; ok {
		switch strings.ToLower(strings.TrimSpace(v.value)) {
		case "", "all":
			opts.X11 = true
			opts.X11Fwd = true
		case "first", "last", "batch":
			warn(fmt.Sprintf("The node-selection mode --x11=%s is not natively supported by Crane; enabling X11 forwarding.", v.value))
			opts.X11 = true
			opts.X11Fwd = true
		default:
			return srunArgErr("Invalid --x11 value %q.", v.value)
		}
	}

	if v, ok := chosen["pty"]; ok {
		if v.attached && v.value != "" {
			fd, err := strconv.Atoi(strings.TrimSpace(v.value))
			if err != nil || fd < 0 {
				return srunArgErr("Invalid --pty value %q.", v.value)
			}
			if fd == 0 {
				opts.Pty = true
			} else if term.IsTerminal(int(os.Stdin.Fd())) {
				warn(fmt.Sprintf("Custom terminal fd --pty=%s is not supported by Crane; using stdin for --pty.", v.value))
				opts.Pty = true
			} else {
				warn(fmt.Sprintf("Custom terminal fd --pty=%s is not supported by Crane and stdin is not a terminal; --pty is ignored.", v.value))
			}
		} else {
			opts.Pty = true
		}
	}

	if _, ok := chosen["unbuffered"]; ok && !opts.Pty {
		warn("The feature --unbuffered is not yet supported by Crane without --pty, the use is ignored.")
	}

	opts.InputSet = inputCLI
	if v, ok := chosen["input"]; ok && v.value != "" {
		opts.Input = normalizeSrunIOFlag(v.value)
		opts.InputSet = opts.InputSet || v.fromCLI
	}
	opts.OutputSet = outputCLI
	if v, ok := chosen["output"]; ok && v.value != "" {
		opts.Output = normalizeSrunIOFlag(v.value)
		opts.OutputSet = opts.OutputSet || v.fromCLI
	}
	if v, ok := chosen["error"]; ok && v.value != "" {
		opts.Err = normalizeSrunIOFlag(v.value)
		opts.ErrSet = v.fromCLI
	} else if opts.Output != "" {
		// Slurm srun routes stderr to the effective --output destination when --error is omitted.
		opts.Err = opts.Output
		opts.ErrSet = opts.OutputSet
	}
	if v, ok := chosen["open-mode"]; ok {
		appendMode, err := utils.ParseSlurmOpenMode(strings.TrimSpace(v.value))
		if err != nil {
			return util.WrapCraneErr(util.ErrorCmdArg, "%v", err)
		}
		opts.IoOpenModeAppend = &appendMode
		opts.LocalFileAppend = appendMode
	}

	if v, ok := chosen["task-prolog"]; ok && v.value != "" {
		opts.TaskProlog = v.value
	}
	if v, ok := chosen["task-epilog"]; ok && v.value != "" {
		opts.TaskEpilog = v.value
	}

	if v, ok := chosen["export"]; ok {
		opts.PrebuiltEnv = buildSrunExportEnv(env, v.value)
	}
	return nil
}

func applySrunEnvironment(
	env map[string]string,
	inCraneJob bool,
	inheritCurrentCraneJob bool,
	stepMode bool,
	crossJobTarget bool,
	chosen map[string]srunOptionValue,
	record func(name, val string, attached, fromCLI bool),
) {
	truthy := func(key string) bool {
		v, exists := env[key]
		if !exists {
			return false
		}
		trimmed := strings.TrimSpace(v)
		if trimmed == "" || strings.EqualFold(trimmed, "yes") || strings.EqualFold(trimmed, "true") {
			return true
		}
		if n, err := strconv.Atoi(trimmed); err == nil {
			return n != 0
		}
		return false
	}

	// Client- and step-scoped env vars apply regardless of target job ID.
	// SLURM_REMOTE_CWD is processed before SLURM_WORKING_DIR to match Slurm src/srun/opt.c.
	clientEnv := []struct {
		envKey  string
		optName string
	}{
		{"SLURM_CPU_BIND", "cpu-bind"},
		{"SLURM_MPI_TYPE", "mpi"},
		{"SLURM_OPEN_MODE", "open-mode"},
		{"SLURM_TASK_PROLOG", "task-prolog"},
		{"SLURM_TASK_EPILOG", "task-epilog"},
		{"SLURM_REMOTE_CWD", "chdir"},
		{"SLURM_STDINMODE", "input"},
		{"SRUN_INPUT", "input"},
		{"SLURM_STDOUTMODE", "output"},
		{"SRUN_OUTPUT", "output"},
		{"SLURM_STDERRMODE", "error"},
		{"SRUN_ERROR", "error"},
		{"SLURM_DEBUG", "verbose"},
	}
	for _, entry := range clientEnv {
		if v, ok := env[entry.envKey]; ok && v != "" {
			record(entry.optName, v, true, false)
		}
	}
	// Preserve explicit empty export env vars (Slurm src/srun/opt.c:594, :687):
	// present SRUN_EXPORT_ENV="" overrides SLURM_EXPORT_ENV=ALL and restricts export.
	if v, ok := env["SLURM_EXPORT_ENV"]; ok {
		record("export", v, true, false)
	}
	if v, ok := env["SRUN_EXPORT_ENV"]; ok {
		record("export", v, true, false)
	}
	if truthy("SLURM_UNBUFFEREDIO") {
		record("unbuffered", "", false, false)
	}

	// Allocation-scoped env vars must not leak into a different target --jobid.
	if !crossJobTarget {
		allocEnv := []struct {
			envKey  string
			optName string
		}{
			{"SLURM_ACCOUNT", "account"},
			{"SLURM_PARTITION", "partition"},
			{"SLURM_QOS", "qos"},
			{"SLURM_RESERVATION", "reservation"},
			{"SLURM_WCKEY", "wckey"},
			{"SLURM_DEPENDENCY", "dependency"},
			{"SLURM_TIMELIMIT", "time"},
			{"SLURM_MEM_PER_CPU", "mem-per-cpu"},
			{"SLURM_GRES", "gres"},
			{"SLURM_GPUS", "gpus"},
			{"SLURM_GPUS_PER_NODE", "gpus-per-node"},
			{"SLURM_TRES_PER_TASK", "tres-per-task"},
		}
		for _, entry := range allocEnv {
			if v, ok := env[entry.envKey]; ok && v != "" {
				record(entry.optName, v, true, false)
			}
		}

		if v, ok := env["SLURM_EXCLUSIVE"]; ok {
			lower := strings.ToLower(strings.TrimSpace(v))
			if lower != "0" && lower != "false" && lower != "no" {
				if lower == "1" || lower == "true" || lower == "yes" {
					record("exclusive", "", false, false)
				} else {
					record("exclusive", v, true, false)
				}
			}
		}

		if !inCraneJob {
			if v, ok := env["SLURM_EXTERNAL_LAUNCHER"]; ok {
				lower := strings.ToLower(strings.TrimSpace(v))
				if lower != "" && lower != "0" && lower != "false" && lower != "no" {
					record("external-launcher", v, true, false)
				}
			}
		}

		if v, ok := env["SLURM_JOB_NAME"]; ok && v != "" &&
			(!inCraneJob || (inheritCurrentCraneJob && (env["CRANE_JOB_NAME"] == "" || v != env["CRANE_JOB_NAME"]))) {
			record("job-name", v, true, false)
		}
		if v, ok := env["SLURM_WORKING_DIR"]; ok && v != "" &&
			(!inCraneJob || (inheritCurrentCraneJob && (env["CRANE_WORKING_DIR"] == "" || v != env["CRANE_WORKING_DIR"]))) {
			record("chdir", v, true, false)
		}

		// Read Slurm resource env vars outside Crane jobs, or inside the current Crane
		// job when crun does not already inherit the same value from CRANE_* (e.g.,
		// SLURM_CPUS_PER_TASK, allocations started by calloc/salloc, or explicit user
		// overrides of SLURM_* inside a batch script).
		if !inCraneJob || inheritCurrentCraneJob {
			if v, ok := env["SLURM_JOB_NUM_NODES"]; ok && v != "" &&
				(!inCraneJob || env["CRANE_JOB_NUM_NODES"] == "" || strings.TrimSpace(v) != strings.TrimSpace(env["CRANE_JOB_NUM_NODES"])) {
				record("nodes", v, true, false)
			}
			craneNtasks := strings.TrimSpace(env["CRANE_NTASKS"])
			if v, ok := env["SLURM_NPROCS"]; ok && v != "" &&
				(!inCraneJob || craneNtasks == "" || strings.TrimSpace(v) != craneNtasks) {
				record("ntasks", v, true, false)
			}
			if v, ok := env["SLURM_NTASKS"]; ok && v != "" &&
				(!inCraneJob || craneNtasks == "" || strings.TrimSpace(v) != craneNtasks) {
				record("ntasks", v, true, false)
			}
			if v, ok := env["SLURM_NTASKS_PER_NODE"]; ok && v != "" &&
				(!inCraneJob || env["CRANE_NTASKS_PER_NODE"] == "" || strings.TrimSpace(v) != strings.TrimSpace(env["CRANE_NTASKS_PER_NODE"])) {
				record("ntasks-per-node", v, true, false)
			}
			if v, ok := env["SLURM_CPUS_PER_TASK"]; ok && v != "" {
				record("cpus-per-task", v, true, false)
			}
			if v, ok := env["SLURM_MEM_PER_NODE"]; ok && v != "" {
				craneMem := strings.TrimSpace(env["CRANE_MEM_PER_NODE"])
				trimmed := strings.TrimSpace(v)
				if !inCraneJob || craneMem == "" || (trimmed != craneMem && trimmed != strings.TrimSuffix(craneMem, "M")) {
					record("mem", v, true, false)
				}
			}
		}
	}

	unsupportedEnv := []struct {
		envKey  string
		optName string
		boolOpt bool
	}{
		{"SLURM_ACCTG_FREQ", "acctg-freq", false},
		{"SLURM_BCAST", "bcast", false},
		{"SLURM_BCAST_EXCLUDE", "bcast-exclude", false},
		{"SLURM_BURST_BUFFER", "bb", false},
		{"SLURM_CLUSTERS", "clusters", false},
		{"SLURM_CLUSTER_CONSTRAINT", "cluster-constraint", false},
		{"SLURM_COMPRESS", "compress", false},
		{"SLURM_CONSOLIDATE_SEGMENTS", "consolidate-segments", true},
		{"SLURM_CONSTRAINT", "constraint", false},
		{"SLURM_CONTAINER", "container", false},
		{"SLURM_CORE_SPEC", "core-spec", false},
		{"SLURM_CPU_FREQ_REQ", "cpu-freq", false},
		{"SLURM_CPUS_PER_GPU", "cpus-per-gpu", false},
		{"SLURM_DELAY_BOOT", "delay-boot", false},
		{"SLURM_DISABLE_STATUS", "disable-status", true},
		{"SLURM_DISTRIBUTION", "distribution", false},
		{"SLURM_EPILOG", "epilog", false},
		{"SLURM_GPU_BIND", "gpu-bind", false},
		{"SLURM_GPU_FREQ", "gpu-freq", false},
		{"SLURM_GPUS_PER_SOCKET", "gpus-per-socket", false},
		{"SLURM_GPUS_PER_TASK", "gpus-per-task", false},
		{"SLURM_GRES_FLAGS", "gres-flags", false},
		{"SLURM_HINT", "hint", false},
		{"SLURM_KILL_BAD_EXIT", "kill-on-bad-exit", false},
		{"SLURM_LABELIO", "label", true},
		{"SLURM_MEM_BIND", "mem-bind", false},
		{"SLURM_MEM_PER_GPU", "mem-per-gpu", false},
		{"SLURM_NCORES_PER_SOCKET", "cores-per-socket", false},
		{"SLURM_NETWORK", "network", false},
		{"SLURM_NO_KILL", "no-kill", false},
		{"SLURM_NSOCKETS_PER_NODE", "sockets-per-node", false},
		{"SLURM_NTASKS_PER_CORE", "ntasks-per-core", false},
		{"SLURM_NTASKS_PER_GPU", "ntasks-per-gpu", false},
		{"SLURM_NTASKS_PER_TRES", "ntasks-per-tres", false},
		{"SLURM_OOM_KILL_STEP", "oom-kill-step", false},
		{"SLURM_OVERCOMMIT", "overcommit", true},
		{"SLURM_OVERLAP", "overlap", true},
		{"SLURM_PROFILE", "profile", false},
		{"SLURM_PROLOG", "prolog", false},
		{"SLURM_RELAY_IO", "relay-io", false},
		{"SLURM_REQ_SWITCH", "switches", false},
		{"SLURM_RESV_PORTS", "resv-ports", false},
		{"SLURM_SEND_LIBS", "send-libs", false},
		{"SLURM_SIGNAL", "signal", false},
		{"SLURM_SPREAD_JOB", "spread-job", true},
		{"SLURM_SPREAD_SEGMENTS", "spread-segments", true},
		{"SLURM_SRUN_MULTI", "multi-prog", true},
		{"SLURM_THREAD_SPEC", "thread-spec", false},
		{"SLURM_THREADS", "threads", false},
		{"SLURM_THREADS_PER_CORE", "threads-per-core", false},
		{"SLURM_TRES_BIND", "tres-bind", false},
		{"SLURM_USE_MIN_NODES", "use-min-nodes", true},
		{"SLURM_WAIT", "wait", false},
		{"SLURM_WAIT4SWITCH", "switches", false},
		{"SLURMD_DEBUG", "slurmd-debug", false},
		{"SRUN_CONTAINER", "container", false},
		{"SRUN_CONTAINER_ID", "container-id", false},
		{"SRUN_RUNTIME", "runtime", false},
		{"SRUN_SEGMENT_SIZE", "segment", false},
	}
	for _, entry := range unsupportedEnv {
		if entry.boolOpt {
			if truthy(entry.envKey) {
				record(entry.optName, "", false, false)
			}
		} else if v, ok := env[entry.envKey]; ok && v != "" {
			record(entry.optName, v, true, false)
		}
	}
}

type srunNodeConstraint struct {
	set     bool
	raw     string
	minN    uint32
	maxN    uint32
	allowed []uint32 // non-nil only for sparse node-count sets (e.g. 1,3 or 1-5:2)
}

var srunRemoteIOPatternRe = regexp.MustCompile(`%%|%(\d*)([AabjJrsNntuUx])`)

// isRemoteIOPattern reports whether pattern contains compute-node-only Slurm
// filename tokens (%A, %a, %N, %n, %t) that trigger Craned remote file I/O
// rather than client-side stream forwarding.
func isRemoteIOPattern(val string) bool {
	if val == "" || strings.Contains(val, "\\") {
		return false
	}
	lower := strings.ToLower(strings.TrimSpace(val))
	if lower == "all" || lower == "-" || lower == "none" {
		return false
	}
	if _, err := strconv.ParseUint(val, 10, 32); err == nil {
		return false
	}
	for _, m := range srunRemoteIOPatternRe.FindAllStringSubmatch(val, -1) {
		if m[0] == "%%" || len(m) < 3 {
			continue
		}
		switch m[2] {
		case "A", "a", "N", "n", "t":
			return true
		}
	}
	return false
}

// slurmExplicitGresMatchesGpu mirrors Slurm src/common/slurm_opt.c:1809, :5487
// and src/interfaces/gres.c:15282 (gres_prepend_tres_type + case-sensitive
// xstrstr(opt->gres, "gres/gpu")).
func slurmExplicitGresMatchesGpu(gresVal string) bool {
	parts := strings.Split(gresVal, ",")
	for i, part := range parts {
		parts[i] = strings.TrimSpace(part)
	}
	prefixed := "gres/" + strings.Join(parts, ",gres/")
	prefixed = strings.ReplaceAll(prefixed, "gres/gres/", "gres/")
	return strings.Contains(prefixed, "gres/gpu")
}

// validateSrunGresVsGpusPerNode mirrors Slurm src/common/slurm_opt.c:5479
// (_validate_gres_vs_gpus_per_node), checking only the --gres=gpu vs
// --gpus-per-node conflict that precedes deferred help without parsing
// unrelated --gpus payloads. gpusPerNodeSet preserves CLI/env provenance even
// for an empty SLURM_GPUS_PER_NODE or after a step-mode CLI -G reset
// (slurm_opt.c:5207, :5309, :5493).
func validateSrunGresVsGpusPerNode(chosen map[string]srunOptionValue, gpusPerNodeSet bool) error {
	gresOpt, hasGresOpt := chosen["gres"]
	if !hasGresOpt || !gpusPerNodeSet {
		return nil
	}
	gresVal := strings.TrimSpace(gresOpt.value)
	if gresVal == "" || strings.EqualFold(gresVal, "none") {
		return nil
	}
	if slurmExplicitGresMatchesGpu(gresVal) {
		return util.NewCraneErr(util.ErrorCmdArg, "--gpus-per-node and --gres=gpu are mutually exclusive.")
	}
	return nil
}

type srunGresInputs struct {
	result     *protos.GresMap
	perNodeGpu *protos.GresCount
	perJobGpu  *protos.GresCount
}

func parseSrunGresInputs(
	chosen map[string]srunOptionValue,
	stepMode bool,
	env map[string]string,
	warn func(string),
) (srunGresInputs, error) {
	gresOpt, hasExplicitGres := chosen["gres"]
	// Step-only SLURM_STEP_GRES fallback applies during step construction
	// after option verification / deferred help (Slurm src/srun/launch.c:1054),
	// and remains distinct from explicit --gres / SLURM_GRES so representable
	// per-node GPU records merge with --gpus-per-node per gres_step_state_validate.
	var stepGresVal string
	hasStepGres := false
	if stepMode && !hasExplicitGres {
		if v, ok := env["SLURM_STEP_GRES"]; ok && v != "" {
			stepGresVal = v
			hasStepGres = true
		}
	}
	gpusOpt, hasGpusOpt := chosen["gpus"]
	gpusPerNodeOpt, hasGpusPerNodeOpt := chosen["gpus-per-node"]

	if hasExplicitGres && strings.TrimSpace(gresOpt.value) == "" {
		return srunGresInputs{}, srunArgErr("Invalid --gres specification %q: empty value", gresOpt.value)
	}
	if hasGpusOpt && strings.TrimSpace(gpusOpt.value) == "" {
		return srunGresInputs{}, srunArgErr("Invalid --gpus specification %q: empty value", gpusOpt.value)
	}
	if hasGpusPerNodeOpt && strings.TrimSpace(gpusPerNodeOpt.value) == "" {
		return srunGresInputs{}, srunArgErr("Invalid --gpus-per-node specification %q: empty value", gpusPerNodeOpt.value)
	}

	effectiveGresVal := gresOpt.value
	if !hasExplicitGres && hasStepGres {
		effectiveGresVal = stepGresVal
	}
	hasGresOpt := hasExplicitGres || hasStepGres
	gresIsNone := hasGresOpt && strings.EqualFold(strings.TrimSpace(effectiveGresVal), "none")
	hasGres := hasGresOpt && !gresIsNone
	hasGpus := hasGpusOpt
	hasGpusPerNode := hasGpusPerNodeOpt

	// In step mode, effective gres=none (from --gres=none, SLURM_GRES=none, or
	// SLURM_STEP_GRES=none) suppresses both per-node and aggregate step GPUs
	// (Slurm launch.c:1065, stepmgr.c:4331). In standalone job allocations,
	// --gres=none only omits the --gres clause while --gpus / --gpus-per-node
	// remain active (Slurm slurm_opt.c:6473-6483).
	if stepMode && gresIsNone {
		hasGpusPerNode = false
		hasGpus = false
	}

	var result *protos.GresMap
	if hasGres {
		gresMap, err := parseSrunGresSpec(effectiveGresVal, hasStepGres, warn)
		if err != nil {
			if hasStepGres {
				return srunGresInputs{}, srunArgErr("Invalid SLURM_STEP_GRES specification %q: %v", effectiveGresVal, err)
			}
			return srunGresInputs{}, srunArgErr("Invalid --gres specification %q: %v", effectiveGresVal, err)
		}
		result = gresMap
	}

	var gresGpu *protos.GresCount
	if result != nil {
		gresGpu = result.NameGresMap[util.GresGpuName]
	}

	var perNodeGpu *protos.GresCount
	if hasGpusPerNode {
		spec := strings.TrimSpace(gpusPerNodeOpt.value)
		if spec != "0" {
			gpuMap, err := parseSrunGpuListRaw(spec)
			if err != nil {
				return srunGresInputs{}, srunArgErr("Invalid --gpus-per-node specification %q: %v", spec, err)
			}
			gpnGpu := gpuMap.NameGresMap[util.GresGpuName]
			if gpnGpu != nil && gresGpu != nil {
				// Explicit --gres=gpu vs --gpus-per-node is rejected earlier in
				// validateSrunGresVsGpusPerNode; here gresGpu comes from
				// SLURM_STEP_GRES appended after --gpus-per-node per Slurm
				// launch.c:1066-1074 and gres_step_state_validate. Final total
				// validation runs after overlay replacements in mergeSrunGresCount.
				merged, err := mergeSrunGresCount(gpnGpu, gresGpu, util.GresGpuName)
				if err != nil {
					return srunGresInputs{}, srunArgErr("Invalid GRES specification: %v", err)
				}
				perNodeGpu = merged
			} else if gpnGpu != nil {
				if err := finalizeGresMapTotals(gpuMap); err != nil {
					return srunGresInputs{}, srunArgErr("Invalid --gpus-per-node specification %q: %v", spec, err)
				}
				perNodeGpu = gpnGpu
			} else {
				perNodeGpu = gresGpu
			}
		} else if gresGpu != nil {
			perNodeGpu = gresGpu
		}
	} else if gresGpu != nil {
		perNodeGpu = gresGpu
	}

	var perJobGpu *protos.GresCount
	if hasGpus {
		spec := strings.TrimSpace(gpusOpt.value)
		if spec != "0" {
			gpuMap, err := parseSrunGpuList(spec)
			if err != nil {
				return srunGresInputs{}, srunArgErr("Invalid --gpus specification %q: %v", spec, err)
			}
			perJobGpu = gpuMap.NameGresMap[util.GresGpuName]
		}
	}

	return srunGresInputs{
		result:     result,
		perNodeGpu: perNodeGpu,
		perJobGpu:  perJobGpu,
	}, nil
}

func finalizeSrunNodesAndGpus(
	chosen map[string]srunOptionValue,
	inputs srunGresInputs,
	opts *crun.RunOptions,
	nc *srunNodeConstraint,
	hostCount uint32,
	stepMode bool,
	inheritCurrentCraneJob bool,
	env map[string]string,
	warn func(string),
) (*protos.GresMap, error) {
	result := inputs.result
	perNodeGpu := inputs.perNodeGpu
	perJobGpu := inputs.perJobGpu

	// Reconcile compatible aggregate (--gpus) and per-node (--gpus-per-node / --gres=gpu)
	// GPU requests per type against the original node set and task count before
	// collapsing ranges or sparse sets (Slurm src/interfaces/gres.c:9830, :10294, :13086, :13203).
	gpuPinned := false
	if perJobGpu != nil && perNodeGpu != nil {
		remaining, pinned, err := reconcilePerJobAndPerNodeGpu(perJobGpu, perNodeGpu, nc, hostCount, opts, stepMode)
		if err != nil {
			return nil, err
		}
		gpuPinned = pinned
		perJobGpu = remaining
	}

	if err := finalizeSrunNodes(chosen, nc, hostCount, gpuPinned, opts, stepMode, inheritCurrentCraneJob, env, warn); err != nil {
		return nil, err
	}

	if perJobGpu != nil {
		if !stepMode {
			if err := applyJobPerJobGpuNodeBounds(perJobGpu, opts); err != nil {
				return nil, err
			}
		}
		effectiveNodes := uint32(1)
		if opts.NodesSet {
			effectiveNodes = max(opts.NodesMin, opts.NodesMax)
		} else if inheritCurrentCraneJob && env["CRANE_JOB_NUM_NODES"] != "" {
			if n, err := strconv.ParseUint(env["CRANE_JOB_NUM_NODES"], 10, 32); err == nil && n > 1 {
				effectiveNodes = uint32(n)
			}
		} else if opts.NtasksSet && opts.Ntasks > 1 {
			if opts.NtasksPerNodeSet && opts.NtasksPerNode > 0 {
				effectiveNodes = (opts.Ntasks-1)/opts.NtasksPerNode + 1
			} else if !stepMode {
				effectiveNodes = opts.Ntasks
			}
		}
		if opts.NtasksSet && opts.Ntasks > 0 && effectiveNodes > opts.Ntasks {
			effectiveNodes = opts.Ntasks
		}
		if effectiveNodes > 1 {
			warn("The feature --gpus across multiple nodes is not yet supported by Crane, the use is ignored.")
		} else if perNodeGpu != nil {
			merged, err := mergeSrunGresCount(perNodeGpu, perJobGpu, util.GresGpuName)
			if err != nil {
				return nil, srunArgErr("Invalid GRES specification: %v", err)
			}
			perNodeGpu = merged
		} else {
			perNodeGpu = perJobGpu
		}
	}

	if perNodeGpu != nil {
		if result == nil {
			result = &protos.GresMap{NameGresMap: make(map[string]*protos.GresCount)}
		}
		result.NameGresMap[util.GresGpuName] = perNodeGpu
	}
	return result, nil
}

// applyJobPerJobGpuNodeBounds enforces Slurm src/common/slurm_opt.c:6518-6525
// and src/interfaces/gres.c:10021-10033 for each aggregate-only --gpus record
// in standalone job allocations: each record requires count >= min_nodes (from
// explicit -N/hostlist or ntasks/ntasks-per-node) and caps max_nodes <= count.
func applyJobPerJobGpuNodeBounds(perJob *protos.GresCount, opts *crun.RunOptions) error {
	var minNodes, maxNodes uint32
	hasMinNodes := false
	hasMaxNodes := false
	if opts.NodesSet {
		minNodes = opts.NodesMin
		maxNodes = opts.NodesMax
		hasMinNodes = true
		hasMaxNodes = true
	} else if opts.NtasksSet && opts.Ntasks > 0 && opts.NtasksPerNodeSet && opts.NtasksPerNode > 0 {
		minNodes = (opts.Ntasks-1)/opts.NtasksPerNode + 1
		hasMinNodes = true
	}
	if !hasMinNodes {
		return nil
	}
	minCount := perJob.Total
	if len(perJob.Specified) > 0 {
		minCount = math.MaxUint64
		for _, cnt := range perJob.Specified {
			if cnt < minCount {
				minCount = cnt
			}
		}
	}
	if minCount < uint64(minNodes) {
		return util.NewCraneErr(util.ErrorCmdArg, "Failed to validate job spec: --gpus < -N.")
	}
	if hasMaxNodes && minCount < uint64(maxNodes) {
		opts.NodesMax = uint32(minCount)
	}
	return nil
}

func disjointPerJobGpu(perJob, perNode *protos.GresCount) *protos.GresCount {
	var disjoint map[string]uint64
	var disjointTotal uint64
	for k, jobCnt := range perJob.Specified {
		if _, ok := perNode.Specified[k]; !ok {
			if disjoint == nil {
				disjoint = make(map[string]uint64)
			}
			disjoint[k] = jobCnt
			disjointTotal += jobCnt
		}
	}
	if len(disjoint) == 0 {
		return nil
	}
	return &protos.GresCount{
		Total:     disjointTotal,
		Specified: disjoint,
	}
}

func reconcilePerJobAndPerNodeGpu(
	perJob *protos.GresCount,
	perNode *protos.GresCount,
	nc *srunNodeConstraint,
	hostCount uint32,
	opts *crun.RunOptions,
	stepMode bool,
) (remainingPerJob *protos.GresCount, pinned bool, err error) {
	// Slurm src/interfaces/gres.c:10294, :10669, :13203 rejects mixing typed and
	// untyped entries for the same GRES across dimensions (ESLURM_INVALID_GRES_TYPE).
	jobTyped := len(perJob.Specified) > 0
	nodeTyped := len(perNode.Specified) > 0
	if jobTyped != nodeTyped {
		return nil, false, util.NewCraneErr(util.ErrorCmdArg,
			"Failed to validate job spec: cannot mix typed and untyped gpu requests across --gpus and --gres/--gpus-per-node.")
	}

	// In step mode, Slurm gres_step_state_validate (src/interfaces/gres.c:13086,
	// :13098) does not run job-level ratio/node-pinning checks, and step
	// allocation prefers gres_per_node whenever present on a type
	// (src/stepmgr/gres_stepmgr.c:2679, :3578).
	if stepMode {
		if !jobTyped {
			return nil, false, nil
		}
		return disjointPerJobGpu(perJob, perNode), false, nil
	}

	var reqNodes uint64
	hasReqNodes := false
	if !jobTyped {
		if perNode.Total == 0 || perJob.Total%perNode.Total != 0 {
			return nil, false, util.NewCraneErr(util.ErrorCmdArg,
				"Failed to validate job spec: --gpus is not a multiple of --gres=gpu/--gpus-per-node.")
		}
		reqNodes = perJob.Total / perNode.Total
		hasReqNodes = true
	} else {
		for k, jobCnt := range perJob.Specified {
			if nodeCnt, ok := perNode.Specified[k]; ok {
				if nodeCnt == 0 || jobCnt%nodeCnt != 0 {
					return nil, false, util.NewCraneErr(util.ErrorCmdArg,
						"Failed to validate job spec: --gpus is not a multiple of --gres=gpu/--gpus-per-node.")
				}
				typeNodes := jobCnt / nodeCnt
				if !hasReqNodes {
					reqNodes = typeNodes
					hasReqNodes = true
				} else if typeNodes != reqNodes {
					return nil, false, util.NewCraneErr(util.ErrorCmdArg,
						"Failed to validate job spec: incompatible --gpus and --gpus-per-node node counts across GPU types.")
				}
			}
		}
		remainingPerJob = disjointPerJobGpu(perJob, perNode)
	}

	if !hasReqNodes {
		// Disjoint GPU types across --gpus and --gpus-per-node do not pin node
		// count; remainingPerJob is bounded by job node rules and merges on one node.
		return remainingPerJob, false, nil
	}

	if reqNodes == 0 || reqNodes > math.MaxUint32 {
		return nil, false, util.NewCraneErr(util.ErrorCmdArg,
			"Failed to validate job spec: incompatible --gpus and --gpus-per-node node count.")
	}

	if nc.set {
		if len(nc.allowed) > 0 {
			if !slices.Contains(nc.allowed, uint32(reqNodes)) {
				return nil, false, srunArgErr(
					"Failed to validate job spec: required nodes (%d) from --gpus and --gres=gpu/--gpus-per-node is not permitted by --nodes=%s.",
					reqNodes, nc.raw,
				)
			}
		} else if reqNodes < uint64(nc.minN) || reqNodes > uint64(nc.maxN) {
			return nil, false, srunArgErr(
				"Failed to validate job spec: required nodes (%d) from --gpus and --gres=gpu/--gpus-per-node falls outside --nodes (%d-%d).",
				reqNodes, nc.minN, nc.maxN,
			)
		}
	}
	if hostCount > 0 && reqNodes < uint64(hostCount) {
		return nil, false, srunArgErr(
			"Failed to validate job spec: required nodes (%d) from --gpus and --gres=gpu/--gpus-per-node is fewer than nodes in --nodelist/--nodefile (%d).",
			reqNodes, hostCount,
		)
	}

	// Crane's CheckJobArgs clamps NodeNum down to Ntasks, which would silently
	// under-allocate aggregate GPUs when reqNodes > Ntasks.
	if opts.NtasksSet && opts.Ntasks > 0 && reqNodes > uint64(opts.Ntasks) {
		return nil, false, srunArgErr(
			"Failed to validate job spec: --gpus and --gres=gpu/--gpus-per-node require %d nodes, which exceeds task count (%d).",
			reqNodes, opts.Ntasks,
		)
	}

	*nc = srunNodeConstraint{
		set:  true,
		raw:  nc.raw,
		minN: uint32(reqNodes),
		maxN: uint32(reqNodes),
	}
	return remainingPerJob, true, nil
}

func slurmSuffixMult(suffix string) uint64 {
	switch strings.ToLower(suffix) {
	case "":
		return 1
	case "k", "kib":
		return 1024
	case "kb":
		return 1000
	case "m", "mib":
		return 1024 * 1024
	case "mb":
		return 1000 * 1000
	case "g", "gib":
		return 1024 * 1024 * 1024
	case "gb":
		return 1000 * 1000 * 1000
	case "t", "tib":
		return 1024 * 1024 * 1024 * 1024
	case "tb":
		return 1000 * 1000 * 1000 * 1000
	case "p", "pib":
		return 1024 * 1024 * 1024 * 1024 * 1024
	case "pb":
		return 1000 * 1000 * 1000 * 1000 * 1000
	default:
		return 0
	}
}

// parseSlurmGresCount parses a Slurm GRES count with optional binary (K/KiB..)
// or decimal (KB/MB..) suffix per Slurm src/common/slurm_protocol_defs.c:207,
// rejecting the ULLONG_MAX mantissa checked at :215.
func parseSlurmGresCount(s string) (uint64, bool) {
	if s == "" || s[0] < '0' || s[0] > '9' {
		return 0, false
	}
	i := 0
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		i++
	}
	numPart := s[:i]
	mult := slurmSuffixMult(s[i:])
	if mult == 0 {
		return 0, false
	}
	n, err := strconv.ParseUint(numPart, 10, 64)
	if err != nil || n == math.MaxUint64 || n > math.MaxUint64/mult {
		return 0, false
	}
	return n * mult, true
}

// isValidGresTypeName reports whether s is a valid bare GRES/GPU model name
// (as opposed to a negative number, float, or overflowing integer).
func isValidGresTypeName(s string) bool {
	if s == "" {
		return false
	}
	hasLetter := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		isLetter := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		isDigit := c >= '0' && c <= '9'
		if i == 0 && !isLetter && !isDigit && c != '_' {
			return false
		}
		if !isLetter && !isDigit && c != '_' && c != '-' && c != '.' {
			return false
		}
		if isLetter {
			hasLetter = true
		}
	}
	return hasLetter
}

// addSrunGresEntry records a single parsed (name, type, count) entry in m using
// Slurm's per-(name, type) GRES rules (src/interfaces/gres.c:
// _get_next_step_gres + _merge_generic_data): zero counts are omitted, repeated
// identical (name, type) records overwrite the per-node count, and mixing typed
// and untyped entries for the same resource name is rejected. Callers invoke
// finalizeGresMapTotals once after all entries are applied to compute checked
// totals without order-dependent intermediate overflow.
func addSrunGresEntry(m *protos.GresMap, name, typ string, count uint64) error {
	if count == 0 {
		return nil
	}
	if m.NameGresMap == nil {
		m.NameGresMap = make(map[string]*protos.GresCount)
	}
	gc, exists := m.NameGresMap[name]
	if typ == "" {
		if exists && len(gc.Specified) > 0 {
			return fmt.Errorf("cannot mix typed and untyped %s entries", name)
		}
		m.NameGresMap[name] = &protos.GresCount{Total: count}
		return nil
	}
	if exists && len(gc.Specified) == 0 && gc.Total > 0 {
		return fmt.Errorf("cannot mix typed and untyped %s entries", name)
	}
	if !exists {
		gc = &protos.GresCount{Specified: make(map[string]uint64)}
		m.NameGresMap[name] = gc
	}
	gc.Specified[typ] = count
	return nil
}

func finalizeGresMapTotals(m *protos.GresMap) error {
	for name, gc := range m.NameGresMap {
		if len(gc.Specified) == 0 {
			continue
		}
		var total uint64
		for _, cnt := range gc.Specified {
			if total > math.MaxUint64-cnt {
				return fmt.Errorf("gres count overflow for %s", name)
			}
			total += cnt
		}
		gc.Total = total
	}
	return nil
}

func mergeSrunGresCount(base, overlay *protos.GresCount, name string) (*protos.GresCount, error) {
	baseTyped := len(base.Specified) > 0
	overlayTyped := len(overlay.Specified) > 0
	if baseTyped != overlayTyped {
		return nil, fmt.Errorf("cannot mix typed and untyped %s entries", name)
	}
	if !baseTyped {
		return &protos.GresCount{Total: overlay.Total}, nil
	}
	mergedSpec := maps.Clone(base.Specified)
	for typ, cnt := range overlay.Specified {
		if cnt > 0 {
			mergedSpec[typ] = cnt
		}
	}
	var total uint64
	for _, cnt := range mergedSpec {
		if total > math.MaxUint64-cnt {
			return nil, fmt.Errorf("gres count overflow for %s", name)
		}
		total += cnt
	}
	return &protos.GresCount{
		Total:     total,
		Specified: mergedSpec,
	}, nil
}

func parseSrunGresSpec(spec string, requireGresPrefix bool, warn func(string)) (*protos.GresMap, error) {
	result := &protos.GresMap{NameGresMap: make(map[string]*protos.GresCount)}
	for _, rawItem := range strings.Split(spec, ",") {
		item := strings.TrimSpace(rawItem)
		if item == "" {
			return nil, fmt.Errorf("empty gres item in %q", spec)
		}
		if !requireGresPrefix && strings.EqualFold(item, "none") {
			continue
		}
		hasGresPrefix := false
		if requireGresPrefix {
			if strings.HasPrefix(item, "gres/") {
				item = item[5:]
				hasGresPrefix = true
			}
		} else if len(item) >= 5 && strings.EqualFold(item[:5], "gres/") {
			item = item[5:]
			hasGresPrefix = true
		}

		var name, typ string
		var cnt uint64
		if eqIdx := strings.LastIndexByte(item, '='); eqIdx >= 0 {
			// Slurm src/common/slurm_protocol_defs.c:6884 accepts name=count
			// and name:type=count, requiring a valid numeric count after '='.
			left := item[:eqIdx]
			cntStr := item[eqIdx+1:]
			if strings.ContainsRune(left, '=') {
				return nil, fmt.Errorf("invalid gres specification %q", rawItem)
			}
			parsedCnt, ok := parseSlurmGresCount(cntStr)
			if !ok {
				return nil, fmt.Errorf("invalid gres count %q in %q", cntStr, rawItem)
			}
			fields := strings.Split(left, ":")
			name = strings.TrimSpace(fields[0])
			if name == "" {
				return nil, fmt.Errorf("empty gres name in %q", rawItem)
			}
			if _, isNum := parseSlurmGresCount(name); isNum {
				return nil, fmt.Errorf("invalid gres name %q in %q", name, rawItem)
			}
			switch len(fields) {
			case 1:
			case 2:
				typ = strings.TrimSpace(fields[1])
				if typ == "" {
					return nil, fmt.Errorf("empty gres type in %q", rawItem)
				}
			default:
				return nil, fmt.Errorf("invalid gres specification %q", rawItem)
			}
			cnt = parsedCnt
		} else {
			fields := strings.Split(item, ":")
			name = strings.TrimSpace(fields[0])
			if name == "" {
				return nil, fmt.Errorf("empty gres name in %q", rawItem)
			}
			if _, isNum := parseSlurmGresCount(name); isNum {
				return nil, fmt.Errorf("invalid gres name %q in %q", name, rawItem)
			}
			if len(fields) >= 4 {
				warn(fmt.Sprintf("GRES flags in --gres=%s are not supported by Crane, flags are ignored.", item))
				fields = fields[:3]
			} else if len(fields) == 3 {
				if _, ok := parseSlurmGresCount(fields[2]); !ok {
					if _, ok2 := parseSlurmGresCount(fields[1]); ok2 {
						warn(fmt.Sprintf("GRES flag %q in --gres=%s is not supported by Crane, flag is ignored.", fields[2], item))
						fields = fields[:2]
					}
				}
			}
			switch len(fields) {
			case 1:
				cnt = 1
			case 2:
				if parsedCnt, ok := parseSlurmGresCount(fields[1]); ok {
					cnt = parsedCnt
				} else if isValidGresTypeName(fields[1]) {
					typ = strings.TrimSpace(fields[1])
					cnt = 1
				} else {
					return nil, fmt.Errorf("invalid gres count or type %q in %q", fields[1], rawItem)
				}
			case 3:
				typ = strings.TrimSpace(fields[1])
				if typ == "" {
					return nil, fmt.Errorf("empty gres type in %q", rawItem)
				}
				parsedCnt, ok := parseSlurmGresCount(fields[2])
				if !ok {
					return nil, fmt.Errorf("invalid gres count %q in %q", fields[2], rawItem)
				}
				cnt = parsedCnt
			}
		}
		if requireGresPrefix && !hasGresPrefix {
			// Slurm src/srun/launch.c:1057, :1072 appends SLURM_STEP_GRES
			// verbatim to tres_per_node, where assoc_mgr_valid_tres_cnt
			// (src/common/assoc_mgr.c:7409, :7430) requires "gres/" for non-zero
			// GRES entries and discards unqualified count-0 entries without a type.
			if cnt == 0 && typ == "" {
				continue
			}
			return nil, fmt.Errorf("step GRES item %q must be prefixed with \"gres/\"", rawItem)
		}
		if err := addSrunGresEntry(result, name, typ, cnt); err != nil {
			return nil, err
		}
	}
	if err := finalizeGresMapTotals(result); err != nil {
		return nil, err
	}
	return result, nil
}

func parseSrunGpuListRaw(spec string) (*protos.GresMap, error) {
	result := &protos.GresMap{NameGresMap: make(map[string]*protos.GresCount)}
	for _, rawPart := range strings.Split(spec, ",") {
		part := strings.TrimSpace(rawPart)
		if part == "" {
			return nil, fmt.Errorf("empty entry")
		}
		var typ string
		var cnt uint64
		if eqIdx := strings.LastIndexByte(part, '='); eqIdx >= 0 {
			left := strings.TrimSpace(part[:eqIdx])
			cntStr := part[eqIdx+1:]
			if left == "" || strings.ContainsAny(left, ":=") {
				return nil, fmt.Errorf("invalid GPU specification %q", rawPart)
			}
			parsedCnt, ok := parseSlurmGresCount(cntStr)
			if !ok {
				return nil, fmt.Errorf("invalid GPU count %q in %q", cntStr, rawPart)
			}
			typ = left
			cnt = parsedCnt
		} else if model, cntStr, hasColon := strings.Cut(part, ":"); hasColon {
			if strings.ContainsRune(cntStr, ':') || strings.TrimSpace(model) == "" {
				return nil, fmt.Errorf("invalid GPU specification %q", rawPart)
			}
			parsedCnt, ok := parseSlurmGresCount(cntStr)
			if !ok {
				return nil, fmt.Errorf("invalid GPU count %q in %q", cntStr, rawPart)
			}
			typ = strings.TrimSpace(model)
			cnt = parsedCnt
		} else if parsedCnt, ok := parseSlurmGresCount(part); ok {
			cnt = parsedCnt
		} else if isValidGresTypeName(part) {
			typ = part
			cnt = 1
		} else {
			return nil, fmt.Errorf("invalid GPU specification %q", rawPart)
		}
		if err := addSrunGresEntry(result, util.GresGpuName, typ, cnt); err != nil {
			return nil, err
		}
	}
	return result, nil
}

func parseSrunGpuList(spec string) (*protos.GresMap, error) {
	result, err := parseSrunGpuListRaw(spec)
	if err != nil {
		return nil, err
	}
	if err := finalizeGresMapTotals(result); err != nil {
		return nil, err
	}
	return result, nil
}

func parseSrunNodeBound(s string) (uint32, error) {
	if s == "" {
		return 0, fmt.Errorf("empty node count")
	}
	mult := uint64(1)
	numPart := s
	switch s[len(s)-1] {
	case 'k', 'K':
		mult = 1024
		numPart = s[:len(s)-1]
	case 'm', 'M':
		mult = 1024 * 1024
		numPart = s[:len(s)-1]
	}
	n, err := strconv.ParseUint(numPart, 10, 64)
	if err != nil || n == 0 || n > uint64(math.MaxInt32)/mult {
		return 0, fmt.Errorf("%q is not a valid node count", s)
	}
	return uint32(n * mult), nil
}

// parseSrunNodes parses Slurm --nodes syntax: single counts, min-max ranges with
// optional K/M suffixes, and comma/stride node-count sets (e.g. 1,3 or 1-5:2).
// When the parsed set has holes, sparse contains the sorted permitted counts.
func parseSrunNodes(raw string) (uint32, uint32, []uint32, error) {
	if raw == "" {
		return 0, 0, nil, fmt.Errorf("%q is not a valid node count", raw)
	}
	if !strings.ContainsAny(raw, ",:") {
		loStr, hiStr, hasRange := strings.Cut(raw, "-")
		minN, err := parseSrunNodeBound(loStr)
		if err != nil {
			return 0, 0, nil, fmt.Errorf("%q is not a valid node count", raw)
		}
		if !hasRange {
			return minN, minN, nil, nil
		}
		maxN, err := parseSrunNodeBound(hiStr)
		if err != nil || maxN < minN {
			return 0, 0, nil, fmt.Errorf("%q is not a valid node count", raw)
		}
		return minN, maxN, nil, nil
	}

	const maxJobSizeBitmap = 16384 // Slurm slurm/slurm.h:124 MAX_JOB_SIZE_BITMAP
	set := make(map[uint32]struct{})
	for part := range strings.SplitSeq(raw, ",") {
		if part == "" {
			return 0, 0, nil, fmt.Errorf("%q is not a valid node count", raw)
		}
		rangeExpr, strideStr, hasStride := strings.Cut(part, ":")
		stride := uint64(1)
		if hasStride {
			s, err := strconv.ParseUint(strideStr, 10, 32)
			if err != nil || s == 0 {
				return 0, 0, nil, fmt.Errorf("%q is not a valid node count", raw)
			}
			stride = s
		}
		loStr, hiStr, hasRange := strings.Cut(rangeExpr, "-")
		if hasStride && !hasRange {
			return 0, 0, nil, fmt.Errorf("%q is not a valid node count", raw)
		}
		lo, err := strconv.ParseUint(loStr, 10, 32)
		if err != nil || lo == 0 || lo >= maxJobSizeBitmap {
			return 0, 0, nil, fmt.Errorf("%q is not a valid node count", raw)
		}
		hi := lo
		if hasRange {
			hi, err = strconv.ParseUint(hiStr, 10, 32)
			if err != nil || hi < lo || hi >= maxJobSizeBitmap {
				return 0, 0, nil, fmt.Errorf("%q is not a valid node count", raw)
			}
		}
		for v := lo; v <= hi; v += stride {
			set[uint32(v)] = struct{}{}
		}
	}
	if len(set) == 0 {
		return 0, 0, nil, fmt.Errorf("%q is not a valid node count", raw)
	}
	counts := slices.Sorted(maps.Keys(set))
	minN, maxN := counts[0], counts[len(counts)-1]
	if uint64(len(counts)) == uint64(maxN-minN)+1 {
		return minN, maxN, nil, nil
	}
	return minN, maxN, counts, nil
}

// parseSrunTresPerTask parses Slurm --tres-per-task values, converting cpu=<n> /
// cpu:<n> to cpus-per-task and warning on non-CPU TRES components.
func parseSrunTresPerTask(raw string, warn func(string)) (uint32, error) {
	if strings.TrimSpace(raw) == "" {
		return 0, fmt.Errorf("empty --tres-per-task specification")
	}
	var cpuCount uint32
	for part := range strings.SplitSeq(raw, ",") {
		item := strings.TrimSpace(part)
		if item == "" {
			return 0, fmt.Errorf("empty entry in %q", raw)
		}
		var kind, val string
		var hasVal bool
		if k, v, ok := strings.Cut(item, "="); ok {
			kind, val, hasVal = strings.TrimSpace(k), strings.TrimSpace(v), true
		} else if k, v, ok := strings.Cut(item, ":"); ok {
			kind, val, hasVal = strings.TrimSpace(k), strings.TrimSpace(v), true
		}
		if hasVal && strings.EqualFold(kind, "cpu") {
			cnt, ok := parseSlurmGresCount(val)
			if !ok || cnt == 0 || cnt > math.MaxInt32 {
				return 0, fmt.Errorf("invalid cpu count %q", val)
			}
			cpuCount = uint32(cnt)
			continue
		}
		warn(fmt.Sprintf("The TRES component %q in --tres-per-task is not yet supported by Crane, the component is ignored.", item))
	}
	return cpuCount, nil
}

// splitTopLevelLicenses splits a Slurm license specification in a single pass
// on top-level separators (',' / ';' for AND, '|' for OR), ignoring separators
// enclosed in hierarchical layer parentheses "(...)" or plugin argument
// brackets "[...]".
func splitTopLevelLicenses(trimmed string) ([]string, bool, error) {
	var parts []string
	var sepMode byte // 0=unset, '|'=OR, ','=AND (',' or ';')
	parenDepth, bracketDepth, start := 0, 0, 0
	for i := 0; i < len(trimmed); i++ {
		switch trimmed[i] {
		case '(':
			parenDepth++
		case ')':
			if parenDepth == 0 {
				return nil, false, fmt.Errorf("unmatched ')' in %q", trimmed)
			}
			parenDepth--
		case '[':
			bracketDepth++
		case ']':
			if bracketDepth == 0 {
				return nil, false, fmt.Errorf("unmatched ']' in %q", trimmed)
			}
			bracketDepth--
		case '|':
			if parenDepth == 0 && bracketDepth == 0 {
				if sepMode == ',' {
					return nil, false, fmt.Errorf("cannot mix '|' with ',' or ';' in license specification")
				}
				sepMode = '|'
				parts = append(parts, trimmed[start:i])
				start = i + 1
			}
		case ',', ';':
			if parenDepth == 0 && bracketDepth == 0 {
				if sepMode == '|' {
					return nil, false, fmt.Errorf("cannot mix '|' with ',' or ';' in license specification")
				}
				sepMode = ','
				parts = append(parts, trimmed[start:i])
				start = i + 1
			}
		}
	}
	if parenDepth != 0 {
		return nil, false, fmt.Errorf("unterminated '(' in %q", trimmed)
	}
	if bracketDepth != 0 {
		return nil, false, fmt.Errorf("unterminated '[' in %q", trimmed)
	}
	parts = append(parts, trimmed[start:])
	return parts, sepMode == '|', nil
}

// parseSrunLicenses parses Slurm --licenses syntax including alphanumeric keys,
// top-level comma/semicolon AND and pipe OR separators, zero-count dropping,
// duplicate key aggregation, and warned stripping of hierarchical (layers) and
// [args] clauses (Slurm src/slurmctld/licenses.c:845-1066).
func parseSrunLicenses(v string, warn func(string)) ([]*protos.JobToCtld_License, bool, error) {
	trimmed := strings.TrimSpace(v)
	if trimmed == "" {
		return nil, false, fmt.Errorf("empty license specification")
	}
	parts, hasPipe, err := splitTopLevelLicenses(trimmed)
	if err != nil {
		return nil, false, err
	}

	entries := make([]*protos.JobToCtld_License, 0, len(parts))
	byKey := make(map[string]int, len(parts))
	for _, rawItem := range parts {
		item := strings.TrimSpace(rawItem)
		if item == "" {
			return nil, false, fmt.Errorf("empty license entry in %q", v)
		}
		origItem := item
		// Strip trailing [args] clause if present.
		if idx := strings.IndexByte(item, '['); idx >= 0 {
			if !strings.HasSuffix(item, "]") {
				return nil, false, fmt.Errorf("unterminated license args in %q", origItem)
			}
			argsInner := item[idx+1 : len(item)-1]
			if argsInner == "" || strings.ContainsAny(argsInner, "[] \t\r\n") {
				return nil, false, fmt.Errorf("invalid license args in %q", origItem)
			}
			warn(fmt.Sprintf("License arguments in --licenses=%s are not supported by Crane; ignoring [args].", origItem))
			item = item[:idx]
		}
		// Split optional :count or =count (must appear outside parentheses).
		count := uint32(1)
		sepIdx := -1
		depth := 0
		for i := 0; i < len(item); i++ {
			switch item[i] {
			case '(':
				depth++
			case ')':
				if depth > 0 {
					depth--
				}
			case ':', '=':
				if depth == 0 && sepIdx < 0 {
					sepIdx = i
				}
			}
		}
		namePart := item
		if sepIdx >= 0 {
			namePart = item[:sepIdx]
			countStr := item[sepIdx+1:]
			c, err := strconv.ParseUint(countStr, 10, 32)
			if err != nil {
				return nil, false, fmt.Errorf("invalid license count in %q", origItem)
			}
			count = uint32(c)
		}
		// Strip hierarchical (layers) clause if present.
		if idx := strings.IndexByte(namePart, '('); idx >= 0 {
			if !strings.HasSuffix(namePart, ")") || idx+1 == len(namePart)-1 || strings.ContainsAny(namePart[idx+1:len(namePart)-1], "()") {
				return nil, false, fmt.Errorf("invalid license layer in %q", origItem)
			}
			warn(fmt.Sprintf("Hierarchical license clause in --licenses=%s is not supported by Crane; ignoring layer selector.", origItem))
			namePart = namePart[:idx]
		}
		if namePart == "" || strings.ContainsAny(namePart, " \t\r\n][,;|:=()") {
			return nil, false, fmt.Errorf("invalid license name %q", origItem)
		}
		if idx, exists := byKey[namePart]; exists {
			if count > math.MaxUint32-entries[idx].Count {
				return nil, false, fmt.Errorf("license count overflow for %q", namePart)
			}
			entries[idx].Count += count
			continue
		}
		if count == 0 {
			// Match Slurm src/slurmctld/licenses.c:1044: drop zero-count entries.
			continue
		}
		byKey[namePart] = len(entries)
		entries = append(entries, &protos.JobToCtld_License{
			Key:   namePart,
			Count: count,
		})
	}
	if len(entries) == 0 {
		return nil, false, nil
	}
	return entries, hasPipe, nil
}

func hasTopLevel(s string, target byte) bool {
	depth := 0
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '[':
			depth++
		case ']':
			if depth > 0 {
				depth--
			}
		default:
			if depth == 0 && s[i] == target {
				return true
			}
		}
	}
	return false
}

func splitTopLevel(s string, sep byte) []string {
	var parts []string
	depth := 0
	start := 0
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '[':
			depth++
		case ']':
			if depth > 0 {
				depth--
			}
		default:
			if depth == 0 && s[i] == sep {
				parts = append(parts, s[start:i])
				start = i + 1
			}
		}
	}
	parts = append(parts, s[start:])
	return parts
}

func isValidSlurmArrayTaskSelector(inner string) bool {
	if inner == "" {
		return false
	}
	for part := range strings.SplitSeq(inner, ",") {
		if part == "" {
			return false
		}
		rangeExpr, strideStr, hasStride := strings.Cut(part, ":")
		if hasStride {
			stride, err := strconv.ParseUint(strideStr, 10, 32)
			if err != nil || stride == 0 {
				return false
			}
		}
		loStr, hiStr, hasRange := strings.Cut(rangeExpr, "-")
		if hasStride && !hasRange {
			return false
		}
		lo, err := strconv.ParseUint(loStr, 10, 32)
		if err != nil {
			return false
		}
		if hasRange {
			hi, err := strconv.ParseUint(hiStr, 10, 32)
			if err != nil || hi < lo {
				return false
			}
		}
	}
	return true
}

func parseSrunDependencies(value string, warn func(string)) (*protos.Dependencies, error) {
	value = strings.TrimSpace(value)
	if value == "" || value == "0" {
		return nil, nil
	}
	sep := byte(',')
	if hasTopLevel(value, '?') {
		if hasTopLevel(value, ',') {
			return nil, fmt.Errorf("cannot mix ',' and '?' in dependency specification")
		}
		sep = '?'
	}
	result := &protos.Dependencies{IsOr: sep == '?'}
	seen := make(map[uint32]*protos.DependencyCondition)
	for _, clause := range splitTopLevel(strings.ToLower(value), sep) {
		clause = strings.TrimSpace(clause)
		if clause == "" {
			return nil, fmt.Errorf("empty dependency clause")
		}
		kind, ids, typed := strings.Cut(clause, ":")
		if !typed {
			if clause == "singleton" {
				warn("The feature singleton in --dependency is not yet supported by Crane, the clause is ignored.")
				continue
			}
			kind, ids = "afterany", clause
		}
		var typ protos.DependencyType
		switch kind {
		case "after":
			typ = protos.DependencyType_AFTER
		case "afterany":
			typ = protos.DependencyType_AFTER_ANY
		case "afterok":
			typ = protos.DependencyType_AFTER_OK
		case "afternotok":
			typ = protos.DependencyType_AFTER_NOT_OK
		case "aftercorr", "expand", "afterburstbuffer":
			warn(fmt.Sprintf("The feature %s in --dependency is not yet supported by Crane, the clause is ignored.", kind))
			continue
		default:
			return nil, fmt.Errorf("unknown dependency type %q", kind)
		}
		for _, target := range splitTopLevel(ids, ':') {
			identifier, delay, delayed := strings.Cut(target, "+")
			base, task, hasTask := strings.Cut(identifier, "_")
			id, err := strconv.ParseUint(base, 10, 32)
			if err != nil || id == 0 {
				return nil, fmt.Errorf("invalid dependency job id %q", target)
			}
			var seconds uint64
			if delayed {
				minutes, err := strconv.ParseUint(delay, 10, 32)
				if !typed || err != nil || minutes == 0 {
					return nil, fmt.Errorf("invalid dependency delay in %q", target)
				}
				if typ == protos.DependencyType_AFTER {
					seconds = minutes * 60
				}
			}
			if hasTask {
				validTask := task == "*"
				if !validTask {
					if _, err := strconv.ParseUint(task, 10, 32); err == nil {
						validTask = true
					} else if strings.HasPrefix(task, "[") && strings.HasSuffix(task, "]") {
						validTask = isValidSlurmArrayTaskSelector(task[1 : len(task)-1])
					}
				}
				if !validTask {
					return nil, fmt.Errorf("invalid array dependency selector %q", target)
				}
				warn(fmt.Sprintf("Array task dependency selector %q in --dependency is not yet supported by Crane, the target is ignored.", target))
				continue
			}
			cond := &protos.DependencyCondition{Type: typ, JobId: uint32(id), DelaySeconds: seconds}
			if prior, ok := seen[cond.JobId]; ok {
				if prior.Type != typ || prior.DelaySeconds != seconds {
					warn(fmt.Sprintf("Multiple distinct dependency conditions for job %d are not supported by Crane; keeping first condition.", cond.JobId))
				}
				continue
			}
			result.Deps = append(result.Deps, cond)
			seen[cond.JobId] = cond
		}
	}
	if len(result.Deps) == 0 {
		return nil, nil
	}
	return result, nil
}

func analyzeCpuBindFlags(value string) (hasNonVerbose bool, verbose bool) {
	for raw := range strings.SplitSeq(value, ",") {
		tok := strings.ToLower(strings.TrimSpace(raw))
		if tok == "" {
			continue
		}
		if isCpuBindListPrefix(tok) {
			return true, verbose
		}
		switch tok {
		case "q", "quiet":
			verbose = false
		case "v", "verbose":
			verbose = true
		case "rank":
			// Obsolete no-op in Slurm slurm_resource_info.c:352.
		default:
			hasNonVerbose = true
		}
	}
	return hasNonVerbose, verbose
}

// isHintSuppressedByConflict reports whether --hint / SLURM_HINT is disabled
// by a mutually exclusive topology or non-verbose --cpu-bind option per Slurm
// 26.11.0 src/common/slurm_opt.c:5412-5471 (validate_hint_option). It never
// mutates other options so ignored workload hints preserve effective bindings.
func isHintSuppressedByConflict(chosen map[string]srunOptionValue) bool {
	hintOpt, hasHint := chosen["hint"]
	if !hasHint {
		return false
	}
	hasOptionWithSource := func(names []string, wantCLI bool) bool {
		for _, name := range names {
			if opt, ok := chosen[name]; ok && opt.fromCLI == wantCLI {
				return true
			}
		}
		if cb, ok := chosen["cpu-bind"]; ok && cb.fromCLI == wantCLI {
			if nonVerbose, _ := analyzeCpuBindFlags(cb.value); nonVerbose {
				return true
			}
		}
		return false
	}

	cliConflictNames := []string{
		"ntasks-per-core", "cores-per-socket", "sockets-per-node",
		"threads-per-core", "extra-node-info",
	}
	if hintOpt.fromCLI {
		return hasOptionWithSource(cliConflictNames, true)
	}
	if hasOptionWithSource(cliConflictNames, true) {
		return true
	}
	// Match Slurm 26.11.0 src/common/slurm_opt.c:5458-5465: in the env-hint
	// branch, cores-per-socket and sockets-per-node are checked for CLI origin
	// only, not env origin.
	envConflictNames := []string{
		"ntasks-per-core", "threads-per-core", "extra-node-info",
	}
	return hasOptionWithSource(envConflictNames, false)
}

func isCpuBindListPrefix(token string) bool {
	for _, prefix := range []string{
		"map_cpu", "mapcpu", "mask_cpu", "maskcpu",
		"map_ldom", "mapldom", "mask_ldom", "maskldom",
	} {
		if strings.HasPrefix(token, prefix+":") || strings.HasPrefix(token, prefix+"=") {
			return true
		}
	}
	return false
}

func parseSrunCpuBind(value string, warn func(string)) *protos.CpuBinding {
	binding := &protos.CpuBinding{Mode: protos.CpuBinding_THREADS}
	modeSet := false
	modifierSet := false
	hasUnsupported := false
	rest := value
	for len(rest) > 0 {
		idx := strings.IndexByte(rest, ',')
		var part string
		if idx < 0 {
			part = rest
			rest = ""
		} else {
			part = rest[:idx]
			rest = rest[idx+1:]
		}
		trimmed := strings.TrimSpace(part)
		token := strings.ToLower(trimmed)
		if token == "" {
			continue
		}
		if isCpuBindListPrefix(token) {
			fullSpec := trimmed
			if rest != "" {
				fullSpec += "," + rest
			}
			warn(fmt.Sprintf("The feature --cpu-bind=%s is not yet supported by Crane, the use is ignored.", fullSpec))
			hasUnsupported = true
			break
		}
		switch token {
		case "quiet", "q":
			binding.Verbose = false
			modifierSet = true
		case "verbose", "v":
			binding.Verbose = true
			modifierSet = true
		case "threads", "thread":
			binding.Mode = protos.CpuBinding_THREADS
			modeSet = true
		case "none", "no":
			binding.Mode = protos.CpuBinding_NONE
			modeSet = true
		default:
			warn(fmt.Sprintf("The feature --cpu-bind=%s is not yet supported by Crane, the use is ignored.", trimmed))
			hasUnsupported = true
		}
	}
	if hasUnsupported || (!modeSet && !modifierSet) {
		return nil
	}
	return binding
}

func isVersionedPmix(lower string) bool {
	if !strings.HasPrefix(lower, "pmix_v") {
		return false
	}
	ver := lower[len("pmix_v"):]
	if ver == "" {
		return false
	}
	n, err := strconv.Atoi(ver)
	return err == nil && n > 0
}

func parseSrunMpi(value string, warn func(string)) string {
	lower := strings.ToLower(strings.TrimSpace(value))
	switch {
	case lower == "", lower == "none":
		return ""
	case lower == crun.MpiTypePmi2:
		return crun.MpiTypePmi2
	case lower == crun.MpiTypePmix:
		return crun.MpiTypePmix
	case isVersionedPmix(lower):
		warn(fmt.Sprintf("Specific PMIx version --mpi=%s is not selectable in Crane; using generic pmix.", value))
		return crun.MpiTypePmix
	default:
		warn(fmt.Sprintf("The feature --mpi=%s is not yet supported by Crane, the use is ignored.", value))
		return ""
	}
}

func buildSrunExportEnv(currentEnv map[string]string, spec string) map[string]string {
	spec = strings.TrimSpace(spec)
	out := make(map[string]string)
	all := false
	for _, item := range utils.SplitSlurmExportList(spec) {
		if strings.EqualFold(item, "ALL") {
			all = true
			continue
		}
		if strings.EqualFold(item, "NONE") {
			break
		}
		if item == "" {
			continue
		}
		key, val, assigned := strings.Cut(item, "=")
		if key == "" {
			continue
		}
		if assigned {
			out[key] = val
		} else if existing, ok := currentEnv[key]; ok {
			out[key] = existing
		}
	}
	if all {
		maps.Copy(out, currentEnv)
	} else {
		for k, v := range currentEnv {
			if strings.HasPrefix(k, "SLURM") || strings.HasPrefix(k, "_SLURM_SPANK_OPTION_") || strings.HasPrefix(k, "CRANE_") {
				out[k] = v
			}
		}
	}
	return out
}

func parseSrunHostArg(raw, flagName, cwd string, alwaysFile bool) ([]string, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, srunArgErr("Invalid --%s value %q: empty value", flagName, raw)
	}
	if alwaysFile || strings.Contains(raw, "/") {
		data, err := os.ReadFile(utils.JoinSlurmPath(cwd, raw))
		if err != nil {
			return nil, srunArgErr("Failed to read --%s %q: %v", flagName, raw, err)
		}
		parsed, err := utils.ParseSlurmHostfile(data, flagName)
		if err != nil {
			return nil, util.WrapCraneErr(util.ErrorCmdArg, "%v", err)
		}
		raw = parsed
	}
	hosts, err := expandSrunHostlist(raw)
	if err != nil {
		return nil, srunArgErr("Invalid --%s specification: %v", flagName, err)
	}
	return hosts, nil
}

func expandSrunHostlist(raw string) ([]string, error) {
	hl, err := utils.ParseHostList(raw)
	if err != nil {
		return nil, err
	}
	const maxHosts = 65536
	unique := make(map[string]struct{})
	var hosts []string
	count := 0
	for host := range hl.Names() {
		count++
		if count > maxHosts {
			return nil, fmt.Errorf("hostlist exceeds maximum size")
		}
		if _, seen := unique[host]; !seen {
			unique[host] = struct{}{}
			hosts = append(hosts, host)
		}
	}
	if len(hosts) == 0 {
		return nil, fmt.Errorf("empty hostlist")
	}
	return hosts, nil
}

func finalizeSrunNodes(
	chosen map[string]srunOptionValue,
	nc *srunNodeConstraint,
	hostCount uint32,
	gpuPinned bool,
	opts *crun.RunOptions,
	stepMode bool,
	inheritCurrentCraneJob bool,
	env map[string]string,
	warn func(string),
) error {
	var effNtasks, effTpn uint32
	ntasksOpt, hasNtasksOpt := chosen["ntasks"]
	ntasksFromEnv := false
	if opts.NtasksSet {
		effNtasks = opts.Ntasks
		ntasksFromEnv = hasNtasksOpt && !ntasksOpt.fromCLI
	} else if stepMode && inheritCurrentCraneJob && env["CRANE_NTASKS"] != "" {
		if n, err := strconv.ParseUint(strings.TrimSpace(env["CRANE_NTASKS"]), 10, 32); err == nil && n > 0 {
			effNtasks = uint32(n)
			ntasksFromEnv = true
		}
	}
	if opts.NtasksPerNodeSet {
		effTpn = opts.NtasksPerNode
	} else if stepMode && inheritCurrentCraneJob && env["CRANE_NTASKS_PER_NODE"] != "" {
		if n, err := strconv.ParseUint(strings.TrimSpace(env["CRANE_NTASKS_PER_NODE"]), 10, 32); err == nil && n > 0 {
			effTpn = uint32(n)
		}
	}

	nodesOpt, hasNodesOpt := chosen["nodes"]
	nodesFromEnv := hasNodesOpt && !nodesOpt.fromCLI
	var inheritedParentNodes uint32
	if !nc.set && stepMode && inheritCurrentCraneJob && env["CRANE_JOB_NUM_NODES"] != "" {
		if n, err := strconv.ParseUint(strings.TrimSpace(env["CRANE_JOB_NUM_NODES"]), 10, 32); err == nil && n > 0 {
			inheritedParentNodes = uint32(n)
			nodesFromEnv = true
		}
	}
	hasNodes := nc.set || hostCount > 0 || inheritedParentNodes > 0

	// Match Slurm src/srun/opt.c:1265, :1309-1341: when non-sparse nodes and
	// ntasks are both known, clamp max/min node counts to ntasks BEFORE the
	// env-ntasks reset check (opt.c:1343). Clamping min_nodes clears
	// nodesFromEnv (opt.c:1324-1329) and trims trailing hosts from nodelist.
	if hasNodes && effNtasks > 0 && len(nc.allowed) == 0 {
		effMin, effMax := nc.minN, nc.maxN
		if !nc.set {
			base := max(hostCount, inheritedParentNodes)
			effMin, effMax = base, base
		} else if hostCount > effMin {
			effMin = hostCount
		}
		clamped := false
		if effNtasks < effMax {
			effMax = effNtasks
			clamped = true
		}
		if effNtasks < effMin {
			warn(fmt.Sprintf("Can't run %d processes on %d nodes, setting nnodes to %d.", effNtasks, effMin, effNtasks))
			effMin = effNtasks
			if effMax > 0 && effMin > effMax {
				effMax = effMin
			}
			nodesFromEnv = false
			clamped = true
			if hostCount > effMin {
				if opts.Nodelist != "" {
					if hosts := strings.Split(opts.Nodelist, ","); uint32(len(hosts)) > effMin {
						opts.Nodelist = strings.Join(hosts[:effMin], ",")
					}
				}
				hostCount = effMin
			}
		}
		if clamped {
			if nc.set {
				nc.minN, nc.maxN = effMin, effMax
			} else if inheritedParentNodes > 0 && hostCount == 0 {
				nc.set = true
				nc.minN, nc.maxN = effMin, effMax
			}
		}
	}

	// Match Slurm src/srun/opt.c:1343-1386 before selecting a sparse node count:
	// env-inherited ntasks yields to CLI nodes/hostlist + ntasks-per-node, and
	// incoherent step --ntasks-per-node is warned and dropped while keeping ntasks.
	recomputeNtasksFromTpn := false
	if hasNodes && effNtasks > 0 && effTpn > 0 {
		if ntasksFromEnv && !nodesFromEnv {
			opts.Ntasks = 0
			opts.NtasksSet = false
			effNtasks = 0
			recomputeNtasksFromTpn = true
		} else if stepMode {
			var maxNodes uint32
			switch {
			case nc.set && len(nc.allowed) > 0:
				for i := len(nc.allowed) - 1; i >= 0; i-- {
					if nc.allowed[i] <= effNtasks {
						maxNodes = nc.allowed[i]
						break
					}
				}
			case nc.set:
				maxNodes = min(nc.maxN, effNtasks)
			default:
				maxNodes = min(max(hostCount, inheritedParentNodes), effNtasks)
			}
			if maxNodes > 0 && uint64(effNtasks) > uint64(maxNodes)*uint64(effTpn) {
				warn(fmt.Sprintf(
					"Can't honor --ntasks-per-node=%d with --ntasks=%d and maximum requested nodes %d; ignoring --ntasks-per-node.",
					effTpn, effNtasks, maxNodes,
				))
				opts.NtasksPerNode = 0
				opts.NtasksPerNodeSet = false
				effTpn = 0
			}
		}
	}

	fitsTaskLayout := func(c uint32) bool {
		if effNtasks > 0 && c > effNtasks {
			return false
		}
		if effNtasks > 0 && effTpn > 0 && uint64(c)*uint64(effTpn) < uint64(effNtasks) {
			return false
		}
		return true
	}

	selectNodes := func() error {
		if hostCount > 0 {
			if !nc.set {
				opts.NodesMin = hostCount
				opts.NodesMax = hostCount
				opts.NodesSet = true
				return nil
			}
			if len(nc.allowed) > 0 {
				if slices.Contains(nc.allowed, hostCount) && fitsTaskLayout(hostCount) {
					opts.NodesMin = hostCount
					opts.NodesMax = hostCount
					opts.NodesSet = true
					return nil
				}
				// Never invent a count outside the requested sparse set or let
				// CheckJobArgs clamp into a hole. Prefer the smallest permitted count
				// >= hostCount that survives task and per-node capacity checks; drop
				// --nodelist with a warning when allocating more nodes than listed hosts.
				var selected uint32
				for _, c := range nc.allowed {
					if c >= hostCount && fitsTaskLayout(c) {
						selected = c
						break
					}
				}
				if selected > 0 {
					warn(fmt.Sprintf(
						"Sparse node count set --nodes=%s with --nodelist/--nodefile (%d hosts) requires %d nodes, which Crane cannot combine with --nodelist; ignoring --nodelist and using %d nodes.",
						nc.raw, hostCount, selected, selected,
					))
					opts.Nodelist = ""
					opts.NodesMin = selected
					opts.NodesMax = selected
					opts.NodesSet = true
					return nil
				}
				for i := len(nc.allowed) - 1; i >= 0; i-- {
					if nc.allowed[i] <= hostCount && fitsTaskLayout(nc.allowed[i]) {
						selected = nc.allowed[i]
						break
					}
				}
				if selected > 0 {
					warn(fmt.Sprintf(
						"Sparse node count set --nodes=%s cannot be matched with --nodelist/--nodefile (%d hosts) and task layout; using permitted node count %d.",
						nc.raw, hostCount, selected,
					))
					opts.NodesMin = selected
					opts.NodesMax = selected
					opts.NodesSet = true
					return nil
				}
				return srunArgErr(
					"Requested sparse node set --nodes=%s cannot satisfy task layout (--ntasks=%d, --ntasks-per-node=%d).",
					nc.raw, effNtasks, effTpn,
				)
			}
			if gpuPinned && nc.minN > hostCount {
				warn(fmt.Sprintf(
					"GPU-reconciled node count (%d) exceeds --nodelist/--nodefile (%d hosts); ignoring --nodelist to preserve GPU allocation.",
					nc.minN, hostCount,
				))
				opts.Nodelist = ""
				opts.NodesMin = nc.minN
				opts.NodesMax = nc.maxN
				opts.NodesSet = true
				return nil
			}
			opts.NodesMin = nc.minN
			opts.NodesMax = nc.maxN
			opts.NodesSet = true
			if opts.NodesMax > hostCount {
				warn(fmt.Sprintf("Requesting more nodes (%d) than --nodelist/--nodefile specifies (%d) is not supported by Crane; using %d nodes.", opts.NodesMax, hostCount, hostCount))
				opts.NodesMax = hostCount
				if opts.NodesMin > hostCount {
					opts.NodesMin = hostCount
				}
			}
			if opts.NodesMin < hostCount {
				opts.NodesMin = hostCount
			}
			return nil
		}

		if !nc.set {
			return nil
		}
		if len(nc.allowed) > 0 {
			var selected uint32
			for _, c := range nc.allowed {
				if fitsTaskLayout(c) {
					selected = c
					break
				}
			}
			if selected == 0 {
				return srunArgErr(
					"Requested sparse node set --nodes=%s cannot satisfy task layout (--ntasks=%d, --ntasks-per-node=%d).",
					nc.raw, effNtasks, effTpn,
				)
			}
			warn(fmt.Sprintf("Sparse node count set --nodes=%s is not supported by Crane; using node count %d.", nc.raw, selected))
			opts.NodesMin = selected
			opts.NodesMax = selected
			opts.NodesSet = true
			return nil
		}
		opts.NodesMin = nc.minN
		opts.NodesMax = nc.maxN
		opts.NodesSet = true
		if opts.NodesMax > opts.NodesMin {
			if stepMode {
				warn(fmt.Sprintf("Node range --nodes=%s is not supported in step mode by Crane; using minimum node count %d.", nc.raw, opts.NodesMin))
				opts.NodesMax = opts.NodesMin
			} else if !opts.NtasksSet && !recomputeNtasksFromTpn {
				warn(fmt.Sprintf("Node range --nodes=%s without --ntasks is not supported by Crane; using minimum node count %d.", nc.raw, opts.NodesMin))
				opts.NodesMax = opts.NodesMin
			}
		}
		return nil
	}

	if err := selectNodes(); err != nil {
		return err
	}
	if recomputeNtasksFromTpn && opts.NodesSet && effTpn > 0 {
		total := uint64(opts.NodesMin) * uint64(effTpn)
		if total > math.MaxUint32 {
			return srunArgErr("Requested node count (%d) * --ntasks-per-node (%d) overflows --ntasks.", opts.NodesMin, effTpn)
		}
		opts.Ntasks = uint32(total)
		opts.NtasksSet = true
	}
	return nil
}
