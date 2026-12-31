// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package srun

import (
	_ "embed"
	"errors"
	"fmt"
	"io"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/PKUHPC/CraneSched/go/compat/utils"
	"github.com/PKUHPC/CraneSched/go/internal/crun"
	"github.com/PKUHPC/CraneSched/go/internal/util"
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
	"slurmd-debug":         {},
	"sockets-per-node":     {},
	"spread-job":           {},
	"spread-segments":      {},
	"step-dependency":      {},
	"stepmgr":              {},
	"switches":             {},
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

//go:embed help.txt
var srunHelpText string

//go:embed usage.txt
var srunUsageText string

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

	applySrunEnvironment(env, inCraneJob, inheritCurrentCraneJob, crossJobTarget, recordOpt)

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
			FailOnLocalIOError:   true,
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

	if err := applySrunResourceOptions(chosen, &opts, stepMode, inheritCurrentCraneJob, crossJobTarget, hostCount, env, cwd, warn); err != nil {
		return srunPlan{}, err
	}
	if err := applySrunJobOnlyOptions(chosen, &opts, stepMode, now, warn); err != nil {
		return srunPlan{}, err
	}
	if err := applySrunExecutionOptions(chosen, &opts, stepMode, crossJobTarget, inputCLI, outputCLI, env, cwd, warn); err != nil {
		return srunPlan{}, err
	}
	if hasTestOnly {
		// --test-only must never submit or execute work even when a command is provided;
		// runWithConfig runs crun.ValidateOptions against opts before skipping submission.
		warn("The feature --test-only is not yet supported by Crane; skipping submission without executing the command.")
		return srunPlan{
			earlyExit:   true,
			testOnly:    true,
			warnings:    warnings,
			opts:        opts,
			commandArgs: operands,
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
		if _, _, err := parseSrunExclusiveMode(opt.Value); err != nil {
			return err
		}
	case "x11":
		if _, err := parseSrunX11Mode(opt.Value); err != nil {
			return err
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
	case "signal":
		if _, err := parseSrunSignal(opt.Value, nil); err != nil {
			return &srunGetoptError{err: fmt.Errorf("Invalid --signal specification %q: %v", opt.Value, err)}
		}
	}
	return nil
}

func applySrunEnvironment(
	env map[string]string,
	inCraneJob bool,
	inheritCurrentCraneJob bool,
	crossJobTarget bool,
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
			{"SLURM_SIGNAL", "signal"},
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
			// Match Slurm src/srun/opt.c:620: SLURM_NTASKS takes precedence over
			// deprecated SLURM_NPROCS; compare only the winning value against CRANE_NTASKS.
			slurmNtasks := env["SLURM_NTASKS"]
			if slurmNtasks == "" {
				slurmNtasks = env["SLURM_NPROCS"]
			}
			if slurmNtasks != "" &&
				(!inCraneJob || craneNtasks == "" || strings.TrimSpace(slurmNtasks) != craneNtasks) {
				record("ntasks", slurmNtasks, true, false)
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

func hasNonVerboseCpuBind(value string) bool {
	for raw := range strings.SplitSeq(value, ",") {
		tok := strings.ToLower(strings.TrimSpace(raw))
		if tok == "" {
			continue
		}
		if isCpuBindListPrefix(tok) {
			return true
		}
		switch tok {
		case "q", "quiet", "v", "verbose", "rank":
			// Verbosity modifiers and obsolete rank (slurm_resource_info.c:352)
			// do not suppress --hint.
		default:
			return true
		}
	}
	return false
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
			if hasNonVerboseCpuBind(cb.value) {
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
