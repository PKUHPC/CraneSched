// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package sbatch

import (
	_ "embed"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/PKUHPC/CraneSched/go/compat/utils"
	pb "github.com/PKUHPC/CraneSched/go/generated/protos"
	"github.com/PKUHPC/CraneSched/go/internal/util"
)

//go:embed help.txt
var help string

//go:embed usage.txt
var usage string

var memoryOptions = []string{"mem", "mem-per-cpu", "mem-per-gpu"}

type options map[string]string

func (o options) has(name string) bool   { _, ok := o[name]; return ok }
func (o options) get(name string) string { return o[name] }
func (o options) set(name, value string) {
	switch name {
	case "verbose":
		if value == "" {
			n, _ := strconv.Atoi(o.get("verbose"))
			value = strconv.Itoa(n + 1)
		}
	case "cluster":
		name = "clusters"
	case "tasks-per-node":
		name = "ntasks-per-node"
	case "nodelist":
		delete(o, "nodefile")
	case "nodefile":
		delete(o, "nodelist")
	case "input", "output", "error":
		if strings.EqualFold(value, "none") {
			value = "/dev/null"
		}
	case "requeue":
		delete(o, "no-requeue")
	case "no-requeue":
		delete(o, "requeue")
	}
	o[name] = value
}

func truth(env map[string]string, key string) bool {
	v, exists := env[key]
	n, _ := strconv.Atoi(v)
	return exists && (v == "" || strings.EqualFold(v, "yes") || n != 0)
}

// parseEnvVerbose matches Slurm slurm_process_option + arg_set_verbose(parse_int):
// "yes", negative numbers, and values >= INT_MAX fail; "", "0", and non-numeric
// values clear verbose without error. Leading ASCII whitespace is skipped like strtol.
func parseEnvVerbose(v string) (int, bool, error) {
	if strings.EqualFold(v, "yes") {
		return 0, false, fmt.Errorf("Invalid numeric value %q for --verbose.", v)
	}
	if v == "" {
		return 0, false, nil
	}
	trimmed := strings.TrimLeft(v, " \t\n\v\f\r")
	n, err := strconv.ParseInt(trimmed, 10, 64)
	if err != nil {
		if errors.Is(err, strconv.ErrRange) {
			if strings.HasPrefix(trimmed, "-") {
				return 0, false, fmt.Errorf("Invalid numeric value %q for --verbose.", v)
			}
			return 0, false, fmt.Errorf("Numeric argument (%s) too large for --verbose.", v)
		}
		return 0, false, nil
	}
	if n == 0 {
		return 0, false, nil
	}
	if n < 0 {
		return 0, false, fmt.Errorf("Invalid numeric value %q for --verbose.", v)
	}
	if n >= math.MaxInt32 {
		return 0, false, fmt.Errorf("Numeric argument (%d) too large for --verbose.", n)
	}
	return int(n), true, nil
}

func applyEnvironment(o options, env map[string]string, validate func(name, value string) error, onSet func(name string)) error {
	// Only variables accepted by sbatch participate. In particular SBATCH_NTASKS
	// and SBATCH_NODES are not substitutes for their command-line options.
	aliases := map[string]string{"acctg-freq": "ACCTG_FREQ", "array": "ARRAY_INX", "bb": "BURST_BUFFER", "cpu-freq": "CPU_FREQ_REQ", "mem": "MEM_PER_NODE", "switches": "REQ_SWITCH", "time": "TIMELIMIT", "segment": "SEGMENT_SIZE", "verbose": "DEBUG"}
	if v, ok := env["SLURM_HINT"]; ok {
		if err := validate("hint", v); err != nil {
			return err
		}
		o.set("hint", v)
	}
	for _, spec := range specs {
		name := spec.Name
		switch name {
		case "account", "array", "acctg-freq", "batch", "bb", "cluster-constraint", "clusters", "consolidate-segments", "container-id", "runtime", "constraint", "core-spec", "cpu-freq", "cpus-per-gpu", "delay-boot", "distribution", "exclusive", "export", "get-user-env", "gres", "gres-flags", "gpus", "gpu-bind", "gpu-freq", "gpus-per-node", "gpus-per-socket", "gpus-per-task", "hint", "job-name", "mem-bind", "mem-per-cpu", "mem-per-gpu", "mem", "network", "no-kill", "no-requeue", "open-mode", "overcommit", "partition", "profile", "qos", "relay-io", "switches", "requeue", "reservation", "segment", "signal", "spread-job", "spread-segments", "thread-spec", "threads-per-core", "time", "tres-bind", "tres-per-task", "use-min-nodes", "wait", "wait-all-nodes", "wckey", "error", "input", "output", "ignore-pbs", "verbose":
		default:
			continue
		}
		key := aliases[name]
		if key == "" {
			key = strings.ToUpper(strings.ReplaceAll(name, "-", "_"))
		}
		key = "SBATCH_" + key
		v, found := env[key]
		if !found {
			continue
		}
		if name == "verbose" {
			n, set, err := parseEnvVerbose(v)
			if err != nil {
				return err
			}
			if !set {
				delete(o, name)
				continue
			}
			o.set(name, strconv.Itoa(n))
			if onSet != nil {
				onSet(name)
			}
			continue
		}
		if spec.Argument == utils.NoArgument && !truth(env, key) {
			delete(o, name)
			continue
		}
		if err := validate(name, v); err != nil {
			return err
		}
		o.set(name, v)
		if onSet != nil {
			onSet(name)
		}
	}
	if v, ok := env["SLURM_CLUSTERS"]; ok {
		if err := validate("clusters", v); err != nil {
			return err
		}
		o.set("clusters", v)
	}
	return nil
}

func allocationError(testOnly bool, reason string) error {
	if testOnly {
		return &cliError{1, "allocation failure: " + reason}
	}
	return fmt.Errorf("Batch job submission failed: %s", reason)
}

func (o options) allocationError(reason string) error {
	return allocationError(o.has("test-only"), reason)
}

func (o options) printDefined(w io.Writer, j *pb.JobToCtld) {
	const separator = "sbatch: -------------------- --------------------"
	fmt.Fprintln(w, "sbatch: defined options")
	fmt.Fprintln(w, separator)
	for _, name := range slices.Sorted(maps.Keys(o)) {
		value := o.get(name)
		switch name {
		case "chdir":
			value = j.Cwd
		case "nodes":
			if j.NodeNumMin != j.NodeNumMax {
				value = fmt.Sprintf("%d-%d", j.NodeNumMin, j.NodeNumMax)
			} else {
				value = strconv.FormatUint(uint64(j.NodeNumMin), 10)
			}
		case "output", "input", "error":
			if strings.EqualFold(value, "none") {
				value = "/dev/null"
			} else {
				value = joinRawPath(j.Cwd, value)
			}
		case "signal":
			value, _, _ = strings.Cut(value, "@")
		case "exclusive", "requeue", "no-requeue":
			value = name
		case "mem", "mem-per-cpu":
			n := j.GetMemPerCpu() >> 20
			if name == "mem" {
				n = j.GetMemPerNode() >> 20
			}
			value = strconv.FormatUint(n, 10)
			if n >= 1024 && n%1024 == 0 {
				value = fmt.Sprintf("%dG", n/1024)
			}
		case "open-mode":
			value = strings.ToLower(value[:1])
		case "time":
			if j.TimeLimit.Seconds >= util.MaxJobTimeLimit {
				value = "UNLIMITED"
			} else {
				value = util.SecondTimeFormat(j.TimeLimit.Seconds)
			}
		}
		if value == "" {
			value = "set"
		}
		fmt.Fprintf(w, "sbatch: %-20s: %s\n", name, value)
	}
	fmt.Fprintln(w, separator)
	fmt.Fprintln(w, "sbatch: end of defined options")
}

// Public options in the reference client's completion order.
var specs = []utils.OptionSpec{
	{Name: "account", Short: 'A', Argument: utils.RequiredArgument},
	{Name: "acctg-freq", Argument: utils.RequiredArgument},
	{Name: "array", Short: 'a', Argument: utils.RequiredArgument},
	{Name: "autocomplete", Argument: utils.RequiredArgument},
	{Name: "batch", Argument: utils.RequiredArgument},
	{Name: "begin", Short: 'b', Argument: utils.RequiredArgument},
	{Name: "bb", Argument: utils.RequiredArgument},
	{Name: "bbf", Argument: utils.RequiredArgument},
	{Name: "cluster-constraint", Argument: utils.RequiredArgument},
	{Name: "chdir", Short: 'D', Argument: utils.RequiredArgument},
	{Name: "cluster", Argument: utils.RequiredArgument},
	{Name: "clusters", Short: 'M', Argument: utils.RequiredArgument},
	{Name: "comment", Argument: utils.RequiredArgument},
	{Name: "consolidate-segments"},
	{Name: "container-id", Argument: utils.RequiredArgument},
	{Name: "context", Argument: utils.RequiredArgument},
	{Name: "contiguous"},
	{Name: "constraint", Short: 'C', Argument: utils.RequiredArgument},
	{Name: "core-spec", Short: 'S', Argument: utils.RequiredArgument},
	{Name: "cores-per-socket", Argument: utils.RequiredArgument},
	{Name: "cpu-freq", Argument: utils.RequiredArgument},
	{Name: "cpus-per-gpu", Argument: utils.RequiredArgument},
	{Name: "cpus-per-task", Short: 'c', Argument: utils.RequiredArgument},
	{Name: "deadline", Argument: utils.RequiredArgument},
	{Name: "delay-boot", Argument: utils.RequiredArgument},
	{Name: "dependency", Short: 'd', Argument: utils.RequiredArgument},
	{Name: "distribution", Short: 'm', Argument: utils.RequiredArgument},
	{Name: "error", Short: 'e', Argument: utils.RequiredArgument},
	{Name: "exclude", Short: 'x', Argument: utils.RequiredArgument},
	{Name: "exclusive", Argument: utils.OptionalArgument},
	{Name: "export", Argument: utils.RequiredArgument},
	{Name: "export-file", Argument: utils.RequiredArgument},
	{Name: "external"},
	{Name: "extra", Argument: utils.RequiredArgument},
	{Name: "extra-node-info", Short: 'B', Argument: utils.RequiredArgument},
	{Name: "get-user-env"},
	{Name: "gid", Argument: utils.RequiredArgument},
	{Name: "gpu-bind", Argument: utils.RequiredArgument},
	{Name: "gpu-freq", Argument: utils.RequiredArgument},
	{Name: "gpus", Short: 'G', Argument: utils.RequiredArgument},
	{Name: "gpus-per-node", Argument: utils.RequiredArgument},
	{Name: "gpus-per-socket", Argument: utils.RequiredArgument},
	{Name: "gpus-per-task", Argument: utils.RequiredArgument},
	{Name: "gres", Argument: utils.RequiredArgument},
	{Name: "gres-flags", Argument: utils.RequiredArgument},
	{Name: "help", Short: 'h'},
	{Name: "hint", Argument: utils.RequiredArgument},
	{Name: "hold", Short: 'H'},
	{Name: "ignore-pbs"},
	{Name: "input", Short: 'i', Argument: utils.RequiredArgument},
	{Name: "job-name", Short: 'J', Argument: utils.RequiredArgument},
	{Name: "kill-on-invalid-dep", Argument: utils.RequiredArgument},
	{Name: "kv", Argument: utils.RequiredArgument},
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
	{Name: "network", Argument: utils.RequiredArgument},
	{Name: "nice", Argument: utils.OptionalArgument},
	{Name: "no-kill", Short: 'k', Argument: utils.OptionalArgument},
	{Name: "no-requeue"},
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
	{Name: "oversubscribe", Short: 's'},
	{Name: "parsable"},
	{Name: "partition", Short: 'p', Argument: utils.RequiredArgument},
	{Name: "prefer", Argument: utils.RequiredArgument},
	{Name: "priority", Argument: utils.RequiredArgument},
	{Name: "profile", Argument: utils.RequiredArgument},
	{Name: "propagate", Argument: utils.OptionalArgument},
	{Name: "qos", Short: 'q', Argument: utils.RequiredArgument},
	{Name: "quiet", Short: 'Q'},
	{Name: "reboot"},
	{Name: "relay-io", Argument: utils.RequiredArgument},
	{Name: "requeue", Argument: utils.OptionalArgument},
	{Name: "resources", Argument: utils.RequiredArgument},
	{Name: "reservation", Argument: utils.RequiredArgument},
	{Name: "resv-ports", Argument: utils.OptionalArgument},
	{Name: "runtime", Argument: utils.RequiredArgument},
	{Name: "segment", Argument: utils.RequiredArgument},
	{Name: "signal", Argument: utils.RequiredArgument},
	{Name: "sockets-per-node", Argument: utils.RequiredArgument},
	{Name: "spread-job"},
	{Name: "spread-segments"},
	{Name: "stepmgr"},
	{Name: "switches", Argument: utils.RequiredArgument},
	{Name: "tasks-per-node", Argument: utils.RequiredArgument},
	{Name: "test-only"},
	{Name: "thread-spec", Argument: utils.RequiredArgument},
	{Name: "threads-per-core", Argument: utils.RequiredArgument},
	{Name: "time", Short: 't', Argument: utils.RequiredArgument},
	{Name: "time-min", Argument: utils.RequiredArgument},
	{Name: "tmp", Argument: utils.RequiredArgument},
	{Name: "tres-bind", Argument: utils.RequiredArgument},
	{Name: "tres-per-task", Argument: utils.RequiredArgument},
	{Name: "uid", Argument: utils.RequiredArgument},
	{Name: "use-min-nodes"},
	{Name: "user", Argument: utils.RequiredArgument},
	{Name: "verbose", Short: 'v'},
	{Name: "version", Short: 'V'},
	{Name: "usage"},
	{Name: "wait", Short: 'W'},
	{Name: "wait-all-nodes", Argument: utils.RequiredArgument},
	{Name: "wckey", Argument: utils.RequiredArgument},
	{Name: "wrap", Argument: utils.RequiredArgument},
	{Name: "container", Argument: utils.OptionalArgument},
}
