// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package srun

import (
	"fmt"
	"maps"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"

	"github.com/PKUHPC/CraneSched/go/compat/utils"
	"github.com/PKUHPC/CraneSched/go/internal/crun"
	"github.com/PKUHPC/CraneSched/go/internal/util"
)

func parseSrunPositiveInt32(s string) (uint32, error) {
	v, err := strconv.ParseUint(s, 10, 32)
	if err != nil || v == 0 || v > math.MaxInt32 {
		return 0, fmt.Errorf("expected positive integer, got %q", s)
	}
	return uint32(v), nil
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
	crossJobTarget bool,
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

	gresInputs, err := parseSrunGresInputs(chosen, stepMode, crossJobTarget, env, warn)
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

type srunNodeConstraint struct {
	set     bool
	raw     string
	minN    uint32
	maxN    uint32
	allowed []uint32 // non-nil only for sparse node-count sets (e.g. 1,3 or 1-5:2)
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
