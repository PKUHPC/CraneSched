// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package srun

import (
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"github.com/PKUHPC/CraneSched/go/internal/crun"
	"github.com/PKUHPC/CraneSched/go/internal/util"
)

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
	crossJobTarget bool,
	env map[string]string,
	warn func(string),
) (srunGresInputs, error) {
	gresOpt, hasExplicitGres := chosen["gres"]
	// Step-only SLURM_STEP_GRES fallback applies during step construction
	// after option verification / deferred help (Slurm src/srun/launch.c:1054),
	// and remains distinct from explicit --gres / SLURM_GRES so representable
	// per-node GPU records merge with --gpus-per-node per gres_step_state_validate.
	// Do not inherit the parent job's SLURM_STEP_GRES when targeting another job via --jobid.
	var stepGresVal string
	hasStepGres := false
	if stepMode && !hasExplicitGres && !crossJobTarget {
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

func sumGresSpecified(spec map[string]uint64, name string) (uint64, error) {
	var total uint64
	for _, cnt := range spec {
		if total > math.MaxUint64-cnt {
			return 0, fmt.Errorf("gres count overflow for %s", name)
		}
		total += cnt
	}
	return total, nil
}

func finalizeGresMapTotals(m *protos.GresMap) error {
	for name, gc := range m.NameGresMap {
		if len(gc.Specified) == 0 {
			continue
		}
		total, err := sumGresSpecified(gc.Specified, name)
		if err != nil {
			return err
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
	total, err := sumGresSpecified(mergedSpec, name)
	if err != nil {
		return nil, err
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
