// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package srun

import (
	"fmt"
	"maps"
	"math"
	"os"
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

func parseSrunExclusiveMode(raw string) (enable bool, unsupported bool, err error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "exclusive", "allocation":
		return true, false, nil
	case "user", "mcs", "topo", "oversubscribe":
		return false, true, nil
	default:
		return false, false, srunArgErr("Invalid --exclusive value %q.", raw)
	}
}

func parseSrunX11Mode(raw string) (warnNodeMode bool, err error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "all":
		return false, nil
	case "first", "last", "batch":
		return true, nil
	default:
		return false, srunArgErr("Invalid --x11 value %q.", raw)
	}
}

func applySrunJobOnlyOptions(
	chosen map[string]srunOptionValue,
	opts *crun.RunOptions,
	stepMode bool,
	now time.Time,
	warn func(string),
) error {
	skipInStep := func(flag string, fromCLI bool) bool {
		if !stepMode {
			return false
		}
		if fromCLI {
			warn(fmt.Sprintf("The option %s is ignored in step mode because nodes are already allocated.", flag))
		}
		return true
	}

	if v, ok := chosen["partition"]; ok && !skipInStep("--partition/-p", v.fromCLI) {
		part, multi, err := parseSrunFirstCSV(v.value, "partition")
		if err != nil {
			return err
		}
		if multi {
			warn(fmt.Sprintf("Multiple partitions in --partition=%s are not supported by Crane; using first partition %q.", v.value, part))
		}
		opts.Partition = part
	}
	if v, ok := chosen["account"]; ok && v.value != "" && !skipInStep("--account/-A", v.fromCLI) {
		opts.Account = v.value
	}
	if v, ok := chosen["qos"]; ok && v.value != "" && !skipInStep("--qos/-q", v.fromCLI) {
		opts.Qos = v.value
	}
	if v, ok := chosen["reservation"]; ok && !skipInStep("--reservation", v.fromCLI) {
		resv, multi, err := parseSrunFirstCSV(v.value, "reservation")
		if err != nil {
			return err
		}
		if multi {
			warn(fmt.Sprintf("Multiple reservations in --reservation=%s are not supported by Crane; using first reservation %q.", v.value, resv))
		}
		opts.Reservation = resv
	}
	if v, ok := chosen["hold"]; ok && !skipInStep("--hold/-H", v.fromCLI) {
		opts.Hold = true
	}
	if v, ok := chosen["wckey"]; ok && !skipInStep("--wckey", v.fromCLI) {
		w := v.value
		opts.Wckey = &w
	}
	if v, ok := chosen["begin"]; ok && !skipInStep("--begin/-b", v.fromCLI) {
		t, _, err := utils.ParseSlurmDate(strings.TrimSpace(v.value), now)
		if err != nil {
			return srunArgErr("Invalid --begin specification %q.", v.value)
		}
		opts.BeginTime = timestamppb.New(t)
	}
	if v, ok := chosen["deadline"]; ok && !skipInStep("--deadline", v.fromCLI) {
		t, _, err := utils.ParseSlurmDate(strings.TrimSpace(v.value), now)
		if err != nil {
			return srunArgErr("Invalid --deadline specification %q.", v.value)
		}
		opts.DeadlineTime = timestamppb.New(t)
	}
	if opts.BeginTime != nil && opts.DeadlineTime != nil && opts.DeadlineTime.AsTime().Before(opts.BeginTime.AsTime()) {
		return srunArgErr("Incompatible --begin and --deadline time specification.")
	}
	if v, ok := chosen["licenses"]; ok && !skipInStep("--licenses/-L", v.fromCLI) {
		lics, isOr, err := parseSrunLicenses(v.value, warn)
		if err != nil {
			return srunArgErr("Invalid --licenses value %q: %v", v.value, err)
		}
		opts.Licenses = lics
		opts.IsLicensesOr = isOr
	}
	if v, ok := chosen["dependency"]; ok && v.value != "" && !skipInStep("--dependency/-d", v.fromCLI) {
		deps, err := parseSrunDependencies(v.value, warn)
		if err != nil {
			return srunArgErr("Invalid --dependency value %q: %v", v.value, err)
		}
		opts.Dependencies = deps
	}
	if v, ok := chosen["signal"]; ok && !skipInStep("--signal", v.fromCLI) {
		sigs, err := parseSrunSignal(v.value, warn)
		if err != nil {
			return srunArgErr("Invalid --signal value %q: %v", v.value, err)
		}
		opts.Signals = sigs
	}
	if v, ok := chosen["mail-type"]; ok && !skipInStep("--mail-type", v.fromCLI) {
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
	if v, ok := chosen["mail-user"]; ok && !skipInStep("--mail-user", v.fromCLI) {
		if _, err := util.ParseMailUser(v.value); err != nil {
			return srunArgErr("Invalid --mail-user value %q: %v", v.value, err)
		}
		opts.MailUser = v.value
		opts.MailUserSet = true
	}
	return nil
}

// parseSrunSignal mirrors Slurm 26.11.0 src/common/proc_args.c:1145
// (get_signal_opts): parses a single [R][B][:]<sig_num>[@<sig_time>] or
// [B][R][:]<sig_num>[@<sig_time>] specification with case-insensitive R/B
// modifiers and at most one optional colon. Valid batch-only (B) forms warn
// (when warn != nil) and are ignored since Crane interactive allocations
// cannot target a batch shell.
func parseSrunSignal(raw string, warn func(string)) ([]*protos.Signal, error) {
	item := strings.TrimSpace(raw)
	if item == "" {
		return nil, fmt.Errorf("empty signal specification")
	}
	if strings.Contains(item, ",") {
		return nil, fmt.Errorf("invalid signal format: %q", item)
	}

	rest := item
	hasR, hasB := false, false
	if len(rest) > 0 && (rest[0] == 'R' || rest[0] == 'r') {
		hasR = true
		rest = rest[1:]
	}
	if len(rest) > 0 && (rest[0] == 'B' || rest[0] == 'b') {
		hasB = true
		rest = rest[1:]
	}
	if !hasR && len(rest) > 0 && (rest[0] == 'R' || rest[0] == 'r') {
		hasR = true
		rest = rest[1:]
	}
	if len(rest) > 0 && rest[0] == ':' {
		rest = rest[1:]
	}
	if rest == "" || strings.Contains(rest, ":") {
		return nil, fmt.Errorf("invalid signal format: %q", item)
	}

	if hasB {
		checkSpec := rest
		if hasR {
			checkSpec = "R:" + rest
		}
		if _, err := util.ParseInteractiveSignalParamString(checkSpec); err != nil {
			return nil, err
		}
		if warn != nil {
			warn(fmt.Sprintf("The batch-only modifier in --signal=%s is not supported by Crane in interactive mode; the option is ignored.", item))
		}
		return nil, nil
	}

	canonical := rest
	if hasR {
		canonical = "R:" + rest
	}
	return util.ParseInteractiveSignalParamString(canonical)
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
	crossJobTarget bool,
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
		if !stepMode || v.fromCLI {
			enable, unsupported, err := parseSrunExclusiveMode(v.value)
			if err != nil {
				return err
			}
			if unsupported {
				warn(fmt.Sprintf("The feature --exclusive=%s is not yet supported by Crane, the use is ignored.", v.value))
			} else if enable {
				if stepMode {
					warn("The option --exclusive is ignored in step mode because nodes are already allocated.")
				} else {
					opts.Exclusive = true
				}
			}
		}
	}

	if v, ok := chosen["external-launcher"]; ok {
		lower := strings.ToLower(strings.TrimSpace(v.value))
		if lower == "0" || lower == "false" || lower == "no" {
			if stepMode {
				opts.ExternalLauncher = false
				opts.ExternalLauncherSet = true
			}
		} else {
			if !stepMode {
				warn("The option --external-launcher only applies to step mode; ignored in standalone job mode.")
			} else {
				if v.attached && lower != "" && lower != "1" && lower != "true" && lower != "yes" {
					warn(fmt.Sprintf("Custom value --external-launcher=%s is not supported by Crane; enabling standard external launcher.", v.value))
				}
				opts.ExternalLauncher = true
				opts.ExternalLauncherSet = true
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
		warnNodeMode, err := parseSrunX11Mode(v.value)
		if err != nil {
			return err
		}
		if warnNodeMode {
			warn(fmt.Sprintf("The node-selection mode --x11=%s is not natively supported by Crane; enabling X11 forwarding.", v.value))
		}
		opts.X11 = true
		opts.X11Fwd = true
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

	dropKeys := staleSrunWorkloadEnvKeys(crossJobTarget, opts.ExternalLauncherSet && !opts.ExternalLauncher, !opts.ExternalLauncher)
	if v, ok := chosen["export"]; ok {
		opts.PrebuiltEnv = buildSrunExportEnv(withoutEnvKeys(env, dropKeys), v.value)
	} else if len(dropKeys) > 0 {
		// Use UnsetEnvKeys so crun's default environment propagation (including
		// CRANE_EXPORT_ENV / GetUserEnv) remains untouched while stale keys are removed.
		opts.UnsetEnvKeys = dropKeys
	}
	return nil
}

var srunCrossJobUnsetEnvKeys = []string{
	"SLURM_ACCOUNT",
	"SLURM_DEPENDENCY",
	"SLURM_EXCLUSIVE",
	"SLURM_GPUS",
	"SLURM_GPUS_PER_NODE",
	"SLURM_GRES",
	"SLURM_MEM_PER_CPU",
	"SLURM_PARTITION",
	"SLURM_QOS",
	"SLURM_RESERVATION",
	"SLURM_SIGNAL",
	"SLURM_STEP_GRES",
	"SLURM_TIMELIMIT",
	"SLURM_TRES_PER_TASK",
	"SLURM_WCKEY",
}

func staleSrunWorkloadEnvKeys(crossJobTarget, explicitLauncherOff, launcherOff bool) []string {
	var keys []string
	if crossJobTarget {
		keys = append(keys, srunCrossJobUnsetEnvKeys...)
	}
	if explicitLauncherOff || (crossJobTarget && launcherOff) {
		keys = append(keys, "SLURM_EXTERNAL_LAUNCHER")
	}
	return keys
}

func withoutEnvKeys(env map[string]string, keys []string) map[string]string {
	if len(keys) == 0 {
		return env
	}
	needClone := false
	for _, k := range keys {
		if _, ok := env[k]; ok {
			needClone = true
			break
		}
	}
	if !needClone {
		return env
	}
	cloned := maps.Clone(env)
	for _, k := range keys {
		delete(cloned, k)
	}
	return cloned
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

func splitTopLevelBracketed(s string, sepA, sepB byte) ([]string, byte, error) {
	var parts []string
	var used byte
	depth := 0
	start := 0
	for i := 0; i < len(s); i++ {
		switch c := s[i]; c {
		case '[':
			depth++
		case ']':
			if depth > 0 {
				depth--
			}
		default:
			if depth == 0 && (c == sepA || (sepB != 0 && c == sepB)) {
				if used != 0 && used != c {
					return nil, 0, fmt.Errorf("cannot mix %q and %q in dependency specification", sepA, sepB)
				}
				used = c
				parts = append(parts, s[start:i])
				start = i + 1
			}
		}
	}
	parts = append(parts, s[start:])
	return parts, used, nil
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
	clauses, usedSep, err := splitTopLevelBracketed(strings.ToLower(value), ',', '?')
	if err != nil {
		return nil, err
	}
	result := &protos.Dependencies{IsOr: usedSep == '?'}
	seen := make(map[uint32]*protos.DependencyCondition)
	for _, clause := range clauses {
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
		targets, _, _ := splitTopLevelBracketed(ids, ':', 0)
		for _, target := range targets {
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
