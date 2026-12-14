// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package sbatch

import (
	"fmt"
	"io"
	"maps"
	"math"
	"os"
	"os/user"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/PKUHPC/CraneSched/go/compat/utils"
	pb "github.com/PKUHPC/CraneSched/go/generated/protos"
	"github.com/PKUHPC/CraneSched/go/internal/util"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func joinRawPath(dir, path string) string {
	if filepath.IsAbs(path) || dir == "" {
		return path
	}
	return strings.TrimRight(dir, "/") + "/" + path
}

func parseNodesRange(v string) (uint32, uint32, error) {
	lo, hi, has := strings.Cut(v, "-")
	minNodes, err := count(lo)
	if err != nil {
		return 0, 0, invalidOption("%q is not a valid node count", v)
	}
	if !has {
		return minNodes, minNodes, nil
	}
	maxNodes, err := count(hi)
	if err != nil || maxNodes < minNodes {
		return 0, 0, invalidOption("%q is not a valid node count", v)
	}
	return minNodes, maxNodes, nil
}

func parseOpenMode(v string) (bool, error) {
	if len(v) == 0 {
		return false, invalidOption("Invalid --open-mode specification")
	}
	switch strings.ToLower(v[:1]) {
	case "a":
		return true, nil
	case "t":
		return false, nil
	default:
		return false, invalidOption("Invalid --open-mode specification")
	}
}

func parseExclusiveMode(v string) (bool, error) {
	switch strings.ToLower(v) {
	case "", "exclusive", "allocation":
		return true, nil
	case "oversubscribe", "user", "mcs", "topo":
		return false, nil
	default:
		return false, invalidOption("Invalid --exclusive specification")
	}
}

func parseRequeueMode(v string) (bool, error) {
	switch strings.ToLower(v) {
	case "":
		return true, nil
	case "expedite":
		return false, nil
	default:
		return false, invalidOption("Invalid --requeue specification")
	}
}

func validateArrayChars(v string, testOnly bool) error {
	if strings.IndexFunc(v, func(r rune) bool { return (r < '0' || r > '9') && !strings.ContainsRune("-:,%", r) }) >= 0 {
		return allocationError(testOnly, "Job Array ID includes unexpected non-numeric characters")
	}
	return nil
}

func validateOptionSyntax(name, v string, now time.Time, testOnly bool) error {
	if name == "tasks-per-node" {
		name = "ntasks-per-node"
	}
	var err error
	switch name {
	case "nodes":
		_, _, err = parseNodesRange(v)
		return err
	case "ntasks", "ntasks-per-node", "cpus-per-task":
		if _, err = count(v); err != nil {
			return fmt.Errorf("Invalid numeric value %q for --%s.", v, name)
		}
	case "open-mode":
		_, err = parseOpenMode(v)
		return err
	case "time":
		if _, err = batchTime(v); err != nil {
			return invalidOption("Invalid --time specification")
		}
	case "mem", "mem-per-cpu":
		if _, err = memory(v); err != nil {
			return invalidOption("Invalid --%s specification", name)
		}
	case "exclusive":
		_, err = parseExclusiveMode(v)
		return err
	case "requeue":
		_, err = parseRequeueMode(v)
		return err
	case "array":
		return validateArrayChars(v, testOnly)
	case "signal":
		if _, err = util.ParseSignalParamString(v); err != nil {
			return fmt.Errorf("Invalid --signal specification: %w", err)
		}
	case "licenses":
		if _, _, err = licenses(v); err != nil {
			return fmt.Errorf("Invalid --licenses specification: %w", err)
		}
	case "begin", "deadline":
		if _, err = submissionDate(name, v, now); err != nil {
			return err
		}
	case "gres":
		if _, err = parseGresCompat(v); err != nil {
			return fmt.Errorf("Invalid generic resource (gres) specification")
		}
	case "gpus", "gpus-per-node":
		if _, err = util.ParseGpusPerNodeStr(v); err != nil {
			return fmt.Errorf("Invalid --%s specification: %w", name, err)
		}
	}
	return nil
}

func buildJob(s script, o options, env map[string]string, cwd string, argv []string) (*pb.JobToCtld, error) {
	return buildJobAt(s, o, env, cwd, argv, time.Now().In(utils.CommandTimezone(env)), io.Discard)
}

func buildJobAt(s script, o options, env map[string]string, cwd string, argv []string, now time.Time, stderr io.Writer) (*pb.JobToCtld, error) {
	gids, err := util.CollectEffectiveGroups()
	if err != nil {
		return nil, err
	}
	host, err := os.Hostname()
	if err != nil {
		return nil, err
	}
	meta := &pb.BatchJobAdditionalMeta{ScriptPath: &s.path, Arguments: slices.Clone(s.args)}
	j := &pb.JobToCtld{Type: pb.JobType_Batch, Uid: uint32(os.Getuid()), Gids: gids, Name: s.name, SubmitDir: cwd, Cwd: cwd, SubmitHostname: host, ShScript: s.body, CmdLine: strings.Join(argv, " "), TimeLimit: util.InvalidDuration(), IoMeta: &pb.IoMeta{}, Payload: &pb.JobToCtld_BatchMeta{BatchMeta: meta}}
	attrs := util.JobExtraAttrs{}
	for _, name := range slices.Sorted(maps.Keys(o)) {
		v := o.get(name)
		switch name {
		case "verbose", "test-only", "wrap", "ignore-pbs", "quiet", "parsable", "wait", "export", "get-user-env", "export-file":
		case "job-name":
			j.Name = v
		case "partition":
			if strings.Contains(v, ",") {
				return nil, unsupported("partition lists")
			}
			j.PartitionName = v
		case "account":
			j.Account = v
		case "qos":
			j.Qos = v
		case "nodes":
			j.NodeNumMin, j.NodeNumMax, err = parseNodesRange(v)
			if err != nil {
				return nil, err
			}
		case "ntasks":
			j.Ntasks, err = count(v)
		case "cpus-per-task":
			var n uint32
			n, err = count(v)
			j.CpusPerTask = new(float64(n))
		case "ntasks-per-node":
			j.NtasksPerNode, err = count(v)
		case "chdir":
			j.Cwd = joinRawPath(cwd, v)
		case "nodelist":
			if !strings.Contains(v, "/") {
				j.Nodelist = v
				break
			}
			fallthrough
		case "nodefile":
			var data []byte
			data, err = os.ReadFile(joinRawPath(cwd, v))
			if err == nil {
				j.Nodelist, err = parseHostfile(data, name)
			}
		case "exclude":
			j.Excludes = v
		case "input":
			j.IoMeta.InputFilePattern = v
		case "output":
			j.IoMeta.OutputFilePattern = v
		case "error":
			j.IoMeta.ErrorFilePattern = v
		case "open-mode":
			appendMode, e := parseOpenMode(v)
			if e != nil {
				return nil, e
			}
			j.IoMeta.OpenModeAppend = new(appendMode)
		case "array":
			if e := validateArrayChars(v, o.has("test-only")); e != nil {
				return nil, e
			}
			j.ArraySpec, err = batchArray(v)
		case "time":
			j.TimeLimit, err = batchTime(v)
		case "mem", "mem-per-cpu":
			var n uint64
			n, err = memory(v)
			if err == nil && n == 0 {
				return nil, unsupported("--" + name + "=0 (all memory on each allocated node)")
			}
			if name == "mem" {
				j.MemPerNode = &n
			} else {
				j.MemPerCpu = &n
			}
		case "gres", "gpus", "gpus-per-node":
			// Merge after node and task counts have been resolved.
		case "exclusive":
			supported, e := parseExclusiveMode(v)
			if e != nil {
				return nil, e
			}
			if !supported {
				return nil, unsupported("--exclusive=" + v)
			}
			j.Exclusive = true
		case "hold":
			j.Hold = true
		case "reservation":
			j.Reservation = v
		case "wckey":
			j.Wckey = &v
		case "dependency":
			j.Dependencies, err = o.dependencies(v)
			if err != nil {
				return nil, err
			}
		case "signal":
			j.Signals, err = util.ParseSignalParamString(v)
		case "requeue":
			supported, e := parseRequeueMode(v)
			if e != nil {
				return nil, e
			}
			if !supported {
				return nil, unsupported("--requeue=expedite")
			}
			j.RequeueIfFailed = true
		case "no-requeue":
			j.NoRequeue = true
		case "comment":
			attrs.Comment = v
		case "mail-type":
			attrs.MailType = strings.ToUpper(v)
		case "mail-user":
			attrs.MailUser = v
		case "licenses":
			j.LicensesCount, j.IsLicensesOr, err = licenses(v)
		case "begin", "deadline":
			t, e := submissionDate(name, v, now)
			if e != nil {
				return nil, e
			}
			if name == "begin" {
				j.BeginTime = timestamppb.New(t)
			} else {
				j.DeadlineTime = timestamppb.New(t)
			}
		default:
			return nil, unsupported("--" + name)
		}
		if err != nil {
			switch name {
			case "time", "mem", "mem-per-cpu":
				return nil, invalidOption("Invalid --%s specification", name)
			case "ntasks", "ntasks-per-node", "cpus-per-task":
				return nil, fmt.Errorf("Invalid numeric value %q for --%s.", v, name)
			}
			return nil, fmt.Errorf("Invalid --%s specification: %w", name, err)
		}
	}
	if j.DeadlineTime != nil {
		deadline := j.DeadlineTime.AsTime()
		if j.BeginTime != nil && deadline.Before(j.BeginTime.AsTime()) {
			return nil, fmt.Errorf("Incompatible begin and deadline time specification")
		}
		if j.TimeLimit != nil && j.TimeLimit.Seconds > 0 && j.TimeLimit.Seconds < util.MaxJobTimeLimit {
			earliestSec := now.Unix()
			if j.BeginTime != nil && j.BeginTime.AsTime().Unix() > earliestSec {
				earliestSec = j.BeginTime.AsTime().Unix()
			}
			if deadline.Unix()-earliestSec < j.TimeLimit.Seconds {
				return nil, o.allocationError("Requested time limit is invalid (missing or exceeds some limit)")
			}
		}
	}
	if j.Nodelist == "" {
		if _, ok := env["SLURM_HOSTFILE"]; ok {
			return nil, unsupported("SLURM_HOSTFILE (arbitrary distribution)")
		}
	}
	if j.Nodelist != "" && !strings.Contains(j.Nodelist, "{") {
		hl, err := utils.ParseHostList(j.Nodelist)
		if err != nil {
			return nil, fmt.Errorf("Invalid node list specified")
		}
		const maxNodelistHosts = 65536
		limit := maxNodelistHosts
		boundedByNodes := o.has("nodes") && uint64(j.NodeNumMax) < maxNodelistHosts
		if boundedByNodes {
			limit = int(j.NodeNumMax)
		}
		unique := map[string]struct{}{}
		hosts := make([]string, 0)
		enumerated := 0
		exceededEnum := false
		exceededUnique := false
		for hostName := range hl.Names() {
			enumerated++
			if enumerated > maxNodelistHosts {
				exceededEnum = true
				break
			}
			if _, seen := unique[hostName]; !seen {
				unique[hostName] = struct{}{}
				hosts = append(hosts, hostName)
				if len(unique) > limit {
					exceededUnique = true
					break
				}
			}
		}
		if exceededEnum {
			return nil, fmt.Errorf("Invalid node list specified")
		}
		if exceededUnique {
			if boundedByNodes {
				return nil, o.allocationError("Requested node configuration is not available")
			}
			return nil, fmt.Errorf("Invalid node list specified")
		}
		if hostCount := uint32(len(hosts)); hostCount > 0 {
			j.Nodelist = strings.Join(hosts, ",")
			if !o.has("nodes") {
				j.NodeNumMin = hostCount
				j.NodeNumMax = hostCount
			} else {
				if j.NodeNumMax > hostCount {
					return nil, unsupported("requesting more nodes than --nodelist/--nodefile specifies")
				}
				if j.NodeNumMin < hostCount {
					j.NodeNumMin = hostCount
				}
			}
		}
	}
	for _, pattern := range []*string{&j.IoMeta.InputFilePattern, &j.IoMeta.OutputFilePattern, &j.IoMeta.ErrorFilePattern} {
		if *pattern != "" {
			if strings.EqualFold(*pattern, "none") {
				*pattern = "/dev/null"
				continue
			}
			translated, e := batchPath(*pattern, j.Cwd)
			if e != nil {
				return nil, e
			}
			*pattern = translated
		}
	}
	if j.IoMeta.OutputFilePattern == "" {
		j.IoMeta.OutputFilePattern = "slurm-%j.out"
		if j.ArraySpec != nil {
			j.IoMeta.OutputFilePattern = "slurm-%A_%a.out"
		}
	}
	if attrs.MailType != "" && attrs.MailUser == "" {
		u, e := user.Current()
		if e != nil {
			return nil, e
		}
		attrs.MailUser = u.Username
	}
	if err = attrs.Marshal(&j.ExtraAttr); err != nil {
		return nil, err
	}
	if err = exportEnv(j, o, env); err != nil {
		return nil, err
	}
	// Preserve original submitted size and enforce node/task bounds before
	// util.CheckJobArgs so warnings honor stderr/--quiet rather than logrus
	// and uint32 task multiplication cannot wrap around.
	if j.SubmittedSize == nil {
		j.SubmittedSize = &pb.SubmittedJobSize{
			MaxNodes: j.NodeNumMax, Tasks: j.Ntasks, TasksPerNode: j.NtasksPerNode,
		}
	}
	if j.NodeNumMin > 0 {
		if j.Ntasks == 0 {
			if j.NodeNumMax > j.NodeNumMin {
				return nil, unsupported("node range (--nodes=min-max) without explicit --ntasks")
			}
			if j.NtasksPerNode > 0 && uint64(j.NodeNumMin)*uint64(j.NtasksPerNode) > math.MaxUint32 {
				return nil, invalidOption("Numeric argument too large for --nodes/--ntasks-per-node.")
			}
		} else {
			if j.NodeNumMin > j.Ntasks {
				if !o.has("quiet") && stderr != nil {
					fmt.Fprintf(stderr, "sbatch: warning: can't run %d processes on %d nodes, setting nnodes to %d\n", j.Ntasks, j.NodeNumMin, j.Ntasks)
				}
				j.NodeNumMin = j.Ntasks
				j.NodeNumMax = j.Ntasks
			} else if j.NodeNumMax > j.Ntasks {
				j.NodeNumMax = j.Ntasks
			}
		}
	}
	if err = util.CheckJobArgs(j); err != nil {
		return nil, err
	}
	if err := setGres(j, o); err != nil {
		return nil, err
	}
	return j, nil
}
func count(s string) (uint32, error) {
	v, e := strconv.ParseUint(s, 10, 32)
	if e != nil || v == 0 {
		return 0, fmt.Errorf("expected positive integer, got %q", s)
	}
	return uint32(v), nil
}
func memory(s string) (uint64, error) {
	if s == "" {
		return 0, fmt.Errorf("empty memory size")
	}
	// The default unit is MiB. Slurm also accepts a trailing B after
	// an explicit magnitude, e.g. 1GB, but not a bare byte count like 64B.
	s = strings.ToUpper(s)
	if len(s) >= 2 && s[len(s)-1] == 'B' && strings.ContainsRune("KMGT", rune(s[len(s)-2])) {
		s = s[:len(s)-1]
	}
	shift := 20
	if i := strings.IndexByte("KMGT", s[len(s)-1]); i >= 0 {
		shift = 10 * (i + 1)
		s = s[:len(s)-1]
	}
	n, e := strconv.ParseUint(s, 10, 64)
	if e != nil || n > math.MaxUint64>>shift {
		return 0, fmt.Errorf("invalid memory size")
	}
	b := n << shift
	if b > math.MaxUint64-((1<<20)-1) {
		return 0, fmt.Errorf("memory size overflow")
	}
	return (b + ((1 << 20) - 1)) >> 20 << 20, nil
}
func batchTime(s string) (*durationpb.Duration, error) {
	sec, infinite, err := utils.ParseSlurmDuration(s)
	if err != nil {
		return nil, err
	}
	if infinite || sec == 0 {
		return util.InvalidDuration(), nil
	}
	// Reject finite durations whose minute-rounded value reaches Crane's
	// MaxJobTimeLimit sentinel (which is a multiple of 60 seconds).
	if sec > util.MaxJobTimeLimit-60 {
		return nil, fmt.Errorf("time limit exceeds maximum supported duration")
	}
	return &durationpb.Duration{Seconds: (sec + 59) / 60 * 60}, nil
}
func licenses(v string) ([]*pb.JobToCtld_License, bool, error) {
	sep := ","
	if strings.Contains(v, "|") {
		sep = "|"
	}
	parts := strings.Split(v, sep)
	for i, x := range parts {
		if !strings.Contains(x, ":") {
			parts[i] = x + ":1"
		}
	}
	return util.ParseLicensesString(strings.Join(parts, sep))
}

func parseGresCompat(spec string) (*pb.GresMap, error) {
	if strings.TrimSpace(spec) == "" {
		return nil, fmt.Errorf("empty gres specification")
	}
	parts := strings.Split(spec, ",")
	for i, item := range parts {
		fields := strings.Split(item, ":")
		switch len(fields) {
		case 1:
			if fields[0] != "" {
				parts[i] = fields[0] + ":1"
			}
		case 2:
			if fields[0] != "" && fields[1] != "" {
				if _, err := strconv.ParseUint(fields[1], 10, 64); err != nil {
					parts[i] = fields[0] + ":" + fields[1] + ":1"
				}
			}
		}
	}
	return util.ParseGres(strings.Join(parts, ","))
}

// Crane allocates GRES per node. A per-job GPU count has the same meaning
// on a single node; dividing it across a flexible allocation would change it.
func setGres(j *pb.JobToCtld, o options) error {
	if o.has("gres") {
		var err error
		j.GresPerNode, err = parseGresCompat(o.get("gres"))
		if err != nil {
			return fmt.Errorf("Invalid generic resource (gres) specification")
		}
	}
	gpuFlag := "gpus-per-node"
	if o.has("gpus") {
		if j.NodeNumMax != 1 {
			return unsupported("--gpus across multiple allocated nodes")
		}
		if o.has(gpuFlag) {
			return fmt.Errorf("GPU count specified both per job and per node")
		}
		gpuFlag = "gpus"
	}
	if !o.has(gpuFlag) {
		return nil
	}
	gpu, err := util.ParseGpusPerNodeStr(o.get(gpuFlag))
	if err != nil {
		return fmt.Errorf("Invalid --%s specification: %w", gpuFlag, err)
	}
	if j.GresPerNode == nil {
		j.GresPerNode = gpu
		return nil
	}
	if _, duplicate := j.GresPerNode.NameGresMap[util.GresGpuName]; duplicate {
		return fmt.Errorf("GPU requested twice")
	}
	maps.Copy(j.GresPerNode.NameGresMap, gpu.NameGresMap)
	return nil
}

// A Slurm array is a set. Convert lists to one native progression only when
// its membership is identical, preserving the original concurrency limit.
func batchArray(value string) (*pb.ArraySpec, error) {
	if !strings.Contains(value, ",") {
		return util.ParseArrayRangeSpec(value)
	}
	ranges, limit, limited := strings.Cut(value, "%")
	type arrayRange struct{ start, end, stride uint32 }
	seenRanges := make(map[arrayRange]struct{})
	ids := make(map[uint32]struct{})
	for part := range strings.SplitSeq(ranges, ",") {
		if part == "" {
			continue
		}
		spec, err := util.ParseArrayRangeSpec(part)
		if err != nil {
			return nil, err
		}
		stride := max(uint32(1), spec.GetStride())
		last := spec.Start + ((spec.End-spec.Start)/stride)*stride
		normStride := stride
		if last == spec.Start {
			normStride = 1
		}
		key := arrayRange{spec.Start, last, normStride}
		if _, seen := seenRanges[key]; seen {
			continue
		}
		seenRanges[key] = struct{}{}
		for id := uint64(spec.Start); id <= uint64(last); id += uint64(stride) {
			ids[uint32(id)] = struct{}{}
			if len(ids) > util.MaxArrayTaskCount {
				return nil, unsupported("arrays exceeding Crane's task count limit")
			}
		}
	}
	if len(ids) == 0 {
		return nil, fmt.Errorf("empty array index set")
	}
	tasks := slices.Sorted(maps.Keys(ids))
	spec := &pb.ArraySpec{Start: tasks[0], End: tasks[len(tasks)-1]}
	if limited {
		n, err := count(limit)
		if err != nil {
			return nil, err
		}
		spec.MaxConcurrent = &n
	}
	if len(tasks) > 1 {
		stride := tasks[1] - tasks[0]
		for i := 2; i < len(tasks); i++ {
			if tasks[i]-tasks[i-1] != stride {
				return nil, unsupported("an array index set with uneven spacing")
			}
		}
		if stride > 1 {
			spec.Stride = &stride
		}
	}
	return spec, nil
}

// Translate batch-only format tokens before Craned expands allocation values.
func batchPath(pattern, cwd string) (string, error) {
	if strings.Contains(pattern, "\\") {
		return joinRawPath(cwd, pattern), nil
	}
	var out strings.Builder
	for i := 0; i < len(pattern); {
		if pattern[i] != '%' {
			out.WriteByte(pattern[i])
			i++
			continue
		}
		start := i
		i++
		width := 0
		for i < len(pattern) && pattern[i] >= '0' && pattern[i] <= '9' {
			width = min(10, width*10+int(pattern[i]-'0'))
			i++
		}
		if i == len(pattern) {
			out.WriteString(pattern[start:])
			break
		}
		ch := pattern[i]
		i++
		switch ch {
		case '%':
			out.WriteString("%%")
		case 'S':
			return "", unsupported("expanding %S (SLUID) in a batch I/O path")
		case 'J':
			ch = 'j'
			fallthrough
		case 'A', 'a', 'b', 'j', 'r', 'n', 'N', 't', 'u', 'x':
			out.WriteByte('%')
			if width > 0 {
				out.WriteString(strconv.Itoa(width))
			}
			out.WriteByte(ch)
		case 's':
			out.WriteString("batch")
		default:
			out.WriteString(pattern[start:i])
		}
	}
	// Keep raw path components until Craned and squeue expand tokens and join
	// the literal working directory (which itself may contain '%', and tokens
	// such as %x may expand to paths containing '/').
	return out.String(), nil
}

// Parse entire selectors before constructing the RPC. A partially matched
// numeric suffix must never change the job on which the submission depends.
func (o options) dependencies(value string) (*pb.Dependencies, error) {
	if value == "" || value == "0" {
		return nil, nil
	}
	invalid := func() error { return o.allocationError("Job dependency problem") }
	sep := ","
	if strings.Contains(value, "?") {
		if strings.Contains(value, ",") {
			return nil, invalid()
		}
		sep = "?"
	}
	result := &pb.Dependencies{IsOr: sep == "?"}
	seen := make(map[uint32]*pb.DependencyCondition)
	for clause := range strings.SplitSeq(strings.ToLower(value), sep) {
		kind, ids, typed := strings.Cut(clause, ":")
		if !typed {
			if clause == "singleton" {
				return nil, unsupported("singleton job dependency")
			}
			kind, ids = "afterany", clause
		}
		var typ pb.DependencyType
		switch kind {
		case "after":
			typ = pb.DependencyType_AFTER
		case "afterany":
			typ = pb.DependencyType_AFTER_ANY
		case "afterok":
			typ = pb.DependencyType_AFTER_OK
		case "afternotok":
			typ = pb.DependencyType_AFTER_NOT_OK
		case "aftercorr", "expand", "afterburstbuffer":
			return nil, unsupported(kind + " job dependency")
		default:
			return nil, invalid()
		}
		for target := range strings.SplitSeq(ids, ":") {
			identifier, delay, delayed := strings.Cut(target, "+")
			base, task, hasTask := strings.Cut(identifier, "_")
			id, err := strconv.ParseUint(base, 10, 32)
			if err != nil || id == 0 {
				return nil, invalid()
			}
			if hasTask {
				if _, err := strconv.ParseUint(task, 10, 32); task != "*" && err != nil {
					return nil, invalid()
				}
				return nil, unsupported("array task dependency selectors")
			}
			var seconds uint64
			if delayed {
				minutes, err := strconv.ParseUint(delay, 10, 32)
				if !typed || err != nil || minutes == 0 {
					return nil, invalid()
				}
				if typ == pb.DependencyType_AFTER {
					seconds = minutes * 60
				}
			}
			condition := &pb.DependencyCondition{Type: typ, JobId: uint32(id), DelaySeconds: seconds}
			if prior, ok := seen[condition.JobId]; ok {
				if prior.Type != typ || prior.DelaySeconds != seconds {
					return nil, unsupported("distinct dependency conditions for one job")
				}
				continue
			}
			result.Deps = append(result.Deps, condition)
			seen[condition.JobId] = condition
		}
	}
	return result, nil
}

func stripHostfileComment(line string) string {
	line = strings.TrimSuffix(line, "\r")
	if !strings.ContainsRune(line, '#') {
		return line
	}
	out := make([]byte, 0, len(line))
	for i := 0; i < len(line); i++ {
		if line[i] == '#' {
			if i > 0 && line[i-1] == '\\' {
				out[len(out)-1] = '#'
				continue
			}
			break
		}
		out = append(out, line[i])
	}
	return string(out)
}

func splitHostfileTokens(line string) []string {
	var tokens []string
	depth := 0
	start := -1
	for i := 0; i < len(line); i++ {
		switch line[i] {
		case '[':
			if start < 0 {
				start = i
			}
			depth++
		case ']':
			if start < 0 {
				start = i
			}
			if depth > 0 {
				depth--
			}
		case ',', ' ', '\t', '\v', '\f':
			if depth == 0 && start >= 0 {
				tokens = append(tokens, line[start:i])
				start = -1
			}
		default:
			if start < 0 {
				start = i
			}
		}
	}
	if start >= 0 {
		tokens = append(tokens, line[start:])
	}
	return tokens
}

func isASCIIAlnum(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
}

func parseHostfile(data []byte, flagName string) (string, error) {
	var hosts []string
	for raw := range strings.SplitSeq(string(data), "\n") {
		line := strings.TrimSpace(stripHostfileComment(raw))
		if line == "" {
			continue
		}
		if !isASCIIAlnum(line[0]) {
			return "", fmt.Errorf("Invalid --%s node file: invalid hostlist entry %q", flagName, line)
		}
		for _, tok := range splitHostfileTokens(line) {
			if base, countStr, hasStar := strings.Cut(tok, "*"); hasStar {
				n, err := strconv.Atoi(countStr)
				if base == "" || err != nil || n <= 0 {
					return "", fmt.Errorf("Invalid --%s node file: invalid hostlist entry %q", flagName, tok)
				}
				tok = base
			}
			if !isASCIIAlnum(tok[0]) {
				return "", fmt.Errorf("Invalid --%s node file: invalid hostlist entry %q", flagName, tok)
			}
			hosts = append(hosts, tok)
		}
	}
	if len(hosts) == 0 {
		return "", fmt.Errorf("Invalid --%s node file: empty hostlist", flagName)
	}
	return strings.Join(hosts, ","), nil
}
