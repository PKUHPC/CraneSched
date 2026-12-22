// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package sbatch

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/PKUHPC/CraneSched/go/compat/utils"
	pb "github.com/PKUHPC/CraneSched/go/generated/protos"
	"github.com/PKUHPC/CraneSched/go/internal/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	waitPollInterval = time.Second
	waitQueryTimeout = 30 * time.Second
)

func unsupported(feature string) error {
	return fmt.Errorf("%s is not supported by this version of Crane", feature)
}

func isOptionToken(token string) bool {
	if len(token) < 2 || token[0] != '-' {
		return false
	}
	if token == "--" {
		return true
	}
	if strings.HasPrefix(token, "--") {
		name, _, _ := strings.Cut(token[2:], "=")
		if name == "" {
			return false
		}
		for _, spec := range specs {
			if spec.Name == name || strings.HasPrefix(spec.Name, name) {
				return true
			}
		}
		return false
	}
	for _, spec := range specs {
		if spec.Short != 0 && token[1] == spec.Short {
			return true
		}
	}
	return false
}

func isDeferredGresOption(name string) bool {
	return name == "gres" || name == "gpus" || name == "gpus-per-node"
}

func validateGresArgument(opt utils.Option) error {
	if isDeferredGresOption(opt.Name) && !opt.Attached && isOptionToken(opt.Value) {
		return fmt.Errorf("option '--%s' requires an argument", opt.Name)
	}
	return nil
}

type cliError struct {
	status  int
	message string
}

func (e *cliError) Error() string { return e.message }
func invalidOption(format string, args ...any) error {
	return &cliError{255, "sbatch: error: " + fmt.Sprintf(format, args...)}
}

func Run(ctx context.Context, argv, environ []string, stdin io.Reader, stdout, stderr io.Writer) int {
	return execute(ctx, utils.DefaultConfigPath, argv, environ, stdin, stdout, stderr)
}

func execute(ctx context.Context, config string, argv, environ []string, stdin io.Reader, stdout, stderr io.Writer) int {
	env := utils.EnvironMap(environ)
	fail := func(err error) int {
		if e, ok := errors.AsType[*cliError](err); ok {
			fmt.Fprintln(stderr, e.message)
			return e.status
		}
		fmt.Fprintf(stderr, "sbatch: error: %s\n", err)
		if i, e := strconv.Atoi(env["SLURM_EXIT_ERROR"]); e == nil && i != 0 {
			return i
		}
		return 1
	}
	getoptFail := func(name string, err error) int {
		fmt.Fprintf(stderr, "%s: %s\nTry \"sbatch --help\" for more information\n", name, err)
		return 255
	}
	if v, ok := env["SBATCH_DEBUG"]; ok {
		if _, _, err := parseEnvVerbose(v); err != nil {
			return fail(err)
		}
	}
	cli := utils.NewOptionScanner(argv[1:], specs, true)
	var flags []utils.Option
	early := options{}
	for {
		opt, err := cli.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return getoptFail(argv[0], err)
		}
		if err := validateGresArgument(opt); err != nil {
			return getoptFail(argv[0], err)
		}
		switch opt.Name {
		case "version":
			fmt.Fprintln(stdout, "slurm 26.11.0")
			return 0
		case "help":
			fmt.Fprintln(stdout, help)
			return 0
		case "usage":
			fmt.Fprint(stdout, usage)
			return 0
		case "autocomplete":
			fmt.Fprint(stdout, utils.CompleteOptions(specs, opt.Value))
			return 0
		}
		flags = append(flags, opt)
		early.set(opt.Name, opt.Value)
	}
	args := cli.Operands()
	if len(args) > 0 && args[0] == ":" && !cli.EndOfOptions() {
		return fail(unsupported("heterogeneous jobs"))
	}
	if early.has("external") {
		return fail(unsupported("--external"))
	}
	cwd, err := os.Getwd()
	if err != nil {
		return fail(err)
	}
	var wrap *string
	if early.has("wrap") {
		wrap = new(early.get("wrap"))
	}
	dir := cwd
	if early.has("chdir") {
		dir = joinRawPath(cwd, early.get("chdir"))
	}
	s, err := readScript(args, wrap, stdin, cwd, dir, env["PATH"])
	if err != nil {
		return fail(err)
	}
	words, err := directives(s, early.has("ignore-pbs") || truth(env, "SBATCH_IGNORE_PBS"), stderr)
	if err != nil {
		return fail(err)
	}
	now := time.Now().In(utils.CommandTimezone(env))
	validate := func(name, value string) error {
		// GRES options are validated after all sources and repeated options
		// have selected their effective value, in setGres.
		if isDeferredGresOption(name) {
			return nil
		}
		return validateOptionSyntax(name, value, now, early.has("test-only"))
	}
	chosen := options{}
	scr := utils.NewOptionScanner(words, specs, true)
	for {
		opt, err := scr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return getoptFail("sbatch", err)
		}
		if err := validateGresArgument(opt); err != nil {
			return getoptFail("sbatch", err)
		}
		if err := validate(opt.Name, opt.Value); err != nil {
			return fail(err)
		}
		chosen.set(opt.Name, opt.Value)
	}
	if rest := scr.Operands(); len(rest) != 0 {
		return fail(invalidOption("Invalid directive found in batch script: %s", rest[0]))
	}
	memoryFromEnv := map[string]bool{}
	for _, name := range memoryOptions {
		if chosen.has(name) {
			memoryFromEnv[name] = false
		}
	}
	verboseFromEnv := false
	if err := applyEnvironment(chosen, env, validate, func(name string) {
		if slices.Contains(memoryOptions, name) {
			memoryFromEnv[name] = true
		}
		if name == "verbose" {
			verboseFromEnv = true
		}
	}); err != nil {
		return fail(err)
	}
	for _, opt := range flags {
		if err := validate(opt.Name, opt.Value); err != nil {
			return fail(err)
		}
		if opt.Name == "verbose" && verboseFromEnv {
			delete(chosen, "verbose")
			verboseFromEnv = false
		}
		chosen.set(opt.Name, opt.Value)
		if slices.Contains(memoryOptions, opt.Name) {
			memoryFromEnv[opt.Name] = false
		}
	}
	if chosen.has("verbose") && chosen.has("quiet") {
		return fail(fmt.Errorf("don't specify both --verbose (-v) and --quiet (-Q)"))
	}
	explicitMemory := map[string]bool{}
	for _, name := range memoryOptions {
		if chosen.has(name) && !memoryFromEnv[name] {
			explicitMemory[name] = true
		}
	}
	if len(explicitMemory) > 1 {
		return fail(&cliError{1, "sbatch: fatal: --mem, --mem-per-cpu, and --mem-per-gpu are mutually exclusive."})
	}
	memoryCount := 0
	for _, name := range memoryOptions {
		if len(explicitMemory) > 0 && !explicitMemory[name] {
			delete(chosen, name)
		}
		if chosen.has(name) {
			memoryCount++
		}
	}
	if memoryCount > 1 {
		return fail(&cliError{1, "sbatch: fatal: SLURM_MEM_PER_CPU, SLURM_MEM_PER_GPU, and SLURM_MEM_PER_NODE are mutually exclusive."})
	}
	job, err := buildJobAt(s, chosen, env, cwd, argv, now, stderr)
	if err != nil {
		return fail(err)
	}
	if chosen.has("verbose") {
		chosen.printDefined(stderr, job)
	}
	if chosen.has("test-only") {
		return fail(unsupported("--test-only (scheduler start-time prediction)"))
	}
	session, err := utils.OpenSession(ctx, config)
	if err != nil {
		return fail(err)
	}
	defer session.Close()
	reply, err := session.SubmitBatchJob(ctx, job)
	if err != nil {
		return fail(fmt.Errorf("Batch job submission could not be confirmed: %w", err))
	}
	if !reply.GetOk() {
		reason := reply.GetReason()
		if reason == "" {
			reason = util.ErrMsg(reply.GetCode())
		}
		return fail(fmt.Errorf("Batch job submission failed: %s", reason))
	}
	id := reply.GetJobId()
	if id == 0 {
		return fail(fmt.Errorf("Batch job submission returned an invalid job ID"))
	}
	if !chosen.has("quiet") {
		if chosen.has("mail-type") {
			if _, warns, err := util.ParseSlurmMailType(chosen.get("mail-type")); err == nil {
				for _, w := range warns {
					fmt.Fprintf(stderr, "sbatch: warning: %s\n", w)
				}
			}
		}
		if chosen.has("parsable") {
			fmt.Fprintln(stdout, id)
		} else {
			fmt.Fprintf(stdout, "Submitted batch job %d\n", id)
		}
	}
	if chosen.has("wait") {
		code, err := waitJob(ctx, session, id, job.ArraySpec)
		if err != nil {
			return fail(err)
		}
		return code
	}
	return 0
}

func isTransientWaitError(err error) bool {
	code := status.Code(err)
	return code == codes.Unavailable || code == codes.DeadlineExceeded || errors.Is(err, context.DeadlineExceeded)
}

func waitJob(ctx context.Context, session *utils.Session, id uint32, array *pb.ArraySpec) (int, error) {
	req := &pb.QueryJobsInfoRequest{FilterJobIds: []*pb.JobIdSelector{{JobId: id}}, Mode: pb.QueryJobsInfoMode_QUERY_JOBS_INFO_ACCOUNTING, OptionIncludeCompletedJobs: true}
	finished := map[uint32]int{}
	expected := uint64(1)
	if array != nil {
		expected = (uint64(array.End)-uint64(array.Start))/uint64(max(array.GetStride(), 1)) + 1
		req.NumLimit = uint32(min(expected+1, uint64(^uint32(0))))
	}
	retryDelay := waitPollInterval
	maxRetryDelay := 5 * waitPollInterval
	for {
		var reply *pb.QueryJobsInfoReply
		pollCtx, cancel := context.WithTimeout(ctx, waitQueryTimeout)
		err := session.Query(pollCtx, func(ctx context.Context, c pb.CraneCtldClient, uid uint32) error {
			req.Uid = &uid
			var e error
			reply, e = c.QueryJobsInfo(ctx, req)
			return e
		})
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return 0, ctx.Err()
			}
			if !isTransientWaitError(err) {
				return 0, err
			}
			if err := utils.SleepContext(ctx, retryDelay); err != nil {
				return 0, err
			}
			retryDelay = min(retryDelay*2, maxRetryDelay)
			continue
		}
		retryDelay = waitPollInterval
		if !reply.GetOk() {
			return 0, fmt.Errorf("Unable to query submitted job %d", id)
		}
		if reply.HasMore {
			return 0, fmt.Errorf("Incomplete status query for job %d", id)
		}
		parentDone := false
		parentCode := 0
		activeChildren := false
		for _, j := range reply.JobInfoList {
			if j == nil {
				return 0, fmt.Errorf("empty record in status query for job %d", id)
			}
			if array != nil && j.JobId == id && util.IsArrayParent(j) {
				switch j.Status {
				case pb.JobStatus_Cancelled, pb.JobStatus_Deadline:
					parentDone = true
					parentCode = waitExitStatus(j)
				}
				continue
			}
			key := id
			if array != nil {
				if j.ArrayTask == nil || j.ArrayTask.ArrayJobId != id {
					continue
				}
				key = j.ArrayTask.TaskId
			} else if j.JobId != id {
				continue
			}
			switch j.Status {
			case pb.JobStatus_Completed, pb.JobStatus_Failed, pb.JobStatus_Cancelled, pb.JobStatus_ExceedTimeLimit, pb.JobStatus_OutOfMemory, pb.JobStatus_Deadline:
				finished[key] = waitExitStatus(j)
			default:
				delete(finished, key)
				activeChildren = true
			}
		}
		if (parentDone && !activeChildren) || uint64(len(finished)) == expected {
			result := parentCode
			for _, n := range finished {
				result = max(result, n)
			}
			return result, nil
		}
		if err := utils.SleepContext(ctx, waitPollInterval); err != nil {
			return 0, err
		}
	}
}

func waitExitStatus(job *pb.JobInfo) int {
	if job.Status == pb.JobStatus_Cancelled && job.NodeNum == 0 && len(job.ExecutionNode) == 0 {
		return 0
	}
	code := job.ExitCode
	if code >= 256 {
		return 1
	}
	return int(code)
}
