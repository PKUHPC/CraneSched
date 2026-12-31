/**
 * Copyright (c) 2026 Peking University and Peking University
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

package crun

import (
	"context"
	"fmt"
	"maps"
	"os"
	"strings"
	"syscall"

	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"github.com/PKUHPC/CraneSched/go/internal/util"
	log "github.com/sirupsen/logrus"
	"golang.org/x/term"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// ExecutionSettings holds local client-side I/O, lifecycle hook, and control
// settings owned by RunOptions, submission, and StateMachineOfCrun.
type ExecutionSettings struct {
	ConfigFilePath    string
	ConfigFilePathSet bool

	Input           string
	Output          string
	Err             string
	LocalFileAppend bool
	Pty             bool

	Prolog string
	Epilog string

	Quiet                bool
	QuitOnInterrupt      bool
	SuppressProgress     bool
	SlurmExitAggregation bool
	ReturnConfigError    bool
	FailOnLocalIOError   bool
}

// RunOptions holds typed configuration needed to build and execute an
// interactive job or step submission without relying on package global flags.
type RunOptions struct {
	ExecutionSettings
	DebugLevel string

	JobID            *uint32
	AllowStepJobName bool

	NodesMin         uint32
	NodesMax         uint32
	NodesSet         bool
	CpusPerTask      float64
	CpusPerTaskSet   bool
	Ntasks           uint32
	NtasksSet        bool
	NtasksPerNode    uint32
	NtasksPerNodeSet bool

	TimeLimit  *durationpb.Duration
	MemPerNode *uint64
	MemPerCpu  *uint64
	Gres       *protos.GresMap

	Partition   string
	JobName     string
	Account     string
	Qos         string
	Cwd         string
	Nodelist    string
	Excludes    string
	Reservation string

	GetUserEnv   bool
	Export       string
	PrebuiltEnv  map[string]string
	UnsetEnvKeys []string

	ExternalLauncher    bool
	ExternalLauncherSet bool
	CpuBinding          *protos.CpuBinding

	InputSet         bool
	OutputSet        bool
	ErrSet           bool
	IoOpenModeAppend *bool

	X11    bool
	X11Fwd bool

	ExtraAttr       string
	MailType        string
	MailTypeSet     bool
	MailUser        string
	MailUserSet     bool
	SkipMailWarning bool
	Comment         string

	Exclusive bool
	Hold      bool
	Wckey     *string

	Dependencies *protos.Dependencies
	Licenses     []*protos.JobToCtld_License
	IsLicensesOr bool
	BeginTime    *timestamppb.Timestamp
	DeadlineTime *timestamppb.Timestamp
	Signals      []*protos.Signal

	Mpi string

	TaskProlog string
	TaskEpilog string
}

type submission struct {
	job       *protos.JobToCtld
	step      *protos.StepToCtld
	exec      ExecutionSettings
	mailType  string
	extraAttr string
}

type preparedSubmissionEnv struct {
	cwd                 string
	jobId               uint32
	stepMode            bool
	inheritFromCraneEnv bool
	gids                []uint32
	inheritedStep       protos.StepToCtld
}

func prepareSubmissionEnv(opts RunOptions, args []string) (*preparedSubmissionEnv, error) {
	cwd, err := os.Getwd()
	if err != nil {
		return nil, util.WrapCraneErr(util.ErrorSystem, "Failed to get working directory: %s.", err)
	}

	if len(args) == 0 {
		return nil, util.NewCraneErr(util.ErrorCmdArg, "Please specify program to run")
	}

	envJobId, envStepMode, err := util.ParseJobNestedEnv()
	if err != nil && opts.JobID == nil {
		return nil, util.WrapCraneErr(util.ErrorSystem, "Failed to parse env: %s.", err)
	}

	prep := &preparedSubmissionEnv{cwd: cwd}
	if opts.JobID != nil {
		if *opts.JobID == 0 {
			return nil, util.NewCraneErr(util.ErrorCmdArg, "Invalid argument: --jobid must be > 0")
		}
		prep.jobId = *opts.JobID
		prep.stepMode = true
		prep.inheritFromCraneEnv = err == nil && envStepMode && envJobId == prep.jobId
	} else {
		prep.jobId = envJobId
		prep.stepMode = envStepMode
		prep.inheritFromCraneEnv = prep.stepMode
	}

	gids, err := util.CollectEffectiveGroups()
	if err != nil {
		return nil, util.WrapCraneErr(util.ErrorSystem, "%s", err)
	}
	prep.gids = gids

	if prep.stepMode && prep.inheritFromCraneEnv {
		if err := setInheritedStepFieldsFromEnv(&prep.inheritedStep); err != nil {
			return nil, err
		}
	}
	return prep, nil
}

func buildSubmission(opts RunOptions, args []string) (*submission, error) {
	prep, err := prepareSubmissionEnv(opts, args)
	if err != nil {
		return nil, err
	}
	return buildSubmissionWithPrepared(opts, args, prep)
}

// ValidateOptions validates pure local argument, environment, and resource
// constraints for opts and args without probing terminal/X11 state, loading
// site config, or opening an RPC connection.
func ValidateOptions(opts RunOptions, args []string) error {
	prep, err := prepareSubmissionEnv(opts, args)
	if err != nil {
		return err
	}
	if _, err := buildSubmissionProto(opts, args, prep); err != nil {
		return err
	}
	if err := validateMpiType(opts.Mpi); err != nil {
		return err
	}
	return validatePtyIOConflict(opts)
}

func validateMpiType(mpi string) error {
	if mpi != "" && mpi != MpiTypePmix && mpi != MpiTypePmi2 {
		return util.NewCraneErr(util.ErrorCmdArg, fmt.Sprintf("Invalid argument: unsupported MPI type %s.", mpi))
	}
	return nil
}

func validatePtyIOConflict(opts RunOptions) error {
	if opts.Pty && (opts.InputSet || opts.OutputSet || opts.ErrSet) {
		return util.NewCraneErr(util.ErrorCmdArg, "--input/--output/--err are incompatible with --pty.")
	}
	return nil
}

func buildSubmissionWithPrepared(opts RunOptions, args []string, prep *preparedSubmissionEnv) (*submission, error) {
	sub, err := buildSubmissionProto(opts, args, prep)
	if err != nil {
		return nil, err
	}
	if err := attachInteractiveRuntime(sub, opts); err != nil {
		return nil, err
	}
	if err := validateMpiType(opts.Mpi); err != nil {
		return nil, err
	}
	if err := validatePtyIOConflict(opts); err != nil {
		return nil, err
	}
	if sub.exec.Pty {
		log.Debugf("Crun with pty, set input/output/error to 0/0/none")
		sub.exec.Input = "0"
		sub.exec.Output = "0"
		sub.exec.Err = "none"
		var ioMeta *protos.IoMeta
		if sub.job != nil {
			ioMeta = sub.job.IoMeta
		} else {
			ioMeta = sub.step.IoMeta
		}
		ioMeta.InputFilePattern = sub.exec.Input
		ioMeta.OutputFilePattern = sub.exec.Output
		ioMeta.ErrorFilePattern = sub.exec.Err
	}
	return sub, nil
}

func buildSubmissionProto(opts RunOptions, args []string, prep *preparedSubmissionEnv) (*submission, error) {
	cwd := prep.cwd
	jobId := prep.jobId
	stepMode := prep.stepMode
	jobMode := !stepMode
	gids := prep.gids

	var job *protos.JobToCtld
	var step *protos.StepToCtld

	if jobMode {
		job = &protos.JobToCtld{
			Name:            "Interactive",
			TimeLimit:       util.InvalidDuration(),
			PartitionName:   "",
			Type:            protos.JobType_Interactive,
			Uid:             uint32(os.Getuid()),
			Gids:            gids,
			RequeueIfFailed: false,
			Payload: &protos.JobToCtld_InteractiveMeta{
				InteractiveMeta: &protos.InteractiveJobAdditionalMeta{},
			},
			ShScript:   shellJoinArgs(args),
			IoMeta:     &protos.IoMeta{},
			CmdLine:    strings.Join(args, " "),
			Cwd:        cwd,
			Signals:    opts.Signals,
			CpuBinding: opts.CpuBinding,
			BeginTime:  opts.BeginTime,

			Env:        make(map[string]string),
			TaskProlog: opts.TaskProlog,
			TaskEpilog: opts.TaskEpilog,
		}
	} else {
		externalLauncher := opts.ExternalLauncher || prep.inheritedStep.ExternalLauncher
		if opts.ExternalLauncherSet {
			externalLauncher = opts.ExternalLauncher
		}
		step = &protos.StepToCtld{
			Name:            "InteractiveStep",
			TimeLimit:       util.InvalidDuration(),
			JobId:           jobId,
			Type:            protos.JobType_Interactive,
			Uid:             uint32(os.Getuid()),
			Gids:            gids,
			RequeueIfFailed: false,
			Payload: &protos.StepToCtld_InteractiveMeta{
				InteractiveMeta: &protos.InteractiveJobAdditionalMeta{},
			},
			ShScript:         shellJoinArgs(args),
			IoMeta:           &protos.IoMeta{},
			CmdLine:          strings.Join(args, " "),
			Cwd:              cwd,
			ExternalLauncher: externalLauncher,
			CpuBinding:       opts.CpuBinding,

			Ntasks:        prep.inheritedStep.Ntasks,
			NodeNum:       prep.inheritedStep.NodeNum,
			NtasksPerNode: prep.inheritedStep.NtasksPerNode,
			MemPerNode:    prep.inheritedStep.MemPerNode,

			Env:        make(map[string]string),
			TaskProlog: opts.TaskProlog,
			TaskEpilog: opts.TaskEpilog,
		}
	}

	if jobMode {
		if opts.NodesSet {
			if opts.NodesMin == 0 {
				return nil, util.NewCraneErr(util.ErrorCmdArg, "Invalid argument: --nodes must be > 0")
			}
			job.NodeNumMin = opts.NodesMin
			job.NodeNumMax = max(opts.NodesMin, opts.NodesMax)
		}
		if opts.NtasksPerNodeSet {
			if opts.NtasksPerNode == 0 {
				return nil, util.NewCraneErr(util.ErrorCmdArg, "Invalid argument: --ntasks-per-node must be > 0")
			}
			job.NtasksPerNode = opts.NtasksPerNode
		}
		if opts.NtasksSet {
			if opts.Ntasks == 0 {
				return nil, util.NewCraneErr(util.ErrorCmdArg, "Invalid argument: --ntasks must be > 0")
			}
			job.Ntasks = opts.Ntasks
		}
		if opts.CpusPerTaskSet {
			cpuPerTask := opts.CpusPerTask
			job.CpusPerTask = &cpuPerTask
		}
		job.Name = util.ExtractExecNameFromArgs(args)
		job.SubmitDir = cwd
		submitHostname, err := os.Hostname()
		if err != nil {
			return nil, util.WrapCraneErr(util.ErrorSystem, "Get submit hostname err: %s.", err)
		}
		job.SubmitHostname = submitHostname
	} else {
		if opts.NodesSet {
			if opts.NodesMin == 0 {
				return nil, util.NewCraneErr(util.ErrorCmdArg, "Invalid argument: --nodes must be > 0")
			}
			step.NodeNum = opts.NodesMin
		}
		if opts.NtasksPerNodeSet {
			// Callers that already validated CLI input may pass NtasksPerNodeSet=true
			// with NtasksPerNode=0 in step mode to clear an inherited parent cap.
			step.NtasksPerNode = opts.NtasksPerNode
		}
		if opts.NtasksSet {
			if opts.Ntasks == 0 {
				return nil, util.NewCraneErr(util.ErrorCmdArg, "Invalid argument: --ntasks must be > 0")
			}
			step.Ntasks = opts.Ntasks
		}
		if opts.CpusPerTaskSet {
			cpuPerTask := opts.CpusPerTask
			step.CpusPerTask = &cpuPerTask
		}
		step.Name = util.ExtractExecNameFromArgs(args)
	}

	if opts.TimeLimit != nil {
		if jobMode {
			job.TimeLimit = &durationpb.Duration{Seconds: opts.TimeLimit.Seconds}
		} else {
			step.TimeLimit = &durationpb.Duration{Seconds: opts.TimeLimit.Seconds}
		}
	}

	// Explicit memory selects one dimension over inherited memory.
	if opts.MemPerNode != nil && opts.MemPerCpu != nil {
		return nil, util.NewCraneErr(util.ErrorCmdArg, "--mem and --mem-per-cpu are mutually exclusive.")
	}
	if opts.MemPerNode != nil {
		memInByte := *opts.MemPerNode
		if jobMode {
			job.MemPerCpu = nil
			job.MemPerNode = &memInByte
		} else {
			step.MemPerCpu = nil
			step.MemPerNode = &memInByte
		}
	}
	if opts.MemPerCpu != nil {
		memInBytePerCpu := *opts.MemPerCpu
		if jobMode {
			job.MemPerNode = nil
			job.MemPerCpu = &memInBytePerCpu
		} else {
			step.MemPerNode = nil
			step.MemPerCpu = &memInBytePerCpu
		}
	}

	if opts.Gres != nil {
		if jobMode {
			job.GresPerNode = opts.Gres
		} else {
			step.GresPerNode = opts.Gres
		}
	}

	if opts.Partition != "" {
		if !jobMode {
			return nil, util.NewCraneErr(util.ErrorCmdArg, "Invalid argument: --partition is not supported in step.")
		}
		job.PartitionName = opts.Partition
	}
	if opts.JobName != "" {
		if jobMode {
			job.Name = opts.JobName
		} else if opts.AllowStepJobName {
			step.Name = opts.JobName
		} else {
			return nil, util.NewCraneErr(util.ErrorCmdArg, "Invalid argument: --job is not supported in step.")
		}
	}
	if opts.Qos != "" {
		if !jobMode {
			return nil, util.NewCraneErr(util.ErrorCmdArg, "Invalid argument: --qos is not supported in step.")
		}
		job.Qos = opts.Qos
	}
	if opts.Cwd != "" {
		if jobMode {
			job.Cwd = opts.Cwd
		} else {
			step.Cwd = opts.Cwd
		}
	}
	if opts.Account != "" {
		if !jobMode {
			return nil, util.NewCraneErr(util.ErrorCmdArg, "Invalid argument: --account is not supported in step.")
		}
		job.Account = opts.Account
	}
	if opts.Nodelist != "" {
		if jobMode {
			job.Nodelist = opts.Nodelist
		} else {
			step.Nodelist = opts.Nodelist
		}
	}
	if opts.Excludes != "" {
		if jobMode {
			job.Excludes = opts.Excludes
		} else {
			step.Excludes = opts.Excludes
		}
	}
	if opts.GetUserEnv {
		if jobMode {
			job.GetUserEnv = true
		} else {
			step.GetUserEnv = true
		}
	}
	if opts.Export != "" && opts.PrebuiltEnv == nil {
		if jobMode {
			job.Env["CRANE_EXPORT_ENV"] = opts.Export
		} else {
			step.Env["CRANE_EXPORT_ENV"] = opts.Export
		}
	}
	if opts.Reservation != "" {
		if !jobMode {
			return nil, util.NewCraneErr(util.ErrorCmdArg, "Invalid argument: --reservation is not supported in step.")
		}
		job.Reservation = opts.Reservation
	}
	if opts.Exclusive {
		if !jobMode {
			return nil, util.NewCraneErr(util.ErrorCmdArg, "Invalid argument: --exclusive is not supported in step.")
		}
		job.Exclusive = true
	}
	if opts.Hold {
		if !jobMode {
			return nil, util.NewCraneErr(util.ErrorCmdArg, "Invalid argument: --hold is not supported in step.")
		}
		job.Hold = true
	}
	if opts.Wckey != nil && jobMode {
		wckey := *opts.Wckey
		job.Wckey = &wckey
	}
	if opts.Dependencies != nil && jobMode {
		job.Dependencies = opts.Dependencies
	}
	if len(opts.Licenses) > 0 {
		if !jobMode {
			return nil, util.NewCraneErr(util.ErrorCmdArg, "Invalid argument: --licenses is not supported in step.")
		}
		job.LicensesCount = opts.Licenses
		job.IsLicensesOr = opts.IsLicensesOr
	}
	if opts.DeadlineTime != nil {
		if !jobMode {
			return nil, util.NewCraneErr(util.ErrorCmdArg, "Invalid argument: --deadline is not supported in step.")
		}
		job.DeadlineTime = opts.DeadlineTime
	}

	structExtraFromCli := &util.JobExtraAttrs{
		ExtraAttr:   opts.ExtraAttr,
		MailType:    opts.MailType,
		MailTypeSet: opts.MailTypeSet || opts.MailType != "",
		MailUser:    opts.MailUser,
		MailUserSet: opts.MailUserSet || opts.MailUser != "",
		Comment:     opts.Comment,
	}
	if jobMode {
		if err := structExtraFromCli.Marshal(&job.ExtraAttr); err != nil {
			return nil, util.NewCraneErr(util.ErrorCmdArg, fmt.Sprintf("Invalid argument: %s.", err))
		}
	} else {
		if err := structExtraFromCli.Marshal(&step.ExtraAttr); err != nil {
			return nil, util.NewCraneErr(util.ErrorCmdArg, fmt.Sprintf("Invalid argument: %s.", err))
		}
	}

	if opts.PrebuiltEnv != nil {
		if jobMode {
			job.Env = maps.Clone(opts.PrebuiltEnv)
		} else {
			step.Env = maps.Clone(opts.PrebuiltEnv)
		}
	} else if jobMode {
		util.SetPropagatedEnviron(&job.Env, &job.GetUserEnv)
	} else {
		util.SetPropagatedEnviron(&step.Env, &step.GetUserEnv)
	}
	if len(opts.UnsetEnvKeys) > 0 {
		var targetEnv map[string]string
		if jobMode {
			targetEnv = job.Env
		} else {
			targetEnv = step.Env
		}
		for _, key := range opts.UnsetEnvKeys {
			delete(targetEnv, key)
		}
	}

	if jobMode {
		if err := util.CheckJobArgs(job); err != nil {
			return nil, util.NewCraneErr(util.ErrorCmdArg, fmt.Sprintf("Invalid argument: %s.", err))
		}
	} else {
		if err := util.CheckStepArgs(step); err != nil {
			return nil, util.NewCraneErr(util.ErrorCmdArg, fmt.Sprintf("Invalid argument: %s.", err))
		}
	}

	var iaMeta *protos.InteractiveJobAdditionalMeta
	if jobMode {
		iaMeta = job.GetInteractiveMeta()
	} else {
		iaMeta = step.GetInteractiveMeta()
	}
	iaMeta.Pty = opts.Pty
	iaMeta.Mpi = opts.Mpi
	iaMeta.InteractiveType = protos.InteractiveJobType_Crun

	exec := opts.ExecutionSettings
	if exec.Input == "" {
		exec.Input = FlagIOForwardALL
	}
	if exec.Output == "" {
		exec.Output = FlagIOForwardALL
	}
	if exec.Err == "" {
		exec.Err = FlagIOForwardALL
	}

	var ioMeta *protos.IoMeta
	if jobMode {
		ioMeta = job.IoMeta
	} else {
		ioMeta = step.IoMeta
	}
	if opts.IoOpenModeAppend != nil {
		appendVal := *opts.IoOpenModeAppend
		ioMeta.OpenModeAppend = &appendVal
	}
	ioMeta.InputFilePattern = exec.Input
	ioMeta.OutputFilePattern = exec.Output
	ioMeta.ErrorFilePattern = exec.Err

	if !exec.ConfigFilePathSet && exec.ConfigFilePath == "" {
		exec.ConfigFilePath = util.DefaultConfigPath
	}

	return &submission{
		job:       job,
		step:      step,
		exec:      exec,
		mailType:  structExtraFromCli.MailType,
		extraAttr: structExtraFromCli.ExtraAttr,
	}, nil
}

func attachInteractiveRuntime(sub *submission, opts RunOptions) error {
	var iaMeta *protos.InteractiveJobAdditionalMeta
	if sub.job != nil {
		iaMeta = sub.job.GetInteractiveMeta()
	} else {
		iaMeta = sub.step.GetInteractiveMeta()
	}

	if opts.Pty {
		columns, rows, err := term.GetSize(int(os.Stdin.Fd()))
		if err != nil {
			return util.NewCraneErr(util.ErrorSystem, fmt.Sprintf("Failed to read terminal size: %s.", err))
		}
		if !validTerminalSize(rows, columns) {
			return util.NewCraneErr(util.ErrorSystem, fmt.Sprintf("Invalid terminal size %dx%d.", rows, columns))
		}
		iaMeta.TerminalSize = &protos.TerminalSize{
			Rows:    uint32(rows),
			Columns: uint32(columns),
		}
	}

	if opts.X11 {
		target, port, err := util.GetX11DisplayEx(!opts.X11Fwd)
		if err != nil {
			return util.NewCraneErr(util.ErrorSystem, fmt.Sprintf("Error in reading X11 $DISPLAY: %s.", err))
		}
		if !opts.X11Fwd && (target == "" || target == "localhost") {
			if target, err = os.Hostname(); err != nil {
				return util.NewCraneErr(util.ErrorSystem, fmt.Sprintf("failed to get hostname: %s.", err))
			}
			log.Debugf("Host in $DISPLAY (%v) is invalid, using hostname: %s",
				port-util.X11TcpPortOffset, target)
		}
		cookie, err := util.GetX11AuthCookie()
		if err != nil {
			return util.NewCraneErr(util.ErrorSystem, fmt.Sprintf("Error in reading X11 xauth cookies: %s.", err))
		}
		iaMeta.X11 = true
		iaMeta.X11Meta = &protos.X11Meta{
			Cookie:           cookie,
			Target:           target,
			Port:             uint32(port),
			EnableForwarding: opts.X11Fwd,
		}
		log.Debugf("X11 forwarding enabled (%v:%d). ", target, port)
	}

	if termEnv, exists := syscall.Getenv("TERM"); exists {
		iaMeta.TermEnv = termEnv
	}
	return nil
}

// RunWithOptions validates opts, executes the crun state machine against cfored,
// and returns the final command error or task exit error.
func RunWithOptions(opts RunOptions, args []string) error {
	return runPreparedOptions(opts, args, nil)
}

func runPreparedOptions(opts RunOptions, args []string, prep *preparedSubmissionEnv) error {
	if prep == nil {
		debugLevel := opts.DebugLevel
		if debugLevel == "" {
			debugLevel = "info"
		}
		util.InitDiagLogger(debugLevel)
	}

	var (
		sub *submission
		err error
	)
	if prep != nil {
		sub, err = buildSubmissionWithPrepared(opts, args, prep)
	} else {
		sub, err = buildSubmission(opts, args)
	}
	if err != nil {
		return err
	}

	gVars.connectionBroken.Store(false)
	gVars.globalCtx, gVars.globalCtxCancel = context.WithCancel(context.Background())

	if !opts.SkipMailWarning {
		util.WarnMailType(os.Stderr, "Warning: ", util.EffectiveMailType(sub.mailType, sub.extraAttr))
	}

	m := new(StateMachineOfCrun)
	m.exec = sub.exec

	m.Init(sub.job, sub.step)
	defer m.Close()
	m.Run()
	m.Close()

	return m.resultError()
}
