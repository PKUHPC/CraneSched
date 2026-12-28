/**
 * Copyright (c) 2025 Peking University and Peking University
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

package ccon

import (
	"context"
	"errors"
	"fmt"
	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"github.com/PKUHPC/CraneSched/go/internal/util"
	"io"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	log "github.com/sirupsen/logrus"
	"github.com/spf13/cobra"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// parseUserSpec parses user specification in format "uid" or "uid:gid"
func parseUserSpec(userSpec string, podMeta *protos.PodJobAdditionalMeta) error {
	parts := strings.SplitN(userSpec, ":", 2)

	// Parse user (UID only)
	user := parts[0]
	if uid, err := strconv.ParseUint(user, 10, 32); err == nil {
		podMeta.RunAsUser = uint32(uid)
	} else {
		// We currently do not intend to support user name resolution
		return fmt.Errorf("user name resolution not supported, please provide a numeric UID")
	}

	// Parse group if provided
	if len(parts) == 2 {
		group := parts[1]
		if gid, err := strconv.ParseUint(group, 10, 32); err == nil {
			podMeta.RunAsGroup = uint32(gid)
		} else {
			return fmt.Errorf("group name resolution not supported, please provide a numeric GID")
		}
	}

	return nil
}

// parseEnvVar parses environment variable in format "KEY=VALUE" or "KEY"
func parseEnvVar(envVar string, envMap map[string]string) error {
	parts := strings.SplitN(envVar, "=", 2)
	if len(parts) == 1 {
		// KEY format - set empty value
		envMap[parts[0]] = ""
	} else if len(parts) == 2 {
		// KEY=VALUE format
		envMap[parts[0]] = parts[1]
	} else {
		return fmt.Errorf("environment variable must be in KEY=VALUE or KEY format")
	}
	return nil
}

// parsePortMapping parses port mapping in format "host:container" or "port"
func parsePortMapping(portSpec string, portList *[]*protos.PodJobAdditionalMeta_PortMapping) error {
	parts := strings.SplitN(portSpec, ":", 2)

	mapping := &protos.PodJobAdditionalMeta_PortMapping{
		Protocol: protos.PodJobAdditionalMeta_PortMapping_TCP,
	}

	if len(parts) == 1 {
		// Single port, map to same port
		port, err := strconv.ParseInt(parts[0], 10, 32)
		if err != nil {
			return fmt.Errorf("invalid port number: %v", err)
		}
		mapping.HostPort = int32(port)
		mapping.ContainerPort = int32(port)
	} else {
		// Host:container format
		hostPort, err := strconv.ParseInt(parts[0], 10, 32)
		if err != nil {
			return fmt.Errorf("invalid host port: %v", err)
		}
		containerPort, err := strconv.ParseInt(parts[1], 10, 32)
		if err != nil {
			return fmt.Errorf("invalid container port: %v", err)
		}
		mapping.HostPort = int32(hostPort)
		mapping.ContainerPort = int32(containerPort)
	}

	*portList = append(*portList, mapping)
	return nil
}

// parseVolumeMount parses volume mount in format "host:container" or "volume"
func parseVolumeMount(volumeSpec string, mountMap map[string]string) error {
	parts := strings.SplitN(volumeSpec, ":", 2)

	if len(parts) != 2 {
		return fmt.Errorf("volume mount must be in HOST:CONTAINER format")
	}

	hostPath := parts[0]
	containerPath := parts[1]

	// Basic validation
	if hostPath == "" || containerPath == "" {
		return fmt.Errorf("host path and container path cannot be empty")
	}

	mountMap[hostPath] = containerPath
	return nil
}

// flagChanged checks if a flag is explicitly provided by user on current command or its root.
func flagChanged(cmd *cobra.Command, name string) bool {
	if cmd == nil {
		return false
	}
	if flag := cmd.Flags().Lookup(name); flag != nil && flag.Changed {
		return true
	}
	if flag := cmd.InheritedFlags().Lookup(name); flag != nil && flag.Changed {
		return true
	}
	if flag := cmd.Root().PersistentFlags().Lookup(name); flag != nil && flag.Changed {
		return flag.Changed
	}
	if flag := cmd.Root().Flags().Lookup(name); flag != nil && flag.Changed {
		return flag.Changed
	}
	return false
}

// runExecute handles the run command execution
func runExecute(cmd *cobra.Command, args []string) error {
	if len(args) < 1 {
		return util.NewCraneErr(util.ErrorCmdArg, "run requires at least one argument: IMAGE [COMMAND] [ARG...]")
	}

	jobId, stepMode, err := util.ParseJobNestedEnv()
	if err != nil {
		return util.WrapCraneErr(util.ErrorCmdArg, "failed to build container step: %v", err)
	}

	f := GetFlags()
	image := args[0]

	var command []string
	if len(args) > 1 {
		command = args[1:]
	}

	var errSubmit error
	var reply protoreflect.ProtoMessage
	if stepMode {
		// Build the container step
		step, err := buildContainerStep(cmd, f, jobId, image, command)
		if err != nil {
			return util.WrapCraneErr(util.ErrorCmdArg, "failed to build container step: %v", err)
		}

		// Check generic step arguments
		if err := util.CheckStepArgs(step); err != nil {
			return util.WrapCraneErr(util.ErrorCmdArg, "invalid step arguments: %v", err)
		}

		if err := validateContainerStep(step); err != nil {
			return util.WrapCraneErr(util.ErrorCmdArg, "validation failed: %v", err)
		}

		reply, errSubmit = submitContainerStep(step)
	} else {
		// Build the container job
		job, err := buildContainerJob(cmd, f, image, command)
		if err != nil {
			return util.WrapCraneErr(util.ErrorCmdArg, "failed to build container job: %v", err)
		}

		// Check generic job arguments
		if err := util.CheckJobArgs(job); err != nil {
			return util.WrapCraneErr(util.ErrorCmdArg, "invalid job arguments: %v", err)
		}

		if err := validateContainerJob(job); err != nil {
			return util.WrapCraneErr(util.ErrorCmdArg, "validation failed: %v", err)
		}

		util.WarnMailType(os.Stderr, "Warning: ", util.EffectiveMailType(f.Crane.MailType, f.Crane.ExtraAttr))
		reply, errSubmit = submitContainerJob(job)
	}

	if f.Global.Json {
		outputJson("run", "", f.Run, reply)
		return errSubmit
	}
	if errSubmit != nil {
		return errSubmit
	}

	return attachAfterRun(f, reply)
}

// Preserve explicit values for validation, including zero and negative inputs.
func requestedCPUsPerTask(cmd *cobra.Command, f *Flags) (*float64, error) {
	if flagChanged(cmd, "cpus") {
		if flagChanged(cmd, "cpus-per-task") {
			return nil, fmt.Errorf("--cpus and --cpus-per-task are mutually exclusive")
		}
		return new(f.Run.Cpus), nil
	}
	if flagChanged(cmd, "cpus-per-task") {
		return new(f.Crane.CpusPerTask), nil
	}
	return nil, nil
}

// applyResourceOptions applies resource options to the job
func applyResourceOptions(cmd *cobra.Command, f *Flags, job *protos.JobToCtld) error {
	cpus, err := requestedCPUsPerTask(cmd, f)
	if err != nil {
		return err
	}
	if cpus == nil {
		cpus = new(1.0)
	}
	job.CpusPerTask = cpus

	if f.Run.Memory != "" && f.Crane.Mem != "" {
		return fmt.Errorf("--memory and --mem are mutually exclusive")
	}

	if f.Run.Gpus != "" && f.Crane.Gres != "" {
		return fmt.Errorf("--gpus and --gres are mutually exclusive")
	}

	// Memory allocation - prefer --mem over --memory
	memorySpec := ""
	if f.Crane.Mem != "" {
		memorySpec = f.Crane.Mem
	} else if f.Run.Memory != "" {
		log.Warn("--memory is deprecated, please use --mem instead")
		memorySpec = f.Run.Memory
	}

	if memorySpec != "" {
		memoryBytes, err := util.ParseMemStringAsByte(memorySpec)
		if err != nil {
			return fmt.Errorf("invalid memory specification '%s': %v", memorySpec, err)
		}
		job.MemPerNode = &memoryBytes
	}

	// GPU allocation - prefer --gres over --gpus
	gresSpec := ""
	if f.Crane.Gres != "" {
		gresSpec = f.Crane.Gres
	} else if f.Run.Gpus != "" {
		return fmt.Errorf("--gpus is not supported. Please use --gres instead with format like 'gpu:1' or 'gpu:a100:2'")
	}

	if gresSpec != "" || flagChanged(cmd, "gres") {
		gresMap, err := util.ParseGres(gresSpec)
		if err != nil {
			return fmt.Errorf("invalid gres specification '%s': %v", gresSpec, err)
		}
		job.GresPerNode = gresMap
	}

	return nil
}

// applyStepResourceOptions applies optional resource overrides to a container step.
func applyStepResourceOptions(cmd *cobra.Command, f *Flags, step *protos.StepToCtld) error {
	cpus, err := requestedCPUsPerTask(cmd, f)
	if err != nil {
		return err
	}
	step.CpusPerTask = cpus

	// Memory allocation
	if flagChanged(cmd, "mem") || flagChanged(cmd, "memory") {
		if f.Run.Memory != "" && f.Crane.Mem != "" {
			return fmt.Errorf("--memory and --mem are mutually exclusive")
		}
		memorySpec := f.Crane.Mem
		if memorySpec == "" {
			memorySpec = f.Run.Memory
		}
		if memorySpec != "" {
			memoryBytes, err := util.ParseMemStringAsByte(memorySpec)
			if err != nil {
				return fmt.Errorf("invalid memory specification '%s': %v", memorySpec, err)
			}
			step.MemPerNode = &memoryBytes
		}
	}

	// GPU allocation
	if flagChanged(cmd, "gres") || flagChanged(cmd, "gpus") {
		if f.Run.Gpus != "" && f.Crane.Gres != "" {
			return fmt.Errorf("--gpus and --gres are mutually exclusive")
		}
		gresSpec := f.Crane.Gres
		if gresSpec == "" {
			gresSpec = f.Run.Gpus
		}
		if gresSpec != "" || flagChanged(cmd, "gres") {
			if f.Run.Gpus != "" && f.Crane.Gres == "" {
				return fmt.Errorf("--gpus is not supported. Please use --gres instead with format like 'gpu:1' or 'gpu:a100:2'")
			}
			gresPerNode, err := util.ParseGres(gresSpec)
			if err != nil {
				return fmt.Errorf("invalid gres specification '%s': %v", gresSpec, err)
			}
			step.GresPerNode = gresPerNode

		}
	}

	// Node-related overrides
	if flagChanged(cmd, "nodes") {
		val := f.Crane.Nodes
		step.NodeNum = val
	}

	if flagChanged(cmd, "ntasks-per-node") {
		val := f.Crane.NtasksPerNode
		step.NtasksPerNode = val
	}

	if flagChanged(cmd, "ntasks") {
		val := f.Crane.Ntasks
		step.Ntasks = val
	}

	if flagChanged(cmd, "nodelist") {
		step.Nodelist = f.Crane.Nodelist
	}

	if flagChanged(cmd, "exclude") {
		step.Excludes = f.Crane.Excludes
	}

	// Time limit override
	if flagChanged(cmd, "time") && f.Crane.Time != "" {
		seconds, err := util.ParseDurationStrToSeconds(f.Crane.Time)
		if err != nil {
			return fmt.Errorf("invalid time specification '%s': %v", f.Crane.Time, err)
		}
		step.TimeLimit.Seconds = seconds
	}

	return nil
}

// applySchedulingOptions applies cluster scheduling options to the job
func applySchedulingOptions(cmd *cobra.Command, f *Flags, job *protos.JobToCtld) error {
	// Partition/queue assignment
	if f.Crane.Partition != "" {
		job.PartitionName = f.Crane.Partition
	}

	// Time limit
	if f.Crane.Time != "" {
		seconds, err := util.ParseDurationStrToSeconds(f.Crane.Time)
		if err != nil {
			return fmt.Errorf("invalid time specification '%s': %v", f.Crane.Time, err)
		}
		job.TimeLimit.Seconds = seconds
	}

	// Account
	if f.Crane.Account != "" {
		job.Account = f.Crane.Account
	}

	// QoS
	if f.Crane.Qos != "" {
		job.Qos = f.Crane.Qos
	}

	if flagChanged(cmd, "nodes") {
		job.NodeNumMin = f.Crane.Nodes
		job.NodeNumMax = f.Crane.Nodes
	}
	if flagChanged(cmd, "ntasks-per-node") {
		job.NtasksPerNode = f.Crane.NtasksPerNode
	}
	if flagChanged(cmd, "ntasks") {
		job.Ntasks = f.Crane.Ntasks
	}

	// Node list (specific nodes)
	if f.Crane.Nodelist != "" {
		job.Nodelist = f.Crane.Nodelist
	}

	// Exclude nodes
	if f.Crane.Excludes != "" {
		job.Excludes = f.Crane.Excludes
	}

	// Reservation
	if f.Crane.Reservation != "" {
		job.Reservation = f.Crane.Reservation
	}

	// Extra attributes - handle both individual flags and JSON like cbatch
	structExtraFromCli := util.JobExtraAttrs{}

	if f.Crane.ExtraAttr != "" {
		structExtraFromCli.ExtraAttr = f.Crane.ExtraAttr
	}
	if flagChanged(cmd, "mail-type") || f.Crane.MailType != "" {
		structExtraFromCli.MailType = f.Crane.MailType
		structExtraFromCli.MailTypeSet = true
	}
	if flagChanged(cmd, "mail-user") || f.Crane.MailUser != "" {
		structExtraFromCli.MailUser = f.Crane.MailUser
		structExtraFromCli.MailUserSet = true
	}
	if f.Crane.Comment != "" {
		structExtraFromCli.Comment = f.Crane.Comment
	}

	// Marshal extra attributes
	var extraFromCli string
	if err := structExtraFromCli.Marshal(&extraFromCli); err != nil {
		return fmt.Errorf("invalid extra attributes: %v", err)
	}
	job.ExtraAttr = extraFromCli

	// Exclusive node allocation
	job.Exclusive = f.Crane.Exclusive

	// Hold job submission
	job.Hold = f.Crane.Hold

	return nil
}

// applyEnvironmentOptions applies environment-related options to the job
func applyEnvironmentOptions(_ *Flags, job *protos.JobToCtld) error {
	// Set CWD if not already set
	if job.Cwd == "" {
		job.Cwd, _ = os.Getwd()
	}

	// Set UID/GID for job execution
	job.Uid = uint32(os.Getuid())
	gids, err := util.CollectEffectiveGroups()
	if err != nil {
		return fmt.Errorf("failed to collect effective groups: %w", err)
	}
	job.Gids = gids

	// Set command line for auditing
	job.CmdLine = strings.Join(os.Args, " ")

	return nil
}

// applyStepEnvironmentOptions sets defaults for step submission
func applyStepEnvironmentOptions(step *protos.StepToCtld) error {
	if step.Cwd == "" {
		step.Cwd, _ = os.Getwd()
	}

	if step.CmdLine == "" {
		step.CmdLine = strings.Join(os.Args, " ")
	}

	if step.Uid == 0 {
		step.Uid = uint32(os.Getuid())
	}

	if len(step.Gids) == 0 {
		gids, err := util.CollectEffectiveGroups()
		if err != nil {
			return fmt.Errorf("failed to collect effective groups: %w", err)
		}
		step.Gids = gids
	}

	return nil
}

// applyIOOptions configures TTY and input stream options for the container
// Based on docker/podman behavior matrix:
//
// | Flags     | fg/bg | tty   | stdin | stdin_once | description                                 |
// | ------------------ | ---: | -----: | -----: | ---------: | ------------------------------------- |
// | (none -i/-d/-t)    | foreground | false | false |      false | Run in foreground; no interactive input channel |
// | -i                 | foreground | false |  true |       true | Has STDIN, one-time: input is closed when session ends |
// | -t                 | foreground |  true | false |      false | TTY mode; merged output (stderr combined); no input channel |
// | -it                | foreground |  true |  true |       true | Common interactive: TTY + one-time STDIN |
// | -d                 | background | false | false |      false | Background only; no interactive input |
// | -di                | background | false |  true |      false | Background but retains persistent input capability; can attach -i later |
// | -dt                | background |  true | false |      false | Background + TTY; no input |
// | -dit               | background |  true |  true |      false | Background + TTY + persistent input capability; can attach -it later |
func applyIOOptions(f *Flags, containerMeta *protos.ContainerJobAdditionalMeta) {
	// TTY allocation: directly use -t flag
	containerMeta.Tty = f.Run.Tty

	// Stdin attachment: directly use -i flag
	containerMeta.Stdin = f.Run.Interactive

	// Stdin_once logic:
	// - true for foreground containers with stdin
	// - false for background containers
	// - false when stdin is disabled
	containerMeta.StdinOnce = containerMeta.Stdin && !f.Run.Detach
}

// buildContainerMeta builds container-level settings shared by job and step submissions.
func buildContainerMeta(f *Flags, image string, command []string) (*protos.ContainerJobAdditionalMeta, error) {
	if f.Run.ImagePullingTimeout < 0 || f.Run.ImagePullingTimeout > 3600 {
		return nil, fmt.Errorf("--pull-timeout must be between 0 and 3600 seconds (0 uses the server configuration)")
	}
	imageRef, err := NormalizeImageRef(image)
	if err != nil {
		return nil, fmt.Errorf("invalid image reference '%s': %v", image, err)
	}

	username, password, err := getAuthForRegistry(imageRef.ServerAddress)
	if err != nil {
		log.Warnf("Failed to get auth for registry %s: %v", imageRef.ServerAddress, err)
		username, password = "", ""
	}

	containerMeta := &protos.ContainerJobAdditionalMeta{
		Image: &protos.ContainerJobAdditionalMeta_ImageInfo{
			Image:         imageRef.Image,
			Username:      username,
			Password:      password,
			ServerAddress: imageRef.ServerAddress,
			PullPolicy:    f.Run.PullPolicy,
		},
		Detached: f.Run.Detach,
		Env:      make(map[string]string),
		Mounts:   make(map[string]string),
	}
	if f.Run.ImagePullingTimeout > 0 {
		containerMeta.Image.PullTimeoutSec = &f.Run.ImagePullingTimeout
	}

	if f.Run.Name != "" {
		containerMeta.Name = f.Run.Name
	}

	if f.Run.Entrypoint != "" {
		containerMeta.Command = f.Run.Entrypoint
		containerMeta.Args = command
	} else if len(command) > 0 {
		containerMeta.Command = command[0]
		if len(command) > 1 {
			containerMeta.Args = command[1:]
		}
	}

	if f.Run.Workdir != "" {
		containerMeta.Workdir = f.Run.Workdir
	}

	for _, env := range f.Run.Env {
		if err := parseEnvVar(env, containerMeta.Env); err != nil {
			return nil, fmt.Errorf("invalid environment variable '%s': %v", env, err)
		}
	}

	for _, volume := range f.Run.Volume {
		if err := parseVolumeMount(volume, containerMeta.Mounts); err != nil {
			return nil, fmt.Errorf("invalid volume mount '%s': %v", volume, err)
		}
	}

	applyIOOptions(f, containerMeta)
	return containerMeta, nil
}

// buildPodMeta constructs pod-level metadata for container jobs.
func buildPodMeta(_ *cobra.Command, f *Flags, job *protos.JobToCtld) (*protos.PodJobAdditionalMeta, error) {
	var networkMode protos.PodJobAdditionalMeta_NamespaceMode
	switch f.Run.Network {
	case "host": // NODE
		networkMode = protos.PodJobAdditionalMeta_NODE
	case "default": // POD
		networkMode = protos.PodJobAdditionalMeta_POD
	default: // TARGET / CONTAINER is not support.
		return nil, fmt.Errorf("invalid network specification '%s': only 'host' and 'default' are supported", f.Run.Network)
	}

	podMeta := &protos.PodJobAdditionalMeta{
		Name: f.Run.Name,
		Namespace: &protos.PodJobAdditionalMeta_NamespaceOption{
			Network: networkMode,
		},
		Userns: f.Run.UserNS,
	}

	if len(job.Gids) == 0 {
		return nil, fmt.Errorf("effective group list is empty")
	}
	if !podMeta.Userns {
		podMeta.RunAsUser = job.Uid
		podMeta.RunAsGroup = job.Gids[0]
	}
	if f.Run.User != "" {
		// Keep the mode's default GID when only a UID is specified.
		if err := parseUserSpec(f.Run.User, podMeta); err != nil {
			return nil, fmt.Errorf("invalid user specification '%s': %v", f.Run.User, err)
		}
	}
	if podMeta.Userns && len(job.Gids) > 1 {
		// User namespaces currently execute with the effective group only.
		job.Gids = job.Gids[:1]
	}
	if err := util.ValidateContainerIdentity(job.Uid, job.Gids, podMeta); err != nil {
		return nil, err
	}

	if err := util.ValidatePodHostNetworkUserns(podMeta, "--network host", "--userns"); err != nil {
		return nil, err
	}

	if networkMode == protos.PodJobAdditionalMeta_NODE && len(f.Run.Ports) != 0 {
		// Port mapping not feasible in NODE mode.
		return nil, fmt.Errorf("port mapping is not supported in 'host' network mode")
	}

	for _, port := range f.Run.Ports {
		if err := parsePortMapping(port, &podMeta.Ports); err != nil {
			return nil, fmt.Errorf("invalid port mapping '%s': %v", port, err)
		}
	}

	for i, server := range f.Run.Dns {
		f.Run.Dns[i] = strings.TrimSpace(server)
		if err := util.CheckIpv4Format(f.Run.Dns[i]); err != nil {
			return nil, fmt.Errorf("invalid dns server '%s': %w", f.Run.Dns[i], err)
		}
	}
	podMeta.DnsServers = f.Run.Dns

	return podMeta, nil
}

// buildContainerJob creates a JobToCtld with container metadata from command line arguments
func buildContainerJob(cmd *cobra.Command, f *Flags, image string, command []string) (*protos.JobToCtld, error) {
	job := &protos.JobToCtld{
		Type:          protos.JobType_Container,
		TimeLimit:     util.InvalidDuration(),
		NodeNumMin:    0,
		NodeNumMax:    0,
		NtasksPerNode: 0,
		Ntasks:        0,
		GetUserEnv:    false,
		Env:           make(map[string]string),
	}

	if err := applyResourceOptions(cmd, f, job); err != nil {
		return nil, fmt.Errorf("failed to apply resource options: %v", err)
	}

	if err := applySchedulingOptions(cmd, f, job); err != nil {
		return nil, fmt.Errorf("failed to apply scheduling options: %v", err)
	}

	if err := applyEnvironmentOptions(f, job); err != nil {
		return nil, fmt.Errorf("failed to apply environment options: %v", err)
	}

	podMeta, err := buildPodMeta(cmd, f, job)
	if err != nil {
		return nil, err
	}

	containerMeta, err := buildContainerMeta(f, image, command)
	if err != nil {
		return nil, err
	}

	if f.Run.Name != "" {
		job.Name = f.Run.Name
	}

	job.ContainerMeta = containerMeta
	job.PodMeta = podMeta
	return job, nil
}

// buildContainerStep creates a StepToCtld for a container step submission.
func buildContainerStep(cmd *cobra.Command, f *Flags, jobId uint32, image string, command []string) (*protos.StepToCtld, error) {
	if f.Run.User != "" || len(f.Run.Ports) > 0 || flagChanged(cmd, "userns") || flagChanged(cmd, "network") {
		return nil, fmt.Errorf("user, userns, port, and network options are not supported when submitting container steps; pod configuration is inherited from the job")
	}

	step := &protos.StepToCtld{
		TimeLimit:     util.InvalidDuration(),
		JobId:         jobId,
		Type:          protos.JobType_Container,
		Env:           make(map[string]string),
		Name:          f.Run.Name,
		NodeNum:       0,
		NtasksPerNode: 0,
		Ntasks:        0,
	}

	// Inherit node count from the parent job. Container steps always run at most
	// one container per node, so do not inherit CRANE_NTASKS / CRANE_NTASKS_PER_NODE
	// (which may reflect multi-task per node parent batch jobs).
	if numNodesStr, exists := syscall.Getenv("CRANE_JOB_NUM_NODES"); exists {
		if numNodes, err := strconv.ParseUint(numNodesStr, 10, 32); err == nil {
			step.NodeNum = uint32(numNodes)
		}
	}

	if err := applyStepResourceOptions(cmd, f, step); err != nil {
		return nil, fmt.Errorf("failed to apply step resource options: %v", err)
	}

	// Reject explicit --ntasks-per-node > 1 before CheckStepArgs can clear it.
	if step.NtasksPerNode > 1 {
		return nil, fmt.Errorf("container steps support at most 1 task per node (--ntasks-per-node=%d)", step.NtasksPerNode)
	}

	if err := applyStepEnvironmentOptions(step); err != nil {
		return nil, fmt.Errorf("failed to apply step environment options: %v", err)
	}

	containerMeta, err := buildContainerMeta(f, image, command)
	if err != nil {
		return nil, err
	}

	step.ContainerMeta = containerMeta
	return step, nil
}

// validateContainerJob validates container-specific parameters
func validateContainerJob(job *protos.JobToCtld) error {
	containerMeta := job.ContainerMeta
	if containerMeta == nil {
		return fmt.Errorf("container metadata is missing")
	}
	if job.PodMeta == nil {
		return fmt.Errorf("pod metadata is required for container jobs")
	}
	if job.Type != protos.JobType_Container {
		return fmt.Errorf("job type must be Container")
	}

	if err := util.ValidateContainerIdentity(job.Uid, job.Gids, job.PodMeta); err != nil {
		return err
	}

	if err := util.ValidatePodHostNetworkUserns(job.PodMeta, "--network host", "--userns"); err != nil {
		return err
	}

	if job.NtasksPerNode > 1 || job.Ntasks > job.NodeNumMin {
		return fmt.Errorf("container jobs support at most 1 task per node (got ntasks=%d, nodes=%d, ntasks-per-node=%d); use --nodes (-N) to run across multiple nodes",
			job.Ntasks, job.NodeNumMin, job.NtasksPerNode)
	}
	if job.NtasksPerNode == 0 {
		job.NtasksPerNode = 1
	}

	// Validate image specification
	if containerMeta.Image == nil || containerMeta.Image.Image == "" {
		return fmt.Errorf("container image is required")
	}

	for _, port := range job.PodMeta.Ports {
		if port.HostPort < 1 || port.HostPort > 65535 {
			return fmt.Errorf("invalid host port %d: must be between 1 and 65535", port.HostPort)
		}
		if port.ContainerPort < 1 || port.ContainerPort > 65535 {
			return fmt.Errorf("invalid container port %d: must be between 1 and 65535", port.ContainerPort)
		}
	}

	// Validate volume mounts
	for hostPath, containerPath := range containerMeta.Mounts {
		if hostPath == "" || containerPath == "" {
			return fmt.Errorf("host path and container path cannot be empty")
		}
		// Note: Skip file existence check for now as it may not be accessible from frontend
	}

	// Validate environment variables - check for reserved names
	for envName := range containerMeta.Env {
		if strings.HasPrefix(envName, "CRANE_") {
			log.Warnf("Environment variable %s uses reserved CRANE_ prefix", envName)
		}
	}

	// Validate pull policy if specified
	if policy := containerMeta.Image.PullPolicy; policy != "" {
		if policy != "Always" && policy != "IfNotPresent" && policy != "Never" {
			return fmt.Errorf("invalid pull policy '%s': must be Always, IfNotPresent, or Never", policy)
		}
	}

	return nil
}

// validateContainerStep validates container step submission payload.
func validateContainerStep(step *protos.StepToCtld) error {
	if step.JobId == 0 {
		return fmt.Errorf("job_id is required for container steps")
	}

	if step.Type != protos.JobType_Container {
		return fmt.Errorf("step type must be Container")
	}

	if step.NtasksPerNode > 1 || step.Ntasks > step.NodeNum {
		return fmt.Errorf("container steps support at most 1 task per node (got ntasks=%d, nodes=%d, ntasks-per-node=%d)",
			step.Ntasks, step.NodeNum, step.NtasksPerNode)
	}
	if step.NtasksPerNode == 0 {
		step.NtasksPerNode = 1
	}

	containerMeta := step.ContainerMeta
	if containerMeta == nil {
		return fmt.Errorf("container metadata is required for steps")
	}

	if containerMeta.Image == nil || containerMeta.Image.Image == "" {
		return fmt.Errorf("container image is required")
	}

	for hostPath, containerPath := range containerMeta.Mounts {
		if hostPath == "" || containerPath == "" {
			return fmt.Errorf("host path and container path cannot be empty")
		}
	}

	for envName := range containerMeta.Env {
		if strings.HasPrefix(envName, "CRANE_") {
			log.Warnf("Environment variable %s uses reserved CRANE_ prefix", envName)
		}
	}

	if policy := containerMeta.Image.PullPolicy; policy != "" {
		if policy != "Always" && policy != "IfNotPresent" && policy != "Never" {
			return fmt.Errorf("invalid pull policy '%s': must be Always, IfNotPresent, or Never", policy)
		}
	}

	return nil
}

// submitContainerJob submits a container job via gRPC
func submitContainerJob(job *protos.JobToCtld) (*protos.SubmitBatchJobReply, error) {
	req := &protos.SubmitBatchJobRequest{Job: job}

	reply, err := stub.SubmitBatchJob(context.Background(), req)
	if err != nil {
		return reply, util.NewCraneErrFromGrpc(util.ErrorNetwork, err, "Failed to submit the container job")
	}

	if reply.GetOk() {
		return reply, nil
	}

	if reply.GetReason() != "" {
		return reply, util.NewCraneErr(util.ErrorBackend,
			fmt.Sprintf("Container job submission failed: %s", reply.GetReason()))
	}

	return reply, util.NewCraneErr(util.ErrorBackend,
		fmt.Sprintf("Container job submission failed: %s", util.ErrMsg(reply.GetCode())))
}

// submitContainerStep submits a container step via gRPC
func submitContainerStep(step *protos.StepToCtld) (*protos.SubmitContainerStepReply, error) {
	req := &protos.SubmitContainerStepRequest{Step: step}

	reply, err := stub.SubmitContainerStep(context.Background(), req)
	if err != nil {
		return reply, util.NewCraneErrFromGrpc(util.ErrorNetwork, err, "Failed to submit the container step")
	}

	if reply.GetOk() {
		return reply, nil
	}

	return reply, util.NewCraneErr(util.ErrorBackend, fmt.Sprintf("Container step submission failed: %s", util.ErrMsg(reply.GetCode())))
}

type attachPhase int

const (
	attachPhasePending attachPhase = iota
	attachPhaseConfiguring
	attachPhaseStarting
	attachPhaseCompleting
)

const attachCompletingMaxWait = 15 * time.Second

type attachBackoff struct {
	phase   attachPhase
	hasPrev bool
	next    time.Duration
}

func phaseBackoffBounds(phase attachPhase) (initial, limit time.Duration) {
	switch phase {
	case attachPhasePending:
		return 500 * time.Millisecond, 10 * time.Second
	case attachPhaseConfiguring:
		return 200 * time.Millisecond, 2 * time.Second
	case attachPhaseStarting:
		return 200 * time.Millisecond, 5 * time.Second
	case attachPhaseCompleting:
		return 200 * time.Millisecond, 1 * time.Second
	default:
		return 200 * time.Millisecond, 5 * time.Second
	}
}

func (b *attachBackoff) ResetIfChanged(phase attachPhase) {
	if !b.hasPrev || b.phase != phase {
		initial, _ := phaseBackoffBounds(phase)
		b.phase = phase
		b.hasPrev = true
		b.next = initial
	}
}

func (b *attachBackoff) Next(phase attachPhase) time.Duration {
	b.ResetIfChanged(phase)
	_, limit := phaseBackoffBounds(phase)
	delay := b.next
	b.next = min(delay*2, limit)
	return delay
}

func isTerminalContainerStatus(status protos.JobStatus) bool {
	switch status {
	case protos.JobStatus_Completed,
		protos.JobStatus_Failed,
		protos.JobStatus_ExceedTimeLimit,
		protos.JobStatus_Cancelled,
		protos.JobStatus_OutOfMemory,
		protos.JobStatus_Deadline:
		return true
	default:
		return false
	}
}

func phaseForNotReadyStatus(status *protos.JobStatus) attachPhase {
	if status == nil {
		return attachPhaseStarting
	}
	switch *status {
	case protos.JobStatus_Pending, protos.JobStatus_Suspended:
		return attachPhasePending
	case protos.JobStatus_Configuring:
		return attachPhaseConfiguring
	default:
		return attachPhaseStarting
	}
}

const (
	primaryStepID           uint32 = 1
	craneExitStatusMax      uint32 = 255
	craneTerminationSigBase uint32 = 256
	craneTerminationSigMax  uint32 = 319
)

// decodeContainerProcessExitCode converts Crane's StepInfo/JobInfo ExitCode
// encoding back to a POSIX exit code (1..255) for user container exits and
// signal terminations (256+sig -> 128+sig). Zero, signal 0, and Crane-internal
// error codes (>=320) return ok=false so callers report ErrorBackend instead of
// truncating internal codes mod 256 via os.Exit.
func decodeContainerProcessExitCode(raw uint32) (int, bool) {
	if raw >= 1 && raw <= craneExitStatusMax {
		return int(raw), true
	}
	if raw > craneTerminationSigBase && raw <= craneTerminationSigMax {
		return 128 + int(raw-craneTerminationSigBase), true
	}
	return 0, false
}

func terminalOutcomeOf(stepID uint32, job *protos.JobInfo, step *protos.StepInfo) (protos.JobStatus, uint32, bool) {
	if step != nil && isTerminalContainerStatus(step.GetStatus()) {
		return step.GetStatus(), step.GetExitCode(), true
	}
	if stepID == primaryStepID && job != nil && isTerminalContainerStatus(job.GetStatus()) {
		return job.GetStatus(), job.GetExitCode(), true
	}
	return protos.JobStatus_Invalid, 0, false
}

func finishBeforeAttach(out, errOut io.Writer, jobID, stepID uint32, status protos.JobStatus, rawExitCode uint32) error {
	if status == protos.JobStatus_Completed && rawExitCode == 0 {
		fmt.Fprintf(out, "Container %d.%d already completed before attach; use 'ccon logs %d.%d' to view output.\n",
			jobID, stepID, jobID, stepID)
		return nil
	}
	msg := fmt.Sprintf("Container %d.%d exited before attach (status: %s); use 'ccon logs %d.%d' to inspect output",
		jobID, stepID, status.String(), jobID, stepID)
	if code, ok := decodeContainerProcessExitCode(rawExitCode); ok {
		fmt.Fprintln(errOut, msg)
		return &util.CommandExitError{Code: code}
	}
	return util.NewCraneErr(util.ErrorBackend, msg)
}

func finishAfterStream(jobID, stepID uint32, status protos.JobStatus, rawExitCode uint32) error {
	if status == protos.JobStatus_Completed && rawExitCode == 0 {
		return nil
	}
	if code, ok := decodeContainerProcessExitCode(rawExitCode); ok {
		return &util.CommandExitError{Code: code}
	}
	return util.NewCraneErr(util.ErrorBackend,
		fmt.Sprintf("Container %d.%d ended with status %s; use 'ccon logs %d.%d' to inspect output",
			jobID, stepID, status.String(), jobID, stepID))
}

type attachDeps struct {
	queryStep func(ctx context.Context, jobID, stepID uint32) (*protos.JobInfo, *protos.StepInfo, error)
	attach    func(ctx context.Context, req *protos.AttachContainerStepRequest) (*protos.AttachContainerStepReply, error)
	stream    func(ctx context.Context, url string, opts StreamOptions, jobID, stepID uint32) (bool, error)
	sleep     func(ctx context.Context, d time.Duration) error
	now       func() time.Time
	out       io.Writer
	errOut    io.Writer
}

func defaultAttachDeps() attachDeps {
	return defaultAttachDepsWithClient(stub)
}

func defaultAttachDepsWithClient(client protos.CraneCtldClient) attachDeps {
	return attachDeps{
		queryStep: func(ctx context.Context, jobID, stepID uint32) (*protos.JobInfo, *protos.StepInfo, error) {
			grpcCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()

			job, step, err := queryContainerStep(grpcCtx, client, jobID, stepID, true)
			if err != nil {
				if ctx.Err() != nil {
					return nil, nil, ctx.Err()
				}
				return nil, nil, util.NewCraneErrFromGrpc(util.ErrorNetwork, err,
					"Failed to query container status (Job ID: %d, Step ID: %d)", jobID, stepID)
			}
			return job, step, nil
		},
		attach: func(ctx context.Context, req *protos.AttachContainerStepRequest) (*protos.AttachContainerStepReply, error) {
			grpcCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()

			reply, err := client.AttachContainerStep(grpcCtx, req)
			if err != nil {
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				return nil, util.NewCraneErrFromGrpc(util.ErrorNetwork, err,
					"Failed to get attach URL for container (Job ID: %d, Step ID: %d)", req.GetJobId(), req.GetStepId())
			}
			return reply, nil
		},
		stream: streamWithURL,
		sleep:  sleepWithContext,
		now:    time.Now,
		out:    os.Stdout,
		errOut: os.Stderr,
	}
}

// Handle auto-attaching to container after run command
// See applyIOOptions for explanation of the behavior matrix
func attachAfterRun(f *Flags, reply protoreflect.ProtoMessage) error {
	var jobId, stepId uint32
	switch r := reply.(type) {
	case *protos.SubmitBatchJobReply:
		// Primary container step
		jobId = r.GetJobId()
		stepId = primaryStepID
	case *protos.SubmitContainerStepReply:
		// Specific container step
		jobId = r.GetJobId()
		stepId = r.GetStepId()
	default:
		return util.NewCraneErr(util.ErrorBackend, "invalid reply type for attachAfterRun")
	}

	if f.Run.Detach {
		fmt.Printf("Container submitted successfully. Job ID: %d, Step ID: %d\n", jobId, stepId)
		return nil
	}

	sigchan := make(chan os.Signal, 1)
	signal.Notify(sigchan, syscall.SIGINT, syscall.SIGHUP, syscall.SIGTERM)
	defer signal.Stop(sigchan)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		select {
		case sig := <-sigchan:
			log.Infof("Received signal %s when attaching to container (Job ID: %d, Step ID: %d), exiting...\n(Note: Step is not cancelled.)", sig, jobId, stepId)
			cancel()
		case <-ctx.Done():
		}
	}()

	return attachAfterRunWithDeps(ctx, f, jobId, stepId, defaultAttachDeps())
}

func attachAfterRunWithDeps(ctx context.Context, f *Flags, jobId, stepId uint32, deps attachDeps) error {
	if deps.out == nil {
		deps.out = os.Stdout
	}
	if deps.errOut == nil {
		deps.errOut = os.Stderr
	}
	if deps.now == nil {
		deps.now = time.Now
	}
	if deps.sleep == nil {
		deps.sleep = sleepWithContext
	}

	streamOpt := StreamOptions{
		Stdin:  f.Run.Interactive,
		Stdout: true,
		Stderr: !f.Run.Tty,
		Tty:    f.Run.Tty,
		// TODO: consider add transport selection.
		Transport: "spdy",
	}

	// NOTE: We left NodeName empty here, as we can't predict where the container will be scheduled.
	// So the backend will handle the routing.
	req := &protos.AttachContainerStepRequest{
		JobId:  jobId,
		StepId: stepId,
		Uid:    uint32(os.Getuid()),
		Stdin:  streamOpt.Stdin,
		Stdout: streamOpt.Stdout,
		Stderr: streamOpt.Stderr,
		Tty:    streamOpt.Tty,
	}

	var backoff attachBackoff
	var completingSince time.Time

	printCompletingTimeout := func() {
		fmt.Fprintf(deps.out, "Container %d.%d is completing before attach; use 'ccon ps' or 'ccon logs %d.%d' to inspect status and output.\n",
			jobId, stepId, jobId, stepId)
	}

	completingRemaining := func() time.Duration {
		return attachCompletingMaxWait - deps.now().Sub(completingSince)
	}

	waitForCompleting := func() bool {
		if completingSince.IsZero() {
			completingSince = deps.now()
		}
		remaining := completingRemaining()
		if remaining <= 0 {
			printCompletingTimeout()
			return true
		}
		delay := min(backoff.Next(attachPhaseCompleting), remaining)
		log.Debugf("Container %d.%d is completing before attach; rechecking in %s...", jobId, stepId, delay)
		if deps.sleep(ctx, delay) != nil {
			return true
		}
		if completingRemaining() <= 0 {
			printCompletingTimeout()
			return true
		}
		return false
	}

	queryTerminalStatus := func(knownTerminal *protos.JobStatus) (handled bool, err error) {
		if ctx.Err() != nil {
			return true, nil
		}
		queryCtx := ctx
		var queryCancel context.CancelFunc
		if !completingSince.IsZero() {
			remaining := completingRemaining()
			if remaining <= 0 {
				if knownTerminal != nil {
					return true, finishBeforeAttach(deps.out, deps.errOut, jobId, stepId, *knownTerminal, 0)
				}
				printCompletingTimeout()
				return true, nil
			}
			queryCtx, queryCancel = context.WithTimeout(ctx, remaining)
		}
		job, step, qErr := deps.queryStep(queryCtx, jobId, stepId)
		queryTimedOut := queryCancel != nil && errors.Is(queryCtx.Err(), context.DeadlineExceeded)
		if queryCancel != nil {
			queryCancel()
		}
		if ctx.Err() != nil {
			return true, nil
		}
		if qErr != nil {
			if errors.Is(qErr, context.Canceled) {
				return true, nil
			}
			if knownTerminal != nil {
				return true, finishBeforeAttach(deps.out, deps.errOut, jobId, stepId, *knownTerminal, 0)
			}
			if !completingSince.IsZero() &&
				(queryTimedOut || errors.Is(qErr, context.DeadlineExceeded) || completingRemaining() <= 0) {
				printCompletingTimeout()
				return true, nil
			}
			return false, nil
		}
		if status, exitCode, ok := terminalOutcomeOf(stepId, job, step); ok {
			return true, finishBeforeAttach(deps.out, deps.errOut, jobId, stepId, status, exitCode)
		}
		if knownTerminal != nil {
			return true, finishBeforeAttach(deps.out, deps.errOut, jobId, stepId, *knownTerminal, 0)
		}
		return false, nil
	}

	waitForPostStreamOutcome := func() error {
		startedAt := deps.now()
		var postBackoff attachBackoff
		timeoutErr := func() error {
			return util.NewCraneErr(util.ErrorBackend,
				fmt.Sprintf("Container %d.%d exited, but final status was not reported within %s; use 'ccon ps' or 'ccon logs %d.%d' to inspect status and output",
					jobId, stepId, attachCompletingMaxWait, jobId, stepId))
		}
		for {
			if ctx.Err() != nil {
				return nil
			}
			remaining := attachCompletingMaxWait - deps.now().Sub(startedAt)
			if remaining <= 0 {
				return timeoutErr()
			}
			queryCtx, queryCancel := context.WithTimeout(ctx, remaining)
			job, step, qErr := deps.queryStep(queryCtx, jobId, stepId)
			queryTimedOut := errors.Is(queryCtx.Err(), context.DeadlineExceeded)
			queryCancel()
			if ctx.Err() != nil {
				return nil
			}
			if qErr != nil {
				if errors.Is(qErr, context.Canceled) {
					return nil
				}
				if queryTimedOut || errors.Is(qErr, context.DeadlineExceeded) || attachCompletingMaxWait-deps.now().Sub(startedAt) <= 0 {
					return timeoutErr()
				}
				return qErr
			}
			if status, exitCode, ok := terminalOutcomeOf(stepId, job, step); ok {
				return finishAfterStream(jobId, stepId, status, exitCode)
			}
			remaining = attachCompletingMaxWait - deps.now().Sub(startedAt)
			if remaining <= 0 {
				return timeoutErr()
			}
			delay := min(postBackoff.Next(attachPhaseCompleting), remaining)
			log.Debugf("Container %d.%d stream ended; waiting for terminal status in %s...", jobId, stepId, delay)
			if deps.sleep(ctx, delay) != nil {
				return nil
			}
		}
	}

	for {
		if ctx.Err() != nil {
			return nil
		}

		attachCtx := ctx
		var attachCancel context.CancelFunc
		if !completingSince.IsZero() {
			remaining := completingRemaining()
			if remaining <= 0 {
				printCompletingTimeout()
				return nil
			}
			attachCtx, attachCancel = context.WithTimeout(ctx, remaining)
		}

		reply, err := deps.attach(attachCtx, req)
		attachTimedOut := attachCancel != nil && errors.Is(attachCtx.Err(), context.DeadlineExceeded)
		if attachCancel != nil {
			attachCancel()
		}
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return nil
			}
			if !completingSince.IsZero() &&
				(attachTimedOut || errors.Is(err, context.DeadlineExceeded) || completingRemaining() <= 0) {
				printCompletingTimeout()
				return nil
			}
			return err
		}

		if reply.GetOk() {
			completingSince = time.Time{}
			detached, streamErr := deps.stream(ctx, reply.GetUrl(), streamOpt, jobId, stepId)
			if detached || ctx.Err() != nil || errors.Is(streamErr, context.Canceled) {
				return nil
			}
			if streamErr == nil {
				return waitForPostStreamOutcome()
			}
			var cmdExitErr *util.CommandExitError
			if errors.As(streamErr, &cmdExitErr) {
				return cmdExitErr
			}
			var craneErr *util.CraneError
			if errors.As(streamErr, &craneErr) {
				return craneErr
			}
			if handled, postErr := queryTerminalStatus(nil); handled {
				return postErr
			}
			return util.WrapCraneErr(util.ErrorBackend,
				"Stream connection lost. Please check container status with 'ccon ps' or try reattaching: %v", streamErr)
		}

		switch reply.GetStatus().GetCode() {
		case protos.ErrCode_ERR_CRI_CONTAINER_NOT_READY:
			if !completingSince.IsZero() {
				if waitForCompleting() {
					return nil
				}
				continue
			}
			delay := backoff.Next(phaseForNotReadyStatus(reply.CurrentStatus))
			log.Debugf("Attach not ready yet: %s. Retrying in %s...", reply.GetStatus().GetDescription(), delay)
			if deps.sleep(ctx, delay) != nil {
				return nil
			}
			continue
		case protos.ErrCode_ERR_CRI_MULTIPLE_NODES:
			fmt.Fprintf(deps.out, "Container submitted successfully. Job ID: %d, Step ID: %d\nMultiple nodes requested, auto-attach disabled.\n", jobId, stepId)
			return nil
		case protos.ErrCode_ERR_CRI_CONTAINER_EXITED:
			if reply.CurrentStatus != nil {
				status := *reply.CurrentStatus
				if status == protos.JobStatus_Completed {
					return finishBeforeAttach(deps.out, deps.errOut, jobId, stepId, status, 0)
				}
				if isTerminalContainerStatus(status) {
					_, postErr := queryTerminalStatus(&status)
					return postErr
				}
				if status == protos.JobStatus_Completing {
					if waitForCompleting() {
						return nil
					}
					continue
				}
			}
			if handled, postErr := queryTerminalStatus(nil); handled {
				return postErr
			}
		case protos.ErrCode_ERR_CRI_GENERIC:
			if handled, postErr := queryTerminalStatus(nil); handled {
				return postErr
			}
		}

		return util.NewCraneErr(util.ErrorBackend,
			fmt.Sprintf("Failed to get attach URL for container (Job ID: %d, Step ID: %d): %s",
				jobId, stepId, reply.GetStatus().GetDescription()))
	}
}
