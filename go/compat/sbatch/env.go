// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package sbatch

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"os"
	"strconv"
	"strings"
	"syscall"

	pb "github.com/PKUHPC/CraneSched/go/generated/protos"
)

func readExportFile(spec, cwd string) (map[string]string, error) {
	var data []byte
	var err error
	if fd, convErr := strconv.Atoi(spec); convErr == nil && fd >= 3 {
		if flags, _, errno := syscall.Syscall(syscall.SYS_FCNTL, uintptr(fd), syscall.F_GETFD, 0); errno == 0 && flags&syscall.FD_CLOEXEC == 0 {
			data, err = readFDFromCurrentOffset(fd)
			if err != nil {
				return nil, fmt.Errorf("unable to read --export-file fd %d: %w", fd, err)
			}
			return parseExportFile(data)
		}
	}
	path := spec
	if cwd != "" {
		path = absolutePath(cwd, spec)
	}
	data, err = os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("unable to read --export-file: %w", err)
	}
	return parseExportFile(data)
}

func readFDFromCurrentOffset(fd int) ([]byte, error) {
	var out []byte
	buf := make([]byte, 4096)
	for {
		n, err := syscall.Read(fd, buf)
		if n > 0 {
			out = append(out, buf[:n]...)
		}
		if err != nil {
			if errors.Is(err, syscall.EINTR) {
				continue
			}
			return nil, err
		}
		if n == 0 {
			return out, nil
		}
	}
}

func parseExportFile(data []byte) (map[string]string, error) {
	entries := map[string]string{}
	for item := range bytes.SplitSeq(data, []byte{0}) {
		if len(item) == 0 {
			continue
		}
		key, v, ok := strings.Cut(string(item), "=")
		if !ok || key == "" {
			return nil, fmt.Errorf("invalid environment entry in --export-file")
		}
		entries[key] = v
	}
	return entries, nil
}

func exportEnv(j *pb.JobToCtld, o options, env map[string]string) error {
	var fileEnv map[string]string
	var source map[string]string
	if o.has("export-file") {
		var err error
		fileEnv, err = readExportFile(o.get("export-file"), j.SubmitDir)
		if err != nil {
			return err
		}
		// Match Slurm sbatch.c: --export-file clears the startup environment
		// before building the job environment, then merges --export over fileEnv.
		source = map[string]string{}
	} else {
		source = maps.Clone(env)
		delete(source, "SLURM_STEPMGR")
	}
	value := o.get("export")
	j.GetUserEnv = o.has("get-user-env")
	j.Env = map[string]string{}
	switch {
	case !o.has("export"):
		j.Env = source
		delete(j.Env, "SLURM_JWT")
	case strings.EqualFold(value, "ALL"):
		if fileEnv != nil {
			maps.Copy(j.Env, fileEnv)
		}
		maps.Copy(j.Env, source)
	default:
		if !strings.EqualFold(value, "NIL") {
			j.GetUserEnv = true
			if !strings.EqualFold(value, "NONE") {
				if fileEnv != nil {
					maps.Copy(j.Env, fileEnv)
				}
				for _, item := range exportList(value) {
					if strings.EqualFold(item, "ALL") {
						maps.Copy(j.Env, source)
						continue
					}
					key, v, assigned := strings.Cut(item, "=")
					if key == "" {
						continue
					}
					if assigned {
						j.Env[key] = v
					} else if inherited, ok := source[key]; ok {
						j.Env[key] = inherited
					}
				}
			}
		}
		for k, v := range source {
			if strings.HasPrefix(k, "SLURM") || strings.HasPrefix(k, "_SLURM_SPANK_") {
				j.Env[k] = v
			}
		}
	}
	if _, kept := j.Env["SLURM_SUBMIT_DIR"]; !kept || fileEnv == nil {
		j.Env["SLURM_SUBMIT_DIR"] = j.SubmitDir
	}
	j.Env["SLURM_SUBMIT_HOST"] = j.SubmitHostname
	if j.ArraySpec != nil {
		stride := max(uint64(j.ArraySpec.GetStride()), 1)
		taskCount := (uint64(j.ArraySpec.End)-uint64(j.ArraySpec.Start))/stride + 1
		step := 1
		if _, afterColon, hasColon := strings.Cut(o.get("array"), ":"); hasColon {
			digits := afterColon
			for i := 0; i < len(afterColon); i++ {
				if afterColon[i] < '0' || afterColon[i] > '9' {
					digits = afterColon[:i]
					break
				}
			}
			if parsed, err := strconv.Atoi(digits); err == nil && parsed > 0 {
				step = parsed
			}
		}
		maxTask := uint64(j.ArraySpec.Start) + (taskCount-1)*stride
		j.Env["SLURM_ARRAY_TASK_COUNT"] = strconv.FormatUint(taskCount, 10)
		j.Env["SLURM_ARRAY_TASK_MIN"] = strconv.FormatUint(uint64(j.ArraySpec.Start), 10)
		j.Env["SLURM_ARRAY_TASK_MAX"] = strconv.FormatUint(maxTask, 10)
		j.Env["SLURM_ARRAY_TASK_STEP"] = strconv.Itoa(step)
	}
	return nil
}

// Commas within quotes are part of the exported value. A quoted whole
// assignment loses its surrounding quotes; quotes inside the value are literal.
func exportList(value string) []string {
	var items []string
	start := 0
	var quote byte
	for i := 0; i <= len(value); i++ {
		if i < len(value) {
			switch c := value[i]; c {
			case '\'', '"':
				if quote == 0 {
					quote = c
				} else if quote == c {
					quote = 0
				}
				continue
			case ',':
				if quote != 0 {
					continue
				}
			default:
				continue
			}
		}
		item := value[start:i]
		if len(item) >= 2 && (item[0] == '\'' || item[0] == '"') && item[len(item)-1] == item[0] {
			item = item[1 : len(item)-1]
		}
		items = append(items, item)
		start = i + 1
	}
	return items
}
