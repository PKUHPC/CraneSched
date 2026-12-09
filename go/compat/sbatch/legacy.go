// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package sbatch

import (
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/PKUHPC/CraneSched/go/compat/utils"
)

type directiveFlag struct {
	short        byte
	long, target string
	arg          utils.Argument
}

var lsfFlags = []directiveFlag{
	{'J', "job_name", "job-name", utils.RequiredArgument}, {'c', "cwd", "chdir", utils.RequiredArgument},
	{'q', "queue_name", "partition", utils.RequiredArgument}, {'m', "hostname", "nodelist", utils.RequiredArgument},
	{'o', "output_file", "output", utils.RequiredArgument}, {'e', "error_file", "error", utils.RequiredArgument},
	{'M', "memory_limit", "mem-per-cpu", utils.RequiredArgument}, {'n', "", "ntasks", utils.RequiredArgument},
	{'W', "time", "time", utils.RequiredArgument}, {'x', "exclusive", "exclusive", utils.NoArgument},
}
var pbsFlags = []directiveFlag{
	{'N', "job_name", "job-name", utils.RequiredArgument}, {'A', "account", "account", utils.RequiredArgument},
	{'q', "destination", "partition", utils.RequiredArgument}, {'o', "out", "output", utils.RequiredArgument},
	{'e', "error", "error", utils.RequiredArgument}, {'a', "start_time", "begin", utils.RequiredArgument},
	{'J', "job_array", "array", utils.RequiredArgument}, {'t', "array", "array", utils.RequiredArgument},
	{'h', "hold", "hold", utils.NoArgument}, {'d', "", "chdir", utils.RequiredArgument}, {'w', "", "chdir", utils.RequiredArgument},
	{'l', "resource_list", "resources", utils.RequiredArgument}, {'m', "mail_options", "mail-type", utils.RequiredArgument},
	{'M', "mail_user_list", "mail-user", utils.RequiredArgument}, {'v', "variable_list", "export", utils.RequiredArgument},
	{'W', "attributes", "attributes", utils.RequiredArgument}, {'p', "priority", "nice", utils.RequiredArgument},
	{'c', "checkpoint", "", utils.RequiredArgument}, {'C', "working_dir", "", utils.RequiredArgument},
	{'I', "interactive", "", utils.NoArgument}, {'j', "join", "", utils.RequiredArgument}, {'k', "keep", "", utils.RequiredArgument},
	{'r', "rerunable", "", utils.RequiredArgument}, {'S', "script_path", "", utils.RequiredArgument},
	{'u', "running_user", "", utils.RequiredArgument}, {'V', "all_env", "", utils.NoArgument}, {'z', "no_std", "", utils.NoArgument},
}

type foreignDialect struct {
	specs   []utils.OptionSpec
	targets map[string]directiveFlag
}

func buildForeignDialect(flags []directiveFlag) foreignDialect {
	d := foreignDialect{
		specs:   make([]utils.OptionSpec, 0, len(flags)),
		targets: make(map[string]directiveFlag, len(flags)),
	}
	for _, f := range flags {
		name := f.long
		if name == "" {
			name = string(f.short)
		}
		d.specs = append(d.specs, utils.OptionSpec{Name: name, Short: f.short, Argument: f.arg})
		d.targets[name] = f
	}
	return d
}

var (
	lsfDialect = buildForeignDialect(lsfFlags)
	pbsDialect = buildForeignDialect(pbsFlags)
)

// Foreign directives are parsed after #SBATCH directives. Slurm selects one
// dialect, preferring LSF, and scans up to 100 non-comment lines for it.
func foreignDirectives(body, existingExport string) ([]string, error) {
	for _, marker := range []string{"#BSUB", "#PBS"} {
		var words []string
		found := false
		other := 0
		for line := range strings.SplitSeq(body, "\n") {
			tail, ok := strings.CutPrefix(line, marker)
			if !ok {
				if !strings.HasPrefix(line, "#") {
					other++
					if other > 100 {
						break
					}
				}
				continue
			}
			found = true
			args, err := directiveWords(tail)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", marker, err)
			}
			words = append(words, args...)
		}
		if found {
			return translateForeign(marker, words, existingExport)
		}
	}
	return nil, nil
}

func translateForeign(marker string, words []string, existingExport string) ([]string, error) {
	dialect := pbsDialect
	if marker == "#BSUB" {
		dialect = lsfDialect
		normalizeLSFCwd(words)
	}
	var result, exports []string
	scanner := utils.NewOptionScanner(words, dialect.specs, true)
	for {
		opt, err := scanner.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("%s: %w", marker, err)
		}
		f := dialect.targets[opt.Name]
		key, val := f.target, opt.Value
		if key == "" {
			continue
		}
		if f.arg == utils.NoArgument {
			result = append(result, "--"+key)
			continue
		}
		switch key {
		case "nodelist":
			val = strings.Join(strings.Fields(val), ",")
		case "ntasks":
			if _, hi, ok := strings.Cut(val, ","); ok {
				val = hi
			}
		case "mem-per-cpu":
			if len(val) > 0 && val[len(val)-1] >= '0' && val[len(val)-1] <= '9' {
				val += "K"
			}
		case "attributes":
			k, v, ok := strings.Cut(val, "=")
			if !ok {
				continue
			}
			switch strings.ToLower(k) {
			case "depend":
				key, val = "dependency", v
			case "umask":
				return nil, unsupported("PBS umask")
			default:
				continue
			}
		case "resources":
			args, err := pbsResources(val)
			if err != nil {
				return nil, err
			}
			result = append(result, args...)
			continue
		case "mail-type":
			mask := strings.ToLower(val)
			if strings.Contains(mask, "n") {
				val = "NONE"
			} else {
				var kinds []string
				for _, m := range []struct{ letter, kind string }{{"b", "BEGIN"}, {"e", "END"}, {"a", "FAIL"}} {
					if strings.Contains(mask, m.letter) {
						kinds = append(kinds, m.kind)
					}
				}
				val = strings.Join(kinds, ",")
			}
		case "export":
			exports = append(exports, val)
			continue
		}
		result = append(result, "--"+key+"="+val)
	}
	if len(exports) > 0 {
		if existingExport != "" {
			result = append(result, "--export="+existingExport+","+strings.Join(exports, ","))
		} else {
			result = append(result, "--export="+strings.Join(exports, ","))
		}
	}
	if rest := scanner.Operands(); len(rest) > 0 {
		return nil, fmt.Errorf("Invalid argument: %s", rest[0])
	}
	return result, nil
}

// Rewrite LSF's single-dash -cwd only in option position, never as an
// option's value (for example, #BSUB -J -cwd) or after "--".
func normalizeLSFCwd(words []string) {
	for i := 0; i < len(words); i++ {
		w := words[i]
		if w == "--" || w == "-" || !strings.HasPrefix(w, "-") {
			break
		}
		if w == "-cwd" {
			words[i] = "--cwd"
			i++
			continue
		}
		if strings.HasPrefix(w, "--") {
			name, _, attached := strings.Cut(w[2:], "=")
			if !attached && lsfLongRequiresArg(name) {
				i++
			}
			continue
		}
		for j := 1; j < len(w); j++ {
			arg, known := lsfShortArg(w[j])
			if !known {
				return
			}
			if arg == utils.NoArgument {
				continue
			}
			if j == len(w)-1 {
				i++
			}
			break
		}
	}
}

func lsfLongRequiresArg(name string) bool {
	if name == "" {
		return false
	}
	var matched []utils.OptionSpec
	for _, spec := range lsfDialect.specs {
		if spec.Name == name {
			return spec.Argument == utils.RequiredArgument
		}
		if strings.HasPrefix(spec.Name, name) {
			matched = append(matched, spec)
		}
	}
	return len(matched) == 1 && matched[0].Argument == utils.RequiredArgument
}

func lsfShortArg(ch byte) (utils.Argument, bool) {
	for _, spec := range lsfDialect.specs {
		if spec.Short == ch {
			return spec.Argument, true
		}
	}
	return 0, false
}

func pbsResources(value string) ([]string, error) {
	var args []string
	for item := range strings.SplitSeq(value, ",") {
		key, val, ok := strings.Cut(item, "=")
		if !ok {
			continue
		}
		// Match Slurm xlate.c: nodes/ppn/gpus/mem/walltime/cput/pcput/file/proc are
		// case-sensitive; select/ncpus/mpiprocs/accelerator/naccelerators are not.
		lower := strings.ToLower(key)
		switch {
		case key == "mem":
			args = append(args, "--mem="+val)
		case key == "walltime" || key == "cput" || key == "pcput":
			args = append(args, "--time="+val)
		case key == "file":
			args = append(args, "--tmp="+val)
		case key == "proc":
			args = append(args, "--constraint="+val)
		case lower == "naccelerators":
			args = append(args, "--gpus-per-node="+val)
		case lower == "accelerator":
			if strings.EqualFold(val, "true") {
				args = append(args, "--gpus-per-node=1")
			}
		case lower == "ncpus":
			args = append(args, "--mincpus="+val)
		case lower == "mpiprocs":
			args = append(args, "--ntasks-per-node="+val)
		case key == "nodes" || lower == "select":
			isNodes := key == "nodes"
			if strings.Contains(val, "+") {
				return nil, unsupported("mixed PBS node chunks")
			}
			chunks := strings.Split(val, ":")
			nodes, err := count(chunks[0])
			if err != nil {
				if !isNodes {
					return nil, err
				}
				args = append(args, "--nodelist="+chunks[0])
				nodes = 1
			} else {
				args = append(args, "--nodes="+chunks[0])
			}
			var cpus, tasks uint32
			for _, part := range chunks[1:] {
				k, n, ok := strings.Cut(part, "=")
				if !ok {
					return nil, unsupported("PBS node property " + part)
				}
				switch {
				case isNodes && k == "ppn":
					tasks, err = count(n)
				case isNodes && k == "gpus":
					args = append(args, "--gpus-per-node="+n)
				case !isNodes && strings.EqualFold(k, "mpiprocs"):
					tasks, err = count(n)
				case !isNodes && strings.EqualFold(k, "ncpus"):
					cpus, err = count(n)
				case !isNodes && k == "gpus":
					args = append(args, "--gpus-per-node="+n)
				default:
					return nil, unsupported("PBS node property " + k)
				}
				if err != nil {
					return nil, err
				}
			}
			if tasks > 0 {
				if isNodes {
					args = append(args, "--ntasks="+strconv.FormatUint(uint64(nodes)*uint64(tasks), 10))
				} else {
					args = append(args, fmt.Sprintf("--ntasks-per-node=%d", tasks))
				}
			}
			if cpus > 0 {
				if tasks == 0 || cpus%tasks != 0 {
					return nil, unsupported("PBS CPUs per node independent of task count")
				}
				args = append(args, fmt.Sprintf("--cpus-per-task=%d", cpus/tasks))
			}
		}
	}
	return args, nil
}
