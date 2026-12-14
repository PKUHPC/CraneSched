// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package sbatch

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/PKUHPC/CraneSched/go/compat/utils"
)

type script struct {
	body string
	name string
	path string
	args []string
}

func readScript(operands []string, wrap *string, stdin io.Reader, cwd, chdir, path string) (script, error) {
	if wrap != nil {
		if len(operands) != 0 {
			return script{}, fmt.Errorf("Script arguments not permitted with --wrap option")
		}
		return script{name: "wrap", body: "#!/bin/sh\n# This script was created by sbatch --wrap.\n\n" + *wrap + "\n"}, nil
	}
	s := script{name: "sbatch"}
	reader := stdin
	if len(operands) > 0 {
		filename := operands[0]
		candidate := resolveScriptPath(filename, cwd, chdir, path)
		f, err := os.Open(candidate)
		if err != nil {
			return script{}, fmt.Errorf("Unable to open file %s", filename)
		}
		defer f.Close()
		reader = f
		s.path = candidate
		s.name = filepath.Base(filename)
		s.args = operands[1:]
	}
	const limit = 512 << 20
	data, err := io.ReadAll(io.LimitReader(reader, limit+1))
	if err != nil {
		return script{}, err
	}
	switch {
	case len(data) > limit:
		return script{}, fmt.Errorf("Batch script exceeds maximum allowed size of %d bytes", limit)
	case len(data) == 0:
		return script{}, fmt.Errorf("Batch script is empty!")
	case len(bytes.TrimSpace(data)) == 0:
		return script{}, fmt.Errorf("Batch script contains only whitespace!")
	case !bytes.HasPrefix(data, []byte("#!")):
		return script{}, fmt.Errorf("This does not look like a batch script.  The first\nsbatch: error: line must start with #! followed by the path to an interpreter.\nsbatch: error: For instance: #!/bin/sh")
	case bytes.IndexByte(data, 0) >= 0:
		return script{}, fmt.Errorf("The Slurm controller does not allow scripts that\nsbatch: error: contain a NULL character '\\0'.")
	case bytes.Contains(data, []byte("\r\n")):
		return script{}, fmt.Errorf("Batch script contains DOS line breaks (\\r\\n)\nsbatch: error: instead of expected UNIX line breaks (\\n).")
	}
	s.body = string(data)
	return s, nil
}

// resolveScriptPath matches Slurm's search_path(opt.chdir, cmd, false, R_OK, false)
// (where test_exec=false returns the first existing file before open(2)),
// followed by open(cmd) relative to the caller's submit directory.
func resolveScriptPath(filename, cwd, chdir, pathEnv string) string {
	if filepath.IsAbs(filename) || strings.HasPrefix(filename, ".") {
		return joinRawPath(cwd, filename)
	}
	candidates := make([]string, 0, 8)
	if chdir != "" {
		candidates = append(candidates, joinRawPath(chdir, filename))
	}
	for _, dir := range filepath.SplitList(pathEnv) {
		if dir == "" {
			continue
		}
		if strings.HasPrefix(dir, ".") {
			candidates = append(candidates, joinRawPath(joinRawPath(chdir, dir), filename))
		} else {
			candidates = append(candidates, joinRawPath(dir, filename))
		}
	}
	for _, candidate := range candidates {
		if info, err := os.Stat(candidate); err == nil && !info.IsDir() {
			return candidate
		}
	}
	return joinRawPath(cwd, filename)
}

func directives(s script, ignorePBS bool, diag io.Writer) ([]string, error) {
	var result []string
	oldMarker := false
	lineNo := 0
	for line := range strings.SplitSeq(s.body, "\n") {
		lineNo++
		tail, ok := strings.CutPrefix(line, "#SBATCH")
		if !ok {
			tail, ok = strings.CutPrefix(line, "#SLURM")
			if ok && !oldMarker {
				fmt.Fprintln(diag, "sbatch: error: Change from #SLURM to #SBATCH in your script and verify the options are valid in sbatch")
				oldMarker = true
			}
		}
		if !ok {
			trimmed := strings.TrimSpace(line)
			if trimmed != "" && !strings.HasPrefix(trimmed, "#") {
				break
			}
			continue
		}
		words, err := directiveWords(tail)
		if err != nil {
			source := s.path
			if source == "" {
				source = "stdin"
			}
			return nil, &cliError{1, fmt.Sprintf("sbatch: fatal: %s: line %d: %s", filepath.Base(source), lineNo, err)}
		}
		if len(words) > 0 && (strings.EqualFold(words[0], "hetjob") || strings.EqualFold(words[0], "packjob")) {
			return nil, unsupported("heterogeneous jobs")
		}
		result = append(result, words...)
	}
	var existingExport string
	if !ignorePBS && len(result) > 0 {
		scan := utils.NewOptionScanner(result, specs, true)
		for {
			opt, err := scan.Next()
			if err != nil {
				break
			}
			switch opt.Name {
			case "ignore-pbs":
				ignorePBS = true
			case "export":
				existingExport = opt.Value
			}
			if ignorePBS {
				break
			}
		}
	}
	if !ignorePBS {
		extra, err := foreignDirectives(s.body, existingExport)
		if err != nil {
			return nil, err
		}
		result = append(result, extra...)
	}
	return result, nil
}

// Directive values are literal bytes, with quoting for whitespace. No shell expansion occurs.
func directiveWords(line string) ([]string, error) {
	var out []string
	for i := 0; i < len(line); {
		if strings.ContainsRune(" \t\r\v\f", rune(line[i])) {
			i++
			continue
		}
		if line[i] == '#' {
			break
		}
		start := i
		var token strings.Builder
		var quote byte
		for i < len(line) {
			ch := line[i]
			i++
			if ch == '\\' && i < len(line) {
				token.WriteByte(line[i])
				i++
				continue
			}
			if quote != 0 {
				if ch == quote {
					quote = 0
				} else {
					token.WriteByte(ch)
				}
				continue
			}
			if ch == '\'' || ch == '"' {
				quote = ch
				continue
			}
			if strings.ContainsRune(" \t\r\v\f", rune(ch)) {
				break
			}
			if ch == '#' {
				i = len(line)
				break
			}
			token.WriteByte(ch)
		}
		if quote != 0 {
			return nil, fmt.Errorf("Unmatched `%c` in [%s]", quote, line[start:])
		}
		out = append(out, token.String())
	}
	return out, nil
}
