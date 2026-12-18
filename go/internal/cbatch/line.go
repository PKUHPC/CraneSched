/**
 * Copyright (c) 2024 Peking University and Peking University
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

package cbatch

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/PKUHPC/CraneSched/go/internal/util"
	"github.com/spf13/pflag"
)

type LineProcessor interface {
	Process(line string, sh *[]string, args *[]CbatchArg) error
}

// For Crane args
type cLineProcessor struct {
}

func (c *cLineProcessor) Process(line string, sh *[]string, args *[]CbatchArg) error {
	line = strings.TrimSpace(line)
	if tail, ok := strings.CutPrefix(line, "#CBATCH"); ok {
		return processNativeDirective(tail, args)
	}
	tail, ok := strings.CutPrefix(line, "#SBATCH")
	if !ok {
		return fmt.Errorf("invalid batch directive %q", line)
	}
	words, err := util.DirectiveWords(tail)
	if err != nil {
		return err
	}
	for i := 0; i < len(words); i++ {
		name, value, assigned := strings.Cut(words[i], "=")
		// A short option's remaining bytes are its attached argument, not
		// part of its name. Strip an optional '=' just as for long options.
		if strings.HasPrefix(words[i], "-") && !strings.HasPrefix(words[i], "--") && len(words[i]) > 2 {
			name = words[i][:2]
			value = strings.TrimPrefix(words[i][2:], "=")
			assigned = true
		}
		flag, err := directiveFlag(name)
		if err != nil {
			return err
		}
		if !assigned {
			value = flag.NoOptDefVal
			if flag.NoOptDefVal == "" {
				if i+1 == len(words) ||
					(requiresResourceValue(flag) && isRecognizedOption(words[i+1])) {
					return fmt.Errorf("%s requires an argument", name)
				}
				i++
				value = words[i]
			} else if i+1 < len(words) && !strings.HasPrefix(words[i+1], "-") {
				// Retain the existing detached boolean value syntax.
				i++
				value = words[i]
			}
		}
		*args = append(*args, CbatchArg{name: name, val: value})
	}
	return nil
}

// Both directive dialects use the CLI's option names and argument arity.
func directiveFlag(name string) (*pflag.Flag, error) {
	var flag *pflag.Flag
	if strings.HasPrefix(name, "--") {
		flag = RootCmd.Flags().Lookup(name[2:])
		if flag == nil {
			flag = RootCmd.PersistentFlags().Lookup(name[2:])
		}
	} else if len(name) == 2 && name[0] == '-' {
		flag = RootCmd.Flags().ShorthandLookup(name[1:])
		if flag == nil {
			flag = RootCmd.PersistentFlags().ShorthandLookup(name[1:])
		}
	} else {
		return nil, fmt.Errorf("invalid directive %q", name)
	}
	if flag == nil {
		return nil, fmt.Errorf("unrecognized directive %q", name)
	}
	return flag, nil
}

const directiveSpace = " \t\r\v\f"

func hasDirectiveMarker(line, marker string) bool {
	if !strings.HasPrefix(line, marker) {
		return false
	}
	rest := line[len(marker):]
	return rest == "" || rest[0] == '-' ||
		strings.ContainsRune(directiveSpace, rune(rest[0]))
}

func requiresResourceValue(flag *pflag.Flag) bool {
	return flag.Name == "gres" || flag.Name == "gpus-per-node"
}

func isRecognizedOption(token string) bool {
	if token == "" || token[0] != '-' {
		return false
	}
	if eq := strings.IndexByte(token, '='); eq >= 0 {
		token = token[:eq]
	}
	if len(token) > 2 && strings.HasPrefix(token, "-") &&
		!strings.HasPrefix(token, "--") {
		token = token[:2]
	}
	_, err := directiveFlag(token)
	return err == nil
}

func splitNativeOption(line string) (string, string) {
	line = strings.TrimLeft(line, directiveSpace)
	if len(line) > 2 && line[0] == '-' && line[1] != '-' {
		if _, err := directiveFlag(line[:2]); err == nil {
			return line[:2], line[2:]
		}
	}
	end := strings.IndexAny(line, directiveSpace+"=")
	if end < 0 {
		end = len(line)
	}
	return line[:end], line[end:]
}

func processNativeDirective(line string, args *[]CbatchArg) error {
	for {
		line = strings.TrimLeft(line, directiveSpace)
		if line == "" || line[0] == '#' {
			return nil
		}
		name, rest := splitNativeOption(line)
		line = rest
		flag, err := directiveFlag(name)
		if err != nil {
			return err
		}

		value := flag.NoOptDefVal
		assigned := strings.HasPrefix(line, "=")
		if assigned {
			line = line[1:]
		} else {
			line = strings.TrimLeft(line, directiveSpace)
		}
		missing := line == "" || line[0] == '#'
		if !assigned && flag.NoOptDefVal == "" &&
			(missing || (requiresResourceValue(flag) && isRecognizedOption(line))) {
			return fmt.Errorf("%s requires an argument", name)
		}
		// Required arguments consume the next word even when it starts with '-'.
		// Keep accepting detached boolean values as well as --flag=false.
		if assigned || flag.NoOptDefVal == "" || (!missing && line[0] != '-') {
			var err error
			value, line, err = nativeDirectiveValue(line, flag.Name == "extra-attr")
			if err != nil {
				return fmt.Errorf("%s: %w", name, err)
			}
		}
		*args = append(*args, CbatchArg{name: name, val: value})
	}
}

func nativeDirectiveValue(line string, rawJSON bool) (string, string, error) {
	// Bare JSON is data, not shell quoting: retain its quotes and escapes.
	if rawJSON && len(line) > 0 && (line[0] == '{' || line[0] == '[') {
		decoder := json.NewDecoder(strings.NewReader(line))
		var value json.RawMessage
		if err := decoder.Decode(&value); err != nil {
			return "", "", fmt.Errorf("invalid JSON: %w", err)
		}
		end := int(decoder.InputOffset())
		if end < len(line) && !strings.ContainsRune(directiveSpace, rune(line[end])) {
			return "", "", fmt.Errorf("expected whitespace after JSON")
		}
		return line[:end], line[end:], nil
	}

	var value strings.Builder
	var quote byte
	for i := 0; i < len(line); i++ {
		ch := line[i]
		if quote == 0 && strings.ContainsRune(directiveSpace, rune(ch)) {
			return value.String(), line[i:], nil
		}
		if ch == '\\' && quote != '\'' && i+1 < len(line) {
			next := line[i+1]
			if next == '\\' || next == '"' || (quote == 0 && (next == '\'' || next == '#' || strings.ContainsRune(directiveSpace, rune(next)))) {
				value.WriteByte(next)
				i++
				continue
			}
		}
		if quote != 0 {
			if ch == quote {
				quote = 0
			} else {
				value.WriteByte(ch)
			}
		} else if ch == '\'' || ch == '"' {
			quote = ch
		} else {
			value.WriteByte(ch)
		}
	}
	if quote != 0 {
		return "", "", fmt.Errorf("unmatched %c quote", quote)
	}
	return value.String(), "", nil
}

// for sh commands
type defaultProcessor struct {
}

func (d *defaultProcessor) Process(line string, sh *[]string, args *[]CbatchArg) error {
	*sh = append(*sh, line)
	return nil
}
