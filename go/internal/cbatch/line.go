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
	"errors"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/spf13/pflag"
)

type LineProcessor interface {
	Process(line string, sh *[]string, args *[]CbatchArg) error
}

// For Crane args
type cLineProcessor struct {
}

func (c *cLineProcessor) Process(line string, sh *[]string, args *[]CbatchArg) error {
	line = strings.TrimLeftFunc(line, unicode.IsSpace)
	tail, ok := strings.CutPrefix(line, "#CBATCH")
	if !ok {
		return fmt.Errorf("invalid batch directive %q", line)
	}
	if tail != "" {
		r, _ := utf8.DecodeRuneInString(tail)
		if !unicode.IsSpace(r) && r != '-' {
			return errors.New("fields out of bound")
		}
	}
	return processNativeDirective(tail, args)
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
	} else if strings.HasPrefix(name, "-") {
		return nil, fmt.Errorf("invalid directive %q", name)
	} else {
		return nil, errors.New("fields out of bound")
	}
	if flag == nil {
		return nil, fmt.Errorf("unrecognized directive %q", name)
	}
	return flag, nil
}

func isDirectiveSpace(s string, idx int) bool {
	if idx >= len(s) {
		return false
	}
	r, _ := utf8.DecodeRuneInString(s[idx:])
	return unicode.IsSpace(r)
}

func hasDirectiveMarker(line, marker string) bool {
	if !strings.HasPrefix(line, marker) {
		return false
	}
	rest := line[len(marker):]
	if rest == "" || rest[0] == '-' {
		return true
	}
	return isDirectiveSpace(rest, 0)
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

func splitNativeOption(line string) (string, string, bool) {
	line = strings.TrimLeftFunc(line, unicode.IsSpace)
	if len(line) > 2 && line[0] == '-' && line[1] != '-' &&
		!isDirectiveSpace(line, 2) {
		if _, err := directiveFlag(line[:2]); err == nil {
			return line[:2], line[2:], true
		}
	}
	for i, r := range line {
		if r == '=' || unicode.IsSpace(r) {
			return line[:i], line[i:], false
		}
	}
	return line, "", false
}

func firstDirectiveToken(line string) string {
	for i, r := range line {
		if unicode.IsSpace(r) {
			return line[:i]
		}
	}
	return line
}

func isStandaloneCommentStart(s string) bool {
	if len(s) == 0 || s[0] != '#' {
		return false
	}
	if len(s) == 1 {
		return true
	}
	return isDirectiveSpace(s, 1)
}

func processNativeDirective(line string, args *[]CbatchArg) error {
	for {
		line = strings.TrimLeftFunc(line, unicode.IsSpace)
		if line == "" || line[0] == '#' {
			return nil
		}
		name, rest, attached := splitNativeOption(line)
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
			line = strings.TrimLeftFunc(line, unicode.IsSpace)
		}
		comment := isStandaloneCommentStart(line)
		missing := line == "" || (!attached && comment)
		if !assigned && flag.NoOptDefVal == "" &&
			(missing || (requiresResourceValue(flag) && isRecognizedOption(firstDirectiveToken(line)))) {
			return fmt.Errorf("%s requires an argument", name)
		}
		// Required arguments consume the next word even when it starts with '-'.
		// Keep accepting detached boolean values as well as --flag=false.
		if assigned || flag.NoOptDefVal == "" || (!missing && line[0] != '-' && line[0] != '#') {
			var err error
			value, line, err = nativeDirectiveValue(line, flag.Name == "extra-attr")
			if err != nil {
				return fmt.Errorf("%s: %w", name, err)
			}
		}
		*args = append(*args, CbatchArg{name: name, val: value})
	}
}

// isEscapedQuote reports whether the quote at idx is preceded by an odd number
// of backslashes. This preserves the established #CBATCH quoting contract.
func isEscapedQuote(s string, idx int) bool {
	backslashes := 0
	for i := idx - 1; i >= 0 && s[i] == '\\'; i-- {
		backslashes++
	}
	return backslashes%2 == 1
}

func unescapeDirectiveWhitespace(s string) string {
	if !strings.ContainsRune(s, '\\') {
		return s
	}
	var b strings.Builder
	var quote rune
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		if quote != 0 {
			if r == quote && (quote == '\'' || !isEscapedQuote(s, i)) {
				quote = 0
			}
			b.WriteRune(r)
			i += size
			continue
		}
		if r == '"' && !isEscapedQuote(s, i) {
			quote = '"'
		} else if r == '\'' && (i == 0 || s[i-1] == '=' || s[i-1] == ',') {
			quote = '\''
		} else if r == '\\' && i+size < len(s) {
			next, nextSize := utf8.DecodeRuneInString(s[i+size:])
			if unicode.IsSpace(next) {
				b.WriteRune(next)
				i += size + nextSize
				continue
			}
		}
		b.WriteRune(r)
		i += size
	}
	return b.String()
}

func parseDirectiveValue(valPart string) (string, error) {
	if valPart == "" {
		return "", nil
	}
	if first := valPart[0]; first == '"' || first == '\'' {
		for j := 1; j < len(valPart); {
			r, size := utf8.DecodeRuneInString(valPart[j:])
			if r == rune(first) && (first == '\'' || !isEscapedQuote(valPart, j)) {
				if j+size == len(valPart) {
					return valPart[1:j], nil
				}
				break
			}
			j += size
		}
	}

	var quote rune
	for j := 0; j < len(valPart); {
		r, size := utf8.DecodeRuneInString(valPart[j:])
		if quote != 0 {
			if r == quote && (quote == '\'' || !isEscapedQuote(valPart, j)) {
				quote = 0
			}
			j += size
			continue
		}
		if r == '"' && !isEscapedQuote(valPart, j) {
			quote = '"'
		} else if r == '\'' && (j == 0 || valPart[j-1] == '=' || valPart[j-1] == ',') {
			quote = '\''
		} else if r == '\\' && j+size < len(valPart) {
			next, nextSize := utf8.DecodeRuneInString(valPart[j+size:])
			if unicode.IsSpace(next) {
				j += size + nextSize
				continue
			}
		} else if unicode.IsSpace(r) {
			return "", errors.New("fields out of bound")
		}
		j += size
	}
	if quote != 0 {
		return "", errors.New("unmatched quote in directive value")
	}
	return unescapeDirectiveWhitespace(valPart), nil
}

func scanNativeDirectiveToken(line string) (string, string) {
	var quote rune
	for i := 0; i < len(line); {
		r, size := utf8.DecodeRuneInString(line[i:])
		if quote != 0 {
			if r == quote && (quote == '\'' || !isEscapedQuote(line, i)) {
				quote = 0
			}
			i += size
			continue
		}
		if r == '"' && !isEscapedQuote(line, i) {
			quote = '"'
		} else if r == '\'' && (i == 0 || line[i-1] == '=' || line[i-1] == ',') {
			quote = '\''
		} else if r == '\\' && i+size < len(line) {
			next, nextSize := utf8.DecodeRuneInString(line[i+size:])
			if unicode.IsSpace(next) {
				i += size + nextSize
				continue
			}
		} else if unicode.IsSpace(r) {
			return line[:i], line[i:]
		}
		i += size
	}
	return line, ""
}

func unescapeDoubleQuotedValue(s string) string {
	if !strings.ContainsRune(s, '\\') {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); {
		if s[i] == '\\' && i+1 < len(s) && (s[i+1] == '\\' || s[i+1] == '"') {
			b.WriteByte(s[i+1])
			i += 2
			continue
		}
		b.WriteByte(s[i])
		i++
	}
	return b.String()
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
		if end < len(line) && !isDirectiveSpace(line, end) {
			return "", "", fmt.Errorf("expected whitespace after JSON")
		}
		return line[:end], line[end:], nil
	}

	token, rest := scanNativeDirectiveToken(line)
	value, err := parseDirectiveValue(token)
	if err != nil {
		return "", "", err
	}
	if rawJSON && len(token) >= 2 && token[0] == '"' && token[len(token)-1] == '"' {
		value = unescapeDoubleQuotedValue(value)
	}
	return value, rest, nil
}

// for sh commands
type defaultProcessor struct {
}

func (d *defaultProcessor) Process(line string, sh *[]string, args *[]CbatchArg) error {
	*sh = append(*sh, line)
	return nil
}
