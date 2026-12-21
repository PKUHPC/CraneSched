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
	"errors"
	"strings"
	"unicode"
	"unicode/utf8"
)

type LineProcessor interface {
	Process(line string, sh *[]string, args *[]CbatchArg) error
}

// For Crane args
type cLineProcessor struct {
}

func isEscapedQuote(s string, idx int) bool {
	backslashes := 0
	for i := idx - 1; i >= 0 && s[i] == '\\'; i-- {
		backslashes++
	}
	return backslashes%2 == 1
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
		} else if unicode.IsSpace(r) {
			return "", errors.New("fields out of bound")
		}
		j += size
	}
	if quote != 0 {
		return "", errors.New("unmatched quote in directive value")
	}
	return valPart, nil
}

func (c *cLineProcessor) Process(line string, sh *[]string, args *[]CbatchArg) error {
	trimmed := strings.TrimSpace(line)
	if !strings.HasPrefix(trimmed, "#CBATCH") {
		return errors.New("fields out of bound")
	}
	afterPrefix := trimmed[len("#CBATCH"):]
	if len(afterPrefix) == 0 {
		return errors.New("fields out of bound")
	}
	if r, _ := utf8.DecodeRuneInString(afterPrefix); !unicode.IsSpace(r) {
		return errors.New("fields out of bound")
	}
	rest := strings.TrimSpace(afterPrefix)
	if rest == "" {
		return errors.New("fields out of bound")
	}

	i := 0
	for i < len(rest) {
		r, size := utf8.DecodeRuneInString(rest[i:])
		if r == '=' || unicode.IsSpace(r) {
			break
		}
		i += size
	}
	name := rest[:i]
	if name == "" {
		return errors.New("fields out of bound")
	}
	if i == len(rest) {
		*args = append(*args, CbatchArg{name: name})
		return nil
	}

	var valPart string
	if rest[i] == '=' {
		afterEq := rest[i+1:]
		if len(afterEq) > 0 {
			if r, _ := utf8.DecodeRuneInString(afterEq); unicode.IsSpace(r) {
				if strings.TrimSpace(afterEq) != "" {
					return errors.New("fields out of bound")
				}
				valPart = ""
			} else {
				valPart = strings.TrimRightFunc(afterEq, unicode.IsSpace)
			}
		}
	} else {
		valPart = strings.TrimSpace(rest[i:])
	}

	val, err := parseDirectiveValue(valPart)
	if err != nil {
		return err
	}
	*args = append(*args, CbatchArg{name: name, val: val})
	return nil
}

// for sh commands
type defaultProcessor struct {
}

func (d *defaultProcessor) Process(line string, sh *[]string, args *[]CbatchArg) error {
	*sh = append(*sh, line)
	return nil
}
