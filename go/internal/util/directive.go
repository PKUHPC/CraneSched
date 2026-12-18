package util

import (
	"fmt"
	"strings"
)

// DirectiveWords tokenizes batch directives without shell expansion.
func DirectiveWords(line string) ([]string, error) {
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
