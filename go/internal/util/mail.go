// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package util

import (
	"fmt"
	"io"
	"strings"

	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

func parseMailType(raw string, strict bool) (string, []string, error) {
	var (
		tokens       []string
		warnings     []string
		seenTokens   = map[string]struct{}{}
		seenWarnings = map[string]struct{}{}
		hasNone      bool
	)
	addToken := func(tok string) {
		if _, ok := seenTokens[tok]; !ok {
			seenTokens[tok] = struct{}{}
			tokens = append(tokens, tok)
		}
	}
	addWarning := func(msg string) {
		if _, ok := seenWarnings[msg]; !ok {
			seenWarnings[msg] = struct{}{}
			warnings = append(warnings, msg)
		}
	}

	for part := range strings.SplitSeq(raw, ",") {
		tok := strings.ToUpper(strings.TrimSpace(part))
		if tok == "" {
			continue
		}
		switch tok {
		case "NONE":
			if !strict {
				return "NONE", nil, nil
			}
			hasNone = true
		case "BEGIN", "END", "FAIL", "TIMELIMIT", "OOM", "ALL":
			addToken(tok)
		case "TIME_LIMIT":
			addToken("TIMELIMIT")
		case "TIME_LIMIT_90", "TIME_LIMIT_80", "TIME_LIMIT_50":
			addToken("TIMELIMIT")
			addWarning(fmt.Sprintf("--mail-type=%s is not supported as a percentage warning; degrading to TIMELIMIT", tok))
		case "REQUEUE", "STAGE_OUT", "INVALID_DEPEND", "ARRAY_TASKS":
			addToken(tok)
			addWarning(fmt.Sprintf("--mail-type=%s notification is not supported and will be ignored", tok))
		default:
			if strict {
				return "", nil, fmt.Errorf("invalid --mail-type")
			}
		}
	}
	if hasNone {
		return "NONE", nil, nil
	}
	if len(tokens) == 0 {
		return "", nil, fmt.Errorf("invalid --mail-type")
	}
	return strings.Join(tokens, ","), warnings, nil
}

func ParseMailType(raw string) (string, []string, error) {
	return parseMailType(raw, true)
}

func ParseSlurmMailType(raw string) (string, []string, error) {
	return parseMailType(raw, false)
}

func CheckMailType(mailtype string) bool {
	_, _, err := ParseMailType(mailtype)
	return err == nil
}

func ParseMailUser(raw string) ([]string, error) {
	if raw == "" {
		return nil, fmt.Errorf("invalid --mail-user")
	}
	parts := strings.Split(raw, ",")
	users := make([]string, 0, len(parts))
	for _, part := range parts {
		if !isValidMailRecipient(part) {
			return nil, fmt.Errorf("invalid --mail-user")
		}
		users = append(users, part)
	}
	return users, nil
}

func CheckMailUser(mailuser string) bool {
	_, err := ParseMailUser(mailuser)
	return err == nil
}

func isValidMailRecipient(addr string) bool {
	if len(addr) == 0 || len(addr) > 254 {
		return false
	}
	for i := 0; i < len(addr); i++ {
		if addr[i] <= 0x20 || addr[i] >= 0x7f {
			return false
		}
	}
	switch addr[0] {
	case '-', '|', '/', '.', '+':
		return false
	}

	at := strings.IndexByte(addr, '@')
	if at < 0 {
		if !isASCIIAlphaNum(addr[0]) && addr[0] != '_' {
			return false
		}
		for i := 1; i < len(addr); i++ {
			b := addr[i]
			if !isASCIIAlphaNum(b) && b != '_' && b != '.' && b != '-' {
				return false
			}
		}
		return true
	}
	if strings.IndexByte(addr[at+1:], '@') >= 0 {
		return false
	}

	local := addr[:at]
	domain := addr[at+1:]
	if len(local) == 0 || len(local) > 64 || len(domain) == 0 || len(domain) > 253 {
		return false
	}
	if !isASCIIAlphaNum(local[0]) && local[0] != '_' {
		return false
	}
	if local[len(local)-1] == '.' || strings.Contains(local, "..") {
		return false
	}
	for i := 0; i < len(local); i++ {
		b := local[i]
		if !isASCIIAlphaNum(b) && b != '.' && b != '_' && b != '%' && b != '+' && b != '-' {
			return false
		}
	}

	for label := range strings.SplitSeq(domain, ".") {
		if len(label) == 0 || len(label) > 63 {
			return false
		}
		if !isASCIIAlphaNum(label[0]) || !isASCIIAlphaNum(label[len(label)-1]) {
			return false
		}
		for i := 1; i < len(label)-1; i++ {
			b := label[i]
			if !isASCIIAlphaNum(b) && b != '-' {
				return false
			}
		}
	}
	return true
}

func isASCIIAlphaNum(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9')
}

func ValidateJobExtraAttrMail(extraAttr *string) error {
	if extraAttr == nil || *extraAttr == "" {
		return nil
	}
	if _, ok := unmarshalJSONObject(*extraAttr); !ok {
		return fmt.Errorf("invalid --extra-attr: invalid JSON string")
	}
	extra := *extraAttr
	if mailtype := gjson.Get(extra, "mail.type"); mailtype.Exists() {
		if mailtype.Type != gjson.String {
			return fmt.Errorf("invalid --mail-type")
		}
		normalized, _, err := ParseMailType(mailtype.String())
		if err != nil {
			return err
		}
		extra, err = sjson.Set(extra, "mail.type", normalized)
		if err != nil {
			return fmt.Errorf("invalid --mail-type: %v", err)
		}
	}
	if mailuser := gjson.Get(extra, "mail.user"); mailuser.Exists() {
		if mailuser.Type != gjson.String {
			return fmt.Errorf("invalid --mail-user")
		}
		users, err := ParseMailUser(mailuser.String())
		if err != nil {
			return err
		}
		extra, err = sjson.Set(extra, "mail.user", strings.Join(users, ","))
		if err != nil {
			return fmt.Errorf("invalid --mail-user: %v", err)
		}
	}
	*extraAttr = extra
	return nil
}

func EffectiveMailType(flagVal, extraAttr string) string {
	if flagVal != "" {
		return flagVal
	}
	if extraAttr != "" {
		if mt := gjson.Get(extraAttr, "mail.type"); mt.Exists() && mt.Type == gjson.String {
			return mt.String()
		}
	}
	return ""
}

func WarnMailType(w io.Writer, prefix, raw string) {
	if w == nil || raw == "" {
		return
	}
	_, warns, err := ParseMailType(raw)
	if err != nil {
		return
	}
	for _, msg := range warns {
		fmt.Fprintf(w, "%s%s\n", prefix, msg)
	}
}
