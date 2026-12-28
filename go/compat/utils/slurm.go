// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package utils

import (
	"fmt"
	"math"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/PKUHPC/CraneSched/go/internal/util"
	"google.golang.org/protobuf/types/known/durationpb"
)

// JoinSlurmPath joins a relative path against dir without collapsing slashes
// or normalizing segments, preserving raw Slurm path semantics.
func JoinSlurmPath(dir, path string) string {
	if filepath.IsAbs(path) || dir == "" {
		return path
	}
	return strings.TrimRight(dir, "/") + "/" + path
}

// ParseSlurmPositiveUint32 parses a strictly positive uint32 count.
func ParseSlurmPositiveUint32(s string) (uint32, error) {
	v, err := strconv.ParseUint(s, 10, 32)
	if err != nil || v == 0 {
		return 0, fmt.Errorf("expected positive integer, got %q", s)
	}
	return uint32(v), nil
}

// ParseSlurmOpenMode parses Slurm --open-mode values (prefix 'a' -> append, 't' -> truncate).
func ParseSlurmOpenMode(v string) (bool, error) {
	if len(v) == 0 {
		return false, fmt.Errorf("invalid --open-mode specification")
	}
	switch strings.ToLower(v[:1]) {
	case "a":
		return true, nil
	case "t":
		return false, nil
	default:
		return false, fmt.Errorf("invalid --open-mode specification")
	}
}

// ParseSlurmMemory parses Slurm memory specs (default unit MiB; K/M/G/T with optional B),
// rounding positive sub-MiB sizes up to whole MiB. Returns 0 for explicit 0.
func ParseSlurmMemory(s string) (uint64, error) {
	if s == "" {
		return 0, fmt.Errorf("empty memory size")
	}
	s = strings.ToUpper(s)
	if len(s) >= 2 && s[len(s)-1] == 'B' && strings.ContainsRune("KMGT", rune(s[len(s)-2])) {
		s = s[:len(s)-1]
	}
	shift := 20
	if i := strings.IndexByte("KMGT", s[len(s)-1]); i >= 0 {
		shift = 10 * (i + 1)
		s = s[:len(s)-1]
	}
	n, err := strconv.ParseUint(s, 10, 64)
	if err != nil || n > math.MaxUint64>>shift {
		return 0, fmt.Errorf("invalid memory size")
	}
	b := n << shift
	if b > math.MaxUint64-((1<<20)-1) {
		return 0, fmt.Errorf("memory size overflow")
	}
	return (b + ((1 << 20) - 1)) >> 20 << 20, nil
}

// ParseSlurmTimeLimit parses a Slurm duration and rounds positive values up to
// whole minutes to match Slurm and CraneSched controller time-limit bounds.
func ParseSlurmTimeLimit(s string) (*durationpb.Duration, error) {
	sec, infinite, err := ParseSlurmDuration(s)
	if err != nil {
		return nil, err
	}
	if infinite || sec == 0 {
		return util.InvalidDuration(), nil
	}
	if sec > util.MaxJobTimeLimit-60 {
		return nil, fmt.Errorf("time limit exceeds maximum supported duration")
	}
	return &durationpb.Duration{Seconds: (sec + 59) / 60 * 60}, nil
}

// SplitSlurmExportList splits a comma-separated Slurm --export list while
// honoring single- and double-quoted segments.
func SplitSlurmExportList(value string) []string {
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

func stripHostfileComment(line string) string {
	line = strings.TrimSuffix(line, "\r")
	if !strings.ContainsRune(line, '#') {
		return line
	}
	out := make([]byte, 0, len(line))
	for i := 0; i < len(line); i++ {
		if line[i] == '#' {
			if i > 0 && line[i-1] == '\\' {
				out[len(out)-1] = '#'
				continue
			}
			break
		}
		out = append(out, line[i])
	}
	return string(out)
}

func splitHostfileTokens(line string) []string {
	var tokens []string
	depth := 0
	start := -1
	for i := 0; i < len(line); i++ {
		switch line[i] {
		case '[':
			if start < 0 {
				start = i
			}
			depth++
		case ']':
			if start < 0 {
				start = i
			}
			if depth > 0 {
				depth--
			}
		case ',', ' ', '\t', '\v', '\f':
			if depth == 0 && start >= 0 {
				tokens = append(tokens, line[start:i])
				start = -1
			}
		default:
			if start < 0 {
				start = i
			}
		}
	}
	if start >= 0 {
		tokens = append(tokens, line[start:])
	}
	return tokens
}

func isASCIIAlnum(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
}

// ParseSlurmHostfile parses a Slurm nodefile / hostfile into a comma-separated
// hostlist expression, stripping comments, preserving bracketed ranges, and
// validating host*count suffixes.
func ParseSlurmHostfile(data []byte, flagName string) (string, error) {
	var hosts []string
	for raw := range strings.SplitSeq(string(data), "\n") {
		line := strings.TrimSpace(stripHostfileComment(raw))
		if line == "" {
			continue
		}
		if !isASCIIAlnum(line[0]) {
			return "", fmt.Errorf("Invalid --%s node file: invalid hostlist entry %q", flagName, line)
		}
		for _, tok := range splitHostfileTokens(line) {
			if base, countStr, hasStar := strings.Cut(tok, "*"); hasStar {
				n, err := strconv.Atoi(countStr)
				if base == "" || err != nil || n <= 0 {
					return "", fmt.Errorf("Invalid --%s node file: invalid hostlist entry %q", flagName, tok)
				}
				tok = base
			}
			if !isASCIIAlnum(tok[0]) {
				return "", fmt.Errorf("Invalid --%s node file: invalid hostlist entry %q", flagName, tok)
			}
			hosts = append(hosts, tok)
		}
	}
	if len(hosts) == 0 {
		return "", fmt.Errorf("Invalid --%s node file: empty hostlist", flagName)
	}
	return strings.Join(hosts, ","), nil
}

var (
	slurmDateISO    = regexp.MustCompile("^[0-9]{4}-[0-9]{2}-[0-9]{2}")
	slurmDateUS     = regexp.MustCompile("^([0-9]{1,2})[./]([0-9]{1,2})(?:[./]([0-9]{2}))?")
	slurmDateDigits = regexp.MustCompile("^[0-9]{4}(?:[0-9]{2})?")
	slurmClock      = regexp.MustCompile("^([0-9]{1,2}):([0-9]{2})(?::([0-9]{2}))?(?:[ \\t]*(am|pm))?")
	slurmRelClock   = regexp.MustCompile("^now[ \\t]*([+-])[ \\t]*([0-9]+)[ \\t]*(seconds?|minutes?|hours?|days?|weeks?)?$")
)

// lowerWithUpperT lowercases raw using Unicode simple case folding (matching
// strings.ToLower) while recording which byte positions in the lowered string
// originated from an ASCII uppercase 'T' separator. This preserves Unicode
// lowercase semantics without indexing raw with byte offsets from v.
func lowerWithUpperT(raw string) (string, []bool) {
	var b strings.Builder
	b.Grow(len(raw))
	upperT := make([]bool, 0, len(raw))
	for _, r := range raw {
		lr := unicode.ToLower(r)
		start := b.Len()
		b.WriteRune(lr)
		for i := start; i < b.Len(); i++ {
			upperT = append(upperT, r == 'T' && i == start)
		}
	}
	return b.String(), upperT
}

// ParseSlurmDate parses Slurm submission date/time specifications (--begin,
// --deadline). On failure it returns the byte offset where parsing failed.
func ParseSlurmDate(raw string, now time.Time) (time.Time, int, error) {
	fail := func(pos int) (time.Time, int, error) {
		return time.Time{}, pos, fmt.Errorf("invalid time specification %q", raw)
	}
	v, upperT := lowerWithUpperT(raw)
	if strings.HasPrefix(v, "uts") {
		n, err := strconv.ParseInt(v[3:], 10, 64)
		if err != nil || n < 1000000 {
			return fail(0)
		}
		t := time.Unix(n, 0)
		if t.UTC().Year() < 1 || t.UTC().Year() > 9999 {
			return fail(0)
		}
		return t, 0, nil
	}
	if strings.HasPrefix(v, "now") {
		if strings.TrimSpace(v) == "now" {
			return now.Truncate(time.Second), 0, nil
		}
		m := slurmRelClock.FindStringSubmatch(v)
		if m == nil {
			pos := 3
			if len(v) > 4 && (v[3] == '+' || v[3] == '-') {
				pos = 4
				for pos+1 < len(v) && v[pos+1] >= '0' && v[pos+1] <= '9' {
					pos++
				}
			}
			return fail(pos)
		}
		n, err := strconv.ParseInt(m[2], 10, 32)
		if err != nil {
			return fail(4)
		}
		if m[1] == "-" {
			n = -n
		}
		var t time.Time
		switch strings.TrimSuffix(m[3], "s") {
		case "day":
			t = now.AddDate(0, 0, int(n))
		case "week":
			t = now.AddDate(0, 0, int(n)*7)
		case "hour":
			t = time.Unix(now.Unix()+n*3600, 0).In(now.Location())
		case "minute":
			t = time.Unix(now.Unix()+n*60, 0).In(now.Location())
		default:
			t = time.Unix(now.Unix()+n, 0).In(now.Location())
		}
		if t.UTC().Year() < 1 || t.UTC().Year() > 9999 {
			return fail(4)
		}
		return t.Truncate(time.Second), 0, nil
	}
	year, month, day := now.Date()
	hour, minute, second := 0, 0, 0
	hasDate, hasTime, explicitYear := false, false, false
	for pos := 0; pos < len(v); {
		tail := v[pos:]
		if tail[0] == ' ' || tail[0] == '\t' || tail[0] == '-' || upperT[pos] {
			pos++
			continue
		}
		consumed := 0
		for _, word := range []struct {
			name string
			hour int
		}{{"tomorrow", -1}, {"today", -1}, {"midnight", 0}, {"elevenses", 11}, {"noon", 12}, {"fika", 15}, {"teatime", 16}} {
			if strings.HasPrefix(tail, word.name) {
				consumed = len(word.name)
				if word.hour < 0 {
					date := now
					if word.name == "tomorrow" {
						date = now.AddDate(0, 0, 1)
					}
					year, month, day = date.Date()
					hasDate, explicitYear = true, true
				} else {
					hour, minute, second = word.hour, 0, 0
					hasTime = true
				}
				break
			}
		}
		if consumed > 0 {
			pos += consumed
			continue
		}
		if m := slurmClock.FindStringSubmatch(tail); m != nil {
			hour, _ = strconv.Atoi(m[1])
			minute, _ = strconv.Atoi(m[2])
			second, _ = strconv.Atoi(m[3])
			if hour > 23 {
				return fail(pos)
			}
			if minute > 59 {
				return fail(pos + len(m[1]) + 1)
			}
			if second > 59 {
				return fail(pos + len(m[1]) + 4)
			}
			if m[4] != "" {
				if hour > 12 {
					return fail(pos + len(m[0]) - 2)
				}
				hour %= 12
				if m[4] == "pm" {
					hour += 12
				}
			}
			hasTime = true
			pos += len(m[0])
			continue
		}
		if token := slurmDateISO.FindString(tail); token != "" {
			yy, _ := strconv.Atoi(token[:4])
			mm, _ := strconv.Atoi(token[5:7])
			dd, _ := strconv.Atoi(token[8:])
			if yy < 1 {
				return fail(pos)
			}
			if mm < 1 || mm > 12 {
				return fail(pos + 5)
			}
			if dd < 1 || dd > 31 {
				return fail(pos + 8)
			}
			year, month, day = yy, time.Month(mm), dd
			hasDate, explicitYear = true, true
			pos += len(token)
			continue
		}
		m := slurmDateUS.FindStringSubmatch(tail)
		if m == nil {
			if token := slurmDateDigits.FindString(tail); token != "" {
				m = []string{token, token[:2], token[2:4], token[4:]}
			}
		}
		if m == nil {
			return fail(pos)
		}
		mm, _ := strconv.Atoi(m[1])
		dd, _ := strconv.Atoi(m[2])
		if mm < 1 || mm > 12 {
			return fail(pos)
		}
		if dd < 1 || dd > 31 {
			return fail(pos + strings.Index(m[0][len(m[1]):], m[2]) + len(m[1]))
		}
		month, day = time.Month(mm), dd
		hasDate = true
		explicitYear = m[3] != ""
		if explicitYear {
			yy, _ := strconv.Atoi(m[3])
			year = 2000 + yy
		}
		pos += len(m[0])
	}
	if !hasTime && !hasDate {
		return fail(0)
	}
	if !explicitYear {
		nowYear, nowMonth, nowDay := now.Date()
		nowHour, nowMinute, _ := now.Clock()
		if !hasDate {
			if hour < nowHour || (hour == nowHour && minute <= nowMinute) {
				year, month, day = now.AddDate(0, 0, 1).Date()
			}
		} else {
			afterNow := month > nowMonth ||
				(month == nowMonth && day > nowDay) ||
				(month == nowMonth && day == nowDay && hour > nowHour) ||
				(month == nowMonth && day == nowDay && hour == nowHour && minute > nowMinute)
			year = nowYear
			if !afterNow {
				year = nowYear + 1
			}
		}
	}
	t := time.Date(year, month, day, hour, minute, second, 0, now.Location())
	if t.UTC().Year() < 1 || t.UTC().Year() > 9999 {
		return fail(0)
	}
	return t, 0, nil
}
