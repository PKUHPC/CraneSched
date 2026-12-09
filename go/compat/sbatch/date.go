// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package sbatch

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"
)

var (
	batchDateISO    = regexp.MustCompile("^[0-9]{4}-[0-9]{2}-[0-9]{2}")
	batchDateUS     = regexp.MustCompile("^([0-9]{1,2})[./]([0-9]{1,2})(?:[./]([0-9]{2}))?")
	batchDateDigits = regexp.MustCompile("^[0-9]{4}(?:[0-9]{2})?")
	batchClock      = regexp.MustCompile("^([0-9]{1,2}):([0-9]{2})(?::([0-9]{2}))?(?:[ \\t]*(am|pm))?")
	relativeClock   = regexp.MustCompile("^now[ \\t]*([+-])[ \\t]*([0-9]+)[ \\t]*(seconds?|minutes?|hours?|days?|weeks?)?$")
)

// Resolve a local calendar date only after all date and time tokens are read.
// Days/weeks keep the wall clock across daylight-saving boundaries.
func submissionDate(option, raw string, now time.Time) (time.Time, error) {
	invalid := func(pos int) (time.Time, error) {
		msg := fmt.Sprintf("sbatch: error: Invalid --%s specification", option)
		if raw != "" {
			msg = fmt.Sprintf("Invalid time specification (pos=%d): %s\n%s", pos, raw, msg)
		}
		return time.Time{}, &cliError{255, msg}
	}
	v := strings.ToLower(raw)
	if strings.HasPrefix(v, "uts") {
		n, err := strconv.ParseInt(v[3:], 10, 64)
		if err != nil || n < 1000000 {
			return invalid(0)
		}
		t := time.Unix(n, 0)
		if t.UTC().Year() < 1 || t.UTC().Year() > 9999 {
			return invalid(0)
		}
		return t, nil
	}
	if strings.HasPrefix(v, "now") {
		if strings.TrimSpace(v) == "now" {
			return now.Truncate(time.Second), nil
		}
		m := relativeClock.FindStringSubmatch(v)
		if m == nil {
			pos := 3
			if len(v) > 4 && (v[3] == '+' || v[3] == '-') {
				pos = 4
				for pos+1 < len(v) && v[pos+1] >= '0' && v[pos+1] <= '9' {
					pos++
				}
			}
			return invalid(pos)
		}
		n, err := strconv.ParseInt(m[2], 10, 32)
		if err != nil {
			return invalid(4)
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
			return invalid(4)
		}
		return t.Truncate(time.Second), nil
	}
	year, month, day := now.Date()
	hour, minute, second := 0, 0, 0
	hasDate, hasTime, explicitYear := false, false, false
	for pos := 0; pos < len(v); {
		tail := v[pos:]
		if tail[0] == ' ' || tail[0] == '\t' || tail[0] == '-' || raw[pos] == 'T' {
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
		if m := batchClock.FindStringSubmatch(tail); m != nil {
			hour, _ = strconv.Atoi(m[1])
			minute, _ = strconv.Atoi(m[2])
			second, _ = strconv.Atoi(m[3])
			if hour > 23 {
				return invalid(pos)
			}
			if minute > 59 {
				return invalid(pos + len(m[1]) + 1)
			}
			if second > 59 {
				return invalid(pos + len(m[1]) + 4)
			}
			if m[4] != "" {
				if hour > 12 {
					return invalid(pos + len(m[0]) - 2)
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
		if token := batchDateISO.FindString(tail); token != "" {
			yy, _ := strconv.Atoi(token[:4])
			mm, _ := strconv.Atoi(token[5:7])
			dd, _ := strconv.Atoi(token[8:])
			if yy < 1 {
				return invalid(pos)
			}
			if mm < 1 || mm > 12 {
				return invalid(pos + 5)
			}
			if dd < 1 || dd > 31 {
				return invalid(pos + 8)
			}
			year, month, day = yy, time.Month(mm), dd
			hasDate, explicitYear = true, true
			pos += len(token)
			continue
		}
		m := batchDateUS.FindStringSubmatch(tail)
		if m == nil {
			if token := batchDateDigits.FindString(tail); token != "" {
				m = []string{token, token[:2], token[2:4], token[4:]}
			}
		}
		if m == nil {
			return invalid(pos)
		}
		mm, _ := strconv.Atoi(m[1])
		dd, _ := strconv.Atoi(m[2])
		if mm < 1 || mm > 12 {
			return invalid(pos)
		}
		if dd < 1 || dd > 31 {
			return invalid(pos + strings.Index(m[0][len(m[1]):], m[2]) + len(m[1]))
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
		return invalid(0)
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
		return invalid(0)
	}
	return t, nil
}
