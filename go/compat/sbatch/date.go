// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package sbatch

import (
	"fmt"
	"time"

	"github.com/PKUHPC/CraneSched/go/compat/utils"
)

func submissionDate(option, raw string, now time.Time) (time.Time, error) {
	t, pos, err := utils.ParseSlurmDate(raw, now)
	if err != nil {
		msg := fmt.Sprintf("sbatch: error: Invalid --%s specification", option)
		if raw != "" {
			msg = fmt.Sprintf("Invalid time specification (pos=%d): %s\n%s", pos, raw, msg)
		}
		return time.Time{}, &cliError{255, msg}
	}
	return t, nil
}
