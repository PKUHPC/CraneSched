// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package main

import (
	"os"

	"github.com/PKUHPC/CraneSched/go/compat/srun"
)

func main() {
	os.Exit(srun.Main(os.Args))
}
