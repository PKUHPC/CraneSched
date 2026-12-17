// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package main

import (
	"slices"
	"testing"

	"github.com/PKUHPC/CraneSched/go/generated/protos"
)

func TestGetBoundGPUs(t *testing.T) {
	res := &protos.DedicatedResourceInNode{
		NameTypeMap: map[string]*protos.DeviceTypeSlotsMap{
			"gpu": {TypeSlotsMap: map[string]*protos.Slots{
				"v100": {Slots: []string{
					"/dev/iluvatar0", "/dev/iluvatar127", "/dev/iluvatar128",
					"/dev/iluvatar0_ctl", "/tmp/dev/iluvatar2",
					"/dev/nvidia0", "/dev/nvidia3", "/dev/nvidia128", "/dev/nvidia1_ctl",
				}},
			}},
			"nic": {TypeSlotsMap: map[string]*protos.Slots{
				"mlx5": {Slots: []string{"/dev/iluvatar5", "/dev/nvidia5"}},
			}},
		},
	}

	for _, tc := range []struct {
		gpuType string
		want    []int
	}{
		{"iluvatar", []int{0, 127}},
		{" Iluvatar ", []int{0, 127}},
		{"NVIDIA", []int{0, 3}},
		{"unknown", []int{}},
	} {
		t.Run(tc.gpuType, func(t *testing.T) {
			got := getBoundGPUs(res, tc.gpuType)
			slices.Sort(got)
			if !slices.Equal(got, tc.want) {
				t.Errorf("getBoundGPUs(%q) = %v, want %v", tc.gpuType, got, tc.want)
			}
		})
	}
}
