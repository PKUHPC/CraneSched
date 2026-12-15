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
			"gpu": {
				TypeSlotsMap: map[string]*protos.Slots{
					"v100": {
						Slots: []string{
							"/dev/iluvatar0",
							"/dev/iluvatar127",
							"/dev/iluvatar128",
							"/dev/iluvatar0_ctl",
							"/tmp/dev/iluvatar2",
							"/dev/nvidia0",
							"/dev/nvidia3",
							"/dev/nvidia128",
							"/dev/nvidia1_ctl",
						},
					},
				},
			},
			"nic": {
				TypeSlotsMap: map[string]*protos.Slots{
					"mlx5": {
						Slots: []string{"/dev/iluvatar5", "/dev/nvidia5"},
					},
				},
			},
		},
	}

	tests := []struct {
		name    string
		gpuType string
		want    []int
	}{
		{
			name:    "iluvatar lowercase",
			gpuType: "iluvatar",
			want:    []int{0, 127},
		},
		{
			name:    "iluvatar mixed case and whitespace",
			gpuType: " Iluvatar ",
			want:    []int{0, 127},
		},
		{
			name:    "nvidia uppercase",
			gpuType: "NVIDIA",
			want:    []int{0, 3},
		},
		{
			name:    "unsupported type",
			gpuType: "unknown",
			want:    []int{},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := getBoundGPUs(res, tc.gpuType)
			slices.Sort(got)
			if !slices.Equal(got, tc.want) {
				t.Errorf("getBoundGPUs(%q) = %v, want %v", tc.gpuType, got, tc.want)
			}
		})
	}
}
