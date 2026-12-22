//go:build !with_nvml

// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package monitor

import (
	"strings"
	"testing"

	"github.com/PKUHPC/CraneSched/go/plugin/monitor/pkg/config"
)

func TestNewMonitorRejectsNVIDIAWithoutNVML(t *testing.T) {
	for _, gpuType := range []string{"nvidia", "NVIDIA", ""} {
		mon, err := NewMonitor(config.MonitorConfig{
			SamplePeriod: "5s",
			GPUType:      gpuType,
			Enabled:      config.Enabled{GPU: true, Job: true},
		})
		if err == nil || mon != nil {
			if mon != nil {
				mon.Close()
			}
			t.Fatalf("NewMonitor(GPUType=%q, GPU=true) without NVML = (%v, %v), want (nil, error)", gpuType, mon, err)
		}
		if !strings.Contains(err.Error(), "NVML") {
			t.Errorf("NewMonitor(GPUType=%q) error = %q, want NVML guidance", gpuType, err.Error())
		}

		monDisabled, err := NewMonitor(config.MonitorConfig{
			SamplePeriod: "5s",
			GPUType:      gpuType,
			Enabled:      config.Enabled{GPU: false, System: true},
		})
		if err != nil || monDisabled == nil {
			t.Fatalf("NewMonitor(GPUType=%q, GPU=false) without NVML = (%v, %v), want non-nil monitor", gpuType, monDisabled, err)
		}
		monDisabled.Close()
	}
}
