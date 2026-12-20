//go:build !with_nvml

// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package main

import (
	"strings"
	"testing"

	"github.com/PKUHPC/CraneSched/go/plugin/monitor/pkg/config"
	"github.com/PKUHPC/CraneSched/go/plugin/monitor/pkg/db"
)

func TestEnsureInitializedFailsFastOnNVIDIAWithoutNVML(t *testing.T) {
	for _, gpuType := range []string{"nvidia", ""} {
		t.Run("gpuType="+gpuType, func(t *testing.T) {
			defer func() {
				if globalMonitor.monitor != nil {
					globalMonitor.monitor.Close()
				}
				globalMonitor = GlobalMonitor{}
			}()

			globalMonitor = GlobalMonitor{
				config: &config.Config{
					Monitor: config.MonitorConfig{
						SamplePeriod: "5s",
						GPUType:      gpuType,
						Enabled:      config.Enabled{GPU: true, System: true},
					},
				},
			}
			err := (MonitorPlugin{}).ensureInitialized()
			if err == nil {
				t.Fatalf("ensureInitialized(GPUType=%q, GPU=true) without NVML = nil, want error", gpuType)
			}
			if !strings.Contains(err.Error(), "NVML") {
				t.Errorf("error = %q, want NVML guidance", err.Error())
			}
			if globalMonitor.monitor != nil {
				t.Error("globalMonitor.monitor should remain nil on startup failure")
			}
			if db.GetInstance() != nil {
				t.Error("db should not be initialized after monitor startup failure")
			}
		})
	}
}
