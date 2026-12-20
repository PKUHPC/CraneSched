// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"

	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"github.com/PKUHPC/CraneSched/go/plugin/monitor/pkg/config"
	"github.com/PKUHPC/CraneSched/go/plugin/monitor/pkg/db"
	"github.com/PKUHPC/CraneSched/go/plugin/monitor/pkg/ipmi"
	"github.com/PKUHPC/CraneSched/go/plugin/monitor/pkg/types"
)

func TestGetBoundGPUs(t *testing.T) {
	res := &protos.DedicatedResourceInNode{
		NameTypeMap: map[string]*protos.DeviceTypeSlotsMap{
			"gpu": {TypeSlotsMap: map[string]*protos.Slots{
				"v100": {Slots: []string{
					"/dev/iluvatar0", "/dev/iluvatar0", "/dev/iluvatar127", "/dev/iluvatar128",
					"/dev/iluvatar0_ctl", "/tmp/dev/iluvatar2",
					"/dev/nvidia0", "/dev/nvidia0", "/dev/nvidia3", "/dev/nvidia128", "/dev/nvidia1_ctl",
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
		{"", []int{0, 3}},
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

func TestEnsureInitializedPropagatesEffectiveEnabledToInfluxDB(t *testing.T) {
	// Run each scenario in a fresh subprocess because pkg/db.InitDB uses a
	// package-level sync.Once singleton.
	for _, mode := range []string{"fallback", "onlyipmi", "iluvatar_gpu"} {
		t.Run(mode, func(t *testing.T) {
			if mode == "fallback" || mode == "onlyipmi" {
				if r := ipmi.NewIPMIReader(); r != nil {
					_ = r.Close()
					t.Skip("host provides real IPMI device")
				}
			}
			cmd := exec.Command(os.Args[0], "-test.run=^TestEnsureInitializedSubprocess$")
			cmd.Env = append(os.Environ(), "MONITOR_TEST_MODE="+mode)
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("subprocess %s failed: %v\n%s", mode, err, out)
			}
		})
	}
}

func TestEnsureInitializedFailsFastOnUnsupportedGPUType(t *testing.T) {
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
				GPUType:      "bad-vendor",
				Enabled:      config.Enabled{GPU: true, System: true},
			},
		},
	}
	err := (MonitorPlugin{}).ensureInitialized()
	if err == nil {
		t.Fatal("ensureInitialized(bad-vendor, GPU=true) = nil, want error")
	}
	if globalMonitor.monitor != nil {
		t.Error("globalMonitor.monitor should remain nil on startup failure")
	}
	if db.GetInstance() != nil {
		t.Error("db should not be initialized after monitor startup failure")
	}
}

func TestEnsureInitializedSubprocess(t *testing.T) {
	mode := os.Getenv("MONITOR_TEST_MODE")
	if mode == "" {
		return
	}

	var writes []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/ping":
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/api/v2/orgs":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"orgs":[{"id":"1","name":"test-org"}]}`))
		case r.URL.Path == "/api/v2/buckets":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"buckets":[{"id":"1","name":"b"}]}`))
		case r.URL.Path == "/api/v2/write":
			b, _ := io.ReadAll(r.Body)
			writes = append(writes, string(b))
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	cfg := &config.Config{
		Monitor: config.MonitorConfig{
			SamplePeriod: "5s",
			GPUType:      "nvidia",
		},
		DB: config.DBConfig{
			Type: "influxdb",
			InfluxDB: &config.InfluxDBConfig{
				URL:                 srv.URL,
				Token:               "test-token-1234567890",
				Org:                 "test-org",
				NodeBucket:          "node-bucket",
				JobBucket:           "job-bucket",
				ClusterBucket:       "cluster-bucket",
				EventMeasurement:    "NodeEvents",
				ResourceMeasurement: "ResourceUsage",
			},
		},
	}

	switch mode {
	case "fallback":
		cfg.Monitor.Enabled = config.Enabled{IPMI: true, RAPL: true, System: true}
	case "onlyipmi":
		cfg.Monitor.Enabled = config.Enabled{IPMI: true, System: true}
	case "iluvatar_gpu":
		cfg.Monitor.GPUType = "iluvatar"
		cfg.Monitor.Enabled = config.Enabled{GPU: true, System: true}
	default:
		t.Fatalf("unknown mode %q", mode)
	}

	globalMonitor = GlobalMonitor{config: cfg}
	p := MonitorPlugin{}
	if err := p.ensureInitialized(); err != nil {
		t.Fatalf("ensureInitialized(%s) error: %v", mode, err)
	}
	defer func() {
		if globalMonitor.monitor != nil {
			globalMonitor.monitor.Close()
		}
		if db.GetInstance() != nil {
			_ = db.GetInstance().Close()
		}
	}()

	err := db.GetInstance().SaveNodeEnergy(&types.NodeData{
		NodeID:     "n1",
		SystemLoad: types.SystemLoadMetrics{CPUUtil: 37},
		RAPL:       types.RAPLMetrics{Package: 42.5},
		GPU:        types.GPUMetrics{Energy: 12.5},
		JobMetrics: &types.JobMetrics{},
	})
	if err != nil {
		t.Fatalf("SaveNodeEnergy(%s) error: %v", mode, err)
	}
	if len(writes) != 1 {
		t.Fatalf("writes(%s) = %d, want 1", mode, len(writes))
	}
	payload := writes[0]

	switch mode {
	case "fallback":
		if !strings.Contains(payload, "energy_source=rapl") || !strings.Contains(payload, "total_energy_j=42.5") {
			t.Errorf("fallback payload = %s, want energy_source=rapl and total_energy_j=42.5", payload)
		}
	case "onlyipmi":
		if !strings.Contains(payload, "cpu_utilization=37") {
			t.Errorf("onlyipmi payload missing cpu_utilization=37: %s", payload)
		}
		if strings.Contains(payload, "energy_source=") || strings.Contains(payload, "total_energy_j=") {
			t.Errorf("onlyipmi payload must omit energy source/total: %s", payload)
		}
	case "iluvatar_gpu":
		if !globalMonitor.monitor.Enabled().GPU {
			t.Error("expected effective Enabled.GPU=true for iluvatar")
		}
		if !strings.Contains(payload, "energy_source=gpu") || !strings.Contains(payload, "total_energy_j=12.5") || !strings.Contains(payload, "cpu_utilization=37") {
			t.Errorf("iluvatar_gpu payload = %s, want energy_source=gpu, total_energy_j=12.5, and cpu_utilization=37", payload)
		}
	}
}
