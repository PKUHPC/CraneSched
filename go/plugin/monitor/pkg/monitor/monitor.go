// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package monitor

import (
	"fmt"
	"sync"
	"time"

	logrus "github.com/sirupsen/logrus"

	"github.com/PKUHPC/CraneSched/go/plugin/monitor/pkg/config"
	"github.com/PKUHPC/CraneSched/go/plugin/monitor/pkg/gpu"
	"github.com/PKUHPC/CraneSched/go/plugin/monitor/pkg/ipmi"
	"github.com/PKUHPC/CraneSched/go/plugin/monitor/pkg/rapl"
	"github.com/PKUHPC/CraneSched/go/plugin/monitor/pkg/sysload"
)

var log = logrus.WithField("component", "Monitor")

type Monitor struct {
	NodeMonitor *NodeMonitor
	JobMonitor  *JobMonitor
	gpuBackend  *gpu.Backend
	enabled     config.Enabled
}

func NewMonitor(config config.MonitorConfig) (*Monitor, error) {
	duration, err := time.ParseDuration(config.SamplePeriod)
	if err != nil || duration <= 0 {
		return nil, fmt.Errorf("invalid sample period %q: %v", config.SamplePeriod, err)
	}
	if config.Enabled.GPU {
		if _, err := gpu.ValidateGPUType(config.GPUType); err != nil {
			return nil, err
		}
	}

	var raplReader *rapl.RAPLReader
	var ipmiReader *ipmi.IPMIReader
	var gpuBackend *gpu.Backend
	var gpuReader *gpu.Reader
	var sysLoadReader *sysload.SystemLoadReader

	if config.Enabled.RAPL {
		raplReader = rapl.NewRAPLReader()
	}
	if config.Enabled.IPMI {
		ipmiReader = ipmi.NewIPMIReader()
		if ipmiReader == nil {
			config.Enabled.IPMI = false
		}
	}
	if config.Enabled.GPU {
		gpuBackend = gpu.NewBackend(config.GPUType)
		gpuReader = gpu.NewReaderFromBackend(gpuBackend)
	}
	if config.Enabled.System {
		sysLoadReader = sysload.NewSystemLoadReader()
	}

	jobMonitor := &JobMonitor{
		samplePeriod: duration,
		config:       &config,
		gpuBackend:   gpuBackend,
		jobs:         make(map[uint32]*Job),
		mutex:        sync.RWMutex{},
	}

	return &Monitor{
		NodeMonitor: &NodeMonitor{
			samplePeriod:  duration,
			raplReader:    raplReader,
			ipmiReader:    ipmiReader,
			gpuReader:     gpuReader,
			sysLoadReader: sysLoadReader,
			jobMonitor:    jobMonitor,
			stopCh:        make(chan struct{}),
		},
		JobMonitor: jobMonitor,
		gpuBackend: gpuBackend,
		enabled:    config.Enabled,
	}, nil
}

// Enabled returns the effective enabled flags after hardware availability checks.
func (sm *Monitor) Enabled() config.Enabled {
	return sm.enabled
}

func (sm *Monitor) Close() {
	if sm.NodeMonitor != nil {
		sm.NodeMonitor.requestStop()
	}
	if sm.JobMonitor != nil {
		sm.JobMonitor.cancelAll()
	}
	if sm.gpuBackend != nil {
		sm.gpuBackend.Cancel()
	}
	if sm.NodeMonitor != nil {
		sm.NodeMonitor.Close()
	}
	if sm.JobMonitor != nil {
		sm.JobMonitor.Close()
	}
	GetSubscriberManagerInstance().Close()
	if sm.gpuBackend != nil {
		if err := sm.gpuBackend.Close(); err != nil {
			log.Errorf("error closing GPU backend: %v", err)
		}
	}
}
