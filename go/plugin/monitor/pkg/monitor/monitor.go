// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package monitor

import (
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
}

func NewMonitor(config config.MonitorConfig) *Monitor {
	duration, err := time.ParseDuration(config.SamplePeriod)
	if err != nil {
		log.Errorf("invalid sample period: %v", err)
		return nil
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
			config:        &config,
			raplReader:    raplReader,
			ipmiReader:    ipmiReader,
			gpuReader:     gpuReader,
			sysLoadReader: sysLoadReader,
			jobMonitor:    jobMonitor,
			stopCh:        make(chan struct{}),
		},
		JobMonitor: jobMonitor,
		gpuBackend: gpuBackend,
	}
}

func (sm *Monitor) Close() {
	if sm.gpuBackend != nil {
		sm.gpuBackend.Cancel()
	}
	if sm.NodeMonitor != nil {
		sm.NodeMonitor.requestStop()
	}
	if sm.JobMonitor != nil {
		sm.JobMonitor.cancelAll()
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
