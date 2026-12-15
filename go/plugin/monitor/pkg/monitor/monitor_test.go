// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package monitor

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PKUHPC/CraneSched/go/plugin/monitor/pkg/cgroup"
	"github.com/PKUHPC/CraneSched/go/plugin/monitor/pkg/config"
	"github.com/PKUHPC/CraneSched/go/plugin/monitor/pkg/gpu"
	"github.com/PKUHPC/CraneSched/go/plugin/monitor/pkg/types"
)

type fakeCgroupReader struct {
	stats types.CgroupStats
	err   error
	calls atomic.Int32
}

func (r *fakeCgroupReader) GetCgroupStats() (types.CgroupStats, error) {
	r.calls.Add(1)
	return r.stats, r.err
}

type trackingGPUDevice struct {
	mgr     *trackingGPUManager
	powerMw uint
	gpuUtil uint
	memUtil uint
	temp    uint
}

func (d *trackingGPUDevice) checkOpen() {
	if d.mgr.closed.Load() {
		d.mgr.postCloseCalls.Add(1)
	}
}

func (d *trackingGPUDevice) GetPowerUsage() (uint, error) {
	d.checkOpen()
	return d.powerMw, nil
}

func (d *trackingGPUDevice) GetTemperature() (uint, error) {
	d.checkOpen()
	return d.temp, nil
}

func (d *trackingGPUDevice) GetUtilization() (uint, uint, error) {
	d.checkOpen()
	return d.gpuUtil, d.memUtil, nil
}

func (d *trackingGPUDevice) GetUUID() (string, error) {
	d.checkOpen()
	return "GPU-test", nil
}

func (d *trackingGPUDevice) GetPciInfo() (string, error) {
	d.checkOpen()
	return "0000:01:00.0", nil
}

type trackingGPUManager struct {
	devices        []*trackingGPUDevice
	initCalls      atomic.Int32
	closeCalls     atomic.Int32
	closed         atomic.Bool
	postCloseCalls atomic.Int32
}

func newTrackingGPUManager(powersMw ...uint) *trackingGPUManager {
	m := &trackingGPUManager{}
	for _, p := range powersMw {
		m.devices = append(m.devices, &trackingGPUDevice{
			mgr:     m,
			powerMw: p,
			gpuUtil: 60,
			memUtil: 40,
			temp:    50,
		})
	}
	return m
}

func (m *trackingGPUManager) Init() error {
	m.initCalls.Add(1)
	return nil
}

func (m *trackingGPUManager) Close() error {
	m.closed.Store(true)
	m.closeCalls.Add(1)
	return nil
}

func (m *trackingGPUManager) GetDeviceCount() (int, error) {
	if m.closed.Load() {
		m.postCloseCalls.Add(1)
	}
	return len(m.devices), nil
}

func (m *trackingGPUManager) GetDevice(index int) (gpu.GPUDevice, error) {
	if m.closed.Load() {
		m.postCloseCalls.Add(1)
	}
	if index < 0 || index >= len(m.devices) {
		return nil, errors.New("invalid index")
	}
	return m.devices[index], nil
}

func TestJobMonitorAllowsPureGPUCollection(t *testing.T) {
	mgr := newTrackingGPUManager(40000, 60000)
	backend := gpu.NewBackendWithFactory(func() gpu.GPUManager { return mgr })
	defer backend.Close()

	cg := &fakeCgroupReader{
		stats: types.CgroupStats{
			CPUStats: types.CPUStats{Utilization: 25, UsageSeconds: 1.5},
		},
	}

	cfg := &config.MonitorConfig{
		SamplePeriod: "5ms",
		GPUType:      "iluvatar",
		Enabled: config.Enabled{
			Job:  true,
			GPU:  true,
			RAPL: false,
			IPMI: false,
		},
	}
	jm := &JobMonitor{
		samplePeriod:    5 * time.Millisecond,
		config:          cfg,
		gpuBackend:      backend,
		newCgroupReader: func(string) (cgroup.CgroupReader, error) { return cg, nil },
		jobs:            make(map[uint32]*Job),
	}

	jm.Start(101, "crane_job_101", ResourceRequest{ReqCPU: 2, ReqGPUs: []int{1}})

	jm.mutex.RLock()
	job := jm.jobs[101]
	jm.mutex.RUnlock()
	if job == nil {
		t.Fatal("pure-GPU job was skipped instead of started")
	}
	if job.gpuReader == nil {
		t.Fatal("expected job.gpuReader to borrow the shared backend")
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		job.dataMu.Lock()
		samples := job.sampleCount
		job.dataMu.Unlock()
		if samples >= 3 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	jm.Stop(101)

	if mgr.initCalls.Load() != 1 {
		t.Errorf("GPUManager.Init() called %d times, want 1 shared init", mgr.initCalls.Load())
	}
	if mgr.closeCalls.Load() != 0 {
		t.Errorf("stopping a job closed the shared GPUManager (%d times)", mgr.closeCalls.Load())
	}

	if job.data.CgroupStats.GPUStats.Utilization != 60 {
		t.Errorf("GPU utilization = %v, want 60", job.data.CgroupStats.GPUStats.Utilization)
	}
	if job.data.CgroupStats.GPUStats.MemoryUtil != 40 {
		t.Errorf("GPU memory utilization = %v, want 40", job.data.CgroupStats.GPUStats.MemoryUtil)
	}
	if job.data.CPUEnergy != 0 {
		t.Errorf("CPUEnergy = %v, want 0 without RAPL/IPMI", job.data.CPUEnergy)
	}
	if job.data.GPUEnergy <= 0 {
		t.Errorf("GPUEnergy = %v, want > 0", job.data.GPUEnergy)
	}
	if job.data.TotalEnergy != job.data.GPUEnergy {
		t.Errorf("TotalEnergy = %v, want GPUEnergy %v", job.data.TotalEnergy, job.data.GPUEnergy)
	}
}

func TestJobMonitorSkipsGPUReaderForCPUOnlyOrDisabledGPU(t *testing.T) {
	cg := &fakeCgroupReader{}

	t.Run("cpu-only job with GPU enabled", func(t *testing.T) {
		cfg := &config.MonitorConfig{
			SamplePeriod: "50ms",
			GPUType:      "iluvatar",
			Enabled:      config.Enabled{Job: true, GPU: true},
		}
		jm := &JobMonitor{
			samplePeriod:    50 * time.Millisecond,
			config:          cfg,
			newCgroupReader: func(string) (cgroup.CgroupReader, error) { return cg, nil },
			jobs:            make(map[uint32]*Job),
		}
		job, err := jm.newJob(201, "cg_201", ResourceRequest{ReqCPU: 4})
		if err != nil {
			t.Fatalf("newJob error: %v", err)
		}
		if job.gpuReader != nil {
			t.Error("expected nil gpuReader for CPU-only job")
		}
	})

	t.Run("GPU disabled", func(t *testing.T) {
		cfg := &config.MonitorConfig{
			SamplePeriod: "50ms",
			GPUType:      "iluvatar",
			Enabled:      config.Enabled{Job: true, RAPL: true, GPU: false},
		}
		jm := &JobMonitor{
			samplePeriod:    50 * time.Millisecond,
			config:          cfg,
			newCgroupReader: func(string) (cgroup.CgroupReader, error) { return cg, nil },
			jobs:            make(map[uint32]*Job),
		}
		job, err := jm.newJob(202, "cg_202", ResourceRequest{ReqCPU: 4, ReqGPUs: []int{0}})
		if err != nil {
			t.Fatalf("newJob error: %v", err)
		}
		if job.gpuReader != nil {
			t.Error("expected nil gpuReader when Enabled.GPU is false")
		}
	})
}

func TestMonitorCloseStopsWorkersBeforeClosingGPUBackend(t *testing.T) {
	mgr := newTrackingGPUManager(50000, 50000)
	backend := gpu.NewBackendWithFactory(func() gpu.GPUManager { return mgr })

	cfg := &config.MonitorConfig{
		SamplePeriod: "2ms",
		GPUType:      "iluvatar",
		Enabled:      config.Enabled{Job: true, GPU: true},
	}
	cg := &fakeCgroupReader{}
	jm := &JobMonitor{
		samplePeriod:    2 * time.Millisecond,
		config:          cfg,
		gpuBackend:      backend,
		newCgroupReader: func(string) (cgroup.CgroupReader, error) { return cg, nil },
		jobs:            make(map[uint32]*Job),
	}
	nm := &NodeMonitor{
		samplePeriod: 2 * time.Millisecond,
		config:       cfg,
		gpuReader:    gpu.NewReaderFromBackend(backend),
		jobMonitor:   jm,
		stopCh:       make(chan struct{}),
	}
	mon := &Monitor{
		NodeMonitor: nm,
		JobMonitor:  jm,
		gpuBackend:  backend,
	}

	nm.Start()
	jm.Start(301, "cg_301", ResourceRequest{ReqCPU: 1, ReqGPUs: []int{0}})
	jm.Start(302, "cg_302", ResourceRequest{ReqCPU: 1, ReqGPUs: []int{1}})

	time.Sleep(20 * time.Millisecond)
	mon.Close()

	if mgr.closeCalls.Load() != 1 {
		t.Errorf("GPUManager.Close() called %d times, want 1", mgr.closeCalls.Load())
	}
	if got := mgr.postCloseCalls.Load(); got != 0 {
		t.Errorf("observed %d GPUManager calls after Close(), want 0", got)
	}

	remaining := 0
	GetSubscriberManagerInstance().subscribers.Range(func(_, _ any) bool {
		remaining++
		return true
	})
	if remaining != 0 {
		t.Errorf("expected 0 remaining subscribers after Monitor.Close(), got %d", remaining)
	}
}

func TestJobSelfStopOnCgroupErrorDoesNotDeadlock(t *testing.T) {
	cg := &fakeCgroupReader{err: errors.New("cgroup vanished")}
	cfg := &config.MonitorConfig{
		SamplePeriod: "2ms",
		Enabled:      config.Enabled{Job: true, GPU: true},
	}
	jm := &JobMonitor{
		samplePeriod:    2 * time.Millisecond,
		config:          cfg,
		newCgroupReader: func(string) (cgroup.CgroupReader, error) { return cg, nil },
		jobs:            make(map[uint32]*Job),
	}

	jm.Start(401, "cg_401", ResourceRequest{ReqCPU: 1})

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && cg.calls.Load() == 0 {
		time.Sleep(2 * time.Millisecond)
	}

	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		defer close(done)
		jm.Stop(401)
	})

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("JobMonitor.Stop deadlocked after cgroup error self-stop")
	}
	wg.Wait()
}
