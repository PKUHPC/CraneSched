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

	"github.com/PKUHPC/CraneSched/go/plugin/monitor/pkg/config"
	"github.com/PKUHPC/CraneSched/go/plugin/monitor/pkg/gpu"
	"github.com/PKUHPC/CraneSched/go/plugin/monitor/pkg/types"
)

func waitSignal(t *testing.T, ch <-chan struct{}, msg string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatal(msg)
	}
}

type fakeCgroupReader struct {
	stats  types.CgroupStats
	err    error
	onRead func()
}

func (r *fakeCgroupReader) GetCgroupStats() (types.CgroupStats, error) {
	if r.onRead != nil {
		r.onRead()
	}
	return r.stats, r.err
}

type fakeGPUDevice struct {
	powerMw, util, mem, temp uint
}

func (d fakeGPUDevice) GetPowerUsage() (uint, error)        { return d.powerMw, nil }
func (d fakeGPUDevice) GetTemperature() (uint, error)       { return d.temp, nil }
func (d fakeGPUDevice) GetUtilization() (uint, uint, error) { return d.util, d.mem, nil }
func (d fakeGPUDevice) GetUUID() (string, error)            { return "GPU-test", nil }
func (d fakeGPUDevice) GetPciInfo() (string, error)         { return "0000:01:00.0", nil }

type fakeGPUManager struct {
	devices        []fakeGPUDevice
	initCalls      atomic.Int32
	closeCalls     atomic.Int32
	closed         atomic.Bool
	postCloseCalls atomic.Int32
	onGetDevice    func()
}

func (m *fakeGPUManager) Init() error { m.initCalls.Add(1); return nil }
func (m *fakeGPUManager) Close() error {
	m.closed.Store(true)
	m.closeCalls.Add(1)
	return nil
}
func (m *fakeGPUManager) GetDeviceCount() (int, error) { return len(m.devices), nil }
func (m *fakeGPUManager) GetDevice(index int) (gpu.GPUDevice, error) {
	if m.closed.Load() {
		m.postCloseCalls.Add(1)
	}
	if m.onGetDevice != nil {
		m.onGetDevice()
	}
	if index < 0 || index >= len(m.devices) {
		return nil, errors.New("invalid index")
	}
	return m.devices[index], nil
}

func TestMonitorCloseWaitsForInFlightReadsBeforeClosingBackend(t *testing.T) {
	inFlight := make(chan struct{})
	release := make(chan struct{})
	var enteredOnce sync.Once

	mgr := &fakeGPUManager{
		devices: []fakeGPUDevice{{powerMw: 50000, util: 30, mem: 20, temp: 45}},
		onGetDevice: func() {
			enteredOnce.Do(func() { close(inFlight) })
			<-release
		},
	}
	backend := gpu.NewBackendWithFactory(func() gpu.GPUManager { return mgr })

	cfg := &config.MonitorConfig{SamplePeriod: "2ms", GPUType: "iluvatar", Enabled: config.Enabled{Job: true, GPU: true}}
	jm := newTestJobMonitor(cfg, backend, &fakeCgroupReader{})
	nm := &NodeMonitor{
		samplePeriod: 2 * time.Millisecond,
		config:       cfg,
		gpuReader:    gpu.NewReaderFromBackend(backend),
		jobMonitor:   jm,
		stopCh:       make(chan struct{}),
	}
	mon := &Monitor{NodeMonitor: nm, JobMonitor: jm, gpuBackend: backend}

	nm.Start()
	jm.Start(301, "cg_301", ResourceRequest{ReqCPU: 1, ReqGPUs: []int{0}})
	waitSignal(t, inFlight, "timed out waiting for in-flight GPU read")

	closeDone := make(chan struct{})
	go func() { mon.Close(); close(closeDone) }()

	// While a GPU read is still in-flight, Monitor.Close() must wait before closing GPUManager.
	select {
	case <-closeDone:
		t.Fatal("Monitor.Close() returned while a read was still in-flight")
	case <-time.After(10 * time.Millisecond):
	}
	if mgr.closeCalls.Load() != 0 {
		t.Fatal("GPUManager.Close() ran while a read was still in-flight")
	}
	close(release)
	waitSignal(t, closeDone, "Monitor.Close() did not return after releasing in-flight read")

	nm.Close() // Repeated Close() must stay idempotent.

	if mgr.closeCalls.Load() != 1 || mgr.postCloseCalls.Load() != 0 {
		t.Errorf("close=%d postCloseCalls=%d, want 1 and 0", mgr.closeCalls.Load(), mgr.postCloseCalls.Load())
	}
	GetSubscriberManagerInstance().subscribers.Range(func(k, _ any) bool {
		t.Errorf("lingering subscriber after Monitor.Close(): %v", k)
		return true
	})
}
