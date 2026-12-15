// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package monitor

import (
	"errors"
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
	activeReads    atomic.Int32
	closeOverlap   atomic.Int32
	postCloseCalls atomic.Int32
	onGetDevice    func(index int)
}

func (m *fakeGPUManager) Init() error { m.initCalls.Add(1); return nil }
func (m *fakeGPUManager) Close() error {
	if m.activeReads.Load() > 0 {
		m.closeOverlap.Add(1)
	}
	m.closed.Store(true)
	m.closeCalls.Add(1)
	return nil
}
func (m *fakeGPUManager) GetDeviceCount() (int, error) { return len(m.devices), nil }
func (m *fakeGPUManager) GetDevice(index int) (gpu.GPUDevice, error) {
	m.activeReads.Add(1)
	defer m.activeReads.Add(-1)
	if m.closed.Load() {
		m.postCloseCalls.Add(1)
	}
	if m.onGetDevice != nil {
		m.onGetDevice(index)
	}
	if m.closed.Load() {
		m.postCloseCalls.Add(1)
	}
	if index < 0 || index >= len(m.devices) {
		return nil, errors.New("invalid index")
	}
	return m.devices[index], nil
}

func TestMonitorCloseWaitsForInFlightReadsBeforeClosingBackend(t *testing.T) {
	for _, tc := range []struct {
		name            string
		releaseJobFirst bool
	}{
		{name: "node-blocks-close", releaseJobFirst: true},
		{name: "job-blocks-close", releaseJobFirst: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			nodeInFlight := make(chan struct{})
			jobInFlight := make(chan struct{})
			releaseNode := make(chan struct{})
			releaseJob := make(chan struct{})
			var dev0Calls, dev1Calls atomic.Int32

			// NodeMonitor reads devices 0..1 sequentially, while the job only
			// reads bound device 1. Blocking device 0 holds NodeMonitor and
			// guarantees the first device 1 call comes from JobMonitor.
			mgr := &fakeGPUManager{
				devices: []fakeGPUDevice{
					{powerMw: 50000, util: 30, mem: 20, temp: 45},
					{powerMw: 70000, util: 60, mem: 40, temp: 55},
				},
				onGetDevice: func(index int) {
					switch index {
					case 0:
						if dev0Calls.Add(1) == 1 {
							close(nodeInFlight)
							<-releaseNode
						}
					case 1:
						if dev1Calls.Add(1) == 1 {
							close(jobInFlight)
							<-releaseJob
						}
					}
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
			jm.Start(301, "cg_301", ResourceRequest{ReqCPU: 1, ReqGPUs: []int{1}})
			jm.mutex.RLock()
			job := jm.jobs[301]
			jm.mutex.RUnlock()
			waitSignal(t, nodeInFlight, "timed out waiting for in-flight node GPU read")
			waitSignal(t, jobInFlight, "timed out waiting for in-flight job GPU read")

			closeDone := make(chan struct{})
			go func() { mon.Close(); close(closeDone) }()
			waitSignal(t, nm.stopCh, "Monitor.Close() did not signal node monitor stop")
			waitSignal(t, job.ctx.Done(), "Monitor.Close() did not cancel job")

			if tc.releaseJobFirst {
				close(releaseJob)
				waitSignal(t, job.resourceDone, "job did not finish after releasing job read")
			} else {
				close(releaseNode)
				nodeExited := make(chan struct{})
				go func() { nm.wg.Wait(); close(nodeExited) }()
				waitSignal(t, nodeExited, "node monitor did not exit after releasing node read")
			}

			// The remaining in-flight read must keep Monitor.Close() from closing GPUManager.
			select {
			case <-closeDone:
				t.Fatal("Monitor.Close() returned while a read was still in-flight")
			case <-time.After(10 * time.Millisecond):
			}
			if mgr.closeCalls.Load() != 0 {
				t.Fatal("GPUManager.Close() ran while a read was still in-flight")
			}

			if tc.releaseJobFirst {
				close(releaseNode)
			} else {
				close(releaseJob)
			}
			waitSignal(t, closeDone, "Monitor.Close() did not return after releasing remaining read")

			if mgr.closeCalls.Load() != 1 || mgr.closeOverlap.Load() != 0 || mgr.postCloseCalls.Load() != 0 || mgr.activeReads.Load() != 0 {
				t.Errorf("close=%d overlap=%d postClose=%d active=%d, want 1, 0, 0, 0",
					mgr.closeCalls.Load(), mgr.closeOverlap.Load(), mgr.postCloseCalls.Load(), mgr.activeReads.Load())
			}

			nm.Close() // Repeated Close() must stay idempotent.

			GetSubscriberManagerInstance().subscribers.Range(func(k, _ any) bool {
				t.Errorf("lingering subscriber after Monitor.Close(): %v", k)
				return true
			})
		})
	}
}
