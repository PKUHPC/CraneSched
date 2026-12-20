// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package monitor

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/PKUHPC/CraneSched/go/plugin/monitor/pkg/cgroup"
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
	failGetDevice  func() bool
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
	if m.failGetDevice != nil && m.failGetDevice() {
		return nil, errors.New("simulated GPU query failure")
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
			synctest.Test(t, func(t *testing.T) {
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
				<-nodeInFlight
				<-jobInFlight

				closeDone := make(chan struct{})
				go func() { mon.Close(); close(closeDone) }()
				<-nm.stopCh
				<-job.ctx.Done()

				if tc.releaseJobFirst {
					close(releaseJob)
					<-job.resourceDone
				} else {
					close(releaseNode)
					nm.wg.Wait()
				}

				// The remaining in-flight read must keep Monitor.Close() from closing GPUManager.
				synctest.Wait()
				select {
				case <-closeDone:
					t.Fatal("Monitor.Close() returned while a read was still in-flight")
				default:
				}
				if mgr.closeCalls.Load() != 0 {
					t.Fatal("GPUManager.Close() ran while a read was still in-flight")
				}

				if tc.releaseJobFirst {
					close(releaseNode)
				} else {
					close(releaseJob)
				}
				<-closeDone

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
		})
	}
}

func TestNodeMonitorStartIdempotentAndDropsCancelledSample(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		readEntered := make(chan struct{})
		releaseRead := make(chan struct{})
		var reads atomic.Int32
		mgr := &fakeGPUManager{
			devices: []fakeGPUDevice{{powerMw: 50000, util: 30, mem: 20, temp: 45}},
			onGetDevice: func(int) {
				if reads.Add(1) == 1 {
					close(readEntered)
					<-releaseRead
				}
			},
		}
		backend := gpu.NewBackendWithFactory(func() gpu.GPUManager { return mgr })
		defer backend.Close()

		sub := &NodeDataSubscriber{Ch: make(chan *types.NodeData, 4), StartTime: time.Now().Add(-time.Second)}
		GetSubscriberManagerInstance().AddSubscriber(901, sub)
		defer GetSubscriberManagerInstance().DeleteSubscriberIfMatch(901, sub)

		nm := &NodeMonitor{
			samplePeriod: 5 * time.Millisecond,
			gpuReader:    gpu.NewReaderFromBackend(backend),
			stopCh:       make(chan struct{}),
		}

		// Concurrent Start calls must spawn only one collection goroutine.
		var wg sync.WaitGroup
		wg.Go(func() { nm.Start() })
		wg.Go(func() { nm.Start() })
		wg.Wait()

		<-readEntered
		closeDone := make(chan struct{})
		go func() { nm.Close(); close(closeDone) }()
		<-nm.stopCh
		close(releaseRead)
		<-closeDone

		if reads.Load() != 1 {
			t.Errorf("reads = %d, want 1 (Start must be idempotent)", reads.Load())
		}
		select {
		case data := <-sub.Ch:
			t.Errorf("unexpected broadcast after stopCh closed during collection: %+v", data)
		default:
		}

		// Start after Close must remain a safe no-op.
		nm.Start()
		synctest.Wait()
		if reads.Load() != 1 {
			t.Errorf("Start after Close triggered extra reads: %d", reads.Load())
		}
	})
}

func TestMonitorCloseStopsNodeBeforeCancellingGPU(t *testing.T) {
	dir := t.TempDir()
	stateFile := filepath.Join(dir, "initialized")
	startedFIFO := filepath.Join(dir, "started.fifo")
	if err := syscall.Mkfifo(startedFIFO, 0600); err != nil {
		t.Fatalf("mkfifo: %v", err)
	}

	script := "#!/bin/sh\n" +
		"if [ ! -f \"" + stateFile + "\" ]; then\n" +
		"  : > \"" + stateFile + "\"\n" +
		"  echo '0, GPU-0, 0000:01:00.0, 30, 20, 45, 50'\n" +
		"  exit 0\n" +
		"fi\n" +
		"printf ok > \"" + startedFIFO + "\"\n" +
		"exec sleep 30\n"
	ixsmiPath := filepath.Join(dir, "ixsmi")
	if err := os.WriteFile(ixsmiPath, []byte(script), 0755); err != nil {
		t.Fatalf("write fake ixsmi: %v", err)
	}
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))

	backend := gpu.NewBackend("iluvatar")
	if backend.DeviceCount() < 1 {
		_ = backend.Close()
		t.Fatalf("DeviceCount = %d, want >= 1", backend.DeviceCount())
	}

	sub := &NodeDataSubscriber{Ch: make(chan *types.NodeData, 4), StartTime: time.Now().Add(-time.Second)}
	GetSubscriberManagerInstance().AddSubscriber(902, sub)
	defer GetSubscriberManagerInstance().DeleteSubscriberIfMatch(902, sub)

	// SamplePeriod > 500ms cache TTL so the first node tick invokes the 2nd ixsmi call.
	nm := &NodeMonitor{
		samplePeriod: 550 * time.Millisecond,
		gpuReader:    gpu.NewReaderFromBackend(backend),
		stopCh:       make(chan struct{}),
	}
	mon := &Monitor{NodeMonitor: nm, gpuBackend: backend}

	entered := make(chan struct{})
	go func() {
		f, err := os.Open(startedFIFO)
		if err == nil {
			buf := make([]byte, 8)
			_, _ = f.Read(buf)
			_ = f.Close()
		}
		close(entered)
	}()

	nm.Start()
	waitSignal(t, entered, "timed out waiting for node monitor to invoke 2nd ixsmi")

	// Hold nm.mu briefly while starting Monitor.Close: if Close wrongly
	// cancelled GPU before calling nm.requestStop(), the killed ixsmi process
	// unwinds and broadcasts a zero-GPU sample while stopCh is still open.
	nm.mu.Lock()
	closeDone := make(chan struct{})
	go func() { mon.Close(); close(closeDone) }()

	select {
	case data := <-sub.Ch:
		nm.mu.Unlock()
		waitSignal(t, closeDone, "Monitor.Close did not finish after unexpected broadcast")
		t.Fatalf("unexpected broadcast of cancelled shutdown sample: %+v", data)
	case <-time.After(300 * time.Millisecond):
		nm.mu.Unlock()
	}
	waitSignal(t, closeDone, "Monitor.Close did not abort hung ixsmi promptly")

	select {
	case data := <-sub.Ch:
		t.Fatalf("unexpected broadcast of cancelled shutdown sample: %+v", data)
	default:
	}
}

func TestNewMonitorGPUValidationAndJobSkip(t *testing.T) {
	if mon, err := NewMonitor(config.MonitorConfig{
		SamplePeriod: "5s",
		GPUType:      "bad-vendor",
		Enabled:      config.Enabled{GPU: true, System: true},
	}); err == nil || mon != nil {
		if mon != nil {
			mon.Close()
		}
		t.Fatalf("NewMonitor(unsupported GPU enabled) = (%v, %v), want (nil, error)", mon, err)
	}

	monDisabled, err := NewMonitor(config.MonitorConfig{
		SamplePeriod: "5s",
		GPUType:      "bad-vendor",
		Enabled:      config.Enabled{GPU: false, System: true, Job: true},
	})
	if err != nil || monDisabled == nil {
		t.Fatalf("NewMonitor(GPU disabled) = (%v, %v), want non-nil monitor", monDisabled, err)
	}
	defer monDisabled.Close()
	if monDisabled.Enabled().GPU {
		t.Error("expected effective Enabled.GPU=false when GPU is disabled")
	}

	var cgroupCreates atomic.Int32
	var saves atomic.Int32
	monDisabled.JobMonitor.newCgroupReader = func(string) (cgroup.CgroupReader, error) {
		cgroupCreates.Add(1)
		return &fakeCgroupReader{}, nil
	}
	monDisabled.JobMonitor.saveJobEnergy = func(*types.JobData) error {
		saves.Add(1)
		return nil
	}
	monDisabled.JobMonitor.Start(777, "cg_777", ResourceRequest{ReqCPU: 1, ReqGPUs: []int{0}})
	if cgroupCreates.Load() != 0 {
		t.Errorf("newCgroupReader called %d times with no energy sources enabled, want 0", cgroupCreates.Load())
	}
	if got := monDisabled.JobMonitor.GetJobMetrics().JobCount; got != 0 {
		t.Errorf("JobCount with no energy sources enabled = %d, want 0", got)
	}
	if saves.Load() != 0 {
		t.Errorf("saveJobEnergy called %d times, want 0", saves.Load())
	}

	monIluvatar, err := NewMonitor(config.MonitorConfig{
		SamplePeriod: "5s",
		GPUType:      "iluvatar",
		Enabled:      config.Enabled{GPU: true, System: true},
	})
	if err != nil || monIluvatar == nil {
		t.Fatalf("NewMonitor(iluvatar enabled) = (%v, %v), want non-nil monitor", monIluvatar, err)
	}
	defer monIluvatar.Close()
	if !monIluvatar.Enabled().GPU {
		t.Error("expected effective Enabled.GPU=true for iluvatar")
	}
}
