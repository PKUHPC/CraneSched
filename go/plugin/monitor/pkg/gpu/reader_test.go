// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package gpu

import (
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type stubGPUDevice struct {
	powerMw uint
	temp    uint
	gpuUtil uint
	memUtil uint
}

func (d stubGPUDevice) GetPowerUsage() (uint, error)        { return d.powerMw, nil }
func (d stubGPUDevice) GetTemperature() (uint, error)       { return d.temp, nil }
func (d stubGPUDevice) GetUtilization() (uint, uint, error) { return d.gpuUtil, d.memUtil, nil }
func (d stubGPUDevice) GetUUID() (string, error)            { return "GPU-stub", nil }
func (d stubGPUDevice) GetPciInfo() (string, error)         { return "0000:01:00.0", nil }

type stubGPUManager struct {
	initErr    error
	countErr   error
	devices    []stubGPUDevice
	initCalls  atomic.Int32
	closeCalls atomic.Int32
	blockInit  chan struct{}
	initEnter  chan struct{}
}

func (m *stubGPUManager) Init() error {
	m.initCalls.Add(1)
	if m.initEnter != nil {
		close(m.initEnter)
	}
	if m.blockInit != nil {
		<-m.blockInit
	}
	return m.initErr
}

func (m *stubGPUManager) Close() error {
	m.closeCalls.Add(1)
	if m.blockInit != nil {
		select {
		case <-m.blockInit:
		default:
			close(m.blockInit)
		}
	}
	return nil
}

func (m *stubGPUManager) GetDeviceCount() (int, error) {
	if m.countErr != nil {
		return 0, m.countErr
	}
	return len(m.devices), nil
}

func (m *stubGPUManager) GetDevice(index int) (GPUDevice, error) {
	if index < 0 || index >= len(m.devices) {
		return nil, errors.New("out of range")
	}
	return m.devices[index], nil
}

func TestBackendSharedAcrossReadersPreservesIndependentEnergy(t *testing.T) {
	fake := &fakeIxsmi{
		samples: map[int]iluvatarSample{
			0: {uuid: "GPU-0", gpuUtil: 20, memUtil: 10, temp: 40, powerMw: 40000},
			1: {uuid: "GPU-1", gpuUtil: 80, memUtil: 50, temp: 55, powerMw: 100000},
		},
		nodes: 2,
	}
	mgr := newFakeManager(fake)

	var created atomic.Int32
	backend := newBackendWithFactory(func() GPUManager {
		created.Add(1)
		return mgr
	}, false)
	backend.now = func() time.Time { return fake.now }

	nodeReader := NewReaderFromBackend(backend)
	nodeReader.now = func() time.Time { return fake.now }
	jobReader := NewReaderFromBackend(backend)
	jobReader.now = func() time.Time { return fake.now }

	// First poll at t=0 initializes backend once and seeds each reader's baseline.
	nodeM0 := nodeReader.GetMetrics()
	jobM0 := jobReader.GetBoundGpuMetrics([]int{1})
	if created.Load() != 1 {
		t.Fatalf("manager created %d times, want 1", created.Load())
	}
	if fake.calls != 1 {
		t.Fatalf("ixsmi invoked %d times within TTL across node+job readers, want 1", fake.calls)
	}
	if nodeM0.Power != 140 || jobM0.Power != 100 {
		t.Fatalf("initial power = (node %.1f, job %.1f), want (140, 100)", nodeM0.Power, jobM0.Power)
	}

	// Job polls at t=1s while node does not; job integrates 100W * 1s = 100J.
	fake.advance(1 * time.Second)
	jobM1 := jobReader.GetBoundGpuMetrics([]int{1})
	if math.Abs(jobM1.Energy-100) > 1e-6 {
		t.Fatalf("job energy at t=1s = %v, want 100", jobM1.Energy)
	}

	// Node polls at t=2s; its integration must cover the full 2s (140W * 2s = 280J),
	// unaffected by jobReader's intermediate t=1s poll.
	fake.advance(1 * time.Second)
	nodeM2 := nodeReader.GetMetrics()
	if math.Abs(nodeM2.Energy-280) > 1e-6 {
		t.Fatalf("node energy at t=2s = %v, want 280", nodeM2.Energy)
	}

	// Closing a borrowed reader must not close the shared backend.
	if err := jobReader.Close(); err != nil {
		t.Fatalf("borrowed reader Close() error: %v", err)
	}
	if m := nodeReader.GetMetrics(); m.Power != 140 {
		t.Fatalf("node metrics after borrowed reader close = %+v, want power 140", m)
	}

	if err := backend.Close(); err != nil {
		t.Fatalf("backend.Close() error: %v", err)
	}
	if m := nodeReader.GetMetrics(); m.Power != 0 {
		t.Fatalf("expected empty metrics after backend.Close(), got %+v", m)
	}
}

func TestBackendRetriesInitWithBackoffAndRecovers(t *testing.T) {
	now := time.Unix(1000, 0)
	var attempt int
	var managers []*stubGPUManager

	backend := newBackendWithFactory(func() GPUManager {
		attempt++
		var m *stubGPUManager
		switch attempt {
		case 1:
			m = &stubGPUManager{initErr: errors.New("driver loading")}
		case 2:
			m = &stubGPUManager{countErr: errors.New("no devices yet")}
		default:
			m = &stubGPUManager{
				devices: []stubGPUDevice{
					{powerMw: 50000, temp: 45, gpuUtil: 30, memUtil: 20},
					{powerMw: 70000, temp: 50, gpuUtil: 60, memUtil: 40},
				},
			}
		}
		managers = append(managers, m)
		return m
	}, false)
	backend.now = func() time.Time { return now }

	nodeReader := NewReaderFromBackend(backend)
	jobReader := NewReaderFromBackend(backend)

	// Attempt 1 fails immediately; subsequent call within 5s backoff does not retry.
	if m := nodeReader.GetMetrics(); m.Power != 0 {
		t.Fatalf("expected empty metrics on init failure, got %+v", m)
	}
	now = now.Add(4 * time.Second)
	if m := jobReader.GetBoundGpuMetrics([]int{1}); m.Power != 0 {
		t.Fatalf("expected empty metrics during backoff, got %+v", m)
	}
	if attempt != 1 {
		t.Fatalf("attempt = %d, want 1 during initial backoff", attempt)
	}
	if managers[0].closeCalls.Load() != 1 {
		t.Errorf("failed manager 0 closeCalls = %d, want 1", managers[0].closeCalls.Load())
	}

	// After 5s, attempt 2 runs with a fresh manager and fails GetDeviceCount; backoff doubles to 10s.
	now = now.Add(1 * time.Second)
	nodeReader.GetMetrics()
	if attempt != 2 {
		t.Fatalf("attempt = %d, want 2 after 5s backoff", attempt)
	}
	if managers[1].closeCalls.Load() != 1 {
		t.Errorf("failed manager 1 closeCalls = %d, want 1", managers[1].closeCalls.Load())
	}

	now = now.Add(9 * time.Second)
	nodeReader.GetMetrics()
	if attempt != 2 {
		t.Fatalf("attempt = %d, want still 2 before 10s doubled backoff", attempt)
	}

	// After 10s, attempt 3 succeeds and both node and borrowed job readers see the devices.
	now = now.Add(1 * time.Second)
	nodeM := nodeReader.GetMetrics()
	if attempt != 3 {
		t.Fatalf("attempt = %d, want 3 on recovery", attempt)
	}
	if nodeM.Power != 120 || nodeM.Util != 45 || nodeReader.GetDeviceCount() != 2 {
		t.Fatalf("recovered node metrics = %+v (count=%d), want power=120 util=45 count=2", nodeM, nodeReader.GetDeviceCount())
	}

	jobM := jobReader.GetBoundGpuMetrics([]int{1})
	if jobM.Power != 70 || jobM.Util != 60 || jobM.MemUtil != 40 {
		t.Fatalf("recovered job metrics = %+v, want power=70 util=60 mem=40", jobM)
	}

	if err := backend.Close(); err != nil {
		t.Fatalf("backend.Close() error: %v", err)
	}
	if managers[2].closeCalls.Load() != 1 {
		t.Errorf("active manager closeCalls = %d, want 1", managers[2].closeCalls.Load())
	}
}

func TestBackendNoRetryWhenDisabled(t *testing.T) {
	now := time.Unix(1000, 0)
	var attempts int
	backend := newBackendWithFactory(func() GPUManager {
		attempts++
		return &stubGPUManager{} // 0 devices, like !with_nvml stub
	}, true)
	backend.now = func() time.Time { return now }

	r := NewReaderFromBackend(backend)
	r.GetMetrics()
	now = now.Add(10 * time.Minute)
	r.GetMetrics()

	if attempts != 1 {
		t.Fatalf("attempts = %d, want 1 when retry is disabled", attempts)
	}
}

func TestBackendCloseUnblocksInFlightInit(t *testing.T) {
	mgr := &stubGPUManager{
		blockInit: make(chan struct{}),
		initEnter: make(chan struct{}),
		initErr:   errors.New("cancelled"),
	}
	backend := newBackendWithFactory(func() GPUManager { return mgr }, false)
	r := NewReaderFromBackend(backend)

	var wg sync.WaitGroup
	wg.Go(func() {
		r.GetMetrics()
	})

	<-mgr.initEnter
	if err := backend.Close(); err != nil {
		t.Fatalf("backend.Close() error: %v", err)
	}
	wg.Wait()

	if mgr.closeCalls.Load() != 1 {
		t.Errorf("mgr.Close() called %d times, want 1", mgr.closeCalls.Load())
	}
}
