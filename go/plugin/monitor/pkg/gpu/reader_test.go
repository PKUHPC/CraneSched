// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package gpu

import (
	"errors"
	"math"
	"sync/atomic"
	"testing"
	"time"
)

type stubGPUDevice struct {
	powerMw, temp, gpuUtil, memUtil uint
}

func (d stubGPUDevice) GetPowerUsage() (uint, error)        { return d.powerMw, nil }
func (d stubGPUDevice) GetTemperature() (uint, error)       { return d.temp, nil }
func (d stubGPUDevice) GetUtilization() (uint, uint, error) { return d.gpuUtil, d.memUtil, nil }
func (d stubGPUDevice) GetUUID() (string, error)            { return "GPU-stub", nil }
func (d stubGPUDevice) GetPciInfo() (string, error)         { return "0000:01:00.0", nil }

type stubGPUManager struct {
	initErr     error
	countErr    error
	devices     []stubGPUDevice
	closeCalls  atomic.Int32
	cancelCalls atomic.Int32
	blockInit   chan struct{}
	initEnter   chan struct{}
}

func (m *stubGPUManager) Init() error {
	if m.initEnter != nil {
		close(m.initEnter)
	}
	if m.blockInit != nil {
		<-m.blockInit
	}
	return m.initErr
}

func (m *stubGPUManager) cancelInFlight() {
	m.cancelCalls.Add(1)
	if m.blockInit != nil {
		select {
		case <-m.blockInit:
		default:
			close(m.blockInit)
		}
	}
}

func (m *stubGPUManager) Close() error {
	m.closeCalls.Add(1)
	m.cancelInFlight()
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

func TestBackendSharedReadersAndSingleSnapshot(t *testing.T) {
	fake := &fakeIxsmi{
		samples: map[int]deviceSample{
			0: {uuid: "GPU-0", gpuUtil: 20, memUtil: 10, temp: 40, powerMw: 40000},
			1: {uuid: "GPU-1", gpuUtil: 80, memUtil: 50, temp: 55, powerMw: 100000},
		},
		nodes: 2,
	}
	mgr := newFakeManager(fake)

	// Advance the manager's cache clock past TTL on every check during a single
	// GetMetrics call without shifting reader clocks: snapshotManager must still
	// invoke ixsmi only once across both GPUs.
	mgrClock := fake.now
	autoExpire := false
	mgr.now = func() time.Time {
		if autoExpire {
			mgrClock = mgrClock.Add(ixsmiCacheTTL)
			return mgrClock
		}
		return fake.now
	}

	var created atomic.Int32
	backend := &Backend{
		newManager: func() GPUManager {
			created.Add(1)
			return mgr
		},
		now: func() time.Time { return fake.now },
	}
	nodeReader := NewReaderFromBackend(backend)
	nodeReader.now = func() time.Time { return fake.now }
	jobReader := NewReaderFromBackend(backend)
	jobReader.now = func() time.Time { return fake.now }

	nodeM0 := nodeReader.GetMetrics()
	jobM0 := jobReader.GetBoundGpuMetrics([]int{1})
	if created.Load() != 1 || fake.calls != 1 {
		t.Fatalf("created=%d calls=%d, want 1 and 1", created.Load(), fake.calls)
	}
	if nodeM0.Power != 140 || jobM0.Power != 100 {
		t.Fatalf("initial power = (%.1f, %.1f), want (140, 100)", nodeM0.Power, jobM0.Power)
	}

	// Job polls at t=1s (100W*1s=100J); node polls at t=2s (140W*2s=280J).
	fake.advance(time.Second)
	if m := jobReader.GetBoundGpuMetrics([]int{1}); math.Abs(m.Energy-100) > 1e-6 {
		t.Fatalf("job energy at t=1s = %v, want 100", m.Energy)
	}
	fake.advance(time.Second)
	mgrClock = fake.now
	autoExpire = true
	callsBefore := fake.calls
	nodeM2 := nodeReader.GetMetrics()
	autoExpire = false
	if fake.calls-callsBefore != 1 {
		t.Fatalf("GetMetrics across 2 GPUs invoked ixsmi %d times under TTL expiry, want 1", fake.calls-callsBefore)
	}
	if math.Abs(nodeM2.Energy-280) > 1e-6 {
		t.Fatalf("node energy at t=2s = %v, want 280", nodeM2.Energy)
	}

	// Closing a borrowed reader must leave the shared backend usable.
	if err := jobReader.Close(); err != nil {
		t.Fatalf("borrowed Close() error: %v", err)
	}
	if m := nodeReader.GetMetrics(); m.Power != 140 {
		t.Fatalf("node power after borrowed close = %.1f, want 140", m.Power)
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
	var managers []*stubGPUManager
	backend := &Backend{
		newManager: func() GPUManager {
			var m *stubGPUManager
			switch len(managers) {
			case 0:
				m = &stubGPUManager{initErr: errors.New("driver loading")}
			case 1, 2, 3, 4:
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
		},
		now: func() time.Time { return now },
	}
	nodeReader := NewReaderFromBackend(backend)
	jobReader := NewReaderFromBackend(backend)

	// Verify exponential backoff 5s -> 10s -> 20s -> 40s -> capped at 60s.
	nodeReader.GetMetrics()
	for i, backoff := range []time.Duration{5 * time.Second, 10 * time.Second, 20 * time.Second, 40 * time.Second, 60 * time.Second} {
		now = now.Add(backoff - time.Second)
		jobReader.GetBoundGpuMetrics([]int{1})
		if len(managers) != i+1 {
			t.Fatalf("step %d: retried early before %s (attempts=%d)", i, backoff, len(managers))
		}
		now = now.Add(time.Second)
		nodeReader.GetMetrics()
		if len(managers) != i+2 {
			t.Fatalf("step %d: did not retry after %s (attempts=%d)", i, backoff, len(managers))
		}
	}

	for i := range 5 {
		if managers[i].closeCalls.Load() != 1 {
			t.Errorf("failed manager %d closeCalls = %d, want 1", i, managers[i].closeCalls.Load())
		}
	}
	if nodeReader.GetDeviceCount() != 2 {
		t.Fatalf("deviceCount = %d, want 2 after recovery", nodeReader.GetDeviceCount())
	}
	if jobM := jobReader.GetBoundGpuMetrics([]int{1}); jobM.Power != 70 || jobM.Util != 60 || jobM.MemUtil != 40 {
		t.Fatalf("recovered job metrics = %+v, want power=70 util=60 mem=40", jobM)
	}
	if err := backend.Close(); err != nil {
		t.Fatalf("backend.Close() error: %v", err)
	}
	if managers[5].closeCalls.Load() != 1 {
		t.Errorf("active manager closeCalls = %d, want 1", managers[5].closeCalls.Load())
	}
}

func TestBackendNoRetryWhenDisabled(t *testing.T) {
	now := time.Unix(1000, 0)
	var attempts int
	backend := &Backend{
		newManager:   func() GPUManager { attempts++; return &stubGPUManager{} },
		disableRetry: true,
		now:          func() time.Time { return now },
	}
	r := NewReaderFromBackend(backend)
	r.GetMetrics()
	now = now.Add(10 * time.Minute)
	r.GetMetrics()
	if attempts != 1 {
		t.Fatalf("attempts = %d, want 1 when retry is disabled", attempts)
	}
}

func TestBackendCancelAndCloseUnblockInFlightInit(t *testing.T) {
	now := time.Unix(1000, 0)
	var created atomic.Int32
	mgr := &stubGPUManager{
		blockInit: make(chan struct{}),
		initEnter: make(chan struct{}),
		initErr:   errors.New("cancelled"),
	}
	backend := &Backend{
		newManager: func() GPUManager {
			created.Add(1)
			return mgr
		},
		now: func() time.Time { return now },
	}
	r := NewReaderFromBackend(backend)

	done := make(chan struct{})
	go func() {
		r.GetMetrics()
		close(done)
	}()

	select {
	case <-mgr.initEnter:
	case <-time.After(2 * time.Second):
		t.Fatal("Init did not start")
	}

	// Cancel alone must unblock the in-flight Init before Close is called.
	backend.Cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Backend.Cancel did not unblock in-flight Init")
	}
	if mgr.cancelCalls.Load() == 0 {
		t.Error("expected Cancel to invoke cancelInFlight")
	}

	// After Cancel, even past backoff, no new manager may be created.
	now = now.Add(time.Hour)
	r.GetMetrics()
	if created.Load() != 1 {
		t.Fatalf("created %d managers after Cancel, want 1", created.Load())
	}

	if err := backend.Close(); err != nil {
		t.Fatalf("backend.Close() error: %v", err)
	}
	if mgr.closeCalls.Load() != 1 {
		t.Errorf("mgr.Close() called %d times, want 1", mgr.closeCalls.Load())
	}
}
