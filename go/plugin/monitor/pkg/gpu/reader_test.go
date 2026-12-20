// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package gpu

import (
	"errors"
	"math"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/PKUHPC/CraneSched/go/plugin/monitor/pkg/types"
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
	mu          sync.Mutex
	initErr     error
	countErr    error
	closeErr    error
	devices     []stubGPUDevice
	initCalls   atomic.Int32
	countCalls  atomic.Int32
	closeCalls  atomic.Int32
	cancelCalls atomic.Int32
	blockInit   chan struct{}
	initEnter   chan struct{}
	blockClose  chan struct{}
	closeEnter  chan struct{}
	onGetDevice func()
}

func (m *stubGPUManager) Init() error {
	m.initCalls.Add(1)
	if m.initEnter != nil {
		select {
		case <-m.initEnter:
		default:
			close(m.initEnter)
		}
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
	if m.closeEnter != nil {
		select {
		case <-m.closeEnter:
		default:
			close(m.closeEnter)
		}
	}
	if m.blockClose != nil {
		<-m.blockClose
	}
	return m.closeErr
}

func (m *stubGPUManager) GetDeviceCount() (int, error) {
	m.countCalls.Add(1)
	if m.countErr != nil {
		return 0, m.countErr
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.devices), nil
}

func (m *stubGPUManager) GetDevice(index int) (GPUDevice, error) {
	if m.onGetDevice != nil {
		m.onGetDevice()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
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

	// Advance the manager's cache clock past TTL on every check after the single
	// refresh during GetMetrics: snapshotManager must invoke ixsmi only once
	// across both GPUs while keeping sampledAt aligned with fake.now.
	mgrClock := fake.now
	autoExpire := false
	expireChecks := 0
	mgr.now = func() time.Time {
		if autoExpire {
			expireChecks++
			if expireChecks <= 3 {
				return fake.now
			}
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
	expireChecks = 0
	autoExpire = true
	callsBefore := fake.calls
	nodeM2 := nodeReader.GetMetrics()
	autoExpire = false
	if fake.calls-callsBefore != 1 {
		t.Fatalf("GetMetrics across 2 GPUs invoked ixsmi %d times under TTL expiry, want 1", fake.calls-callsBefore)
	}
	if nodeM2 == nil || math.Abs(nodeM2.Energy-280) > 1e-6 {
		t.Fatalf("node energy at t=2s = %+v, want 280", nodeM2)
	}

	// Closing a borrowed reader must leave the shared backend usable.
	if err := jobReader.Close(); err != nil {
		t.Fatalf("borrowed Close() error: %v", err)
	}
	if m := nodeReader.GetMetrics(); m == nil || m.Power != 140 {
		t.Fatalf("node power after borrowed close = %+v, want 140", m)
	}
	if err := backend.Close(); err != nil {
		t.Fatalf("backend.Close() error: %v", err)
	}
	if m := nodeReader.GetMetrics(); m != nil {
		t.Fatalf("expected nil metrics after backend.Close(), got %+v", m)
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

func TestBackendResolveGPUTypeAndUnsupportedDisabled(t *testing.T) {
	for _, tc := range []struct {
		in     string
		want   GPUType
		wantOK bool
	}{
		{"", NVIDIA, true},
		{"  ", NVIDIA, true},
		{"NVIDIA", NVIDIA, true},
		{" Iluvatar ", ILUVATAR, true},
		{"unknown", GPUType("unknown"), false},
	} {
		got, ok := ResolveGPUType(tc.in)
		if got != tc.want || ok != tc.wantOK {
			t.Errorf("ResolveGPUType(%q) = (%q, %v), want (%q, %v)", tc.in, got, ok, tc.want, tc.wantOK)
		}

		gotVal, err := ValidateGPUType(tc.in)
		wantErr := !tc.wantOK || (tc.want == NVIDIA && !withNVML)
		if gotVal != tc.want || (err != nil) != wantErr {
			t.Errorf("ValidateGPUType(%q) = (%q, %v), want (%q, err=%v)", tc.in, gotVal, err, tc.want, wantErr)
		}
	}

	backend := NewBackend("unknown")
	defer backend.Close()
	r := NewReaderFromBackend(backend)
	if m := r.GetMetrics(); m != nil {
		t.Fatalf("unsupported GPUType GetMetrics() = %+v, want nil", m)
	}
	if backend.DeviceCount() != 0 {
		t.Errorf("unsupported GPUType DeviceCount = %d, want 0", backend.DeviceCount())
	}
}

func TestBackendDeviceCountGrowsOnSnapshotAndNVMLRefresh(t *testing.T) {
	t.Run("snapshot manager grows monotonically", func(t *testing.T) {
		fake := &fakeIxsmi{
			samples: map[int]deviceSample{
				0: {uuid: "GPU-0", gpuUtil: 20, memUtil: 10, temp: 40, powerMw: 40000},
			},
			nodes: 1,
		}
		mgr := newFakeManager(fake)
		backend := NewBackendWithFactory(func() GPUManager { return mgr })
		defer backend.Close()

		nodeReader := NewReaderFromBackend(backend)
		jobReader := NewReaderFromBackend(backend)
		if backend.DeviceCount() != 1 {
			t.Fatalf("initial DeviceCount = %d, want 1", backend.DeviceCount())
		}

		fake.advance(ixsmiCacheTTL)
		fake.samples = map[int]deviceSample{
			0: {uuid: "GPU-0", gpuUtil: 20, memUtil: 10, temp: 40, powerMw: 40000},
			1: {uuid: "GPU-1", gpuUtil: 80, memUtil: 60, temp: 55, powerMw: 90000},
		}
		fake.nodes = 2

		jobM := jobReader.GetBoundGpuMetrics([]int{1})
		if jobM == nil || jobM.Power != 90 || jobM.Util != 80 {
			t.Fatalf("job metrics after GPU 1 appeared = %+v, want power=90 util=80", jobM)
		}
		if backend.DeviceCount() != 2 {
			t.Fatalf("grown DeviceCount = %d, want 2", backend.DeviceCount())
		}
		if nodeM := nodeReader.GetMetrics(); nodeM == nil || nodeM.Power != 130 {
			t.Fatalf("node metrics after growth = %+v, want power=130", nodeM)
		}
	})

	t.Run("non-snapshot manager refreshes device count with rate limit", func(t *testing.T) {
		now := time.Unix(1000, 0)
		mgr := &stubGPUManager{
			devices: []stubGPUDevice{{powerMw: 40000, temp: 40, gpuUtil: 20, memUtil: 10}},
		}
		backend := &Backend{
			newManager: func() GPUManager { return mgr },
			now:        func() time.Time { return now },
		}
		defer backend.Close()

		r := NewReaderFromBackend(backend)
		if m := r.GetMetrics(); m == nil || m.Power != 40 {
			t.Fatalf("initial metrics = %+v, want power=40", m)
		}
		callsAfterInit := mgr.countCalls.Load()
		if callsAfterInit != 1 {
			t.Fatalf("initial GetDeviceCount calls = %d, want 1", callsAfterInit)
		}

		// Rapid polls within the refresh interval must not re-query GetDeviceCount.
		now = now.Add(deviceCountRefreshInterval - time.Second)
		if m := r.GetMetrics(); m == nil || m.Power != 40 {
			t.Fatalf("short-interval node metrics = %+v, want power=40", m)
		}
		if m := r.GetBoundGpuMetrics([]int{1}); m != nil {
			t.Fatalf("rate-limited absent GPU 1 metrics = %+v, want nil", m)
		}
		if mgr.countCalls.Load() != callsAfterInit {
			t.Errorf("GetDeviceCount called within refresh interval: init=%d now=%d",
				callsAfterInit, mgr.countCalls.Load())
		}

		// GPU 1 appears and refresh interval elapses: node-only GetMetrics must discover it.
		mgr.mu.Lock()
		mgr.devices = append(mgr.devices, stubGPUDevice{powerMw: 90000, temp: 55, gpuUtil: 80, memUtil: 60})
		mgr.mu.Unlock()
		now = now.Add(time.Second)

		if m := r.GetMetrics(); m == nil || m.Power != 130 {
			t.Fatalf("node metrics after GPU 1 appeared = %+v, want power=130", m)
		}
		if backend.DeviceCount() != 2 {
			t.Fatalf("DeviceCount after node refresh = %d, want 2", backend.DeviceCount())
		}
		callsAfterNodeRefresh := mgr.countCalls.Load()
		if callsAfterNodeRefresh != callsAfterInit+1 {
			t.Errorf("GetDeviceCount calls = %d, want %d", callsAfterNodeRefresh, callsAfterInit+1)
		}

		// All-GPU [-1] polling also respects rate limit, and explicit out-of-range
		// index after the next interval discovers GPU 2.
		if m := r.GetBoundGpuMetrics([]int{-1}); m == nil || m.Power != 130 {
			t.Fatalf("all-GPU [-1] metrics = %+v, want power=130", m)
		}
		if mgr.countCalls.Load() != callsAfterNodeRefresh {
			t.Errorf("all-GPU [-1] poll ignored rate limit: before=%d after=%d",
				callsAfterNodeRefresh, mgr.countCalls.Load())
		}

		mgr.mu.Lock()
		mgr.devices = append(mgr.devices, stubGPUDevice{powerMw: 60000, temp: 50, gpuUtil: 70, memUtil: 40})
		mgr.mu.Unlock()
		now = now.Add(deviceCountRefreshInterval)

		if m := r.GetBoundGpuMetrics([]int{2}); m == nil || m.Power != 60 || m.Util != 70 {
			t.Fatalf("explicit GPU 2 metrics after refresh = %+v, want power=60 util=70", m)
		}
		if backend.DeviceCount() != 3 {
			t.Fatalf("DeviceCount after explicit GPU 2 refresh = %d, want 3", backend.DeviceCount())
		}
	})
}

func TestBackendSnapshotTimestampDedupAndNotBefore(t *testing.T) {
	t.Run("cached snapshot dedup and pre-start discard", func(t *testing.T) {
		fake := &fakeIxsmi{
			samples: map[int]deviceSample{
				0: {uuid: "GPU-0", gpuUtil: 80, memUtil: 50, temp: 50, powerMw: 100000},
			},
			nodes: 1,
		}
		mgr := newFakeManager(fake)
		fake.now = time.Unix(1000, 0)

		backend := NewBackendWithFactory(func() GPUManager { return mgr })
		defer backend.Close()

		// Node poll populates cached snapshot at t=1000s.
		nodeReader := NewReaderFromBackend(backend)
		nodeReader.now = func() time.Time { return fake.now }
		if m := nodeReader.GetMetrics(); m == nil || m.Power != 100 || m.Energy != 0 {
			t.Fatalf("initial node metrics = %+v, want power=100 energy=0", m)
		}

		// Polling again within cache TTL advances wall clock by 200ms, but cached
		// sampledAt is still t=1000s so energy must NOT integrate.
		fake.advance(200 * time.Millisecond)
		if m := nodeReader.GetMetrics(); m == nil || m.Energy != 0 {
			t.Fatalf("cached snapshot re-poll energy = %+v, want 0 (no double integration)", m)
		}

		// Job starts at t=1000.2s: cached snapshot from t=1000.0s must be discarded.
		jobReader := NewReaderFromBackendSince(backend, fake.now)
		jobReader.now = func() time.Time { return fake.now }
		if m := jobReader.GetBoundGpuMetrics([]int{0}); m != nil {
			t.Fatalf("pre-start cached snapshot = %+v, want nil", m)
		}

		// Once TTL expires at t=1000.6s, job accepts the fresh snapshot (baseline energy=0),
		// then at t=1001.6s integrates 100W * 1s = 100J.
		fake.advance(400 * time.Millisecond)
		if m := jobReader.GetBoundGpuMetrics([]int{0}); m == nil || m.Power != 100 || m.Energy != 0 {
			t.Fatalf("first fresh job sample = %+v, want power=100 energy=0", m)
		}
		fake.advance(time.Second)
		if m := jobReader.GetBoundGpuMetrics([]int{0}); m == nil || math.Abs(m.Energy-100) > 1e-6 {
			t.Fatalf("second fresh job sample = %+v, want energy=100", m)
		}
	})

	t.Run("in-flight query spanning job start is discarded", func(t *testing.T) {
		var clockMu sync.Mutex
		now := time.Unix(2000, 0)
		getNow := func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return now
		}
		advance := func(d time.Duration) {
			clockMu.Lock()
			now = now.Add(d)
			clockMu.Unlock()
		}

		queryCaptured := make(chan struct{})
		releaseQuery := make(chan struct{})
		var queryNum atomic.Int32
		mgr := &IluvatarManager{
			now:         getNow,
			nodeCountFn: func() int { return 1 },
			queryFn: func() (map[int]deviceSample, error) {
				switch queryNum.Add(1) {
				case 1:
					// Init snapshot at t=2000s.
					return map[int]deviceSample{0: {uuid: "GPU-0", powerMw: 90000, gpuUtil: 90}}, nil
				case 2:
					// Node poll starts at t=2001.0s and captures old 90W reading,
					// then blocks while a new 10W job starts at t=2001.5s, and
					// only returns at t=2002.0s.
					sample := map[int]deviceSample{0: {uuid: "GPU-0", powerMw: 90000, gpuUtil: 90}}
					close(queryCaptured)
					<-releaseQuery
					return sample, nil
				default:
					return map[int]deviceSample{0: {uuid: "GPU-0", powerMw: 10000, gpuUtil: 10}}, nil
				}
			},
		}
		backend := NewBackendWithFactory(func() GPUManager { return mgr })
		defer backend.Close()

		nodeReader := NewReaderFromBackend(backend)
		advance(time.Second) // t=2001.0s (past TTL)
		nodeDone := make(chan struct{})
		go func() {
			_ = nodeReader.GetMetrics()
			close(nodeDone)
		}()
		<-queryCaptured

		// New job starts at t=2001.5s while the 90W query is still in flight.
		advance(500 * time.Millisecond)
		jobStart := getNow()
		jobReader := NewReaderFromBackendSince(backend, jobStart)

		// Query completes at t=2002.0s (sampledAt > jobStart, but startedAt < jobStart).
		advance(500 * time.Millisecond)
		close(releaseQuery)
		<-nodeDone

		if m := jobReader.GetBoundGpuMetrics([]int{0}); m != nil {
			t.Fatalf("cross-start in-flight snapshot accepted by GetBoundGpuMetrics: %+v, want nil", m)
		}
		if m, err := jobReader.GetDeviceMetrics(0); err == nil {
			t.Fatalf("cross-start in-flight snapshot accepted by GetDeviceMetrics: %+v, want error", m)
		}

		// After TTL expires, fresh query starts at t=2003.0s (>= jobStart) with 10W.
		advance(time.Second)
		if m := jobReader.GetBoundGpuMetrics([]int{0}); m == nil || m.Power != 10 || m.Energy != 0 {
			t.Fatalf("first post-start job sample = %+v, want power=10 energy=0", m)
		}
		advance(time.Second)
		if m := jobReader.GetBoundGpuMetrics([]int{0}); m == nil || math.Abs(m.Energy-10) > 1e-6 {
			t.Fatalf("second post-start job sample = %+v, want energy=10", m)
		}
	})
}

func TestReaderNonSnapshotSampleTimeAfterDeviceRead(t *testing.T) {
	for _, tc := range []struct {
		name string
		read func(*Reader) *types.GPUMetrics
	}{
		{
			name: "node GetMetrics",
			read: func(r *Reader) *types.GPUMetrics {
				return r.GetMetrics()
			},
		},
		{
			name: "job GetBoundGpuMetrics",
			read: func(r *Reader) *types.GPUMetrics {
				return r.GetBoundGpuMetrics([]int{0})
			},
		},
		{
			name: "single GetDeviceMetrics",
			read: func(r *Reader) *types.GPUMetrics {
				m, err := r.GetDeviceMetrics(0)
				if err != nil {
					t.Fatalf("GetDeviceMetrics(0) error: %v", err)
				}
				return m
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Unix(1000, 0)
			var call int
			mgr := &stubGPUManager{
				devices: []stubGPUDevice{{powerMw: 40000, temp: 50, gpuUtil: 10, memUtil: 20}},
				onGetDevice: func() {
					call++
					if call == 1 || call == 3 {
						// Simulate slow NVML handle lookup before power is read.
						now = now.Add(400 * time.Millisecond)
					}
				},
			}
			backend := &Backend{
				newManager: func() GPUManager { return mgr },
				now:        func() time.Time { return now },
			}
			defer backend.Close()

			r := NewReaderFromBackend(backend)
			r.now = func() time.Time { return now }

			// Round 1: starts at t=1000.0s, handle stalls 400ms, sample read at t=1000.4s.
			m1 := tc.read(r)
			if m1 == nil || m1.Power != 40 || m1.Energy != 0 {
				t.Fatalf("round 1 = %+v, want power=40 energy=0", m1)
			}

			// Round 2: fast read 100ms later at t=1000.5s -> 40W * 0.1s = 4J (not 20J).
			now = now.Add(100 * time.Millisecond)
			m2 := tc.read(r)
			if m2 == nil || math.Abs(m2.Energy-4.0) > 1e-6 {
				t.Fatalf("round 2 after slow first query = %+v, want energy=4J", m2)
			}

			// Round 3: starts 100ms later at t=1000.6s, handle stalls 400ms, sample read
			// at t=1001.0s -> 40W * 0.5s = 20J (not 4J).
			now = now.Add(100 * time.Millisecond)
			m3 := tc.read(r)
			if m3 == nil || math.Abs(m3.Energy-20.0) > 1e-6 {
				t.Fatalf("round 3 after slow query = %+v, want energy=20J", m3)
			}
		})
	}
}

func TestReaderDeduplicatesBoundIndices(t *testing.T) {
	mgr := &stubGPUManager{
		devices: []stubGPUDevice{
			{powerMw: 40000, temp: 40, gpuUtil: 20, memUtil: 10},
			{powerMw: 100000, temp: 60, gpuUtil: 80, memUtil: 50},
		},
	}
	backend := NewBackendWithFactory(func() GPUManager { return mgr })
	defer backend.Close()

	r := NewReaderFromBackend(backend)
	m := r.GetBoundGpuMetrics([]int{0, 0, 1, 1})
	if m == nil || m.Power != 140 || m.Util != 50 || m.MemUtil != 30 || m.Temp != 50 {
		t.Fatalf("deduplicated metrics = %+v, want power=140 util=50 mem=30 temp=50", m)
	}
}

type nonComparableManager struct {
	tags []string // slices make the struct value type non-comparable
}

func (nonComparableManager) Init() error                  { return errors.New("init failed") }
func (nonComparableManager) Close() error                 { return nil }
func (nonComparableManager) GetDeviceCount() (int, error) { return 0, nil }
func (nonComparableManager) GetDevice(int) (GPUDevice, error) {
	return nil, errors.New("no devices")
}

func TestBackendConcurrentInitNonComparableFailureAndReadDrain(t *testing.T) {
	// Non-comparable value type failing Init must not panic on cleanup.
	ncBackend := NewBackendWithFactory(func() GPUManager { return nonComparableManager{tags: []string{"a"}} })
	_ = ncBackend.Close()

	t.Run("concurrent init", func(t *testing.T) {
		initEnter := make(chan struct{})
		releaseInit := make(chan struct{})
		var created atomic.Int32
		mgr := &stubGPUManager{
			initEnter: initEnter,
			blockInit: releaseInit,
			devices:   []stubGPUDevice{{powerMw: 50000, temp: 45, gpuUtil: 30, memUtil: 20}},
		}
		backend := &Backend{
			newManager: func() GPUManager {
				created.Add(1)
				return mgr
			},
		}
		defer backend.Close()
		r := NewReaderFromBackend(backend)

		var started sync.WaitGroup
		var wg sync.WaitGroup
		for range 4 {
			started.Add(1)
			wg.Go(func() {
				started.Done()
				if m := r.GetMetrics(); m == nil || m.Power != 50 {
					t.Errorf("concurrent GetMetrics() = %+v, want power=50", m)
				}
			})
		}
		started.Wait()
		select {
		case <-initEnter:
		case <-time.After(2 * time.Second):
			t.Fatal("Init did not start")
		}
		close(releaseInit)
		wg.Wait()
		if created.Load() != 1 || mgr.initCalls.Load() != 1 {
			t.Fatalf("concurrent init created=%d initCalls=%d, want 1 and 1", created.Load(), mgr.initCalls.Load())
		}
	})

	t.Run("concurrent close waits for active read", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			readEntered := make(chan struct{})
			releaseRead := make(chan struct{})
			var enteredOnce sync.Once
			wantCloseErr := errors.New("cleanup boom")

			mgr := &stubGPUManager{
				closeErr: wantCloseErr,
				devices:  []stubGPUDevice{{powerMw: 50000, temp: 45, gpuUtil: 30, memUtil: 20}},
				onGetDevice: func() {
					enteredOnce.Do(func() {
						close(readEntered)
						<-releaseRead
					})
				},
			}
			backend := NewBackendWithFactory(func() GPUManager { return mgr })
			r := NewReaderFromBackend(backend)

			readDone := make(chan struct{})
			go func() {
				_ = r.GetMetrics()
				close(readDone)
			}()
			<-readEntered

			close1Err := make(chan error, 1)
			close2Err := make(chan error, 1)
			go func() { close1Err <- backend.Close() }()
			go func() { close2Err <- backend.Close() }()
			synctest.Wait()

			select {
			case err := <-close1Err:
				t.Fatalf("first Backend.Close returned early (%v) while read was in flight", err)
			case err := <-close2Err:
				t.Fatalf("concurrent second Backend.Close returned early (%v) while read was in flight", err)
			default:
			}
			if mgr.closeCalls.Load() != 0 {
				t.Fatal("GPUManager.Close ran while an active read was in flight")
			}

			close(releaseRead)
			err1, err2 := <-close1Err, <-close2Err
			<-readDone
			if !errors.Is(err1, wantCloseErr) || !errors.Is(err2, wantCloseErr) {
				t.Errorf("close errors = (%v, %v), want both wrapping %v", err1, err2, wantCloseErr)
			}
			if mgr.closeCalls.Load() != 1 {
				t.Errorf("mgr.Close() called %d times, want 1", mgr.closeCalls.Load())
			}
		})
	})

	for _, tc := range []struct {
		name              string
		blockInCleanup    bool
		waitTimeoutReason string
	}{
		{
			name:              "concurrent close during retry init propagates cleanup error",
			blockInCleanup:    false,
			waitTimeoutReason: "retry Init did not start",
		},
		{
			name:              "concurrent close while failed retry cleans up propagates cleanup error",
			blockInCleanup:    true,
			waitTimeoutReason: "failed retry cleanup did not start",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			now := time.Unix(1000, 0)
			entered := make(chan struct{})
			release := make(chan struct{})
			wantCloseErr := errors.New("shutdown failed")

			failMgr := &stubGPUManager{initErr: errors.New("transient init failure")}
			retryMgr := &stubGPUManager{closeErr: wantCloseErr}
			if tc.blockInCleanup {
				retryMgr.countErr = errors.New("device count failed")
				retryMgr.closeEnter = entered
				retryMgr.blockClose = release
			} else {
				retryMgr.devices = []stubGPUDevice{{powerMw: 50000, temp: 45, gpuUtil: 30, memUtil: 20}}
				retryMgr.initEnter = entered
				retryMgr.blockInit = release
			}
			type nonCancellableManager struct{ GPUManager }

			var attempt atomic.Int32
			backend := &Backend{
				newManager: func() GPUManager {
					if attempt.Add(1) == 1 {
						return failMgr
					}
					return nonCancellableManager{retryMgr}
				},
				now: func() time.Time {
					mu.Lock()
					defer mu.Unlock()
					return now
				},
			}

			r := NewReaderFromBackend(backend)
			if m := r.GetMetrics(); m != nil {
				t.Fatalf("initial failed GetMetrics() = %+v, want nil", m)
			}

			mu.Lock()
			now = now.Add(initRetryBase + time.Second)
			mu.Unlock()

			readDone := make(chan struct{})
			go func() {
				_ = r.GetMetrics()
				close(readDone)
			}()
			select {
			case <-entered:
			case <-time.After(2 * time.Second):
				t.Fatal(tc.waitTimeoutReason)
			}

			close1Err := make(chan error, 1)
			close2Err := make(chan error, 1)
			go func() { close1Err <- backend.Close() }()

			deadline := time.Now().Add(2 * time.Second)
			for {
				backend.mu.Lock()
				registered := backend.closeDone != nil
				backend.mu.Unlock()
				if registered {
					break
				}
				if time.Now().After(deadline) {
					close(release)
					t.Fatal("first Backend.Close did not register closeDone")
				}
				runtime.Gosched()
			}
			go func() { close2Err <- backend.Close() }()

			close(release)
			err1, err2 := <-close1Err, <-close2Err
			<-readDone
			if !errors.Is(err1, wantCloseErr) || !errors.Is(err2, wantCloseErr) {
				t.Errorf("close errors = (%v, %v), want both wrapping %v", err1, err2, wantCloseErr)
			}
			if retryMgr.closeCalls.Load() != 1 {
				t.Errorf("retryMgr.Close() called %d times, want 1", retryMgr.closeCalls.Load())
			}
		})
	}
}
