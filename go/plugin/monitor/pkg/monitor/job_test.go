// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package monitor

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/PKUHPC/CraneSched/go/plugin/monitor/pkg/cgroup"
	"github.com/PKUHPC/CraneSched/go/plugin/monitor/pkg/config"
	"github.com/PKUHPC/CraneSched/go/plugin/monitor/pkg/gpu"
	"github.com/PKUHPC/CraneSched/go/plugin/monitor/pkg/types"
)

func newTestJobMonitor(cfg *config.MonitorConfig, backend *gpu.Backend, cg cgroup.CgroupReader) *JobMonitor {
	period, _ := time.ParseDuration(cfg.SamplePeriod)
	return &JobMonitor{
		samplePeriod:    period,
		config:          cfg,
		gpuBackend:      backend,
		newCgroupReader: func(string) (cgroup.CgroupReader, error) { return cg, nil },
		jobs:            make(map[uint32]*Job),
	}
}

func newJobWithReaders(
	jobID uint32,
	cgroupName string,
	samplePeriod time.Duration,
	cfg *config.MonitorConfig,
	resourceRequest ResourceRequest,
	cgroupReader cgroup.CgroupReader,
	gpuReader *gpu.Reader,
) *Job {
	return newJobWithReadersAt(jobID, cgroupName, samplePeriod, cfg, resourceRequest, cgroupReader, gpuReader, time.Now())
}

func TestJobMonitorPureGPUCollectionAndNonBlockingStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Distinct metrics per GPU so selecting GPU 0 instead of bound GPU 1 fails.
		mgr := &fakeGPUManager{
			devices: []fakeGPUDevice{
				{powerMw: 40000, util: 10, mem: 20, temp: 40},
				{powerMw: 100000, util: 75, mem: 55, temp: 62},
			},
		}
		backend := gpu.NewBackendWithFactory(func() gpu.GPUManager { return mgr })
		defer backend.Close()

		sampled := make(chan struct{}, 1)
		var reads atomic.Int32
		cg := &fakeCgroupReader{
			stats: types.CgroupStats{CPUStats: types.CPUStats{Utilization: 25, UsageSeconds: 1.5}},
			onRead: func() {
				if reads.Add(1) == 3 {
					sampled <- struct{}{}
				}
			},
		}

		saveStarted, releaseSave := make(chan struct{}), make(chan struct{})
		var saved *types.JobData
		cfg := &config.MonitorConfig{SamplePeriod: "2ms", GPUType: "iluvatar", Enabled: config.Enabled{Job: true, GPU: true}}
		jm := newTestJobMonitor(cfg, backend, cg)
		jm.saveJobEnergy = func(d *types.JobData) error {
			saved = d
			close(saveStarted)
			<-releaseSave
			return nil
		}

		jm.Start(101, "crane_job_101", ResourceRequest{ReqCPU: 2, ReqGPUs: []int{1}})
		<-sampled

		// Stop returns immediately without waiting on blocking InfluxDB writes.
		jm.Stop(101)
		<-saveStarted

		// Close waits for already-stopped jobs' in-flight SaveJobEnergy.
		closeDone := make(chan struct{})
		go func() { jm.Close(); close(closeDone) }()
		synctest.Wait()
		select {
		case <-closeDone:
			t.Fatal("JobMonitor.Close returned before in-flight SaveJobEnergy finished")
		default:
		}
		close(releaseSave)
		<-closeDone

		if mgr.initCalls.Load() != 1 || mgr.closeCalls.Load() != 0 {
			t.Errorf("shared manager init=%d close=%d, want 1 and 0", mgr.initCalls.Load(), mgr.closeCalls.Load())
		}
		if saved.CgroupStats.GPUStats.Utilization != 75 || saved.CgroupStats.GPUStats.MemoryUtil != 55 {
			t.Errorf("bound GPU stats = (%.1f, %.1f), want GPU 1 (75, 55)",
				saved.CgroupStats.GPUStats.Utilization, saved.CgroupStats.GPUStats.MemoryUtil)
		}
		if saved.CPUEnergy != 0 || saved.GPUEnergy <= 0 || saved.TotalEnergy != saved.GPUEnergy {
			t.Errorf("energy = (cpu=%.3f, gpu=%.3f, total=%.3f), want cpu=0 and total==gpu>0",
				saved.CPUEnergy, saved.GPUEnergy, saved.TotalEnergy)
		}
	})
}

func TestJobMonitorSkipsGPUReader(t *testing.T) {
	mgr := &fakeGPUManager{devices: []fakeGPUDevice{{powerMw: 50000}}}
	backend := gpu.NewBackendWithFactory(func() gpu.GPUManager { return mgr })
	defer backend.Close()

	for _, tc := range []struct {
		name    string
		enabled config.Enabled
		gpus    []int
	}{
		{"cpu-only", config.Enabled{Job: true, GPU: true}, nil},
		{"gpu-disabled", config.Enabled{Job: true, RAPL: true, GPU: false}, []int{0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &config.MonitorConfig{SamplePeriod: "50ms", GPUType: "iluvatar", Enabled: tc.enabled}
			job, err := newTestJobMonitor(cfg, backend, &fakeCgroupReader{}).newJob(201, "cg_201", ResourceRequest{ReqCPU: 4, ReqGPUs: tc.gpus})
			if err != nil {
				t.Fatalf("newJob error: %v", err)
			}
			if job.gpuReader != nil {
				t.Error("expected nil gpuReader")
			}
		})
	}
}

func TestJobSelfStopOnCgroupError(t *testing.T) {
	release := make(chan struct{})
	cfg := &config.MonitorConfig{SamplePeriod: "2ms", Enabled: config.Enabled{Job: true, GPU: true}}
	jm := newTestJobMonitor(cfg, nil, &fakeCgroupReader{
		err:    errors.New("cgroup vanished"),
		onRead: func() { <-release },
	})

	jm.Start(401, "cg_401", ResourceRequest{ReqCPU: 1})
	jm.mutex.RLock()
	job := jm.jobs[401]
	jm.mutex.RUnlock()
	if job == nil {
		close(release)
		t.Fatal("expected job 401 to be registered before failing read is released")
	}
	close(release)

	waitSignal(t, job.done, "job did not self-stop after cgroup error")
	if jm.GetJobMetrics().JobCount != 0 {
		t.Errorf("JobCount after self-stop = %d, want 0", jm.GetJobMetrics().JobCount)
	}
	if _, ok := GetSubscriberManagerInstance().subscribers.Load(uint32(401)); ok {
		t.Error("subscriber still present after self-stop")
	}
	jm.Stop(401)
	jm.Close()
}

func TestJobStopDropsLateSampleAndFreezesEndTime(t *testing.T) {
	thirdTick := make(chan struct{})
	releaseThird := make(chan struct{})
	var reads, gpuReads atomic.Int32

	mgr := &fakeGPUManager{
		devices: []fakeGPUDevice{{powerMw: 100000, util: 50, mem: 40, temp: 55}},
		onGetDevice: func(int) {
			gpuReads.Add(1)
		},
	}
	backend := gpu.NewBackendWithFactory(func() gpu.GPUManager { return mgr })
	defer backend.Close()

	cg := &fakeCgroupReader{
		onRead: func() {
			if reads.Add(1) == 3 {
				close(thirdTick)
				<-releaseThird
			}
		},
	}

	var saved *types.JobData
	cfg := &config.MonitorConfig{SamplePeriod: "2ms", GPUType: "iluvatar", Enabled: config.Enabled{Job: true, GPU: true}}
	jm := newTestJobMonitor(cfg, backend, cg)
	jm.saveJobEnergy = func(d *types.JobData) error {
		saved = d
		return nil
	}

	jm.Start(601, "cg_601", ResourceRequest{ReqCPU: 1, ReqGPUs: []int{0}})
	jm.mutex.RLock()
	job := jm.jobs[601]
	jm.mutex.RUnlock()
	waitSignal(t, thirdTick, "timed out waiting for 3rd cgroup read")

	gpuBeforeStop := gpuReads.Load()
	stopDone := make(chan struct{})
	go func() { jm.Stop(601); close(stopDone) }()

	// Stop must return immediately even while the 3rd cgroup read is still blocked.
	waitSignal(t, stopDone, "Stop blocked on in-flight cgroup read")
	canceledAt := time.Now()
	close(releaseThird)
	jm.Close()

	if gpuReads.Load() != gpuBeforeStop {
		t.Errorf("GPU queried after Stop during cgroup read: before=%d after=%d", gpuBeforeStop, gpuReads.Load())
	}
	if saved == nil || saved.EndTime.IsZero() {
		t.Fatal("expected saved job data with non-zero EndTime")
	}
	if !saved.EndTime.Equal(job.stoppedAt) || saved.EndTime.After(canceledAt) {
		t.Errorf("EndTime %v != stoppedAt %v or after cancel %v", saved.EndTime, job.stoppedAt, canceledAt)
	}
}

func TestJobMonitorStopDoesNotBlockDuringHungGPUQuery(t *testing.T) {
	gpuEntered := make(chan struct{})
	releaseGPU := make(chan struct{})
	var enteredOnce sync.Once

	mgr := &fakeGPUManager{
		devices: []fakeGPUDevice{{powerMw: 100000, util: 50, mem: 40, temp: 55}},
		onGetDevice: func(int) {
			enteredOnce.Do(func() {
				close(gpuEntered)
				<-releaseGPU
			})
		},
	}
	backend := gpu.NewBackendWithFactory(func() gpu.GPUManager { return mgr })
	defer backend.Close()

	var saves atomic.Int32
	cfg := &config.MonitorConfig{SamplePeriod: "2ms", GPUType: "iluvatar", Enabled: config.Enabled{Job: true, GPU: true}}
	jm := newTestJobMonitor(cfg, backend, &fakeCgroupReader{})
	jm.saveJobEnergy = func(*types.JobData) error { saves.Add(1); return nil }

	jm.Start(603, "cg_603", ResourceRequest{ReqCPU: 1, ReqGPUs: []int{0}})
	waitSignal(t, gpuEntered, "job did not enter GPU query")

	stopDone := make(chan struct{})
	go func() { jm.Stop(603); close(stopDone) }()
	waitSignal(t, stopDone, "JobMonitor.Stop blocked on hung shared GPU query")

	close(releaseGPU)
	jm.Close()
	if saves.Load() != 0 {
		t.Errorf("saves = %d, want 0 because the only in-flight GPU sample completed after Stop", saves.Load())
	}
}

func TestJobGPUFailureDoesNotDiluteGPUStats(t *testing.T) {
	secondTick := make(chan struct{})
	thirdTick := make(chan struct{})
	releaseThird := make(chan struct{})
	var reads atomic.Int32

	var failGPU atomic.Bool
	mgr := &fakeGPUManager{
		devices:     []fakeGPUDevice{{powerMw: 100000, util: 80, mem: 60, temp: 55}},
		onGetDevice: func(int) {},
	}
	mgr.failGetDevice = func() bool { return failGPU.Load() }
	backend := gpu.NewBackendWithFactory(func() gpu.GPUManager { return mgr })
	defer backend.Close()

	cg := &fakeCgroupReader{
		stats: types.CgroupStats{CPUStats: types.CPUStats{Utilization: 40, UsageSeconds: 1.0}},
		onRead: func() {
			switch reads.Add(1) {
			case 2:
				// Enable GPU failure before the 2nd sample's GPU query.
				failGPU.Store(true)
				close(secondTick)
			case 3:
				close(thirdTick)
				<-releaseThird
			}
		},
	}

	var saved *types.JobData
	cfg := &config.MonitorConfig{SamplePeriod: "2ms", GPUType: "iluvatar", Enabled: config.Enabled{Job: true, GPU: true}}
	jm := newTestJobMonitor(cfg, backend, cg)
	jm.saveJobEnergy = func(d *types.JobData) error { saved = d; return nil }

	jm.Start(604, "cg_604", ResourceRequest{ReqCPU: 1, ReqGPUs: []int{0}})
	waitSignal(t, secondTick, "2nd cgroup read never started")
	waitSignal(t, thirdTick, "3rd cgroup read never started")
	jm.Stop(604)
	close(releaseThird)
	jm.Close()

	if saved == nil {
		t.Fatal("expected saved job data")
	}
	if saved.CgroupStats.GPUStats.Utilization != 80 || saved.CgroupStats.GPUStats.MemoryUtil != 60 {
		t.Errorf("GPU stats = (%.1f, %.1f), want (80, 60) without 0-dilution from failed GPU query",
			saved.CgroupStats.GPUStats.Utilization, saved.CgroupStats.GPUStats.MemoryUtil)
	}
	if saved.CgroupStats.CPUStats.Utilization != 40 {
		t.Errorf("CPU util = %.1f, want 40", saved.CgroupStats.CPUStats.Utilization)
	}
}

func TestJobInvalidSamplePeriodSelfStopsWithoutHanging(t *testing.T) {
	for _, bad := range []string{"", "0s", "-1s", "not-a-duration"} {
		mon, err := NewMonitor(config.MonitorConfig{SamplePeriod: bad})
		if err == nil || mon != nil {
			if mon != nil {
				mon.Close()
			}
			t.Errorf("NewMonitor(%q) = (%v, %v), want (nil, error)", bad, mon, err)
		}
	}

	cfg := &config.MonitorConfig{SamplePeriod: "0s", Enabled: config.Enabled{Job: true, GPU: true}}
	job := newJobWithReaders(605, "cg_605", 0, cfg, ResourceRequest{ReqCPU: 1}, &fakeCgroupReader{}, nil)
	job.StartMonitor()
	waitSignal(t, job.done, "job with invalid samplePeriod hung instead of self-stopping")
	if _, ok := GetSubscriberManagerInstance().subscribers.Load(uint32(605)); ok {
		t.Error("subscriber leaked after invalid samplePeriod self-stop")
	}
}

func TestJobPostStopUpdatesDropped(t *testing.T) {
	cfg := &config.MonitorConfig{SamplePeriod: "1h", Enabled: config.Enabled{Job: true, RAPL: true, GPU: true}}
	job := newJobWithReaders(602, "cg_602", time.Hour, cfg, ResourceRequest{ReqCPU: 1}, &fakeCgroupReader{}, nil)
	job.StartMonitor()
	job.StopMonitor()

	job.updateJobStats(
		&types.CgroupStats{CPUStats: types.CPUStats{Utilization: 50}, MemoryStats: types.MemoryStats{UsageMB: 64}},
		&types.GPUMetrics{Util: 80, Energy: 250},
	)
	job.updateEnergy(&types.NodeData{RAPL: types.RAPLMetrics{Package: 120}})

	if job.sampleCount != 0 || job.data.GPUEnergy != 0 || job.data.CPUEnergy != 0 {
		t.Fatalf("post-stop updates leaked: samples=%d gpu=%v cpu=%v", job.sampleCount, job.data.GPUEnergy, job.data.CPUEnergy)
	}
}

func TestJobShortJobPersistence(t *testing.T) {
	mgr := &fakeGPUManager{devices: []fakeGPUDevice{{powerMw: 80000, util: 65, mem: 35, temp: 50}}}
	backend := gpu.NewBackendWithFactory(func() gpu.GPUManager { return mgr })
	defer backend.Close()

	// 0 samples: EndTime/Duration populated, persistence skipped.
	t.Run("zero samples skipped", func(t *testing.T) {
		var saves atomic.Int32
		cfg := &config.MonitorConfig{SamplePeriod: "1h", GPUType: "iluvatar", Enabled: config.Enabled{Job: true, GPU: true}}
		jm := newTestJobMonitor(cfg, backend, &fakeCgroupReader{})
		jm.saveJobEnergy = func(*types.JobData) error { saves.Add(1); return nil }

		jm.Start(801, "cg_801", ResourceRequest{ReqCPU: 1, ReqGPUs: []int{0}})
		jm.mutex.RLock()
		job := jm.jobs[801]
		jm.mutex.RUnlock()
		jm.Stop(801)
		jm.Close()

		if saves.Load() != 0 {
			t.Fatalf("saves = %d, want 0 for zero-sample job", saves.Load())
		}
		if job.data.EndTime.IsZero() || job.data.Duration < 0 {
			t.Errorf("zero-sample job EndTime=%v Duration=%v, want valid timestamps", job.data.EndTime, job.data.Duration)
		}
	})

	// 1 sample: persisted with valid EndTime/Duration and instantaneous utilization, 0 GPU energy.
	t.Run("single sample persisted", func(t *testing.T) {
		blockSecond := make(chan struct{})
		releaseSecond := make(chan struct{})
		var reads atomic.Int32
		cg := &fakeCgroupReader{
			stats: types.CgroupStats{
				CPUStats:    types.CPUStats{Utilization: 40, UsageSeconds: 0.8},
				MemoryStats: types.MemoryStats{UsageMB: 128},
			},
			onRead: func() {
				if reads.Add(1) == 2 {
					close(blockSecond)
					<-releaseSecond
				}
			},
		}

		var saved *types.JobData
		var saves atomic.Int32
		cfg := &config.MonitorConfig{SamplePeriod: "2ms", GPUType: "iluvatar", Enabled: config.Enabled{Job: true, GPU: true}}
		jm := newTestJobMonitor(cfg, backend, cg)
		jm.saveJobEnergy = func(d *types.JobData) error { saves.Add(1); saved = d; return nil }

		jm.Start(802, "cg_802", ResourceRequest{ReqCPU: 1, ReqGPUs: []int{0}})
		jm.mutex.RLock()
		job := jm.jobs[802]
		jm.mutex.RUnlock()
		waitSignal(t, blockSecond, "2nd cgroup read never started")

		stopDone := make(chan struct{})
		go func() { jm.Stop(802); close(stopDone) }()
		waitSignal(t, job.ctx.Done(), "Stop did not cancel job")
		close(releaseSecond)
		waitSignal(t, stopDone, "Stop did not return")
		jm.Close()

		if saves.Load() != 1 || saved == nil {
			t.Fatalf("saves = %d, want 1", saves.Load())
		}
		if saved.EndTime.IsZero() || saved.Duration < 0 {
			t.Errorf("single-sample job EndTime=%v Duration=%v", saved.EndTime, saved.Duration)
		}
		if saved.CgroupStats.GPUStats.Utilization != 65 || saved.CgroupStats.MemoryStats.UsageMB != 128 {
			t.Errorf("single-sample stats = (gpuUtil=%.1f memMB=%.1f), want (65, 128)",
				saved.CgroupStats.GPUStats.Utilization, saved.CgroupStats.MemoryStats.UsageMB)
		}
		if saved.GPUEnergy != 0 || saved.TotalEnergy != 0 {
			t.Errorf("single-sample energy = (gpu=%v total=%v), want (0, 0)", saved.GPUEnergy, saved.TotalEnergy)
		}
	})
}

func TestJobRepeatStartMonitorSafe(t *testing.T) {
	cfg := &config.MonitorConfig{SamplePeriod: "50ms", Enabled: config.Enabled{Job: true, GPU: true}}
	job := newJobWithReaders(701, "cg_701", 50*time.Millisecond, cfg, ResourceRequest{ReqCPU: 1}, &fakeCgroupReader{}, nil)
	var wg sync.WaitGroup
	wg.Go(func() { job.StartMonitor() })
	wg.Go(func() { job.StartMonitor() })
	wg.Wait()
	job.StopMonitor()
	job.StartMonitor() // Start after Stop must be a safe no-op.
	if _, ok := GetSubscriberManagerInstance().subscribers.Load(uint32(701)); ok {
		t.Error("StartMonitor after StopMonitor leaked a subscriber")
	}
}

func TestJobMonitorSameIDReplaceAndLateStartAfterClose(t *testing.T) {
	cfg := &config.MonitorConfig{SamplePeriod: "50ms", Enabled: config.Enabled{Job: true, GPU: true}}
	jm := newTestJobMonitor(cfg, nil, &fakeCgroupReader{})

	jm.Start(501, "cg_501_v1", ResourceRequest{ReqCPU: 1})
	jm.mutex.RLock()
	first := jm.jobs[501]
	jm.mutex.RUnlock()

	jm.Start(501, "cg_501_v2", ResourceRequest{ReqCPU: 2})
	jm.mutex.RLock()
	second := jm.jobs[501]
	jm.mutex.RUnlock()

	waitSignal(t, first.done, "replaced job did not stop")
	// Directly calling DeleteSubscriberIfMatch with the old instance must not
	// remove the replacement job's subscriber.
	GetSubscriberManagerInstance().DeleteSubscriberIfMatch(501, first.subscriber)
	if sub, ok := GetSubscriberManagerInstance().subscribers.Load(uint32(501)); !ok || sub != second.subscriber {
		t.Fatalf("subscriber for 501 = %v (present=%v), want replacement job's subscriber", sub, ok)
	}

	jm.Close()

	// Late Start after Close must be rejected without leaking jobs or subscribers.
	jm.Start(502, "cg_502", ResourceRequest{ReqCPU: 1})
	if jm.GetJobMetrics().JobCount != 0 {
		t.Error("expected 0 jobs after late Start on closed JobMonitor")
	}
	if _, ok := GetSubscriberManagerInstance().subscribers.Load(uint32(502)); ok {
		t.Error("late Start after Close leaked a subscriber")
	}
}
