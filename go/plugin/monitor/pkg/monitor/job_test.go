// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package monitor

import (
	"errors"
	"sync/atomic"
	"testing"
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

func TestJobMonitorPureGPUCollectionAndNonBlockingStop(t *testing.T) {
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
	waitSignal(t, sampled, "pure-GPU job was not sampled")

	// Stop waits only for sampling exit, not the blocking InfluxDB write.
	stopDone := make(chan struct{})
	go func() { jm.Stop(101); close(stopDone) }()
	waitSignal(t, stopDone, "JobMonitor.Stop blocked on slow SaveJobEnergy")
	waitSignal(t, saveStarted, "SaveJobEnergy was not invoked after Stop")

	// Close waits for already-stopped jobs' in-flight SaveJobEnergy.
	closeDone := make(chan struct{})
	go func() { jm.Close(); close(closeDone) }()
	select {
	case <-closeDone:
		t.Fatal("JobMonitor.Close returned before in-flight SaveJobEnergy finished")
	case <-time.After(10 * time.Millisecond):
	}
	close(releaseSave)
	waitSignal(t, closeDone, "JobMonitor.Close did not finish after releasing SaveJobEnergy")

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
	cfg := &config.MonitorConfig{SamplePeriod: "2ms", Enabled: config.Enabled{Job: true, GPU: true}}
	jm := newTestJobMonitor(cfg, nil, &fakeCgroupReader{err: errors.New("cgroup vanished")})

	jm.Start(401, "cg_401", ResourceRequest{ReqCPU: 1})
	jm.mutex.RLock()
	job := jm.jobs[401]
	jm.mutex.RUnlock()

	waitSignal(t, job.done, "job did not self-stop after cgroup error")
	jm.Stop(401)
	jm.Close()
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
