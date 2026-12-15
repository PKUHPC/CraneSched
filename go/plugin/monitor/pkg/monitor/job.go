// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package monitor

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"sync"
	"syscall"
	"time"

	"github.com/PKUHPC/CraneSched/go/plugin/monitor/pkg/cgroup"
	"github.com/PKUHPC/CraneSched/go/plugin/monitor/pkg/config"
	"github.com/PKUHPC/CraneSched/go/plugin/monitor/pkg/db"
	"github.com/PKUHPC/CraneSched/go/plugin/monitor/pkg/gpu"
	"github.com/PKUHPC/CraneSched/go/plugin/monitor/pkg/types"
)

type JobMonitor struct {
	samplePeriod    time.Duration
	config          *config.MonitorConfig
	gpuBackend      *gpu.Backend
	newCgroupReader func(cgroupName string) (cgroup.CgroupReader, error)
	saveJobEnergy   func(*types.JobData) error

	mutex  sync.RWMutex
	closed bool
	jobs   map[uint32]*Job
	jobsWG sync.WaitGroup
}

func (m *JobMonitor) Start(jobID uint32, cgroupName string, resourceRequest ResourceRequest) {
	log.Infof("Starting job monitor for job: %d, cgroup name: %s", jobID, cgroupName)

	if cgroupName == "" {
		log.Warnf("Cgroup name is empty, skipping job: %d", jobID)
		return
	}

	if !m.config.Enabled.Job {
		log.Warnf("Job monitor is not enabled, skipping job: %d, %s", jobID, cgroupName)
		return
	}

	if !m.config.Enabled.RAPL && !m.config.Enabled.IPMI && !m.config.Enabled.GPU {
		log.Warnf("No energy metrics enabled, skipping job: %d, %s", jobID, cgroupName)
		return
	}

	job, err := m.newJob(jobID, cgroupName, resourceRequest)
	if err != nil {
		log.Errorf("Failed to create job monitor: %v", err)
		return
	}

	m.mutex.Lock()
	if m.closed {
		m.mutex.Unlock()
		return
	}
	previous := m.jobs[jobID]
	if previous != nil {
		previous.cancelAndUnsubscribe()
	}
	m.jobs[jobID] = job
	job.start(&m.jobsWG)
	m.mutex.Unlock()

	if previous != nil {
		<-previous.resourceDone
	}
}

func (m *JobMonitor) newJob(jobID uint32, cgroupName string, resourceRequest ResourceRequest) (*Job, error) {
	var (
		cgroupReader cgroup.CgroupReader
		err          error
	)
	if m.newCgroupReader != nil {
		cgroupReader, err = m.newCgroupReader(cgroupName)
	} else {
		cgroupReader, err = cgroup.NewCgroupReader(cgroup.V1, cgroupName)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to create cgroup reader: %w", err)
	}

	var gpuReader *gpu.Reader
	if m.config.Enabled.GPU && len(resourceRequest.ReqGPUs) > 0 && m.gpuBackend != nil {
		gpuReader = gpu.NewReaderFromBackend(m.gpuBackend)
	}

	job := newJobWithReaders(jobID, cgroupName, m.samplePeriod, m.config, resourceRequest, cgroupReader, gpuReader)
	job.saveJobEnergy = m.saveJobEnergy
	job.onSelfStop = m.removeJob
	return job, nil
}

func (m *JobMonitor) removeJob(job *Job) {
	m.mutex.Lock()
	if m.jobs[job.jobID] == job {
		delete(m.jobs, job.jobID)
	}
	m.mutex.Unlock()
}

func (m *JobMonitor) Stop(jobID uint32) {
	m.mutex.Lock()
	job, exists := m.jobs[jobID]
	if exists {
		delete(m.jobs, jobID)
		job.cancelAndUnsubscribe()
	}
	m.mutex.Unlock()

	if exists {
		<-job.resourceDone
	}
}

func (m *JobMonitor) cancelAll() {
	m.mutex.Lock()
	m.closed = true
	for id, job := range m.jobs {
		job.cancelAndUnsubscribe()
		delete(m.jobs, id)
	}
	m.mutex.Unlock()
}

func (m *JobMonitor) Close() {
	m.cancelAll()
	m.jobsWG.Wait()
}

type jobState uint8

const (
	jobIdle jobState = iota
	jobRunning
	jobStopped
)

type Job struct {
	jobID        uint32
	cgroupName   string
	samplePeriod time.Duration
	config       *config.MonitorConfig

	resourceRequest ResourceRequest

	data        *types.JobData
	dataMu      sync.Mutex
	sampleCount int

	cgroupReader  cgroup.CgroupReader
	gpuReader     *gpu.Reader
	saveJobEnergy func(*types.JobData) error
	onSelfStop    func(*Job)

	ctx          context.Context
	cancel       context.CancelFunc
	subscriber   *NodeDataSubscriber
	resourceDone chan struct{}
	done         chan struct{}
	stateMu      sync.Mutex
	state        jobState
	wasStarted   bool
	stoppedAt    time.Time
}

type ResourceRequest struct {
	ReqCPU    float64
	ReqMemory uint64
	ReqGPUs   []int
}

func getNodeID() string {
	hostname, err := os.Hostname()
	if err != nil {
		return "unknown"
	}
	return hostname
}

func NewJob(jobID uint32, cgroupName string, cfg *config.MonitorConfig, resourceRequest ResourceRequest) (*Job, error) {
	cgroupReader, err := cgroup.NewCgroupReader(cgroup.V1, cgroupName)
	if err != nil {
		return nil, fmt.Errorf("failed to create cgroup reader: %w", err)
	}
	var gpuReader *gpu.Reader
	if cfg.Enabled.GPU && len(resourceRequest.ReqGPUs) > 0 {
		gpuReader = gpu.NewGPUReader(cfg.GPUType)
	}
	samplePeriod, _ := time.ParseDuration(cfg.SamplePeriod)
	return newJobWithReaders(jobID, cgroupName, samplePeriod, cfg, resourceRequest, cgroupReader, gpuReader), nil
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
	ctx, cancel := context.WithCancel(context.Background())
	startTime := time.Now()

	return &Job{
		jobID:           jobID,
		cgroupName:      cgroupName,
		samplePeriod:    samplePeriod,
		config:          cfg,
		resourceRequest: resourceRequest,
		ctx:             ctx,
		cancel:          cancel,
		subscriber: &NodeDataSubscriber{
			Ch:        make(chan *types.NodeData, 10),
			StartTime: startTime,
		},
		resourceDone: make(chan struct{}),
		done:         make(chan struct{}),
		data: &types.JobData{
			JobID:     jobID,
			NodeID:    getNodeID(),
			StartTime: startTime,
		},
		cgroupReader: cgroupReader,
		gpuReader:    gpuReader,
	}
}

func (t *Job) start(parentWG *sync.WaitGroup) {
	t.stateMu.Lock()
	if t.state != jobIdle {
		t.stateMu.Unlock()
		return
	}
	t.state = jobRunning
	t.wasStarted = true
	GetSubscriberManagerInstance().AddSubscriber(t.jobID, t.subscriber)
	go t.monitorResourceUsage()
	if parentWG != nil {
		parentWG.Go(t.collectData)
	} else {
		go t.collectData()
	}
	t.stateMu.Unlock()
}

func (t *Job) StartMonitor() {
	t.start(nil)
}

func (t *Job) cancelAndUnsubscribe() (didStop, wasStarted bool) {
	t.stateMu.Lock()
	if t.state == jobStopped {
		started := t.wasStarted
		t.stateMu.Unlock()
		return false, started
	}
	wasStarted = t.wasStarted
	t.state = jobStopped
	t.stoppedAt = time.Now()
	t.stateMu.Unlock()

	log.Infof("Stopping job monitor for job: %d", t.jobID)
	t.cancel()
	if wasStarted {
		GetSubscriberManagerInstance().DeleteSubscriberIfMatch(t.jobID, t.subscriber)
	}
	return true, wasStarted
}

func (t *Job) StopMonitor() {
	didStop, started := t.cancelAndUnsubscribe()
	if started {
		<-t.done
	} else if didStop && t.gpuReader != nil {
		if err := t.gpuReader.Close(); err != nil {
			log.Errorf("Failed to close GPU reader: %v", err)
		}
	}
}

func (t *Job) monitorResourceUsage() {
	defer close(t.resourceDone)
	defer func() {
		if t.gpuReader != nil {
			if err := t.gpuReader.Close(); err != nil {
				log.Errorf("Failed to close GPU reader: %v", err)
			}
		}
	}()

	samplePeriod := t.samplePeriod
	if samplePeriod <= 0 {
		var err error
		samplePeriod, err = time.ParseDuration(t.config.SamplePeriod)
		if err != nil {
			log.Errorf("failed to parse sample period: %v", err)
			return
		}
	}
	ticker := time.NewTicker(samplePeriod)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if t.ctx.Err() != nil {
				return
			}
			jobStats, err := t.cgroupReader.GetCgroupStats()
			if err != nil {
				log.Errorf("Job %d monitor stopping, error: %v", t.jobID, err)
				t.cancelAndUnsubscribe()
				if t.onSelfStop != nil {
					t.onSelfStop(t)
				}
				return
			}
			if t.ctx.Err() != nil {
				return
			}
			var metrics *types.GPUMetrics
			if t.gpuReader != nil && len(t.resourceRequest.ReqGPUs) > 0 {
				metrics = t.gpuReader.GetBoundGpuMetrics(t.resourceRequest.ReqGPUs)
			}
			if t.ctx.Err() != nil {
				return
			}
			if metrics == nil {
				metrics = &types.GPUMetrics{}
			}
			t.updateJobStats(&jobStats, metrics)
		case <-t.ctx.Done():
			return
		}
	}
}

func (t *Job) updateJobStats(stats *types.CgroupStats, metrics *types.GPUMetrics) {
	t.dataMu.Lock()
	defer t.dataMu.Unlock()

	// The resource usage in cgroup is cumulative, so no need to accumulate, just update directly
	t.data.CgroupStats.CPUStats.UsageSeconds = stats.CPUStats.UsageSeconds
	t.data.CgroupStats.IOStats.ReadMB = stats.IOStats.ReadMB
	t.data.CgroupStats.IOStats.WriteMB = stats.IOStats.WriteMB
	t.data.CgroupStats.IOStats.ReadOperations = stats.IOStats.ReadOperations
	t.data.CgroupStats.IOStats.WriteOperations = stats.IOStats.WriteOperations

	// These resources are accumulated every time they are sampled, and the average value is calculated at the end
	t.data.CgroupStats.CPUStats.Utilization += stats.CPUStats.Utilization
	t.data.CgroupStats.MemoryStats.UsageMB += stats.MemoryStats.UsageMB
	t.data.CgroupStats.MemoryStats.Utilization += stats.MemoryStats.Utilization
	t.data.CgroupStats.IOStats.ReadMBPS += stats.IOStats.ReadMBPS
	t.data.CgroupStats.IOStats.WriteMBPS += stats.IOStats.WriteMBPS
	t.data.CgroupStats.IOStats.ReadOpsPerSec += stats.IOStats.ReadOpsPerSec
	t.data.CgroupStats.IOStats.WriteOpsPerSec += stats.IOStats.WriteOpsPerSec
	t.data.CgroupStats.GPUStats.Utilization += metrics.Util
	t.data.CgroupStats.GPUStats.MemoryUtil += metrics.MemUtil

	t.data.GPUEnergy += metrics.Energy

	t.sampleCount++
}

func (t *Job) collectData() {
	defer close(t.done)

	for {
		select {
		case data := <-t.subscriber.Ch:
			t.updateEnergy(data)
		case <-t.ctx.Done():
			<-t.resourceDone
			if !t.calculateStats() {
				return
			}
			save := t.saveJobEnergy
			if save == nil {
				if dbInst := db.GetInstance(); dbInst != nil {
					save = dbInst.SaveJobEnergy
				}
			}
			if save != nil {
				if err := save(t.data); err != nil {
					log.Errorf("Error saving job energy data: %v", err)
				}
			}
			return
		}
	}
}

func (t *Job) updateEnergy(nodeData *types.NodeData) {
	t.dataMu.Lock()
	defer t.dataMu.Unlock()

	// If IPMI is enabled, use IPMI energy data preferentially
	if t.config.Enabled.IPMI {
		t.data.CPUEnergy += nodeData.IPMI.CPUEnergy
	} else if t.config.Enabled.RAPL {
		t.data.CPUEnergy += nodeData.RAPL.Package
	}
}

func (t *Job) calculateStats() bool {
	t.dataMu.Lock()
	defer t.dataMu.Unlock()

	endTime := t.stoppedAt
	if endTime.IsZero() {
		endTime = time.Now()
	}
	t.data.EndTime = endTime
	t.data.Duration = max(t.data.EndTime.Sub(t.data.StartTime), 0)

	if t.sampleCount == 0 {
		log.Warnf("No samples collected for job %d, skipping persistence", t.jobID)
		return false
	}

	sampleCount := float64(t.sampleCount)
	t.calculateAverages(sampleCount)
	t.calculateEnergy()

	t.logJobStats()
	return true
}

func (t *Job) calculateAverages(sampleCount float64) {
	t.data.CgroupStats.CPUStats.Utilization /= sampleCount
	t.data.CgroupStats.MemoryStats.UsageMB /= sampleCount
	t.data.CgroupStats.MemoryStats.Utilization /= sampleCount
	t.data.CgroupStats.IOStats.ReadMBPS /= sampleCount
	t.data.CgroupStats.IOStats.WriteMBPS /= sampleCount
	t.data.CgroupStats.IOStats.ReadOpsPerSec /= sampleCount
	t.data.CgroupStats.IOStats.WriteOpsPerSec /= sampleCount
	t.data.CgroupStats.GPUStats.Utilization /= sampleCount
	t.data.CgroupStats.GPUStats.MemoryUtil /= sampleCount
}

func (t *Job) calculateEnergy() {
	t.data.CPUEnergy = t.data.CPUEnergy * (t.data.CgroupStats.CPUStats.Utilization / 100.0)
	t.data.TotalEnergy = t.data.CPUEnergy + t.data.GPUEnergy
	if duration := t.data.Duration.Seconds(); duration > 0 {
		t.data.AveragePower = t.data.TotalEnergy / duration
	}
}

func (t *Job) logJobStats() {
	log.Debugf("Job Statistics for %d:", t.jobID)
	log.Debugf("  Job ID: %d", t.jobID)
	log.Debugf("  Node ID: %s", t.data.NodeID)
	log.Debugf("  Duration: %.2f seconds", t.data.Duration.Seconds())

	log.Debugf("Energy Statistics:")
	log.Debugf("  Total energy: %.2f J", t.data.TotalEnergy)
	log.Debugf("  Average power: %.2f W", t.data.AveragePower)
	log.Debugf("  CPU energy: %.2f J (utilization: %.2f%%)",
		t.data.CPUEnergy, t.data.CgroupStats.CPUStats.Utilization)
	log.Debugf("  GPU energy: %.2f J (utilization: %.2f%%)",
		t.data.GPUEnergy, t.data.CgroupStats.GPUStats.Utilization)

	log.Debugf("Resource Usage Statistics:")
	log.Debugf("  CPU utilization: %.2f%%", t.data.CgroupStats.CPUStats.Utilization)
	log.Debugf("  CPU usage: %.2f seconds", t.data.CgroupStats.CPUStats.UsageSeconds)
	log.Debugf("  GPU utilization: %.2f%%", t.data.CgroupStats.GPUStats.Utilization)
	log.Debugf("  GPU memory utilization: %.2f%%", t.data.CgroupStats.GPUStats.MemoryUtil)
	log.Debugf("  Memory utilization: %.2f%%", t.data.CgroupStats.MemoryStats.Utilization)
	log.Debugf("  Memory usage: %.2f MB", t.data.CgroupStats.MemoryStats.UsageMB)
	log.Debugf("  Disk read: %.2f MB (%.2f MB/s)",
		t.data.CgroupStats.IOStats.ReadMB, t.data.CgroupStats.IOStats.ReadMBPS)
	log.Debugf("  Disk write: %.2f MB (%.2f MB/s)",
		t.data.CgroupStats.IOStats.WriteMB, t.data.CgroupStats.IOStats.WriteMBPS)
	log.Debugf("  Disk read operations count: %d", t.data.CgroupStats.IOStats.ReadOperations)
	log.Debugf("  Disk write operations count: %d", t.data.CgroupStats.IOStats.WriteOperations)
	log.Debugf("  Disk read operations: %.2f IOPS", t.data.CgroupStats.IOStats.ReadOpsPerSec)
	log.Debugf("  Disk write operations: %.2f IOPS", t.data.CgroupStats.IOStats.WriteOpsPerSec)
}

func (m *JobMonitor) GetJobMetrics() *types.JobMetrics {
	metrics := &types.JobMetrics{}
	totalCPURequest := 0.0
	totalMemoryRequest := 0.0
	totalRuntime := 0.0

	cpuCores := float64(runtime.NumCPU())
	var memInfo syscall.Sysinfo_t
	syscall.Sysinfo(&memInfo)
	totalMemoryBytes := float64(memInfo.Totalram * uint64(memInfo.Unit))

	m.mutex.RLock()
	metrics.JobCount = len(m.jobs)

	for _, job := range m.jobs {
		totalCPURequest += job.resourceRequest.ReqCPU
		totalMemoryRequest += float64(job.resourceRequest.ReqMemory)
		totalRuntime += time.Since(job.data.StartTime).Minutes()
	}
	m.mutex.RUnlock()

	if metrics.JobCount > 0 {
		metrics.ReqCPURate = totalCPURequest / cpuCores
		metrics.AvgReqCPUPerJob = totalCPURequest / float64(metrics.JobCount)
		metrics.ReqMemoryRate = totalMemoryRequest / totalMemoryBytes
		metrics.AvgReqMemoryGBPerJob = (totalMemoryRequest / float64(metrics.JobCount)) / (1024 * 1024 * 1024)
		metrics.AvgJobRuntime = totalRuntime / float64(metrics.JobCount)
	}

	log.Debugf("ReqCPURate: %f", metrics.ReqCPURate)
	log.Debugf("AvgReqCPUPerJob: %f", metrics.AvgReqCPUPerJob)
	log.Debugf("ReqMemoryRate: %f", metrics.ReqMemoryRate)
	log.Debugf("AvgReqMemoryGBPerJob: %f", metrics.AvgReqMemoryGBPerJob)
	log.Debugf("AvgJobRuntime: %f", metrics.AvgJobRuntime)

	return metrics
}
