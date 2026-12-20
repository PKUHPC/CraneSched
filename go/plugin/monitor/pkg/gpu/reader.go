// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package gpu

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	logrus "github.com/sirupsen/logrus"

	"github.com/PKUHPC/CraneSched/go/plugin/monitor/pkg/types"
)

var log = logrus.WithField("component", "GPU")

type GPUType string

const (
	NVIDIA   GPUType = "nvidia"
	AMD      GPUType = "amd"
	ASCEND   GPUType = "ascend"
	ILUVATAR GPUType = "iluvatar"

	// MaxDevices bounds GPU device indices across monitoring and cgroup GRES binding.
	MaxDevices = 128

	initRetryBase              = 5 * time.Second
	initRetryMax               = 60 * time.Second
	deviceCountRefreshInterval = 5 * time.Second
)

var errNoGPUsDetected = errors.New("no GPU devices detected")

// NormalizeGPUType canonicalizes a configured GPU type string.
func NormalizeGPUType(gpuType string) GPUType {
	return GPUType(strings.ToLower(strings.TrimSpace(gpuType)))
}

// ResolveGPUType canonicalizes gpuType, defaulting empty values to NVIDIA for
// backwards compatibility with configs predating GPUType. The boolean reports
// whether the resolved GPU type is supported.
func ResolveGPUType(gpuType string) (GPUType, bool) {
	normalized := NormalizeGPUType(gpuType)
	switch normalized {
	case "", NVIDIA:
		return NVIDIA, true
	case ILUVATAR:
		return ILUVATAR, true
	default:
		return normalized, false
	}
}

// ValidateGPUType checks that gpuType names a supported GPU backend that is
// available in the current build.
func ValidateGPUType(gpuType string) (GPUType, error) {
	resolved, ok := ResolveGPUType(gpuType)
	if !ok {
		return resolved, fmt.Errorf("unsupported GPU type %q (supported: %s, %s)", gpuType, NVIDIA, ILUVATAR)
	}
	if resolved == NVIDIA && !withNVML {
		return resolved, fmt.Errorf("NVIDIA GPU monitoring requires monitor.so built with NVML (CHECK_GPU=1 / -tags with_nvml); disable Monitor.Enabled.Gpu or rebuild with NVML")
	}
	return resolved, nil
}

// ValidDeviceIndex reports whether index is within [0, MaxDevices).
func ValidDeviceIndex(index int) bool {
	return index >= 0 && index < MaxDevices
}

func clockNow(now func() time.Time) time.Time {
	if now != nil {
		return now()
	}
	return time.Now()
}

type deviceState struct {
	lastPower float64
	lastTime  time.Time
}

// Backend owns a shared GPUManager with bounded initialization retries so
// node and per-job Readers share one backend while keeping separate energy state.
type Backend struct {
	mu               sync.Mutex
	initMu           sync.Mutex
	readWG           sync.WaitGroup
	closeDone        chan struct{}
	closeErr         error
	manager          GPUManager
	newManager       func() GPUManager
	initialized      bool
	closing          bool
	closed           bool
	disableRetry     bool
	deviceCount      int
	initFailures     int
	lastInitAttempt  time.Time
	lastCountRefresh time.Time
	retryBackoff     time.Duration
	now              func() time.Time
}

// NewBackend creates a shared GPU backend for gpuType and attempts initial discovery.
func NewBackend(gpuType string) *Backend {
	resolved, ok := ResolveGPUType(gpuType)
	if !ok {
		log.Errorf("Unsupported GPU type: %s, GPU monitoring disabled", gpuType)
		return &Backend{disableRetry: true}
	}

	var (
		factory      func() GPUManager
		disableRetry bool
	)

	switch resolved {
	case NVIDIA:
		factory = func() GPUManager { return &NVMLManager{} }
		if !withNVML {
			log.Info("Using NVIDIA GPU without NVML")
			disableRetry = true
		} else {
			log.Info("Using NVIDIA GPU with NVML")
		}
	case ILUVATAR:
		factory = func() GPUManager { return NewIluvatarManager() }
		log.Info("Using Iluvatar CoreX GPU with ixsmi")
	}

	b := &Backend{newManager: factory, disableRetry: disableRetry}
	if _, _, ok := b.acquireRead(); ok {
		b.releaseRead()
	}
	return b
}

// NewBackendWithFactory creates a Backend using a custom GPUManager factory
// and attempts initial discovery.
func NewBackendWithFactory(factory func() GPUManager) *Backend {
	b := &Backend{newManager: factory}
	if _, _, ok := b.acquireRead(); ok {
		b.releaseRead()
	}
	return b
}

func (b *Backend) canRetryLocked() bool {
	if b.initFailures == 0 {
		return true
	}
	if b.disableRetry {
		return false
	}
	return clockNow(b.now).Sub(b.lastInitAttempt) >= b.retryBackoff
}

func (b *Backend) recordInitFailureLocked(err error) {
	b.initFailures++
	b.lastInitAttempt = clockNow(b.now)
	if b.retryBackoff == 0 {
		b.retryBackoff = initRetryBase
	} else {
		b.retryBackoff = min(b.retryBackoff*2, initRetryMax)
	}

	if b.initFailures == 1 {
		if b.disableRetry {
			log.WithError(err).Info("Init failed, will run in no GPU mode")
		} else {
			log.WithError(err).Infof("Init failed, will retry in %s", b.retryBackoff)
		}
	} else {
		log.WithError(err).Debugf("GPU re-init failed (attempt %d), next retry in %s", b.initFailures, b.retryBackoff)
	}
}

func (b *Backend) checkStateLocked() (mgr GPUManager, count int, ready, retryable bool) {
	if b.closed || b.closing || b.newManager == nil {
		return nil, 0, false, false
	}
	if b.initialized {
		return b.manager, b.deviceCount, true, false
	}
	return nil, 0, false, b.canRetryLocked()
}

// acquireRead returns an initialized GPUManager and pins it with readWG until
// releaseRead is called so Close cannot tear down the manager mid-read.
func (b *Backend) acquireRead() (GPUManager, int, bool) {
	b.mu.Lock()
	mgr, count, ready, retryable := b.checkStateLocked()
	if ready {
		b.readWG.Add(1)
		b.mu.Unlock()
		return mgr, count, true
	}
	b.mu.Unlock()
	if !retryable {
		return nil, 0, false
	}

	b.initMu.Lock()
	defer b.initMu.Unlock()

	b.mu.Lock()
	mgr, count, ready, retryable = b.checkStateLocked()
	if ready {
		b.readWG.Add(1)
		b.mu.Unlock()
		return mgr, count, true
	}
	if !retryable {
		b.mu.Unlock()
		return nil, 0, false
	}
	mgr = b.newManager()
	b.manager = mgr
	b.mu.Unlock()

	err := mgr.Init()
	if err == nil {
		count, err = mgr.GetDeviceCount()
	}
	if err == nil && count <= 0 {
		err = errNoGPUsDetected
	}
	if err == nil && count > MaxDevices {
		log.Warnf("GPU manager reported %d devices, clamping to %d", count, MaxDevices)
		count = MaxDevices
	}

	b.mu.Lock()
	closing := b.closed || b.closing
	if err != nil || closing {
		// initMu serializes initialization and Close waits on initMu before
		// clearing b.manager, so clearing unconditionally avoids interface comparison.
		b.manager = nil
		if err != nil && !closing {
			b.recordInitFailureLocked(err)
		}
		b.mu.Unlock()
		if closeErr := mgr.Close(); closeErr != nil {
			b.mu.Lock()
			if (b.closed || b.closing) && b.closeErr == nil {
				b.closeErr = fmt.Errorf("failed to cleanup GPU manager: %w", closeErr)
			}
			b.mu.Unlock()
		}
		return nil, 0, false
	}
	recovered := b.initFailures > 0
	b.initialized = true
	b.deviceCount = count
	b.lastCountRefresh = clockNow(b.now)
	b.initFailures = 0
	b.retryBackoff = 0
	b.readWG.Add(1)
	b.mu.Unlock()

	if recovered {
		log.Infof("GPU initialization recovered, detected %d GPUs", count)
	} else {
		log.Infof("detected %d GPUs", count)
	}
	return mgr, count, true
}

func (b *Backend) releaseRead() {
	b.readWG.Done()
}

func (b *Backend) growDeviceCount(minCount int) int {
	if minCount > MaxDevices {
		minCount = MaxDevices
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if minCount > b.deviceCount {
		b.deviceCount = minCount
		log.Infof("GPU device count grew to %d", b.deviceCount)
	}
	return b.deviceCount
}

func (b *Backend) refreshDeviceCount(mgr GPUManager) int {
	b.mu.Lock()
	if b.closed || b.closing || !b.initialized {
		count := b.deviceCount
		b.mu.Unlock()
		return count
	}
	now := clockNow(b.now)
	if !b.lastCountRefresh.IsZero() && now.Sub(b.lastCountRefresh) < deviceCountRefreshInterval {
		count := b.deviceCount
		b.mu.Unlock()
		return count
	}
	b.lastCountRefresh = now
	b.mu.Unlock()

	newCount, err := mgr.GetDeviceCount()
	if err != nil {
		log.WithError(err).Debug("Failed to refresh GPU device count")
		return b.DeviceCount()
	}
	if newCount > MaxDevices {
		log.Warnf("GPU manager reported %d devices, clamping to %d", newCount, MaxDevices)
		newCount = MaxDevices
	}
	return b.growDeviceCount(newCount)
}

// DeviceCount returns the currently discovered GPU count.
func (b *Backend) DeviceCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.deviceCount
}

// Cancel stops new initialization attempts and aborts any in-flight backend
// query so callers can unblock polling goroutines before Close.
func (b *Backend) Cancel() {
	b.mu.Lock()
	b.closing = true
	mgr := b.manager
	b.mu.Unlock()
	if cm, ok := mgr.(cancellableManager); ok {
		cm.cancelInFlight()
	}
}

// Close stops new initializations and reads, cancels any in-flight query,
// waits for in-flight initialization and active reads to drain, and then closes
// the underlying GPUManager. Concurrent callers wait for the same teardown.
func (b *Backend) Close() error {
	b.mu.Lock()
	if b.closeDone != nil {
		done := b.closeDone
		b.mu.Unlock()
		<-done
		return b.closeErr
	}
	done := make(chan struct{})
	b.closeDone = done
	b.closed = true
	b.closing = true
	inFlight := b.manager
	b.mu.Unlock()

	defer close(done)

	if cm, ok := inFlight.(cancellableManager); ok {
		cm.cancelInFlight()
	}

	b.initMu.Lock()
	b.initMu.Unlock()

	b.readWG.Wait()

	b.mu.Lock()
	mgr := b.manager
	b.manager = nil
	b.mu.Unlock()

	if mgr != nil {
		if err := mgr.Close(); err != nil {
			b.closeErr = fmt.Errorf("failed to cleanup GPU manager: %w", err)
		}
	}
	return b.closeErr
}

type Reader struct {
	backend     *Backend
	ownsBackend bool
	notBefore   time.Time
	mu          sync.Mutex
	devices     []deviceState
	now         func() time.Time
}

func NewGPUReader(gpuType string) *Reader {
	r := NewReaderFromBackend(NewBackend(gpuType))
	r.ownsBackend = true
	return r
}

// NewReaderFromBackend borrows an existing Backend without taking ownership of
// its lifecycle or triggering synchronous initialization.
func NewReaderFromBackend(backend *Backend) *Reader {
	return &Reader{backend: backend}
}

// NewReaderFromBackendSince borrows an existing Backend and ignores cached
// snapshots collected before notBefore (used by per-job readers).
func NewReaderFromBackendSince(backend *Backend, notBefore time.Time) *Reader {
	return &Reader{backend: backend, notBefore: notBefore}
}

func (r *Reader) ensureDevicesLocked(count int) {
	if len(r.devices) < count {
		grown := make([]deviceState, count)
		copy(grown, r.devices)
		r.devices = grown
	}
}

func readSnapshot(mgr GPUManager) (map[int]deviceSample, time.Time, time.Time, bool, error) {
	sm, ok := mgr.(snapshotManager)
	if !ok {
		return nil, time.Time{}, time.Time{}, false, nil
	}
	samples, startedAt, sampledAt, err := sm.snapshot()
	return samples, startedAt, sampledAt, true, err
}

func snapshotPredates(notBefore, startedAt, sampledAt time.Time) bool {
	if notBefore.IsZero() {
		return false
	}
	if !startedAt.IsZero() && startedAt.Before(notBefore) {
		return true
	}
	return !sampledAt.IsZero() && sampledAt.Before(notBefore)
}

func snapshotDeviceCount(snapshot map[int]deviceSample) int {
	count := 0
	for idx := range snapshot {
		if ValidDeviceIndex(idx) && idx+1 > count {
			count = idx + 1
		}
	}
	return count
}

func readDeviceSample(mgr GPUManager, snapshot map[int]deviceSample, useSnapshot bool, index int) (deviceSample, error) {
	if useSnapshot {
		sample, ok := snapshot[index]
		if !ok {
			return deviceSample{}, fmt.Errorf("no sample for device %d", index)
		}
		return sample, nil
	}

	device, err := mgr.GetDevice(index)
	if err != nil {
		return deviceSample{}, fmt.Errorf("failed to get device: %w", err)
	}
	power, err := device.GetPowerUsage()
	if err != nil {
		return deviceSample{}, fmt.Errorf("power metrics: %w", err)
	}
	gpuUtil, memUtil, err := device.GetUtilization()
	if err != nil {
		return deviceSample{}, fmt.Errorf("utilization metrics: %w", err)
	}
	temp, err := device.GetTemperature()
	if err != nil {
		return deviceSample{}, fmt.Errorf("temperature metrics: %w", err)
	}
	return deviceSample{powerMw: power, gpuUtil: gpuUtil, memUtil: memUtil, temp: temp}, nil
}

func (r *Reader) recordSampleLocked(index int, sample deviceSample, currentTime time.Time) *types.GPUMetrics {
	metrics := &types.GPUMetrics{
		Power:   float64(sample.powerMw) / 1000.0, // mW -> W
		Util:    float64(sample.gpuUtil),
		MemUtil: float64(sample.memUtil),
		Temp:    float64(sample.temp),
	}

	state := &r.devices[index]
	if !state.lastTime.IsZero() {
		if duration := currentTime.Sub(state.lastTime).Seconds(); duration > 0 {
			metrics.Energy = ((metrics.Power + state.lastPower) / 2) * duration
		}
	}

	if state.lastTime.IsZero() || currentTime.After(state.lastTime) {
		state.lastPower = metrics.Power
		state.lastTime = currentTime
	}
	return metrics
}

func (r *Reader) sampleTimestamp(useSnapshot bool, sampledAt time.Time) time.Time {
	if useSnapshot && !sampledAt.IsZero() {
		return sampledAt
	}
	return clockNow(r.now)
}

func (r *Reader) collect(indices []int, all bool) *types.GPUMetrics {
	if r.backend == nil {
		return nil
	}
	mgr, count, ok := r.backend.acquireRead()
	if !ok {
		log.Debug("no GPU available")
		return nil
	}
	defer r.backend.releaseRead()

	snapshot, startedAt, sampledAt, useSnapshot, err := readSnapshot(mgr)
	if err != nil {
		log.Errorf("Failed to collect metrics: %v", err)
		return nil
	}
	if useSnapshot {
		if sc := snapshotDeviceCount(snapshot); sc > count {
			count = r.backend.growDeviceCount(sc)
		}
		if snapshotPredates(r.notBefore, startedAt, sampledAt) {
			return nil
		}
	} else if all {
		count = r.backend.refreshDeviceCount(mgr)
	} else {
		for _, idx := range indices {
			if ValidDeviceIndex(idx) && idx >= count {
				count = r.backend.refreshDeviceCount(mgr)
				break
			}
		}
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	r.ensureDevicesLocked(count)

	metrics := &types.GPUMetrics{}
	activeDevices := 0
	accumulate := func(idx int) {
		if idx < 0 || idx >= count {
			log.Errorf("invalid device index: %d, total devices: %d", idx, count)
			return
		}
		sample, err := readDeviceSample(mgr, snapshot, useSnapshot, idx)
		if err != nil {
			log.Errorf("Failed to collect metrics: %v", err)
			return
		}
		dm := r.recordSampleLocked(idx, sample, r.sampleTimestamp(useSnapshot, sampledAt))
		metrics.Power += dm.Power
		metrics.Energy += dm.Energy
		metrics.Util += dm.Util
		metrics.MemUtil += dm.MemUtil
		metrics.Temp += dm.Temp
		activeDevices++
	}

	if all {
		for i := range count {
			accumulate(i)
		}
	} else {
		seen := make(map[int]struct{}, len(indices))
		for _, idx := range indices {
			if _, dup := seen[idx]; dup {
				continue
			}
			seen[idx] = struct{}{}
			accumulate(idx)
		}
	}

	if activeDevices == 0 {
		return nil
	}
	metrics.Util /= float64(activeDevices)
	metrics.MemUtil /= float64(activeDevices)
	metrics.Temp /= float64(activeDevices)
	return metrics
}

func (r *Reader) GetMetrics() *types.GPUMetrics {
	return r.collect(nil, true)
}

func (r *Reader) GetDeviceMetrics(index int) (*types.GPUMetrics, error) {
	if r.backend == nil {
		return nil, errNoGPUsDetected
	}
	mgr, count, ok := r.backend.acquireRead()
	if !ok {
		return nil, errNoGPUsDetected
	}
	defer r.backend.releaseRead()

	snapshot, startedAt, sampledAt, useSnapshot, err := readSnapshot(mgr)
	if err != nil {
		return nil, err
	}
	if useSnapshot {
		if sc := snapshotDeviceCount(snapshot); sc > count {
			count = r.backend.growDeviceCount(sc)
		}
		if snapshotPredates(r.notBefore, startedAt, sampledAt) {
			return nil, fmt.Errorf("snapshot predates reader start time")
		}
	} else if ValidDeviceIndex(index) && index >= count {
		count = r.backend.refreshDeviceCount(mgr)
	}
	if index < 0 || index >= count {
		return nil, fmt.Errorf("invalid device index: %d, total devices: %d", index, count)
	}

	sample, err := readDeviceSample(mgr, snapshot, useSnapshot, index)
	if err != nil {
		return nil, err
	}

	sampleTime := r.sampleTimestamp(useSnapshot, sampledAt)

	r.mu.Lock()
	defer r.mu.Unlock()

	r.ensureDevicesLocked(count)
	return r.recordSampleLocked(index, sample, sampleTime), nil
}

func (r *Reader) GetBoundGpuMetrics(indices []int) *types.GPUMetrics {
	if len(indices) == 0 {
		return nil
	}
	if len(indices) == 1 && indices[0] == -1 {
		return r.GetMetrics()
	}
	return r.collect(indices, false)
}

func (r *Reader) GetDeviceCount() int {
	if r.backend == nil {
		return 0
	}
	return r.backend.DeviceCount()
}

func (r *Reader) LogMetrics(metrics *types.GPUMetrics) {
	log.Debugf("GPU Metrics: power=%.2f W, energy=%.2f J, util=%.2f%%", metrics.Power, metrics.Energy, metrics.Util)
	log.Debugf("GPU Metrics: mem_util=%.2f%%, temp=%.1f°C", metrics.MemUtil, metrics.Temp)
}

func (r *Reader) Close() error {
	if r.ownsBackend && r.backend != nil {
		return r.backend.Close()
	}
	return nil
}
