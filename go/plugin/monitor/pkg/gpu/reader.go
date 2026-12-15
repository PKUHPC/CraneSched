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

	initRetryBase = 5 * time.Second
	initRetryMax  = 60 * time.Second
)

var errNoGPUsDetected = errors.New("no GPU devices detected")

// NormalizeGPUType canonicalizes a configured GPU type string.
func NormalizeGPUType(gpuType string) GPUType {
	return GPUType(strings.ToLower(strings.TrimSpace(gpuType)))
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
	mu              sync.Mutex
	initMu          sync.Mutex
	manager         GPUManager
	newManager      func() GPUManager
	initialized     bool
	closing         bool
	closed          bool
	disableRetry    bool
	deviceCount     int
	initFailures    int
	lastInitAttempt time.Time
	retryBackoff    time.Duration
	now             func() time.Time
}

// NewBackend creates a shared GPU backend for gpuType and attempts initial discovery.
func NewBackend(gpuType string) *Backend {
	var (
		factory      func() GPUManager
		disableRetry bool
	)

	switch NormalizeGPUType(gpuType) {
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
	default:
		log.Warnf("Unsupported GPU type: %s, falling back to nvidia", gpuType)
		factory = func() GPUManager { return &NVMLManager{} }
		disableRetry = !withNVML
	}

	b := &Backend{newManager: factory, disableRetry: disableRetry}
	b.ensureInitialized()
	return b
}

// NewBackendWithFactory creates a Backend using a custom GPUManager factory
// and attempts initial discovery.
func NewBackendWithFactory(factory func() GPUManager) *Backend {
	b := &Backend{newManager: factory}
	b.ensureInitialized()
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
	if b.closed || b.closing {
		return nil, 0, false, false
	}
	if b.initialized {
		return b.manager, b.deviceCount, true, false
	}
	return nil, 0, false, b.canRetryLocked()
}

func (b *Backend) ensureInitialized() (GPUManager, int, bool) {
	b.mu.Lock()
	mgr, count, ready, retryable := b.checkStateLocked()
	b.mu.Unlock()
	if ready || !retryable {
		return mgr, count, ready
	}

	b.initMu.Lock()
	defer b.initMu.Unlock()

	b.mu.Lock()
	mgr, count, ready, retryable = b.checkStateLocked()
	if ready || !retryable {
		b.mu.Unlock()
		return mgr, count, ready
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
	if err != nil || b.closed || b.closing {
		shouldClose := b.manager == mgr
		if shouldClose {
			b.manager = nil
		}
		if err != nil && !b.closed && !b.closing {
			b.recordInitFailureLocked(err)
		}
		b.mu.Unlock()
		if shouldClose {
			_ = mgr.Close()
		}
		return nil, 0, false
	}
	recovered := b.initFailures > 0
	b.initialized = true
	b.deviceCount = count
	b.initFailures = 0
	b.retryBackoff = 0
	b.mu.Unlock()

	if recovered {
		log.Infof("GPU initialization recovered, detected %d GPUs", count)
	} else {
		log.Infof("detected %d GPUs", count)
	}
	return mgr, count, true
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

// Close stops new initializations, cancels any in-flight query, waits for any
// in-flight initialization to finish, and then closes the underlying GPUManager.
func (b *Backend) Close() error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	b.closing = true
	inFlight := b.manager
	b.mu.Unlock()

	if cm, ok := inFlight.(cancellableManager); ok {
		cm.cancelInFlight()
	}

	b.initMu.Lock()
	b.initMu.Unlock()

	b.mu.Lock()
	mgr := b.manager
	b.manager = nil
	b.mu.Unlock()

	if mgr != nil {
		if err := mgr.Close(); err != nil {
			return fmt.Errorf("failed to cleanup GPU manager: %w", err)
		}
	}
	return nil
}

type Reader struct {
	backend     *Backend
	ownsBackend bool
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

func (r *Reader) ensureDevicesLocked(count int) {
	if len(r.devices) < count {
		grown := make([]deviceState, count)
		copy(grown, r.devices)
		r.devices = grown
	}
}

func readSnapshot(mgr GPUManager) (map[int]deviceSample, bool, error) {
	sm, ok := mgr.(snapshotManager)
	if !ok {
		return nil, false, nil
	}
	samples, err := sm.snapshot()
	return samples, true, err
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

	state.lastPower = metrics.Power
	state.lastTime = currentTime
	return metrics
}

func (r *Reader) collect(indices []int, all bool) *types.GPUMetrics {
	if r.backend == nil {
		return &types.GPUMetrics{}
	}
	mgr, count, ok := r.backend.ensureInitialized()
	if !ok {
		log.Debug("no GPU available")
		return &types.GPUMetrics{}
	}

	snapshot, useSnapshot, err := readSnapshot(mgr)
	if err != nil {
		log.Errorf("Failed to collect metrics: %v", err)
		return &types.GPUMetrics{}
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	r.ensureDevicesLocked(count)
	now := clockNow(r.now)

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
		dm := r.recordSampleLocked(idx, sample, now)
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
		for _, idx := range indices {
			accumulate(idx)
		}
	}

	if activeDevices > 0 {
		metrics.Util /= float64(activeDevices)
		metrics.MemUtil /= float64(activeDevices)
		metrics.Temp /= float64(activeDevices)
	}
	return metrics
}

func (r *Reader) GetMetrics() *types.GPUMetrics {
	return r.collect(nil, true)
}

func (r *Reader) GetDeviceMetrics(index int) (*types.GPUMetrics, error) {
	if r.backend == nil {
		return nil, errNoGPUsDetected
	}
	mgr, count, ok := r.backend.ensureInitialized()
	if !ok {
		return nil, errNoGPUsDetected
	}
	if index < 0 || index >= count {
		return nil, fmt.Errorf("invalid device index: %d, total devices: %d", index, count)
	}

	snapshot, useSnapshot, err := readSnapshot(mgr)
	if err != nil {
		return nil, err
	}
	sample, err := readDeviceSample(mgr, snapshot, useSnapshot, index)
	if err != nil {
		return nil, err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	r.ensureDevicesLocked(count)
	return r.recordSampleLocked(index, sample, clockNow(r.now)), nil
}

func (r *Reader) GetBoundGpuMetrics(indices []int) *types.GPUMetrics {
	if len(indices) == 0 {
		return &types.GPUMetrics{}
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
