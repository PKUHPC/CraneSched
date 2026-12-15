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

	defaultInitRetryBase = 5 * time.Second
	defaultInitRetryMax  = 60 * time.Second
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

type deviceState struct {
	index     int
	lastPower float64
	lastTime  time.Time
}

// Backend manages a shared GPUManager lifecycle with bounded initialization
// retries so multiple Readers (node and per-job) reuse one backend without
// sharing per-reader energy integration state.
type Backend struct {
	mu              sync.Mutex
	initMu          sync.Mutex
	manager         GPUManager
	newManager      func() GPUManager
	initialized     bool
	closed          bool
	disableRetry    bool
	deviceCount     int
	initFailures    int
	lastInitAttempt time.Time
	retryBackoff    time.Duration
	initRetryBase   time.Duration
	initRetryMax    time.Duration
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

	b := newBackendWithFactory(factory, disableRetry)
	b.ensureInitialized()
	return b
}

// NewBackendWithFactory creates a Backend using a custom GPUManager factory
// and attempts initial discovery.
func NewBackendWithFactory(factory func() GPUManager) *Backend {
	b := newBackendWithFactory(factory, false)
	b.ensureInitialized()
	return b
}

func newBackendWithFactory(factory func() GPUManager, disableRetry bool) *Backend {
	return &Backend{
		newManager:    factory,
		disableRetry:  disableRetry,
		initRetryBase: defaultInitRetryBase,
		initRetryMax:  defaultInitRetryMax,
	}
}

func (b *Backend) clock() time.Time {
	if b.now != nil {
		return b.now()
	}
	return time.Now()
}

func (b *Backend) canRetryLocked() bool {
	if b.initFailures == 0 {
		return true
	}
	if b.disableRetry {
		return false
	}
	return b.clock().Sub(b.lastInitAttempt) >= b.retryBackoff
}

func (b *Backend) recordInitFailureLocked(err error) {
	b.initFailures++
	b.lastInitAttempt = b.clock()
	if b.retryBackoff == 0 {
		b.retryBackoff = b.initRetryBase
	} else {
		b.retryBackoff = min(b.retryBackoff*2, b.initRetryMax)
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

func (b *Backend) ensureInitialized() (GPUManager, int, bool) {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil, 0, false
	}
	if b.initialized {
		mgr, count := b.manager, b.deviceCount
		b.mu.Unlock()
		return mgr, count, true
	}
	if !b.canRetryLocked() {
		b.mu.Unlock()
		return nil, 0, false
	}
	b.mu.Unlock()

	b.initMu.Lock()
	defer b.initMu.Unlock()

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil, 0, false
	}
	if b.initialized {
		mgr, count := b.manager, b.deviceCount
		b.mu.Unlock()
		return mgr, count, true
	}
	if !b.canRetryLocked() {
		b.mu.Unlock()
		return nil, 0, false
	}
	mgr := b.newManager()
	b.manager = mgr
	b.mu.Unlock()

	err := mgr.Init()
	var count int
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
	if err != nil {
		b.mu.Lock()
		shouldClose := b.manager == mgr
		if shouldClose {
			b.manager = nil
		}
		if !b.closed {
			b.recordInitFailureLocked(err)
		}
		b.mu.Unlock()
		if shouldClose {
			_ = mgr.Close()
		}
		return nil, 0, false
	}

	b.mu.Lock()
	if b.closed {
		shouldClose := b.manager == mgr
		if shouldClose {
			b.manager = nil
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

// Close shuts down the underlying GPUManager and waits for any in-flight
// initialization attempt to finish.
func (b *Backend) Close() error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	mgr := b.manager
	b.manager = nil
	b.mu.Unlock()

	var closeErr error
	if mgr != nil {
		closeErr = mgr.Close()
	}

	b.initMu.Lock()
	b.initMu.Unlock()

	if closeErr != nil {
		return fmt.Errorf("failed to cleanup GPU manager: %w", closeErr)
	}
	return nil
}

type Reader struct {
	backend     *Backend
	ownsBackend bool
	mu          sync.Mutex
	devices     []*deviceState
	now         func() time.Time
}

func NewGPUReader(gpuType string) *Reader {
	backend := NewBackend(gpuType)
	r := NewReaderFromBackend(backend)
	r.ownsBackend = true
	return r
}

// NewReaderFromBackend constructs a Reader that borrows an existing Backend
// without taking ownership of its lifecycle or triggering synchronous init.
func NewReaderFromBackend(backend *Backend) *Reader {
	return &Reader{
		backend: backend,
	}
}

func (r *Reader) clock() time.Time {
	if r.now != nil {
		return r.now()
	}
	return time.Now()
}

func (r *Reader) ensureDevicesLocked(count int) {
	if len(r.devices) >= count {
		return
	}
	for i := len(r.devices); i < count; i++ {
		r.devices = append(r.devices, &deviceState{index: i})
	}
}

func readDeviceSample(mgr GPUManager, index int) (DeviceSample, error) {
	device, err := mgr.GetDevice(index)
	if err != nil {
		return DeviceSample{}, fmt.Errorf("failed to get device: %w", err)
	}

	power, err := device.GetPowerUsage()
	if err != nil {
		return DeviceSample{}, fmt.Errorf("power metrics: %w", err)
	}

	gpuUtil, memUtil, err := device.GetUtilization()
	if err != nil {
		return DeviceSample{}, fmt.Errorf("utilization metrics: %w", err)
	}

	temp, err := device.GetTemperature()
	if err != nil {
		return DeviceSample{}, fmt.Errorf("temperature metrics: %w", err)
	}

	return DeviceSample{
		PowerMw: power,
		GPUUtil: gpuUtil,
		MemUtil: memUtil,
		Temp:    temp,
	}, nil
}

func (r *Reader) recordSampleLocked(index int, sample DeviceSample, currentTime time.Time) *types.GPUMetrics {
	metrics := &types.GPUMetrics{
		Power:   float64(sample.PowerMw) / 1000.0, // mW -> W
		Util:    float64(sample.GPUUtil),
		MemUtil: float64(sample.MemUtil),
		Temp:    float64(sample.Temp),
	}

	state := r.devices[index]
	if !state.lastTime.IsZero() {
		if duration := currentTime.Sub(state.lastTime).Seconds(); duration > 0 {
			averagePower := (metrics.Power + state.lastPower) / 2
			metrics.Energy = averagePower * duration
		}
	}

	state.lastPower = metrics.Power
	state.lastTime = currentTime

	return metrics
}

func (r *Reader) collectWithManager(mgr GPUManager, count int, indices []int) *types.GPUMetrics {
	var (
		snapshot    map[int]DeviceSample
		useSnapshot bool
	)
	if sm, ok := mgr.(snapshotManager); ok {
		s, err := sm.sampleSnapshot()
		if err != nil {
			log.Errorf("Failed to collect metrics: %v", err)
			return &types.GPUMetrics{}
		}
		snapshot = s
		useSnapshot = true
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	r.ensureDevicesLocked(count)
	now := r.clock()

	metrics := &types.GPUMetrics{}
	activeDevices := 0

	for _, idx := range indices {
		if idx < 0 || idx >= count {
			log.Errorf("invalid device index: %d, total devices: %d", idx, count)
			continue
		}

		var (
			sample DeviceSample
			err    error
		)
		if useSnapshot {
			var found bool
			sample, found = snapshot[idx]
			if !found {
				err = fmt.Errorf("no sample for device %d", idx)
			}
		} else {
			sample, err = readDeviceSample(mgr, idx)
		}
		if err != nil {
			log.Errorf("Failed to collect metrics: %v", err)
			continue
		}

		deviceMetrics := r.recordSampleLocked(idx, sample, now)
		metrics.Power += deviceMetrics.Power
		metrics.Energy += deviceMetrics.Energy
		metrics.Util += deviceMetrics.Util
		metrics.MemUtil += deviceMetrics.MemUtil
		metrics.Temp += deviceMetrics.Temp
		activeDevices++
	}

	if activeDevices > 0 {
		metrics.Util /= float64(activeDevices)
		metrics.MemUtil /= float64(activeDevices)
		metrics.Temp /= float64(activeDevices)
	}

	return metrics
}

func (r *Reader) GetMetrics() *types.GPUMetrics {
	if r.backend == nil {
		return &types.GPUMetrics{}
	}

	mgr, count, ok := r.backend.ensureInitialized()
	if !ok {
		log.Debug("no GPU available")
		return &types.GPUMetrics{}
	}

	indices := make([]int, count)
	for i := range count {
		indices[i] = i
	}
	return r.collectWithManager(mgr, count, indices)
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

	var (
		sample DeviceSample
		err    error
	)
	if sm, ok := mgr.(snapshotManager); ok {
		var snapshot map[int]DeviceSample
		snapshot, err = sm.sampleSnapshot()
		if err == nil {
			var found bool
			sample, found = snapshot[index]
			if !found {
				err = fmt.Errorf("no sample for device %d", index)
			}
		}
	} else {
		sample, err = readDeviceSample(mgr, index)
	}
	if err != nil {
		return nil, err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	r.ensureDevicesLocked(count)
	return r.recordSampleLocked(index, sample, r.clock()), nil
}

func (r *Reader) GetBoundGpuMetrics(indices []int) *types.GPUMetrics {
	if r.backend == nil || len(indices) == 0 {
		return &types.GPUMetrics{}
	}

	if len(indices) == 1 && indices[0] == -1 {
		return r.GetMetrics()
	}

	mgr, count, ok := r.backend.ensureInitialized()
	if !ok {
		log.Debug("no GPU available")
		return &types.GPUMetrics{}
	}

	return r.collectWithManager(mgr, count, indices)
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
