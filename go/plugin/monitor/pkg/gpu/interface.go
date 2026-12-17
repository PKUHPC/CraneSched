// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package gpu

type GPUDevice interface {
	GetPowerUsage() (uint, error)
	GetTemperature() (uint, error)
	GetUtilization() (uint, uint, error)
	GetUUID() (string, error)
	GetPciInfo() (string, error)
}

type GPUManager interface {
	Init() error
	Close() error
	GetDeviceCount() (int, error)
	GetDevice(index int) (GPUDevice, error)
}

// deviceSample holds metrics from a single point-in-time GPU sample.
type deviceSample struct {
	uuid     string
	pciBusID string
	gpuUtil  uint
	memUtil  uint
	temp     uint
	powerMw  uint
}

// snapshotManager is implemented by backends that collect all devices in one
// immutable snapshot, avoiding per-metric torn reads across cache TTLs.
type snapshotManager interface {
	snapshot() (map[int]deviceSample, error)
}

// cancellableManager lets shutdown abort an in-flight backend query before
// tearing down the manager itself.
type cancellableManager interface {
	cancelInFlight()
}
