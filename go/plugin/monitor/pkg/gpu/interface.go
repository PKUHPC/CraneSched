// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package gpu

// DeviceSample holds metrics from a single point-in-time GPU sample.
type DeviceSample struct {
	PowerMw uint
	Temp    uint
	GPUUtil uint
	MemUtil uint
}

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

// snapshotManager is an optional interface for backends that read all devices
// in one call, avoiding per-metric torn reads across cache TTL boundaries.
type snapshotManager interface {
	sampleSnapshot() (map[int]DeviceSample, error)
}
