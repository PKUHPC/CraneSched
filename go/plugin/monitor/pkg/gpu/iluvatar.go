package gpu

import (
	"context"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	ixsmiBinary = "ixsmi"
	// Every field backing the GPUDevice interface is read in one invocation,
	// so a poll cycle costs a single ixsmi process instead of one per metric.
	ixsmiQueryFields = "index,uuid,pci.bus_id,utilization.gpu,utilization.memory,temperature.gpu,gpu.power.draw"
	ixsmiQueryFormat = "csv,noheader,nounits"
	ixsmiCacheTTL    = 500 * time.Millisecond
	ixsmiTimeout     = 5 * time.Second
	// ixsmi reports watts while the GPUDevice contract is milliwatts.
	ixsmiPowerScale = 1000
)

type iluvatarSample struct {
	uuid     string
	pciBusID string
	gpuUtil  uint
	memUtil  uint
	temp     uint
	powerMw  uint
}

type IluvatarManager struct {
	mu        sync.Mutex
	samples   map[int]iluvatarSample
	err       error
	sampledAt time.Time
}

type IluvatarDevice struct {
	manager *IluvatarManager
	index   int
}

func runIxsmiQuery() (map[int]iluvatarSample, error) {
	ctx, cancel := context.WithTimeout(context.Background(), ixsmiTimeout)
	defer cancel()

	out, err := exec.CommandContext(ctx, ixsmiBinary,
		"--query-gpu="+ixsmiQueryFields,
		"--format="+ixsmiQueryFormat).Output()
	if err != nil {
		return nil, fmt.Errorf("ixsmi query failed: %v", err)
	}
	return parseIxsmiOutput(out)
}

func parseIxsmiOutput(out []byte) (map[int]iluvatarSample, error) {
	samples := make(map[int]iluvatarSample)
	for _, line := range strings.Split(string(out), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}

		fields := strings.Split(line, ",")
		if len(fields) != 7 {
			log.Warnf("Unexpected ixsmi row with %d fields: %q", len(fields), line)
			continue
		}
		for i := range fields {
			fields[i] = strings.TrimSpace(fields[i])
		}

		index, err := strconv.Atoi(fields[0])
		if err != nil {
			log.Warnf("Unparseable ixsmi device index %q: %v", fields[0], err)
			continue
		}

		samples[index] = iluvatarSample{
			uuid:     fields[1],
			pciBusID: fields[2],
			gpuUtil:  parseIxsmiUint(fields[3]),
			memUtil:  parseIxsmiUint(fields[4]),
			temp:     parseIxsmiUint(fields[5]),
			powerMw:  parseIxsmiUint(fields[6]) * ixsmiPowerScale,
		}
	}

	if len(samples) == 0 {
		return nil, fmt.Errorf("ixsmi returned no usable device rows")
	}
	return samples, nil
}

// parseIxsmiUint maps the "[N/A]" ixsmi prints for metrics a board does not
// expose onto 0, so one unsupported field does not discard the whole device.
func parseIxsmiUint(field string) uint {
	if field == "" || strings.HasPrefix(field, "[N/A") {
		return 0
	}
	value, err := strconv.ParseFloat(field, 64)
	if err != nil {
		log.Warnf("Unparseable ixsmi metric %q: %v", field, err)
		return 0
	}
	if value < 0 {
		return 0
	}
	return uint(value)
}

func (m *IluvatarManager) snapshot() (map[int]iluvatarSample, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if !m.sampledAt.IsZero() && time.Since(m.sampledAt) < ixsmiCacheTTL {
		return m.samples, m.err
	}

	// A failure is cached like a success: a wedged ixsmi costs one timeout per
	// collection cycle instead of one per device, while the next cycle retries.
	m.samples, m.err = runIxsmiQuery()
	m.sampledAt = time.Now()
	return m.samples, m.err
}

func (m *IluvatarManager) sample(index int) (iluvatarSample, error) {
	samples, err := m.snapshot()
	if err != nil {
		return iluvatarSample{}, err
	}
	s, ok := samples[index]
	if !ok {
		return iluvatarSample{}, fmt.Errorf("no ixsmi sample for device %d", index)
	}
	return s, nil
}

func (m *IluvatarManager) Init() error {
	if _, err := exec.LookPath(ixsmiBinary); err != nil {
		return fmt.Errorf("%s not found in PATH: %v", ixsmiBinary, err)
	}
	if _, err := m.snapshot(); err != nil {
		return err
	}
	return nil
}

func (m *IluvatarManager) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.samples = nil
	m.err = nil
	m.sampledAt = time.Time{}
	return nil
}

// GetDeviceCount spans the highest index ixsmi reported rather than counting
// rows: callers enumerate 0..count-1 and map those onto /dev/iluvatar<N>, so a
// row dropped mid-snapshot must not hide the physical devices behind it. The
// gap itself surfaces as a per-device error that the next snapshot clears.
func (m *IluvatarManager) GetDeviceCount() (int, error) {
	samples, err := m.snapshot()
	if err != nil {
		return 0, err
	}

	highest := -1
	for index := range samples {
		if index > highest {
			highest = index
		}
	}
	return highest + 1, nil
}

func (m *IluvatarManager) GetDevice(index int) (GPUDevice, error) {
	if _, err := m.sample(index); err != nil {
		return nil, err
	}
	return &IluvatarDevice{manager: m, index: index}, nil
}

func (d *IluvatarDevice) GetPowerUsage() (uint, error) {
	s, err := d.manager.sample(d.index)
	if err != nil {
		return 0, err
	}
	return s.powerMw, nil
}

func (d *IluvatarDevice) GetTemperature() (uint, error) {
	s, err := d.manager.sample(d.index)
	if err != nil {
		return 0, err
	}
	return s.temp, nil
}

func (d *IluvatarDevice) GetUtilization() (uint, uint, error) {
	s, err := d.manager.sample(d.index)
	if err != nil {
		return 0, 0, err
	}
	return s.gpuUtil, s.memUtil, nil
}

func (d *IluvatarDevice) GetUUID() (string, error) {
	s, err := d.manager.sample(d.index)
	if err != nil {
		return "", err
	}
	return s.uuid, nil
}

func (d *IluvatarDevice) GetPciInfo() (string, error) {
	s, err := d.manager.sample(d.index)
	if err != nil {
		return "", err
	}
	return s.pciBusID, nil
}
