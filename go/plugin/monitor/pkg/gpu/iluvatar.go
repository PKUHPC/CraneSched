// SPDX-License-Identifier: AGPL-3.0-or-later

package gpu

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	ixsmiBinary = "ixsmi"
	// minor_number rather than index: ixsmi documents it as the N in
	// /dev/iluvatar<N>, which is how job GRES bindings name a device.
	// Every field backing the GPUDevice interface is read in one invocation,
	// so a poll cycle costs a single ixsmi process instead of one per metric.
	ixsmiQueryFields = "minor_number,uuid,pci.bus_id,utilization.gpu,utilization.memory,temperature.gpu,gpu.power.draw"
	ixsmiQueryFormat = "csv,noheader,nounits"
	ixsmiFieldCount  = 7
	ixsmiCacheTTL    = 500 * time.Millisecond
	ixsmiTimeout     = 5 * time.Second
	// ixsmi reports watts while the GPUDevice contract is milliwatts.
	ixsmiPowerScale = 1000
	// Matches MaxDevices so a corrupted row cannot drive the
	// device-state allocation that Reader sizes from GetDeviceCount.
	ixsmiMaxDevices = MaxDevices
	// No utilization percentage, temperature or power reading comes near this,
	// so the bound only rejects corrupted values, which would otherwise
	// overflow uint on a 32-bit build once scaled to milliwatts.
	ixsmiMaxMetric = 1e6
	// The driver names each node after the minor_number ixsmi reports, so the
	// nodes give a device count even while a query is failing.
	ixsmiDeviceNodePrefix = "/dev/iluvatar"
)

// ixsmiFallbackPaths covers installations whose corex bin directory is missing
// from the minimal PATH systemd gives cplugind.
var ixsmiFallbackPaths = []string{
	"/usr/bin/ixsmi",
	"/usr/local/bin/ixsmi",
	"/usr/local/corex/bin/ixsmi",
}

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
	binary    string
	samples   map[int]iluvatarSample
	err       error
	sampledAt time.Time

	// ctx is cancelled by Close so shutdown does not wait out the timeout of a
	// hung ixsmi. Both fields are written once at construction, before the
	// manager is shared, so Close may read cancel without holding mu.
	ctx    context.Context
	cancel context.CancelFunc

	// Test hooks: nil means the real ixsmi, clock and device nodes.
	queryFn     func() (map[int]iluvatarSample, error)
	now         func() time.Time
	nodeCountFn func() int
}

type IluvatarDevice struct {
	manager *IluvatarManager
	index   int
}

func NewIluvatarManager() *IluvatarManager {
	ctx, cancel := context.WithCancel(context.Background())
	return &IluvatarManager{ctx: ctx, cancel: cancel}
}

// resolveIxsmiBinary prefers PATH and falls back to the locations CoreX
// installs into, since cplugind does not inherit a login shell's PATH.
func resolveIxsmiBinary() (string, error) {
	if path, err := exec.LookPath(ixsmiBinary); err == nil {
		return path, nil
	}

	for _, path := range ixsmiFallbackPaths {
		info, err := os.Stat(path)
		if err == nil && !info.IsDir() && info.Mode().Perm()&0111 != 0 {
			return path, nil
		}
	}

	return "", fmt.Errorf("%s not found in PATH nor in %v: %w",
		ixsmiBinary, ixsmiFallbackPaths, exec.ErrNotFound)
}

func runIxsmiQuery(parent context.Context, binary string) (map[int]iluvatarSample, error) {
	ctx, cancel := context.WithTimeout(parent, ixsmiTimeout)
	defer cancel()

	out, err := exec.CommandContext(ctx, binary,
		"--query-gpu="+ixsmiQueryFields,
		"--format="+ixsmiQueryFormat).Output()
	if err != nil {
		return nil, fmt.Errorf("ixsmi query failed: %w", describeIxsmiExecError(ctx, err, out))
	}
	return parseIxsmiOutput(out)
}

// describeIxsmiExecError surfaces what Output() hides: ExitError.Error() is
// only "exit status 255", while the reason an unsupported field, a driver
// fault or a permission problem failed is in the captured output, and a
// cancelled context turns into the opaque "signal: killed".
func describeIxsmiExecError(ctx context.Context, err error, stdout []byte) error {
	detail := ""
	if exitErr, ok := errors.AsType[*exec.ExitError](err); ok {
		// ixsmi reports an invalid field on stdout rather than stderr, so
		// both streams have to be considered to explain a non-zero exit.
		if detail = firstLine(exitErr.Stderr); detail == "" {
			detail = firstLine(stdout)
		}
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		if detail != "" {
			return fmt.Errorf("%w: %w: %s", err, ctxErr, detail)
		}
		return fmt.Errorf("%w: %w", err, ctxErr)
	}
	if detail != "" {
		return fmt.Errorf("%w: %s", err, detail)
	}
	return err
}

// firstLine keeps a diagnostic short enough to belong in a log line.
func firstLine(out []byte) string {
	const maxRunes = 200

	for line := range strings.SplitSeq(string(out), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		runes := []rune(line)
		if len(runes) > maxRunes {
			return string(runes[:maxRunes]) + "..."
		}
		return line
	}
	return ""
}

func parseIxsmiOutput(out []byte) (map[int]iluvatarSample, error) {
	samples := make(map[int]iluvatarSample)
	for line := range strings.SplitSeq(string(out), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}

		fields := strings.Split(line, ",")
		if len(fields) != ixsmiFieldCount {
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
		if index < 0 || index >= ixsmiMaxDevices {
			log.Warnf("Ignoring ixsmi device index %d outside [0, %d)", index, ixsmiMaxDevices)
			continue
		}

		samples[index] = iluvatarSample{
			uuid:     fields[1],
			pciBusID: fields[2],
			gpuUtil:  ixsmiMetricToUint(parseIxsmiMetric(fields[3])),
			memUtil:  ixsmiMetricToUint(parseIxsmiMetric(fields[4])),
			temp:     ixsmiMetricToUint(parseIxsmiMetric(fields[5])),
			// Scaled before rounding: a 40.75 W reading is 40750 mW, not 40000.
			powerMw: ixsmiMetricToUint(parseIxsmiMetric(fields[6]) * ixsmiPowerScale),
		}
	}

	if len(samples) == 0 {
		return nil, errors.New("ixsmi returned no usable device rows")
	}
	return samples, nil
}

// parseIxsmiMetric yields a finite, non-negative reading, mapping anything
// else onto 0 so one unsupported field does not discard the whole device.
func parseIxsmiMetric(field string) float64 {
	if field == "" || isIxsmiSentinel(field) {
		return 0
	}

	value, err := strconv.ParseFloat(field, 64)
	if err != nil {
		log.Warnf("Unparseable ixsmi metric %q: %v", field, err)
		return 0
	}
	// ParseFloat accepts "NaN" and "+Inf", and both compare false against a
	// lower bound; converting either to uint yields architecture-dependent
	// garbage, as does a value large enough to wrap once scaled.
	if math.IsNaN(value) || math.IsInf(value, 0) || value < 0 || value > ixsmiMaxMetric {
		log.Warnf("Discarding out-of-range ixsmi metric %q", field)
		return 0
	}
	return value
}

// isIxsmiSentinel reports whether a field is ixsmi's placeholder for a sensor
// the board does not expose. It repeats on every poll, so it must not warn.
func isIxsmiSentinel(field string) bool {
	// The tested CoreX releases print the bracketed "[N/A]"; the bare
	// spellings are accepted as well so a release that drops the brackets does
	// not turn each poll into a warning.
	if strings.HasPrefix(field, "[") {
		return true
	}
	switch strings.ToLower(field) {
	case "n/a", "not supported", "unknown":
		return true
	}
	return false
}

func ixsmiMetricToUint(value float64) uint {
	return uint(math.Round(value))
}

func (m *IluvatarManager) query() (map[int]iluvatarSample, error) {
	if m.queryFn != nil {
		return m.queryFn()
	}

	ctx := m.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	return runIxsmiQuery(ctx, m.binary)
}

func (m *IluvatarManager) deviceNodeCount() int {
	if m.nodeCountFn != nil {
		return m.nodeCountFn()
	}

	matches, err := filepath.Glob(ixsmiDeviceNodePrefix + "*")
	if err != nil {
		return 0
	}
	return deviceNodeCountFromPaths(matches)
}

// deviceNodeCountFromPaths spans the highest minor number present, matching
// how GetDeviceCount treats sample indices.
func deviceNodeCountFromPaths(paths []string) int {
	highest := -1
	for _, path := range paths {
		minor, err := strconv.Atoi(strings.TrimPrefix(path, ixsmiDeviceNodePrefix))
		if err != nil || minor < 0 || minor >= ixsmiMaxDevices {
			continue
		}
		if minor > highest {
			highest = minor
		}
	}
	return highest + 1
}

func (m *IluvatarManager) clock() time.Time {
	if m.now != nil {
		return m.now()
	}
	return time.Now()
}

func (m *IluvatarManager) snapshot() (map[int]iluvatarSample, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if !m.sampledAt.IsZero() && m.clock().Sub(m.sampledAt) < ixsmiCacheTTL {
		return m.samples, m.err
	}

	// A failure is cached like a success: a wedged ixsmi costs one timeout per
	// collection cycle instead of one per device, while the next cycle retries.
	m.samples, m.err = m.query()
	m.sampledAt = m.clock()
	return m.samples, m.err
}

func (m *IluvatarManager) sampleSnapshot() (map[int]DeviceSample, error) {
	raw, err := m.snapshot()
	if err != nil {
		return nil, err
	}
	samples := make(map[int]DeviceSample, len(raw))
	for index, s := range raw {
		samples[index] = DeviceSample{
			PowerMw: s.powerMw,
			Temp:    s.temp,
			GPUUtil: s.gpuUtil,
			MemUtil: s.memUtil,
		}
	}
	return samples, nil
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
	if m.queryFn == nil {
		binary, err := resolveIxsmiBinary()
		if err != nil {
			return err
		}

		m.mu.Lock()
		m.binary = binary
		m.mu.Unlock()
	}

	if _, err := m.snapshot(); err != nil {
		// A query can fail while the driver is still settling after boot, and
		// Reader decides once whether a node has GPUs without ever revisiting
		// it. Falling back to the device nodes keeps collection enabled, and
		// the cached-failure TTL retries the query on the next poll, so the
		// node starts reporting again as soon as ixsmi recovers.
		count := m.deviceNodeCount()
		if count == 0 {
			return err
		}
		log.Warnf("ixsmi query failed during init but %d Iluvatar device nodes are present, "+
			"retrying on the next poll: %v", count, err)
	}
	return nil
}

func (m *IluvatarManager) Close() error {
	// Cancelled outside the lock: snapshot holds mu for the whole query, so a
	// hung ixsmi would otherwise keep shutdown waiting for its timeout.
	if m.cancel != nil {
		m.cancel()
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	m.samples = nil
	m.err = nil
	m.sampledAt = time.Time{}
	return nil
}

// GetDeviceCount spans the highest device present rather than counting parsed
// rows: callers enumerate 0..count-1 and map those onto /dev/iluvatar<N>, so a
// row dropped from a snapshot must not hide the physical devices behind it.
// Reader sizes its device list once, which is why the driver's own inventory
// is consulted even when the query succeeded: a row missing from the very
// first snapshot would otherwise exclude that card for the plugin's lifetime.
// A gap only surfaces as a per-device error that the next snapshot clears.
func (m *IluvatarManager) GetDeviceCount() (int, error) {
	samples, err := m.snapshot()
	if err != nil {
		if count := m.deviceNodeCount(); count > 0 {
			return count, nil
		}
		return 0, err
	}

	count := 0
	for index := range samples {
		if index+1 > count {
			count = index + 1
		}
	}
	if nodes := m.deviceNodeCount(); nodes > count {
		count = nodes
	}
	return count, nil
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
