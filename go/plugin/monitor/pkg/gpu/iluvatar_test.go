// SPDX-License-Identifier: AGPL-3.0-or-later

package gpu

import (
	"context"
	"errors"
	"os/exec"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

// fakeIxsmi drives a manager without the binary or the wall clock, so the
// cache behaviour can be asserted rather than waited out.
type fakeIxsmi struct {
	calls   int
	samples map[int]deviceSample
	err     error
	now     time.Time
	nodes   int
}

func newFakeManager(f *fakeIxsmi) *IluvatarManager {
	f.now = time.Unix(0, 0)
	return &IluvatarManager{
		queryFn: func() (map[int]deviceSample, error) {
			f.calls++
			return f.samples, f.err
		},
		now: func() time.Time { return f.now },
		// Hermetic by default: the host running the tests may well have its
		// own /dev/iluvatar nodes.
		nodeCountFn: func() int { return f.nodes },
	}
}

func (f *fakeIxsmi) advance(d time.Duration) { f.now = f.now.Add(d) }

func TestDeviceNodeCountFromPaths(t *testing.T) {
	paths := []string{
		"/dev/iluvatar0",
		"/dev/iluvatar3",
		"/dev/iluvatarctl",
		"/dev/iluvatar999",
	}
	if got := deviceNodeCountFromPaths(paths); got != 4 {
		t.Errorf("count = %d, want 4 (highest valid minor is 3)", got)
	}
	if got := deviceNodeCountFromPaths(nil); got != 0 {
		t.Errorf("count = %d, want 0", got)
	}
}

func TestInitSurvivesTransientQueryFailure(t *testing.T) {
	// Reader decides once whether a node has GPUs, so a query that fails while
	// the driver settles after boot must not disable collection for good.
	fake := &fakeIxsmi{err: errors.New("ixsmi query failed: signal: killed"), nodes: 4}
	m := newFakeManager(fake)

	if err := m.Init(); err != nil {
		t.Fatalf("Init returned %v, want nil while device nodes are present", err)
	}

	count, err := m.GetDeviceCount()
	if err != nil {
		t.Fatalf("GetDeviceCount returned error: %v", err)
	}
	if count != 4 {
		t.Fatalf("count = %d, want the 4 device nodes", count)
	}

	// Once ixsmi recovers, the next poll past the TTL must start reporting.
	fake.advance(ixsmiCacheTTL)
	fake.err = nil
	fake.samples = map[int]deviceSample{0: {uuid: "GPU-0", temp: 42}}

	device, err := m.GetDevice(0)
	if err != nil {
		t.Fatalf("GetDevice after recovery: %v", err)
	}
	if temp, err := device.GetTemperature(); err != nil || temp != 42 {
		t.Errorf("GetTemperature() = (%d, %v), want (42, nil)", temp, err)
	}
}

func TestInitFailsWithoutDeviceNodes(t *testing.T) {
	wantErr := errors.New("ixsmi query failed")
	m := newFakeManager(&fakeIxsmi{err: wantErr, nodes: 0})

	if err := m.Init(); !errors.Is(err, wantErr) {
		t.Fatalf("Init returned %v, want %v", err, wantErr)
	}
}

func TestParseIxsmiOutput(t *testing.T) {
	// Captured from `ixsmi --query-gpu=... --format=csv,noheader,nounits`
	// on a 4x MR-V100 node.
	out := []byte(`0, GPU-776b9fd1-540a-5f8f-87b0-8c83260aba12, 00000000:01:00.0, 0, 96, 44, 40
1, GPU-3953cbaf-4c39-59fc-97b8-ecdc22210a4b, 00000000:81:00.0, 7, 1, 45, 39
`)

	samples, err := parseIxsmiOutput(out)
	if err != nil {
		t.Fatalf("parseIxsmiOutput returned error: %v", err)
	}
	if len(samples) != 2 {
		t.Fatalf("expected 2 devices, got %d", len(samples))
	}

	first := samples[0]
	if first.uuid != "GPU-776b9fd1-540a-5f8f-87b0-8c83260aba12" {
		t.Errorf("uuid = %q", first.uuid)
	}
	if first.pciBusID != "00000000:01:00.0" {
		t.Errorf("pciBusID = %q", first.pciBusID)
	}
	if first.gpuUtil != 0 || first.memUtil != 96 {
		t.Errorf("utilization = (%d, %d), want (0, 96)", first.gpuUtil, first.memUtil)
	}
	if first.temp != 44 {
		t.Errorf("temp = %d, want 44", first.temp)
	}
	// ixsmi reports watts; the GPUDevice contract is milliwatts.
	if first.powerMw != 40000 {
		t.Errorf("powerMw = %d, want 40000", first.powerMw)
	}

	if samples[1].gpuUtil != 7 {
		t.Errorf("second device gpuUtil = %d, want 7", samples[1].gpuUtil)
	}
}

func TestParseIxsmiOutputKeepsSubWattPrecision(t *testing.T) {
	out := []byte("0, GPU-abc, 00000000:01:00.0, 12, 34, 50, 40.75\n" +
		"1, GPU-def, 00000000:81:00.0, 12, 34, 50, 0.9\n")

	samples, err := parseIxsmiOutput(out)
	if err != nil {
		t.Fatalf("parseIxsmiOutput returned error: %v", err)
	}
	if samples[0].powerMw != 40750 {
		t.Errorf("powerMw = %d, want 40750", samples[0].powerMw)
	}
	if samples[1].powerMw != 900 {
		t.Errorf("powerMw = %d, want 900", samples[1].powerMw)
	}
}

func TestParseIxsmiMetricSentinels(t *testing.T) {
	// Sensors a board does not expose, in the spellings CoreX releases use.
	for _, field := range []string{"[N/A]", "[Not Supported]", "N/A", "not supported", ""} {
		if got := parseIxsmiMetric(field); got != 0 {
			t.Errorf("parseIxsmiMetric(%q) = %v, want 0", field, got)
		}
	}
}

func TestParseIxsmiMetricRejectsNonFinite(t *testing.T) {
	// ParseFloat accepts all of these, and none survives a cast to uint.
	for _, field := range []string{"NaN", "+Inf", "-Inf", "-1", "1e30"} {
		if got := parseIxsmiMetric(field); got != 0 {
			t.Errorf("parseIxsmiMetric(%q) = %v, want 0", field, got)
		}
	}
}

func TestParseIxsmiOutputRejectsEmpty(t *testing.T) {
	if _, err := parseIxsmiOutput([]byte("\n\n")); err == nil {
		t.Fatal("expected an error when no device rows are present")
	}
}

func TestParseIxsmiOutputSkipsMalformedRow(t *testing.T) {
	out := []byte("garbage row\n0, GPU-abc, 00000000:01:00.0, 12, 34, 50, 60\n")

	samples, err := parseIxsmiOutput(out)
	if err != nil {
		t.Fatalf("parseIxsmiOutput returned error: %v", err)
	}
	if len(samples) != 1 {
		t.Fatalf("expected the malformed row to be skipped, got %d devices", len(samples))
	}
}

func TestParseIxsmiOutputRejectsOutOfRangeIndex(t *testing.T) {
	// A negative index would hide every device behind GetDeviceCount's
	// highest+1, and a huge one would size Reader.init's slice allocation.
	out := []byte("-1, GPU-abc, 00000000:01:00.0, 12, 34, 50, 60\n" +
		"128, GPU-def, 00000000:81:00.0, 12, 34, 50, 60\n" +
		"99999999, GPU-ghi, 00000000:C1:00.0, 12, 34, 50, 60\n")

	if _, err := parseIxsmiOutput(out); err == nil {
		t.Fatal("expected out-of-range indices to leave no usable rows")
	}

	out = append(out, []byte("3, GPU-jkl, 00000000:C2:00.0, 12, 34, 50, 60\n")...)
	samples, err := parseIxsmiOutput(out)
	if err != nil {
		t.Fatalf("parseIxsmiOutput returned error: %v", err)
	}
	if len(samples) != 1 {
		t.Fatalf("expected only the in-range row, got %d devices", len(samples))
	}
	if _, ok := samples[3]; !ok {
		t.Error("expected device 3 to survive")
	}
}

func TestGetDeviceCountSpansHighestIndex(t *testing.T) {
	// Device 1 dropped out of the snapshot: devices 0 and 2 must both stay
	// reachable, so the count has to be 3 rather than the two rows parsed.
	m := newFakeManager(&fakeIxsmi{samples: map[int]deviceSample{
		0: {uuid: "GPU-0"},
		2: {uuid: "GPU-2"},
	}})

	count, err := m.GetDeviceCount()
	if err != nil {
		t.Fatalf("GetDeviceCount returned error: %v", err)
	}
	if count != 3 {
		t.Fatalf("count = %d, want 3", count)
	}

	if _, err := m.GetDevice(2); err != nil {
		t.Errorf("device 2 unreachable: %v", err)
	}
	if _, err := m.GetDevice(1); err == nil {
		t.Error("expected the missing device to report an error")
	}
}

func TestGetDeviceCountSpansDeviceNodes(t *testing.T) {
	// The highest-index row is missing from the very first snapshot. Reader
	// sizes its device list once, so the driver's inventory has to win or
	// device 3 stays excluded for the lifetime of the plugin.
	m := newFakeManager(&fakeIxsmi{
		samples: map[int]deviceSample{0: {uuid: "GPU-0"}, 1: {uuid: "GPU-1"}},
		nodes:   4,
	})

	count, err := m.GetDeviceCount()
	if err != nil {
		t.Fatalf("GetDeviceCount returned error: %v", err)
	}
	if count != 4 {
		t.Fatalf("count = %d, want the 4 device nodes", count)
	}
}

func TestSnapshotCachesFailureAndRetriesAfterTTL(t *testing.T) {
	// Without a cached failure, every device in a collection cycle pays its
	// own query timeout; with one that never expires, the node never recovers.
	wantErr := errors.New("ixsmi query failed")
	fake := &fakeIxsmi{err: wantErr}
	m := newFakeManager(fake)

	for i := 0; i < 8; i++ {
		if _, _, _, err := m.snapshot(); !errors.Is(err, wantErr) {
			t.Fatalf("snapshot err = %v, want %v", err, wantErr)
		}
	}
	if fake.calls != 1 {
		t.Errorf("ixsmi invoked %d times within the TTL, want 1", fake.calls)
	}

	fake.advance(ixsmiCacheTTL)
	fake.err = nil
	fake.samples = map[int]deviceSample{0: {uuid: "GPU-0", temp: 42}}

	samples, startedAt, sampledAt, err := m.snapshot()
	if err != nil {
		t.Fatalf("snapshot did not recover after the TTL expired: %v", err)
	}
	if !startedAt.Equal(fake.now) || !sampledAt.Equal(fake.now) {
		t.Errorf("timestamps = (started=%v, sampled=%v), want %v", startedAt, sampledAt, fake.now)
	}
	if fake.calls != 2 {
		t.Errorf("ixsmi invoked %d times, want a single retry", fake.calls)
	}
	if samples[0].temp != 42 {
		t.Errorf("temp = %d, want 42", samples[0].temp)
	}
}

func TestSnapshotServesSuccessFromCache(t *testing.T) {
	fake := &fakeIxsmi{samples: map[int]deviceSample{0: {uuid: "GPU-0"}}}
	m := newFakeManager(fake)

	for i := 0; i < 5; i++ {
		if _, _, _, err := m.snapshot(); err != nil {
			t.Fatalf("snapshot returned error: %v", err)
		}
	}
	if fake.calls != 1 {
		t.Errorf("ixsmi invoked %d times within the TTL, want 1", fake.calls)
	}
}

func TestIluvatarDeviceGetters(t *testing.T) {
	fake := &fakeIxsmi{samples: map[int]deviceSample{
		1: {
			uuid:     "GPU-3953cbaf",
			pciBusID: "00000000:81:00.0",
			gpuUtil:  83,
			memUtil:  96,
			temp:     53,
			powerMw:  90500,
		},
	}}
	m := newFakeManager(fake)

	device, err := m.GetDevice(1)
	if err != nil {
		t.Fatalf("GetDevice returned error: %v", err)
	}

	if power, err := device.GetPowerUsage(); err != nil || power != 90500 {
		t.Errorf("GetPowerUsage() = (%d, %v), want (90500, nil)", power, err)
	}
	if temp, err := device.GetTemperature(); err != nil || temp != 53 {
		t.Errorf("GetTemperature() = (%d, %v), want (53, nil)", temp, err)
	}
	gpuUtil, memUtil, err := device.GetUtilization()
	if err != nil || gpuUtil != 83 || memUtil != 96 {
		t.Errorf("GetUtilization() = (%d, %d, %v), want (83, 96, nil)", gpuUtil, memUtil, err)
	}
	if uuid, err := device.GetUUID(); err != nil || uuid != "GPU-3953cbaf" {
		t.Errorf("GetUUID() = (%q, %v)", uuid, err)
	}
	if pci, err := device.GetPciInfo(); err != nil || pci != "00000000:81:00.0" {
		t.Errorf("GetPciInfo() = (%q, %v)", pci, err)
	}

	// One ixsmi invocation has to serve every getter of the cycle.
	if fake.calls != 1 {
		t.Errorf("ixsmi invoked %d times, want 1", fake.calls)
	}
}

func TestDescribeIxsmiExecErrorUsesStdout(t *testing.T) {
	// ixsmi prints "Field ... is not a valid field to query." on stdout and
	// exits 255, so an empty stderr must not swallow the only diagnostic.
	cmd := exec.Command("sh", "-c", `echo 'Field "x" is not a valid field to query.'; exit 255`)
	stdout, err := cmd.Output()
	if err == nil {
		t.Fatal("expected the helper command to fail")
	}

	got := describeIxsmiExecError(context.Background(), err, stdout)
	if !strings.Contains(got.Error(), "not a valid field to query") {
		t.Errorf("error = %q, want it to carry the stdout diagnostic", got)
	}
	if !errors.Is(got, err) {
		t.Error("wrapping must keep the original error inspectable")
	}

	timeoutCtx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	gotTimeout := describeIxsmiExecError(timeoutCtx, err, stdout)
	if !errors.Is(gotTimeout, context.DeadlineExceeded) {
		t.Errorf("timeout error = %v, want context.DeadlineExceeded in chain", gotTimeout)
	}
	if !strings.Contains(gotTimeout.Error(), "not a valid field to query") {
		t.Errorf("timeout error = %q, want partial output detail preserved", gotTimeout)
	}
}

func TestFirstLineTruncates(t *testing.T) {
	if got := firstLine([]byte("\n\n  hello  \nworld\n")); got != "hello" {
		t.Errorf("firstLine = %q, want %q", got, "hello")
	}
	if got := firstLine(nil); got != "" {
		t.Errorf("firstLine(nil) = %q, want empty", got)
	}

	long := strings.Repeat("x", 500)
	if got := firstLine([]byte(long)); len(got) != 203 {
		t.Errorf("firstLine length = %d, want 203", len(got))
	}

	multiByte := strings.Repeat("中", 250)
	gotUTF8 := firstLine([]byte(multiByte))
	if !utf8.ValidString(gotUTF8) {
		t.Errorf("firstLine produced invalid UTF-8: %q", gotUTF8)
	}
	if gotRunes := utf8.RuneCountInString(gotUTF8); gotRunes != 203 {
		t.Errorf("firstLine rune count = %d, want 203", gotRunes)
	}
}

func TestCloseClearsCache(t *testing.T) {
	fake := &fakeIxsmi{samples: map[int]deviceSample{0: {uuid: "GPU-0"}}}
	m := newFakeManager(fake)

	if _, _, _, err := m.snapshot(); err != nil {
		t.Fatalf("snapshot returned error: %v", err)
	}
	if err := m.Close(); err != nil {
		t.Fatalf("Close returned error: %v", err)
	}
	if !m.startedAt.IsZero() || !m.sampledAt.IsZero() || m.samples != nil || m.err != nil {
		t.Error("Close must drop the cached snapshot")
	}
}
