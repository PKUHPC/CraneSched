package gpu

import "testing"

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

func TestParseIxsmiOutputUnsupportedField(t *testing.T) {
	// Boards without a board-level power sensor print "[N/A]".
	out := []byte("0, GPU-abc, 00000000:01:00.0, 12, 34, 50, [N/A]\n")

	samples, err := parseIxsmiOutput(out)
	if err != nil {
		t.Fatalf("parseIxsmiOutput returned error: %v", err)
	}
	if samples[0].powerMw != 0 {
		t.Errorf("powerMw = %d, want 0 for [N/A]", samples[0].powerMw)
	}
	if samples[0].temp != 50 {
		t.Errorf("temp = %d, want 50", samples[0].temp)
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
