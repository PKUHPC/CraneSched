// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

package db

import (
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	influxdb2 "github.com/influxdata/influxdb-client-go/v2"

	"github.com/PKUHPC/CraneSched/go/plugin/monitor/pkg/config"
	"github.com/PKUHPC/CraneSched/go/plugin/monitor/pkg/types"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestInfluxDBWritesAttachProductionTimeoutDeadline(t *testing.T) {
	var seen []time.Duration
	httpClient := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			deadline, ok := req.Context().Deadline()
			if !ok {
				t.Errorf("%s %s missing context deadline", req.Method, req.URL.Path)
			} else {
				seen = append(seen, time.Until(deadline))
			}
			return &http.Response{
				StatusCode: http.StatusNoContent,
				Body:       io.NopCloser(strings.NewReader("")),
				Header:     make(http.Header),
			}, nil
		}),
	}
	client := influxdb2.NewClientWithOptions(
		"http://influx.invalid:8086",
		"test-token",
		influxdb2.DefaultOptions().SetHTTPClient(httpClient),
	)
	defer client.Close()

	inst := &InfluxDB{
		client:     client,
		org:        "test-org",
		nodeBucket: "node-bucket",
		jobBucket:  "job-bucket",
		enabled:    config.Enabled{GPU: true},
	}

	if err := inst.SaveNodeEnergy(&types.NodeData{NodeID: "n1", JobMetrics: &types.JobMetrics{}}); err != nil {
		t.Fatalf("SaveNodeEnergy error: %v", err)
	}
	if err := inst.SaveJobEnergy(&types.JobData{
		JobID:     1,
		NodeID:    "n1",
		StartTime: time.Unix(1000, 0),
		EndTime:   time.Unix(1005, 0),
		Duration:  5 * time.Second,
	}); err != nil {
		t.Fatalf("SaveJobEnergy error: %v", err)
	}

	if len(seen) != 2 {
		t.Fatalf("captured %d write requests with deadlines, want 2", len(seen))
	}
	const wantWriteTimeout = 10 * time.Second
	for i, rem := range seen {
		if rem <= wantWriteTimeout-2*time.Second || rem > wantWriteTimeout+time.Second {
			t.Errorf("write %d deadline remaining = %s, want near %s", i, rem, wantWriteTimeout)
		}
	}
}

func TestSaveNodeEnergyWithoutEnergySourcePreservesSystemMetrics(t *testing.T) {
	var payloads []string
	httpClient := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			b, _ := io.ReadAll(req.Body)
			payloads = append(payloads, string(b))
			return &http.Response{
				StatusCode: http.StatusNoContent,
				Body:       io.NopCloser(strings.NewReader("")),
				Header:     make(http.Header),
			}, nil
		}),
	}
	client := influxdb2.NewClientWithOptions(
		"http://influx.invalid:8086",
		"test-token",
		influxdb2.DefaultOptions().SetHTTPClient(httpClient),
	)
	defer client.Close()

	inst := &InfluxDB{
		client:     client,
		org:        "test-org",
		nodeBucket: "node-bucket",
		enabled:    config.Enabled{System: true},
	}
	err := inst.SaveNodeEnergy(&types.NodeData{
		NodeID:     "n1",
		SystemLoad: types.SystemLoadMetrics{CPUUtil: 37},
		JobMetrics: &types.JobMetrics{},
	})
	if err != nil {
		t.Fatalf("SaveNodeEnergy(System only) error: %v", err)
	}
	if len(payloads) != 1 {
		t.Fatalf("writes = %d, want 1", len(payloads))
	}
	if !strings.Contains(payloads[0], "cpu_utilization=37") {
		t.Errorf("missing cpu_utilization in payload: %s", payloads[0])
	}
	if strings.Contains(payloads[0], "energy_source=") || strings.Contains(payloads[0], "total_energy_j=") {
		t.Errorf("unexpected energy metadata when no energy source is enabled: %s", payloads[0])
	}

	disabledInst := &InfluxDB{client: client, org: "test-org", nodeBucket: "node-bucket"}
	if err := disabledInst.SaveNodeEnergy(&types.NodeData{NodeID: "n1", JobMetrics: &types.JobMetrics{}}); err == nil {
		t.Fatal("expected error when no monitoring source is enabled")
	}
}
