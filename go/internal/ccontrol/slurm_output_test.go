package ccontrol

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/PKUHPC/CraneSched/go/generated/protos"
	"github.com/PKUHPC/CraneSched/go/internal/util"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestNewSlurmNodeInfoKeepsNodeIdentitiesDistinct(t *testing.T) {
	node := &protos.CranedInfo{
		Hostname:     "crnd1",
		NodeHostname: "host01.example.com",
		NodeAddr:     "10.0.0.1",
	}

	got, err := newSlurmNodeInfo(node)
	if err != nil {
		t.Fatalf("newSlurmNodeInfo returned error: %v", err)
	}
	if got.Hostname != node.Hostname {
		t.Errorf("Hostname = %q, want canonical NodeName %q", got.Hostname, node.Hostname)
	}
	if got.NodeHostname != node.NodeHostname {
		t.Errorf("NodeHostname = %q, want %q", got.NodeHostname, node.NodeHostname)
	}
	if got.NodeAddr != node.NodeAddr {
		t.Errorf("NodeAddr = %q, want %q", got.NodeAddr, node.NodeAddr)
	}
}

func TestNativeCPUTextRoundsExactQueryValues(t *testing.T) {
	node := &protos.CranedInfo{
		ResTotal: &protos.ResourceInNodeV3{CpuCount: 4},
		ResAlloc: &protos.ResourceInNodeV3{CpuCount: 32.0 / 256},
		ResAvail: &protos.ResourceInNodeV3{CpuCount: 992.0 / 256},
	}
	if got := formatCpuInfo(node); got != "CPU=4.00 AllocCPU=0.13 FreeCPU=3.88" {
		t.Fatal(got)
	}
	partition := &protos.PartitionInfo{
		ResTotal: &protos.ResourceView{CpuCount: 4.125},
		ResAlloc: &protos.ResourceView{CpuCount: 0.125},
		ResAvail: &protos.ResourceView{CpuCount: 4},
	}
	if got := formatCpuResources(partition); got != "TotalCPU=4.13 AvailCPU=4.00 AllocCPU=0.13" {
		t.Fatal(got)
	}
}

func TestReservationFlexSlurmQueryFormat(t *testing.T) {
	reservation := &protos.ReservationInfo{
		ReservationName: "class", Flex: true,
		StartTime: timestamppb.New(time.Unix(100, 0)), Duration: durationpb.New(time.Hour),
		ResTotal: &protos.ResourceView{}, ResAvail: &protos.ResourceView{}, ResAlloc: &protos.ResourceView{},
	}
	compat, err := formatSlurmReservationsJSON(&protos.QueryReservationInfoReply{Ok: true, ReservationInfoList: []*protos.ReservationInfo{reservation}})
	if err != nil || !strings.Contains(compat, `"flex":true`) {
		t.Fatalf("compat JSON=%s err=%v", compat, err)
	}
}

func TestFormatSlurmNodesJSONIncludesDrainReasonMetadata(t *testing.T) {
	uid := uint32(1000)
	reasonTime := timestamppb.New(time.Unix(1700000000, 0))
	outageTime := timestamppb.New(time.Unix(1700003600, 0))
	drainedWithOutage := &protos.CranedInfo{
		Hostname:        "crnd1",
		ResourceState:   protos.CranedResourceState_CRANE_IDLE,
		ControlState:    protos.CranedControlState_CRANE_DRAIN,
		Responding:      true,
		StateReason:     "hardware maintenance",
		StateReasonUid:  &uid,
		StateReasonTime: reasonTime,
		Outage:          &protos.NodeOutage{Uid: 0, Time: outageTime},
	}
	autoDrainedNoUID := &protos.CranedInfo{
		Hostname:        "crnd-auto",
		ControlState:    protos.CranedControlState_CRANE_DRAIN,
		StateReason:     "Epilog failed (exit 7)",
		StateReasonTime: reasonTime,
	}
	healthy := &protos.CranedInfo{
		Hostname:       "crnd2",
		SystemBootTime: timestamppb.New(time.Unix(1700000000, 0)),
	}

	drainedJSON, err := formatSlurmNodesJSON(&protos.QueryCranedInfoReply{
		CranedInfoList: []*protos.CranedInfo{drainedWithOutage, autoDrainedNoUID},
	})
	if err != nil {
		t.Fatalf("formatSlurmNodesJSON(drained) error = %v", err)
	}
	for _, want := range []string{
		`"state_reason":"hardware maintenance"`,
		`"state_reason_uid":1000`,
		`"state_reason_time":"2023-11-14T22:13:20Z"`,
		`"outage":{"uid":0,"time":"2023-11-14T23:13:20Z"}`,
		`"hostname":"crnd-auto"`,
		`"state_reason":"Epilog failed (exit 7)"`,
	} {
		if !strings.Contains(drainedJSON, want) {
			t.Fatalf("drained JSON missing %s: %s", want, drainedJSON)
		}
	}

	var decoded struct {
		Nodes []map[string]any `json:"nodes"`
	}
	if err := json.Unmarshal([]byte(drainedJSON), &decoded); err != nil {
		t.Fatalf("json.Unmarshal(drainedJSON) error = %v", err)
	}
	if len(decoded.Nodes) != 2 {
		t.Fatalf("expected 2 nodes, got %d", len(decoded.Nodes))
	}
	if _, hasUID := decoded.Nodes[1]["state_reason_uid"]; hasUID {
		t.Fatalf("missing UID node should omit state_reason_uid: %s", drainedJSON)
	}

	healthyJSON, err := formatSlurmNodesJSON(&protos.QueryCranedInfoReply{CranedInfoList: []*protos.CranedInfo{healthy}})
	if err != nil {
		t.Fatalf("formatSlurmNodesJSON(healthy) error = %v", err)
	}
	for _, unwanted := range []string{`"state_reason"`, `"state_reason_uid"`, `"state_reason_time"`, `"outage"`} {
		if strings.Contains(healthyJSON, unwanted) {
			t.Fatalf("healthy JSON should omit %s: %s", unwanted, healthyJSON)
		}
	}
	if !strings.Contains(healthyJSON, `"system_boot_time":"2023-11-14T22:13:20Z"`) {
		t.Fatalf("healthy JSON missing normal timestamp field: %s", healthyJSON)
	}
}

func TestFormatSlurmNodesJSONDegradesMalformedAndSentinelTimestamps(t *testing.T) {
	uid := uint32(1000)
	malformedReasonNode := &protos.CranedInfo{
		Hostname:        "crnd-bad-reason-time",
		ControlState:    protos.CranedControlState_CRANE_DRAIN,
		StateReason:     "maintenance",
		StateReasonUid:  &uid,
		StateReasonTime: &timestamppb.Timestamp{Nanos: -1},
	}
	sentinelReasonNode := &protos.CranedInfo{
		Hostname:        "crnd-sentinel-time",
		ControlState:    protos.CranedControlState_CRANE_DRAIN,
		StateReason:     "sentinel",
		StateReasonUid:  &uid,
		StateReasonTime: &timestamppb.Timestamp{Seconds: util.MaxJobTimeStamp},
		Outage:          &protos.NodeOutage{Uid: 0, Time: &timestamppb.Timestamp{Seconds: util.MaxJobTimeStamp}},
	}
	malformedOutageAndBusyNode := &protos.CranedInfo{
		Hostname:     "crnd-bad-outage-time",
		ControlState: protos.CranedControlState_CRANE_DRAIN,
		StateReason:  "disk check",
		Outage:       &protos.NodeOutage{Uid: 0, Time: &timestamppb.Timestamp{Nanos: -1}},
		LastBusyTime: &timestamppb.Timestamp{Nanos: -1},
	}
	healthyNode := &protos.CranedInfo{
		Hostname:       "crnd-healthy",
		ResourceState:  protos.CranedResourceState_CRANE_IDLE,
		SystemBootTime: timestamppb.New(time.Unix(1700000000, 0)),
	}

	got, err := formatSlurmNodesJSON(&protos.QueryCranedInfoReply{
		CranedInfoList: []*protos.CranedInfo{
			malformedReasonNode,
			sentinelReasonNode,
			malformedOutageAndBusyNode,
			healthyNode,
		},
	})
	if err != nil {
		t.Fatalf("formatSlurmNodesJSON() error = %v", err)
	}
	if strings.Contains(got, "9999-12-31") {
		t.Fatalf("JSON unexpectedly leaked max timestamp sentinel: %s", got)
	}

	var decoded struct {
		Nodes []map[string]any `json:"nodes"`
	}
	if err := json.Unmarshal([]byte(got), &decoded); err != nil {
		t.Fatalf("json.Unmarshal() error = %v", err)
	}
	if len(decoded.Nodes) != 4 {
		t.Fatalf("expected all 4 nodes to be returned, got %d: %s", len(decoded.Nodes), got)
	}

	// Node 0: malformed state_reason_time omitted, reason & uid preserved.
	if decoded.Nodes[0]["hostname"] != "crnd-bad-reason-time" || decoded.Nodes[0]["state_reason"] != "maintenance" {
		t.Fatalf("unexpected node 0: %#v", decoded.Nodes[0])
	}
	if _, ok := decoded.Nodes[0]["state_reason_time"]; ok {
		t.Fatalf("node 0 should omit malformed state_reason_time: %#v", decoded.Nodes[0])
	}

	// Node 1: sentinel state_reason_time and sentinel outage.time omitted; outage.uid preserved.
	if _, ok := decoded.Nodes[1]["state_reason_time"]; ok {
		t.Fatalf("node 1 should omit sentinel state_reason_time: %#v", decoded.Nodes[1])
	}
	outage1, ok := decoded.Nodes[1]["outage"].(map[string]any)
	if !ok || outage1["uid"] != float64(0) {
		t.Fatalf("node 1 should keep outage.uid: %#v", decoded.Nodes[1])
	}
	if _, hasTime := outage1["time"]; hasTime {
		t.Fatalf("node 1 should omit sentinel outage.time: %#v", outage1)
	}

	// Node 2: malformed outage.time and last_busy_time omitted; outage.uid preserved.
	outage2, ok := decoded.Nodes[2]["outage"].(map[string]any)
	if !ok || outage2["uid"] != float64(0) {
		t.Fatalf("node 2 should keep outage.uid: %#v", decoded.Nodes[2])
	}
	if _, hasTime := outage2["time"]; hasTime {
		t.Fatalf("node 2 should omit malformed outage.time: %#v", outage2)
	}
	if _, hasBusy := decoded.Nodes[2]["last_busy_time"]; hasBusy {
		t.Fatalf("node 2 should omit malformed last_busy_time: %#v", decoded.Nodes[2])
	}

	// Node 3: healthy node returned intact without reason/outage fields.
	if decoded.Nodes[3]["hostname"] != "crnd-healthy" || decoded.Nodes[3]["system_boot_time"] != "2023-11-14T22:13:20Z" {
		t.Fatalf("unexpected healthy node: %#v", decoded.Nodes[3])
	}
	for _, field := range []string{"state_reason", "state_reason_uid", "state_reason_time", "outage"} {
		if _, present := decoded.Nodes[3][field]; present {
			t.Fatalf("healthy node should omit %s: %#v", field, decoded.Nodes[3])
		}
	}
}

func TestFormatSlurmNodesJSONPreservesEmptyReasonDrainMetadata(t *testing.T) {
	uid := uint32(1000)
	reasonTime := timestamppb.New(time.Unix(1700000000, 0))
	outageTime := timestamppb.New(time.Unix(1700003600, 0))
	emptyReasonDrained := &protos.CranedInfo{
		Hostname:        "crnd-empty-reason",
		ResourceState:   protos.CranedResourceState_CRANE_DOWN,
		ControlState:    protos.CranedControlState_CRANE_DRAIN,
		StateReason:     "",
		StateReasonUid:  &uid,
		StateReasonTime: reasonTime,
		Outage:          &protos.NodeOutage{Uid: 0, Time: outageTime},
	}

	got, err := formatSlurmNodesJSON(&protos.QueryCranedInfoReply{
		CranedInfoList: []*protos.CranedInfo{emptyReasonDrained},
	})
	if err != nil {
		t.Fatalf("formatSlurmNodesJSON() error = %v", err)
	}

	var decoded struct {
		Nodes []map[string]any `json:"nodes"`
	}
	if err := json.Unmarshal([]byte(got), &decoded); err != nil {
		t.Fatalf("json.Unmarshal() error = %v", err)
	}
	if len(decoded.Nodes) != 1 {
		t.Fatalf("expected 1 node, got %d", len(decoded.Nodes))
	}
	node := decoded.Nodes[0]
	if _, hasReason := node["state_reason"]; hasReason {
		t.Fatalf("empty state_reason should stay omitted in compat JSON: %s", got)
	}
	if node["state_reason_uid"] != float64(1000) {
		t.Fatalf("expected state_reason_uid=1000, got %#v", node["state_reason_uid"])
	}
	if node["state_reason_time"] != "2023-11-14T22:13:20Z" {
		t.Fatalf("expected state_reason_time preserved, got %#v", node["state_reason_time"])
	}
	outage, ok := node["outage"].(map[string]any)
	if !ok || outage["uid"] != float64(0) || outage["time"] != "2023-11-14T23:13:20Z" {
		t.Fatalf("expected outage preserved, got %#v", node["outage"])
	}
}
