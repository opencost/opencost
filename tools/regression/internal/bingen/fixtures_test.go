package bingen

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
)

func mustJSON(t *testing.T, v any) Object {
	t.Helper()
	encoded, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	var out Object
	if err := json.Unmarshal(encoded, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func loadFixture(t *testing.T, name string) Object {
	t.Helper()
	data, err := os.ReadFile("../../" + name)
	if err != nil {
		t.Fatal(err)
	}
	var out Object
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func clone(t *testing.T, o Object) Object { return mustJSON(t, o) }

// outputs is a complete decoded completed day for baseline.json or network-cost.json.
// The numbers are the fixture's own expectations written out by hand: node CPU
// 2 cores x 24 h x 0.031611, node memory 4 GiB x 24 h x 0.004237 per GiB-hour.
type outputs struct {
	decoded  map[string]Object
	fixture  Object
	scenario Object
	api      APIResponses
}

const (
	testPod       = "pod-000000 pod-uid-1"
	testContainer = "container-0"
	assetKey      = "pilot/Node/node-000000"
)

var testWindow = Object{"start": "2026-12-12T00:00:00Z", "end": "2026-12-13T00:00:00Z"}

func newOutputs(t *testing.T, fixtureName string) outputs {
	t.Helper()
	fixture := loadFixture(t, fixtureName)
	network := fixtureName == "network-cost.json"
	scenario := Object{"source": "prometheus", "scenario": strings.TrimSuffix(fixtureName, ".json"), "podUid": "pod-uid-1", "container": testContainer,
		"clusterUid": "cluster-uid-1", "namespaceUid": "ns-uid-1", "nodeUid": "node-uid-1", "anchor": "2026-12-13T00:00:00Z"}
	labels := Object{"team": "payments.core", "environment": "production"}
	allocation := Object{
		"window": testWindow, "start": testWindow["start"], "end": testWindow["end"],
		"properties":   Object{"cluster": "pilot", "node": "node-000000", "namespace": "default", "pod": testPod, "container": testContainer, "providerID": "pilot-provider", "labels": labels},
		"cpuCoreHours": 12, "cpuCoreRequestAverage": 0.5, "cpuCoreUsageAverage": 0.25,
		"ramByteHours": 25769803776, "ramByteRequestAverage": 1073741824, "ramByteUsageAverage": 805306368,
		"cpuCost": 0.379332, "ramCost": 0.101688,
		"networkCost": 0, "networkCrossZoneCost": 0, "networkCrossRegionCost": 0, "networkInternetCost": 0,
		"networkNatGatewayEgressCost": 0, "networkNatGatewayIngressCost": 0, "networkCostAdjustment": 0,
		"gpuCost": 0, "gpuCostAdjustment": 0, "cpuCostAdjustment": 0, "ramCostAdjustment": 0,
		"loadBalancerCost": 0, "loadBalancerCostAdjustment": 0, "pvCostAdjustment": 0, "externalCost": 0, "sharedCost": 0,
		"pvs": nil,
	}
	if network {
		allocation["networkCost"], allocation["networkCrossZoneCost"], allocation["networkCrossRegionCost"], allocation["networkInternetCost"] = 9.28125, 0.84375, 1.6875, 6.75
	}
	assetProperties := Object{"cluster": "pilot", "name": "node-000000", "providerID": "pilot-provider"}
	asset := Object{
		"Window": testWindow, "Start": testWindow["start"], "End": testWindow["end"], "Properties": assetProperties, "Labels": Object{},
		"CPUCoreHours": 48, "RAMByteHours": 103079215104, "CPUCost": 1.517328, "RAMCost": 0.406752,
		"GPUHours": 0, "GPUCost": 0, "Adjustment": 0,
	}
	region := Object{"unit": "c", "values": Object{"avg": 2}}
	memory := Object{"unit": "B", "values": Object{"avg": 4294967296}}
	nodeResources := Object{"cpu": region, "memory": memory}
	kubemodel := Object{
		"window":     testWindow,
		"cluster":    Object{"uid": "cluster-uid-1", "provider": "Custom", "region": "test-region", "start": testWindow["start"], "end": testWindow["end"]},
		"namespaces": Object{"ns-uid-1": Object{"uid": "ns-uid-1", "name": "default", "start": testWindow["start"], "end": testWindow["end"]}},
		"nodes": Object{"node-uid-1": Object{"uid": "node-uid-1", "name": "node-000000", "providerId": "pilot-provider", "labels": Object{},
			"resourceCapacities": nodeResources, "resourcesAllocatable": nodeResources, "start": testWindow["start"], "end": testWindow["end"]}},
		"pods": Object{"pod-uid-1": Object{"uid": "pod-uid-1", "name": "pod-000000", "namespaceUid": "ns-uid-1", "nodeUid": "node-uid-1", "labels": labels, "start": testWindow["start"], "end": testWindow["end"]}},
		"containers": Object{"pod-uid-1/" + testContainer: Object{"name": testContainer, "podUid": "pod-uid-1", "start": testWindow["start"], "end": testWindow["end"],
			"resourceRequests":     Object{"cpu": Object{"unit": "c", "values": Object{"avg": 0.5}}, "memory": Object{"unit": "B", "values": Object{"avg": 1073741824}}},
			"cpuCoreAllocationAvg": 0.5, "cpuCoreUsageAvg": 0.25, "ramBytesAllocationAvg": 1073741824, "ramBytesUsageAvg": 805306368}},
	}
	insights := Object{}
	if network {
		detail := func(endpoint, direction, kind string, bytes, cost float64) Object {
			return Object{"endPoint": endpoint, "trafficDirection": direction, "trafficType": kind, "bytes": bytes, "cost": cost}
		}
		insights["pilot/default/pod-000000"] = Object{"cluster": "pilot", "namespace": "default", "pod": "pod-000000",
			"networkCost": 9.28125, "networkCrossZoneCost": 0.84375, "networkCrossRegionCost": 1.6875, "networkInternetCost": 6.75,
			"networkDetails": Object{
				"unknownService/Egress/CrossZone": detail("unknownService", "Egress", "CrossZone", 90596966400, 0.84375), "unknownService/Ingress/CrossZone": detail("unknownService", "Ingress", "CrossZone", 45298483200, 0),
				"unknownService/Egress/CrossRegion": detail("unknownService", "Egress", "CrossRegion", 90596966400, 1.6875), "unknownService/Ingress/CrossRegion": detail("unknownService", "Ingress", "CrossRegion", 45298483200, 0),
				"external-api/Egress/Internet": detail("external-api", "Egress", "Internet", 90596966400, 6.75), "external-api/Ingress/Internet": detail("external-api", "Ingress", "Internet", 45298483200, 0),
			}}
	}
	decoded := map[string]Object{
		"allocation":      {"window": testWindow, "raw": Object{"pilot/node-000000/default/" + testPod + "/" + testContainer: allocation}},
		"asset":           {"window": testWindow, "raw": Object{assetKey: asset}, "assets": Object{assetKey: Object{"type": "Node"}}},
		"network-insight": {"window": testWindow, "networkInsights": insights},
		"kubemodel":       kubemodel,
	}
	for kind, value := range decoded {
		decoded[kind] = mustJSON(t, value)
	}
	apiKey := "default/" + testPod + "/" + testContainer
	apiRow := Object{"window": testWindow, "properties": allocation["properties"], "cpuCost": 0.37933, "ramCost": 0.10169,
		"networkCost": allocation["networkCost"], "networkCrossZoneCost": allocation["networkCrossZoneCost"], "networkCrossRegionCost": allocation["networkCrossRegionCost"], "networkInternetCost": allocation["networkInternetCost"],
		"cpuCoreHours": 12, "ramByteHours": 25769803776, "cpuCoreUsageAverage": 0.25, "ramByteUsageAverage": 805306368}
	api := APIResponses{
		Allocation: mustJSON(t, Object{"code": 200, "data": []any{Object{apiKey: apiRow}}}),
		Summary: mustJSON(t, Object{"code": 200, "data": Object{"window": testWindow, "sets": []any{Object{"allocations": Object{apiKey: Object{
			"cpuCost": 0.379332, "ramCost": 0.101688, "networkCost": allocation["networkCost"], "cpuCoreUsageAverage": 0.25, "ramByteUsageAverage": 805306368}}}}}}),
		Assets: mustJSON(t, Object{"code": 200, "data": Object{assetKey: Object{"properties": assetProperties, "labels": Object{}, "window": testWindow,
			"cpuCost": 1.517328, "ramCost": 0.406752, "cpuCoreHours": 48, "ramByteHours": 103079215104}}}),
		Idle:   mustJSON(t, Object{"code": 200, "data": []any{Object{"__idle__": Object{"window": testWindow, "cpuCost": 1.138, "ramCost": 0.30506}}}}),
		CSVRow: map[string]string{"CPUCost": "0.379332", "RAMCost": "0.101688", "NetworkCost": ftoa(allocation["networkCost"]), "CPUCoreUsageAverage": "0.25", "RAMBytesUsageAverage": "805306368"},
	}
	return outputs{decoded, fixture, scenario, api}
}

func ftoa(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func (o outputs) clone(t *testing.T) outputs {
	c := outputs{decoded: map[string]Object{}, fixture: o.fixture, scenario: o.scenario}
	for k, v := range o.decoded {
		c.decoded[k] = clone(t, v)
	}
	c.api = APIResponses{Allocation: clone(t, o.api.Allocation), Summary: clone(t, o.api.Summary), Assets: clone(t, o.api.Assets), Idle: clone(t, o.api.Idle), CSVRow: map[string]string{}}
	for k, v := range o.api.CSVRow {
		c.api.CSVRow[k] = v
	}
	return c
}

func (o outputs) allocation() Object {
	raw := o.decoded["allocation"]["raw"].(Object)
	return raw[keys(raw)[0]].(Object)
}

func (o outputs) asset() Object { return o.decoded["asset"]["raw"].(Object)[assetKey].(Object) }

func mustFail(t *testing.T, err error, want string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected a rejection containing %q, got none", want)
	}
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("expected a rejection containing %q, got %v", want, err)
	}
}
