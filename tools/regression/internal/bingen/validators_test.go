package bingen

import (
	"testing"
)

// Source: bingen_baseline.py validate_independent_allocation_and_asset, one case per rejection.
func TestIndependentAllocationAndAsset(t *testing.T) {
	good := newOutputs(t, "baseline.json")
	if err := ValidateIndependentAllocationAndAsset(good.decoded, good.fixture, good.scenario); err != nil {
		t.Fatalf("complete day rejected: %v", err)
	}
	cases := []struct {
		name   string
		change func(o outputs)
		want   string
	}{
		{"asset window differs", func(o outputs) { o.decoded["asset"]["window"] = Object{"start": "x", "end": "y"} }, "asset window"},
		{"allocation key renamed", func(o outputs) {
			raw := o.decoded["allocation"]["raw"].(Object)
			name := keys(raw)[0]
			raw["other"] = raw[name]
			delete(raw, name)
		}, "allocation keys"},
		{"second allocation", func(o outputs) { o.decoded["allocation"]["raw"].(Object)["extra"] = Object{} }, "allocation keys"},
		{"allocation window", func(o outputs) { o.allocation()["window"] = Object{"start": "x", "end": "y"} }, "allocation window"},
		{"allocation start", func(o outputs) { o.allocation()["start"] = "x" }, "allocation start"},
		{"allocation end", func(o outputs) { o.allocation()["end"] = "x" }, "allocation end"},
		{"cluster property", func(o outputs) { o.allocation()["properties"].(Object)["cluster"] = "other" }, "allocation cluster"},
		{"labels property", func(o outputs) { o.allocation()["properties"].(Object)["labels"] = Object{"team": "x"} }, "allocation labels"},
		{"provider id", func(o outputs) { o.allocation()["properties"].(Object)["providerID"] = "x" }, "allocation providerID"},
		{"cpu cost", func(o outputs) { o.allocation()["cpuCost"] = 1.379332 }, "allocation cpuCost"},
		{"cpu cost not a number", func(o outputs) { o.allocation()["cpuCost"] = "0.379332" }, "allocation cpuCost"},
		{"ram byte hours off by one byte", func(o outputs) { o.allocation()["ramByteHours"] = 25769803777 }, "allocation ramByteHours"},
		{"usage average", func(o outputs) { o.allocation()["cpuCoreUsageAverage"] = 0.26 }, "allocation cpuCoreUsageAverage"},
		{"network cost present", func(o outputs) { o.allocation()["networkCost"] = 1 }, "allocation networkCost"},
		{"shared cost present", func(o outputs) { o.allocation()["sharedCost"] = 0.1 }, "allocation sharedCost"},
		{"volume present", func(o outputs) { o.allocation()["pvs"] = Object{"pv": Object{}} }, "allocation volumes"},
		{"missing field", func(o outputs) { delete(o.allocation(), "gpuCost") }, "gpuCost"},
		{"two nodes", func(o outputs) { o.decoded["asset"]["raw"].(Object)["second"] = Object{} }, "node asset count"},
		{"disk instead of node", func(o outputs) { o.decoded["asset"]["assets"].(Object)[assetKey].(Object)["type"] = "Disk" }, "asset type"},
		{"node window", func(o outputs) { o.asset()["Window"] = Object{"start": "x", "end": "y"} }, "node window"},
		{"node name", func(o outputs) { o.asset()["Properties"].(Object)["name"] = "x" }, "node name"},
		{"node labels", func(o outputs) { o.asset()["Labels"] = Object{"a": "b"} }, "node labels"},
		{"node cpu cost", func(o outputs) { o.asset()["CPUCost"] = 2.517328 }, "node CPUCost"},
		{"node ram cost", func(o outputs) { o.asset()["RAMCost"] = 1.406752 }, "node RAMCost"},
		{"node gpu cost", func(o outputs) { o.asset()["GPUCost"] = 1 }, "node GPUCost"},
		{"node adjustment", func(o outputs) { o.asset()["Adjustment"] = 1 }, "node Adjustment"},
		{"node ram byte hours", func(o outputs) { o.asset()["RAMByteHours"] = 103079215105 }, "node RAMByteHours"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			o := good.clone(t)
			tc.change(o)
			mustFail(t, ValidateIndependentAllocationAndAsset(o.decoded, o.fixture, o.scenario), tc.want)
		})
	}
}

func TestIndependentAllocationUsesSourceSpecificUsage(t *testing.T) {
	o := newOutputs(t, "baseline.json")
	o.fixture = clone(t, o.fixture)
	o.fixture["expected"].(Object)["cpu_usage_average"] = Object{"collector": 0.2, "prometheus": 0.25}
	if err := ValidateIndependentAllocationAndAsset(o.decoded, o.fixture, o.scenario); err != nil {
		t.Fatal(err)
	}
	o.scenario = clone(t, o.scenario)
	o.scenario["source"] = "collector"
	mustFail(t, ValidateIndependentAllocationAndAsset(o.decoded, o.fixture, o.scenario), "allocation cpuCoreUsageAverage")
}

// Source: bingen_baseline.py validate_allocation_and_asset, the API and CSV cross-checks.
func TestAllocationAndAssetAPIs(t *testing.T) {
	for _, name := range []string{"baseline.json", "network-cost.json"} {
		good := newOutputs(t, name)
		if err := ValidateAllocationAndAsset(good.decoded, good.fixture, good.scenario, good.api); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	good := newOutputs(t, "baseline.json")
	cases := []struct {
		name   string
		change func(o outputs)
		want   string
	}{
		{"persisted output rejected first", func(o outputs) { o.allocation()["cpuCost"] = 5 }, "allocation cpuCost"},
		{"idle status", func(o outputs) { o.api.Idle["code"] = 500 }, "idle API status"},
		{"idle sets", func(o outputs) { o.api.Idle["data"] = []any{} }, "idle API set count"},
		{"idle window", func(o outputs) { o.api.Idle["data"].([]any)[0].(Object)["__idle__"].(Object)["window"] = Object{} }, "idle API window"},
		{"idle cpu", func(o outputs) { o.api.Idle["data"].([]any)[0].(Object)["__idle__"].(Object)["cpuCost"] = 1.0 }, "node cpuCost less workload equals idle"},
		{"idle ram", func(o outputs) { o.api.Idle["data"].([]any)[0].(Object)["__idle__"].(Object)["ramCost"] = 1.0 }, "node ramCost less workload equals idle"},
		{"allocation status", func(o outputs) { o.api.Allocation["code"] = 500 }, "allocation API status"},
		{"allocation sets", func(o outputs) { o.api.Allocation["data"] = []any{Object{}, Object{}} }, "allocation API set count"},
		{"allocation keys", func(o outputs) { o.api.Allocation["data"] = []any{Object{"other": Object{}}} }, "allocation API keys"},
		{"allocation property", func(o outputs) { o.apiRow()["properties"].(Object)["node"] = "x" }, "allocation API node"},
		{"allocation cost", func(o outputs) { o.apiRow()["cpuCost"] = 0.38 }, "allocation API cpuCost"},
		{"allocation window", func(o outputs) { o.apiRow()["window"] = Object{} }, "allocation API window"},
		{"summary status", func(o outputs) { o.api.Summary["code"] = 500 }, "summary API status"},
		{"summary window", func(o outputs) { o.api.Summary["data"].(Object)["window"] = Object{} }, "summary API window"},
		{"summary sets", func(o outputs) { o.api.Summary["data"].(Object)["sets"] = []any{} }, "summary API set count"},
		{"summary keys", func(o outputs) {
			o.api.Summary["data"].(Object)["sets"].([]any)[0].(Object)["allocations"] = Object{"x": Object{}}
		}, "summary API allocation keys"},
		{"summary cost", func(o outputs) { o.summaryRow()["cpuCost"] = 0.4 }, "summary API cpuCost"},
		{"asset status", func(o outputs) { o.api.Assets["code"] = 500 }, "asset API status"},
		{"asset keys", func(o outputs) { o.api.Assets["data"] = Object{"x": Object{}} }, "asset API keys"},
		{"asset identity", func(o outputs) { o.apiNode()["properties"] = Object{} }, "asset API identity"},
		{"asset labels", func(o outputs) { o.apiNode()["labels"] = Object{"a": "b"} }, "asset API labels"},
		{"asset window", func(o outputs) { o.apiNode()["window"] = Object{} }, "asset API window"},
		{"asset cost", func(o outputs) { o.apiNode()["cpuCost"] = 1.6 }, "asset API cpuCost"},
		{"csv cost", func(o outputs) { o.api.CSVRow["CPUCost"] = "0.4" }, "CSV CPUCost"},
		{"csv usage", func(o outputs) { o.api.CSVRow["RAMBytesUsageAverage"] = "1" }, "CSV RAMBytesUsageAverage"},
		{"csv column missing", func(o outputs) { delete(o.api.CSVRow, "NetworkCost") }, "CSV NetworkCost"},
		{"csv not numeric", func(o outputs) { o.api.CSVRow["NetworkCost"] = "n/a" }, "CSV NetworkCost"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			o := good.clone(t)
			tc.change(o)
			mustFail(t, ValidateAllocationAndAsset(o.decoded, o.fixture, o.scenario, o.api), tc.want)
		})
	}
}

func (o outputs) apiRow() Object {
	set := o.api.Allocation["data"].([]any)[0].(Object)
	return set[keys(set)[0]].(Object)
}

func (o outputs) summaryRow() Object {
	allocations := o.api.Summary["data"].(Object)["sets"].([]any)[0].(Object)["allocations"].(Object)
	return allocations[keys(allocations)[0]].(Object)
}

func (o outputs) apiNode() Object { return o.api.Assets["data"].(Object)[assetKey].(Object) }

// Source: bingen_baseline.py _api_rounded, which rounds half away from zero at five places.
func TestAPIRounded(t *testing.T) {
	for _, tc := range []struct{ in, want float64 }{
		{0.379332, 0.37933}, {0.101688, 0.10169}, {0.000005, 0.00001}, {0.123455, 0.12346}, {-0.000005, -0.00001}, {0, 0}, {12, 12},
	} {
		if got := apiRounded(tc.in); got != tc.want {
			t.Errorf("apiRounded(%v) = %v, want %v", tc.in, got, tc.want)
		}
	}
}

// Source: bingen_kubemodel.py validate_kubemodel.
func TestKubeModel(t *testing.T) {
	good := newOutputs(t, "baseline.json")
	if err := ValidateKubeModel(good.decoded["kubemodel"], good.fixture, good.scenario); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name   string
		change func(m Object)
		want   string
	}{
		{"no cluster", func(m Object) { delete(m, "cluster") }, "KubeModel cluster: expected seeded cluster"},
		{"cluster uid", func(m Object) { m["cluster"].(Object)["uid"] = "x" }, "KubeModel cluster uid"},
		{"cluster provider", func(m Object) { m["cluster"].(Object)["provider"] = "AWS" }, "KubeModel cluster provider"},
		{"cluster window", func(m Object) { m["cluster"].(Object)["end"] = "x" }, "KubeModel cluster end"},
		{"extra namespace", func(m Object) { m["namespaces"].(Object)["x"] = Object{} }, "KubeModel namespace keys"},
		{"missing node", func(m Object) { delete(m, "nodes") }, "KubeModel node keys"},
		{"extra pod", func(m Object) { m["pods"].(Object)["x"] = Object{} }, "KubeModel pod keys"},
		{"extra container", func(m Object) { m["containers"].(Object)["x"] = Object{} }, "KubeModel container keys"},
		{"pod start", func(m Object) { m["pods"].(Object)["pod-uid-1"].(Object)["start"] = "x" }, "KubeModel pod start"},
		{"container end", func(m Object) { m["containers"].(Object)["pod-uid-1/container-0"].(Object)["end"] = "x" }, "KubeModel container end"},
		{"namespace name", func(m Object) { m["namespaces"].(Object)["ns-uid-1"].(Object)["name"] = "x" }, "KubeModel namespace name"},
		{"namespace labels present", func(m Object) { m["namespaces"].(Object)["ns-uid-1"].(Object)["labels"] = Object{"a": "b"} }, "KubeModel namespace labels"},
		{"node provider", func(m Object) { m["nodes"].(Object)["node-uid-1"].(Object)["providerId"] = "x" }, "KubeModel node providerId"},
		{"node labels", func(m Object) { m["nodes"].(Object)["node-uid-1"].(Object)["labels"] = nil }, "KubeModel node labels"},
		{"pod node", func(m Object) { m["pods"].(Object)["pod-uid-1"].(Object)["nodeUid"] = "x" }, "KubeModel pod nodeUid"},
		{"pod labels", func(m Object) { m["pods"].(Object)["pod-uid-1"].(Object)["labels"] = Object{} }, "KubeModel pod labels"},
		{"container pod", func(m Object) { m["containers"].(Object)["pod-uid-1/container-0"].(Object)["podUid"] = "x" }, "KubeModel container podUid"},
		{"capacity unit", func(m Object) {
			m["nodes"].(Object)["node-uid-1"].(Object)["resourceCapacities"].(Object)["cpu"].(Object)["unit"] = "m"
		}, "KubeModel node resourceCapacities cpu unit"},
		{"allocatable memory", func(m Object) {
			m["nodes"].(Object)["node-uid-1"].(Object)["resourcesAllocatable"].(Object)["memory"].(Object)["values"].(Object)["avg"] = 1.0
		}, "KubeModel node resourcesAllocatable memory"},
		{"request unit", func(m Object) {
			m["containers"].(Object)["pod-uid-1/container-0"].(Object)["resourceRequests"].(Object)["memory"].(Object)["unit"] = "KiB"
		}, "KubeModel container memory request unit"},
		{"request value", func(m Object) {
			m["containers"].(Object)["pod-uid-1/container-0"].(Object)["resourceRequests"].(Object)["cpu"].(Object)["values"].(Object)["avg"] = 1.0
		}, "KubeModel container cpu request"},
		{"cpu usage", func(m Object) { m["containers"].(Object)["pod-uid-1/container-0"].(Object)["cpuCoreUsageAvg"] = 0.3 }, "KubeModel container cpuCoreUsageAvg"},
		{"memory allocation", func(m Object) {
			m["containers"].(Object)["pod-uid-1/container-0"].(Object)["ramBytesAllocationAvg"] = 1.0
		}, "KubeModel container ramBytesAllocationAvg"},
		{"missing resource", func(m Object) { delete(m["nodes"].(Object)["node-uid-1"].(Object), "resourceCapacities") }, "resourceCapacities"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			model := clone(t, good.decoded["kubemodel"])
			tc.change(model)
			mustFail(t, ValidateKubeModel(model, good.fixture, good.scenario), tc.want)
		})
	}
}

// Source: bingen_network.py validate_network.
func TestNetwork(t *testing.T) {
	good := newOutputs(t, "network-cost.json")
	if err := ValidateNetwork(good.decoded, good.fixture, good.scenario); err != nil {
		t.Fatal(err)
	}
	const name = "pilot/default/pod-000000"
	item := func(o outputs) Object { return o.decoded["network-insight"]["networkInsights"].(Object)[name].(Object) }
	detail := func(o outputs, key string) Object { return item(o)["networkDetails"].(Object)[key].(Object) }
	cases := []struct {
		name   string
		change func(o outputs)
		want   string
	}{
		{"window", func(o outputs) { o.decoded["network-insight"]["window"] = Object{} }, "network window"},
		{"no workloads", func(o outputs) { o.decoded["network-insight"]["networkInsights"] = Object{} }, "network workload keys"},
		{"extra workload", func(o outputs) { o.decoded["network-insight"]["networkInsights"].(Object)["x"] = Object{} }, "network workload keys"},
		{"namespace", func(o outputs) { item(o)["namespace"] = "x" }, "network workload namespace"},
		{"cost", func(o outputs) { item(o)["networkCost"] = 1.0 }, "network workload networkCost"},
		{"internet cost", func(o outputs) { item(o)["networkInternetCost"] = 1.0 }, "network workload networkInternetCost"},
		{"detail key missing", func(o outputs) { delete(item(o)["networkDetails"].(Object), "external-api/Egress/Internet") }, "network detail keys"},
		{"detail endpoint", func(o outputs) { detail(o, "unknownService/Egress/CrossZone")["endPoint"] = "x" }, "network Egress CrossZone endPoint"},
		{"detail direction", func(o outputs) { detail(o, "unknownService/Ingress/CrossZone")["trafficDirection"] = "Egress" }, "network Ingress CrossZone trafficDirection"},
		{"egress charged at wrong rate", func(o outputs) { detail(o, "unknownService/Egress/CrossRegion")["cost"] = 0.84375 }, "network Egress CrossRegion cost"},
		{"ingress charged", func(o outputs) { detail(o, "external-api/Ingress/Internet")["cost"] = 1.0 }, "network Ingress Internet cost"},
		{"bytes off by one", func(o outputs) { detail(o, "unknownService/Egress/CrossZone")["bytes"] = 90596966401.0 }, "network Egress CrossZone bytes"},
		{"allocation disagrees", func(o outputs) { o.allocation()["networkCrossRegionCost"] = 1.0 }, "allocation/network networkCrossRegionCost"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			o := good.clone(t)
			tc.change(o)
			mustFail(t, ValidateNetwork(o.decoded, o.fixture, o.scenario), tc.want)
		})
	}
	t.Run("no network inputs expects no workloads", func(t *testing.T) {
		quiet := newOutputs(t, "baseline.json")
		if err := ValidateNetwork(quiet.decoded, quiet.fixture, quiet.scenario); err != nil {
			t.Fatal(err)
		}
		quiet.decoded["network-insight"]["networkInsights"] = Object{name: Object{}}
		mustFail(t, ValidateNetwork(quiet.decoded, quiet.fixture, quiet.scenario), "network workload keys")
	})
}
