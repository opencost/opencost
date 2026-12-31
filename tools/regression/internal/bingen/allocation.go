package bingen

import "strings"

type pair struct {
	key   string
	value any
}

// independent holds the objects the allocation and asset checks resolve, which the
// API cross-checks reuse.
type independent struct {
	window     any
	allocation Object
	assetKey   string
	asset      Object
	properties Object
	pod        string
	container  string
}

// ValidateIndependentAllocationAndAsset checks decoded completed-day allocation and
// node asset outputs against values worked out from the fixture alone.
func ValidateIndependentAllocationAndAsset(decoded map[string]Object, fixture, scenario Object) (err error) {
	defer guard(&err)
	independentAllocationAndAsset(decoded, fixture, scenario)
	return nil
}

func independentAllocationAndAsset(decoded map[string]Object, fixture, scenario Object) independent {
	inputs, expected := object("inputs", fixture["inputs"]), object("expected", fixture["expected"])
	source := at(scenario, "source")
	window := at(decoded["allocation"], "window")
	equal("asset window", at(decoded["asset"], "window"), window)
	pod := "pod-000000 " + at(scenario, "podUid").(string)
	container := at(scenario, "container").(string)
	raw := object("allocation raw", at(decoded["allocation"], "raw"))
	allocationName := "pilot/node-000000/default/" + pod + "/" + container
	equal("allocation keys", keys(raw), []string{allocationName})
	allocation := object("allocation", raw[allocationName])
	equal("allocation window", at(allocation, "window"), window)
	equal("allocation start", at(allocation, "start"), at(window, "start"))
	equal("allocation end", at(allocation, "end"), at(window, "end"))
	properties := object("allocation properties", at(allocation, "properties"))
	labels := inputs["pod_labels"]
	if v, ok := expected["allocation_labels"]; ok {
		labels = v
	}
	for _, c := range []pair{{"cluster", "pilot"}, {"node", "node-000000"}, {"namespace", "default"}, {"pod", pod}, {"container", container}, {"providerID", "pilot-provider"}, {"labels", labels}} {
		equal("allocation "+c.key, properties[c.key], c.value)
	}
	cpuUsage := inputs["container_cpu_usage_cores"]
	if bySource, ok := expected["cpu_usage_average"].(Object); ok {
		if v, ok := bySource[source.(string)]; ok {
			cpuUsage = v
		}
	}
	optional := func(key string) any {
		if v, ok := expected[key]; ok {
			return v
		}
		return 0.0
	}
	fields := []pair{
		{"cpuCoreHours", expected["cpu_core_hours"]},
		{"cpuCoreRequestAverage", inputs["container_cpu_request_cores"]},
		{"cpuCoreUsageAverage", cpuUsage},
		{"ramByteHours", expected["memory_byte_hours"]},
		{"ramByteRequestAverage", inputs["container_memory_request_bytes"]},
		{"ramByteUsageAverage", inputs["container_memory_usage_bytes"]},
		{"cpuCost", expected["cpu_cost"]}, {"ramCost", expected["memory_cost"]},
		{"networkCost", optional("network_cost")}, {"networkCrossZoneCost", optional("network_zone_cost")},
		{"networkCrossRegionCost", optional("network_region_cost")}, {"networkInternetCost", optional("network_internet_cost")},
		{"networkNatGatewayEgressCost", 0.0}, {"networkNatGatewayIngressCost", 0.0}, {"networkCostAdjustment", 0.0},
		{"gpuCost", 0.0}, {"gpuCostAdjustment", 0.0}, {"cpuCostAdjustment", 0.0}, {"ramCostAdjustment", 0.0},
		{"loadBalancerCost", 0.0}, {"loadBalancerCostAdjustment", 0.0}, {"pvCostAdjustment", 0.0},
		{"externalCost", 0.0}, {"sharedCost", 0.0},
	}
	for _, f := range fields {
		tolerance := 1e-9
		if strings.Contains(f.key, "Byte") {
			tolerance = 0
		}
		number("allocation "+f.key, at(allocation, f.key), float("expected "+f.key, f.value), tolerance)
	}
	if truthy(at(allocation, "pvs")) {
		fail("allocation volumes: expected none, got %s", show(allocation["pvs"]))
	}
	assets := object("assets", at(decoded["asset"], "raw"))
	equal("node asset count", float64(len(assets)), 1.0)
	assetKey := keys(assets)[0]
	asset := object("asset", assets[assetKey])
	equal("asset type", at(decoded["asset"], "assets", assetKey, "type"), "Node")
	equal("node window", at(asset, "Window"), window)
	equal("node start", at(asset, "Start"), at(window, "start"))
	equal("node end", at(asset, "End"), at(window, "end"))
	assetProperties := object("node properties", at(asset, "Properties"))
	for _, c := range []pair{{"cluster", "pilot"}, {"name", "node-000000"}, {"providerID", "pilot-provider"}} {
		equal("node "+c.key, assetProperties[c.key], c.value)
	}
	nodeLabels := any(Object{})
	if v, ok := inputs["node_labels"]; ok {
		nodeLabels = v
	}
	equal("node labels", at(asset, "Labels"), nodeLabels)
	cores, memory := float("node_cpu_cores", inputs["node_cpu_cores"]), float("node_memory_bytes", inputs["node_memory_bytes"])
	cpuPrice, memoryPrice := float("cpu_price", inputs["cpu_price"]), float("memory_price", inputs["memory_price"])
	for _, c := range []struct {
		key   string
		value float64
	}{
		{"CPUCoreHours", cores * 24}, {"RAMByteHours", memory * 24},
		{"CPUCost", cores * 24 * cpuPrice}, {"RAMCost", memory / 1073741824 * 24 * memoryPrice},
		{"GPUHours", 0}, {"GPUCost", 0}, {"Adjustment", 0},
	} {
		tolerance := 1e-9
		if strings.Contains(c.key, "Byte") {
			tolerance = 0
		}
		number("node "+c.key, at(asset, c.key), c.value, tolerance)
	}
	workload := float("cpuCost", allocation["cpuCost"]) + float("ramCost", allocation["ramCost"])
	nodeTotal := float("CPUCost", asset["CPUCost"]) + float("RAMCost", asset["RAMCost"])
	number("workload CPU and RAM total", workload, float("cpu_cost", expected["cpu_cost"])+float("memory_cost", expected["memory_cost"]), 1e-9)
	number("node total", nodeTotal, float("node_total", expected["node_total"]), 1e-9)
	return independent{window, allocation, assetKey, asset, properties, pod, container}
}

// APIResponses are the decoded API artifacts of the completed day.
type APIResponses struct {
	Allocation, Summary, Assets, Idle Object
	CSVRow                            map[string]string
}

// ValidateAllocationAndAsset checks the persisted outputs and then every API and CSV
// view of the same day against them.
func ValidateAllocationAndAsset(decoded map[string]Object, fixture, scenario Object, api APIResponses) (err error) {
	defer guard(&err)
	base := independentAllocationAndAsset(decoded, fixture, scenario)
	window, allocation, asset := base.window, base.allocation, base.asset
	equal("idle API status", at(api.Idle, "code"), 200)
	idleSets := at(api.Idle, "data").([]any)
	equal("idle API set count", float64(len(idleSets)), 1.0)
	idle := at(idleSets[0], "__idle__")
	equal("idle API window", at(idle, "window"), window)
	for _, c := range [][2]string{{"cpuCost", "CPUCost"}, {"ramCost", "RAMCost"}} {
		number("node "+c[0]+" less workload equals idle", at(idle, c[0]), apiRounded(float(c[1], asset[c[1]])-float(c[0], allocation[c[0]])), 1e-9)
	}
	equal("allocation API status", at(api.Allocation, "code"), 200)
	allocationSets := at(api.Allocation, "data").([]any)
	equal("allocation API set count", float64(len(allocationSets)), 1.0)
	apiKey := "default/" + base.pod + "/" + base.container
	apiSet := object("allocation API set", allocationSets[0])
	equal("allocation API keys", keys(apiSet), []string{apiKey})
	apiRow := object("allocation API row", apiSet[apiKey])
	equal("allocation API window", at(apiRow, "window"), window)
	apiProperties := object("allocation API properties", at(apiRow, "properties"))
	for _, key := range []string{"cluster", "node", "namespace", "pod", "container", "providerID", "labels"} {
		equal("allocation API "+key, apiProperties[key], base.properties[key])
	}
	for _, key := range []string{"cpuCost", "ramCost", "networkCost", "networkCrossZoneCost", "networkCrossRegionCost", "networkInternetCost", "cpuCoreHours", "ramByteHours", "cpuCoreUsageAverage", "ramByteUsageAverage"} {
		number("allocation API "+key, at(apiRow, key), apiRounded(float(key, allocation[key])), 1e-9)
	}
	equal("summary API status", at(api.Summary, "code"), 200)
	equal("summary API window", at(api.Summary, "data", "window"), window)
	summarySets := at(api.Summary, "data", "sets").([]any)
	equal("summary API set count", float64(len(summarySets)), 1.0)
	summaryAllocations := object("summary allocations", at(summarySets[0], "allocations"))
	equal("summary API allocation keys", keys(summaryAllocations), []string{apiKey})
	for _, key := range []string{"cpuCost", "ramCost", "networkCost", "cpuCoreUsageAverage", "ramByteUsageAverage"} {
		number("summary API "+key, at(summaryAllocations[apiKey], key), float(key, allocation[key]), 1e-9)
	}
	equal("asset API status", at(api.Assets, "code"), 200)
	assetsData := object("asset API data", at(api.Assets, "data"))
	equal("asset API keys", keys(assetsData), []string{base.assetKey})
	apiNode := assetsData[base.assetKey]
	equal("asset API identity", at(apiNode, "properties"), asset["Properties"])
	equal("asset API labels", at(apiNode, "labels"), asset["Labels"])
	equal("asset API window", at(apiNode, "window"), window)
	for _, c := range [][2]string{{"cpuCost", "CPUCost"}, {"ramCost", "RAMCost"}, {"cpuCoreHours", "CPUCoreHours"}, {"ramByteHours", "RAMByteHours"}} {
		number("asset API "+c[0], at(apiNode, c[0]), float(c[1], asset[c[1]]), 1e-6)
	}
	for _, c := range [][2]string{{"CPUCost", "cpuCost"}, {"RAMCost", "ramCost"}, {"NetworkCost", "networkCost"}, {"CPUCoreUsageAverage", "cpuCoreUsageAverage"}, {"RAMBytesUsageAverage", "ramByteUsageAverage"}} {
		text, ok := api.CSVRow[c[0]]
		if !ok {
			fail("CSV %s: missing column", c[0])
		}
		value, perr := parseFloat(text)
		if perr != nil {
			fail("CSV %s: %v", c[0], perr)
		}
		number("CSV "+c[0], value, float(c[1], allocation[c[1]]), 1e-6)
	}
	return nil
}
