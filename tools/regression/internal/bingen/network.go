package bingen

import "strings"

// ValidateNetwork checks persisted NetworkInsight data against independently seeded
// counters and rates.
func ValidateNetwork(decoded map[string]Object, fixture, scenario Object) (err error) {
	defer guard(&err)
	network := decoded["network-insight"]
	equal("network window", network["window"], at(decoded["allocation"], "window"))
	inputs, expected := object("inputs", fixture["inputs"]), object("expected", fixture["expected"])
	insights := orEmpty(network["networkInsights"])
	if _, ok := inputs["network_egress_bytes_per_second"]; !ok {
		equal("network workload keys", keys(insights), []string{})
		return nil
	}
	name := "pilot/default/pod-000000"
	equal("network workload keys", keys(insights), []string{name})
	item := object("network workload", insights[name])
	for _, c := range []pair{{"cluster", "pilot"}, {"namespace", "default"}, {"pod", "pod-000000"}} {
		equal("network workload "+c.key, item[c.key], c.value)
	}
	for _, c := range [][2]string{{"networkCost", "network_cost"}, {"networkCrossZoneCost", "network_zone_cost"}, {"networkCrossRegionCost", "network_region_cost"}, {"networkInternetCost", "network_internet_cost"}} {
		number("network workload "+c[0], at(item, c[0]), float(c[1], expected[c[1]]), 1e-9)
	}
	details := object("network details", at(item, "networkDetails"))
	rates := object("network_egress_prices", inputs["network_egress_prices"])
	type endpoint struct {
		kind, name string
		rate       float64
	}
	endpoints := []endpoint{
		{"CrossZone", "unknownService", float("zone rate", rates["zone"])},
		{"CrossRegion", "unknownService", float("region rate", rates["region"])},
		{"Internet", inputs["network_internet_service"].(string), float("internet rate", rates["internet"])},
	}
	directions := []string{"Egress", "Ingress"}
	wantKeys := []string{}
	for _, e := range endpoints {
		for _, d := range directions {
			wantKeys = append(wantKeys, e.name+"/"+d+"/"+e.kind)
		}
	}
	equal("network detail keys", keys(details), sortedCopy(wantKeys))
	for _, e := range endpoints {
		for _, d := range directions {
			detail := details[e.name+"/"+d+"/"+e.kind]
			for _, c := range []pair{{"endPoint", e.name}, {"trafficDirection", d}, {"trafficType", e.kind}} {
				equal("network "+d+" "+e.kind+" "+c.key, at(detail, c.key), c.value)
			}
			bytesExpected := float("bytes per second", inputs["network_"+strings.ToLower(d)+"_bytes_per_second"]) * 86400
			charge := 0.0
			if d == "Egress" {
				charge = bytesExpected / 1073741824 * e.rate
			}
			number("network "+d+" "+e.kind+" cost", at(detail, "cost"), charge, 1e-9)
		}
	}
	for _, e := range endpoints {
		for _, d := range directions {
			detail := details[e.name+"/"+d+"/"+e.kind]
			bytesExpected := float("bytes per second", inputs["network_"+strings.ToLower(d)+"_bytes_per_second"]) * 86400
			number("network "+d+" "+e.kind+" bytes", at(detail, "bytes"), bytesExpected, 0)
		}
	}
	allocations := object("allocation raw", at(decoded["allocation"], "raw"))
	allocation := object("allocation", allocations[keys(allocations)[0]])
	for _, field := range []string{"networkCost", "networkCrossZoneCost", "networkCrossRegionCost", "networkInternetCost"} {
		number("allocation/network "+field, at(allocation, field), float(field, item[field]), 1e-9)
	}
	return nil
}
