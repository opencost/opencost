package validate

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"math/big"
	"os"
	"strings"
	"time"
)

type BaselineRequest struct {
	Allocation   string
	Assets       string
	Summary      string
	Metrics      string
	CSV          string
	Anchor       time.Time
	PodUID       string
	NodeUID      string
	Container    string
	Fixture      string
	Source       string
	CSVLabels    bool
	CSVMode      string
	CSVDisabled  bool
	QueryDir     string
	KnownDefects string
}

// ResolveCSVMode applies the Python flag rule: --csv-labels implies both modes,
// and combining it with any other mode is a usage error.
func ResolveCSVMode(labels bool, mode string, modeSet bool) (string, error) {
	if labels && modeSet && mode != "both" {
		return "", fmt.Errorf("--csv-labels requires both label modes")
	}
	if !modeSet {
		if labels {
			return "both", nil
		}
		return "none", nil
	}
	switch mode {
	case "none", "all", "list", "both":
		return mode, nil
	default:
		return "", fmt.Errorf("invalid --csv-mode %q", mode)
	}
}

// TruncatedTo reports the Collector signature of issue #3630: a uniform full-day
// workload whose partition keeps only its first hour, or whose daily accumulation
// ends 13 hours in with two hours of cost. Any other interval or cost is not this defect.
func TruncatedTo(allocations map[string]any, start string, hours int, share *big.Rat, kind string, expected map[string]any) bool {
	if len(allocations) != 1 || asMap(allocations["default"]) == nil || !hasKey(allocations, "default") {
		return false
	}
	item := asMap(allocations["default"])
	if asString(item["start"]) != start {
		return false
	}
	first, err := time.Parse(time.RFC3339, strings.Replace(start, "Z", "+00:00", 1))
	if err != nil {
		first, err = time.Parse("2006-01-02T15:04:05Z", start)
		if err != nil {
			return false
		}
	}
	wantEnd := first.Add(time.Duration(hours) * time.Hour).UTC().Format("2006-01-02T15:04:05Z")
	if asString(item["end"]) != wantEnd {
		return false
	}
	costs := map[string]any{
		"cpuCost":     expected["cpu_cost"],
		"ramCost":     expected["memory_cost"],
		"networkCost": orZero(expected["network_cost"]),
		"pvCost":      orZero(expected["pv_cost"]),
		"gpuCost":     orZero(expected["gpu_cost"]),
	}
	for key, value := range costs {
		got, ok := ratOf(item[key])
		if !ok {
			return false
		}
		base, ok := ratOf(value)
		if !ok {
			base = big.NewRat(0, 1)
		}
		want := new(big.Rat).Mul(base, share)
		if kind == "allocation" {
			want = quantize(want, 5)
		}
		diff := new(big.Rat).Abs(new(big.Rat).Sub(got, want))
		limit, _ := parseRat("0.000001")
		if diff.Cmp(limit) > 0 {
			return false
		}
	}
	return true
}

func orZero(v any) any {
	if v == nil {
		return 0
	}
	return v
}

func ValidateBaseline(req BaselineRequest, record Defect) (string, error) {
	if record == nil {
		record = func(_, description string) error { return fmt.Errorf("%s", description) }
	}
	mode := req.CSVMode
	if mode == "" {
		mode = "none"
	}
	if req.Source == "" {
		req.Source = "prometheus"
	}
	manifest, err := ReadJSON(req.Fixture)
	if err != nil {
		return "", err
	}
	expected := asMap(asMap(manifest)["expected"])
	inputs := asMap(asMap(manifest)["inputs"])
	allocation, err := ReadJSON(req.Allocation)
	if err != nil {
		return "", err
	}
	assets, err := ReadJSON(req.Assets)
	if err != nil {
		return "", err
	}
	if !codeOK(allocation) || !codeOK(assets) {
		return "", fmt.Errorf("allocation and assets must both succeed")
	}
	sets := asList(asMap(allocation)["data"])
	if len(sets) != 1 || len(asMap(sets[0])) != 1 {
		return "", fmt.Errorf("expected exactly one allocation")
	}
	item := firstValue(asMap(sets[0]))
	properties := asMap(item["properties"])
	start := req.Anchor.Add(-24 * time.Hour).UTC().Format("2006-01-02T15:04:05Z")
	end := req.Anchor.UTC().Format("2006-01-02T15:04:05Z")
	activeStart, activeEnd, active := activeBounds(req.Anchor, asMap(manifest)["active_window"], start, end)
	activeMinutes := activeEndTime(activeEnd).Sub(activeEndTime(activeStart)).Minutes()
	window := asMap(item["window"])
	if asString(window["start"]) != start || asString(window["end"]) != end || asString(item["start"]) != activeStart || asString(item["end"]) != activeEnd {
		return "", fmt.Errorf("allocation window mismatch")
	}
	pod := "pod-000000 " + req.PodUID
	identity := map[string]string{"cluster": "pilot", "namespace": "default", "node": "node-000000", "pod": pod, "container": req.Container}
	for k, v := range identity {
		if asString(properties[k]) != v {
			return "", fmt.Errorf("allocation identity mismatch")
		}
	}
	expectedLabels := map[string]string{"team": "payments.core", "environment": "production"}
	if hasKey(expected, "allocation_labels") {
		if expected["allocation_labels"] == nil {
			expectedLabels = nil
		} else if labels, ok := stringMap(expected["allocation_labels"]); ok {
			expectedLabels = labels
		} else {
			expectedLabels = map[string]string{}
		}
	}
	if mode != "none" {
		if len(expectedLabels) > 0 && !sameStringMap(properties["labels"], expectedLabels) {
			return "", fmt.Errorf("allocation labels mismatch")
		}
		if len(expectedLabels) == 0 && hasKey(properties, "labels") {
			return "", fmt.Errorf("allocation labels mismatch")
		}
	}
	if hasKey(inputs, "namespace_labels") && !valueEqual(properties["namespaceLabels"], inputs["namespace_labels"]) {
		return "", fmt.Errorf("allocation namespace labels mismatch")
	}
	cpuUsage := nestedOr(asMap(expected["cpu_usage_average"]), req.Source, inputs["container_cpu_usage_cores"])
	fields := []struct {
		key       string
		value     any
		rounded   bool
		tolerance float64
	}{
		{"minutes", activeMinutes, false, 1e-6},
		{"cpuCores", inputs["container_cpu_allocation_cores"], false, 1e-6},
		{"cpuCoreRequestAverage", inputs["container_cpu_request_cores"], false, 1e-6},
		{"cpuCoreUsageAverage", cpuUsage, true, 1e-6},
		{"cpuCoreHours", expected["cpu_core_hours"], false, 1e-6},
		{"ramBytes", inputs["container_memory_allocation_bytes"], false, 0},
		{"ramByteUsageAverage", inputs["container_memory_usage_bytes"], false, 0},
		{"ramByteHours", expected["memory_byte_hours"], false, 0},
	}
	for _, field := range fields {
		if err := closeField(item[field.key], field.value, field.rounded, field.tolerance, ""); err != nil {
			return "", err
		}
	}
	gpu := asMap(inputs["gpu"])
	gpuCount := orZero(gpu["count"])
	if hasKey(gpu, "allocation") {
		gpuCount = gpu["allocation"]
	}
	for _, field := range []struct {
		key   string
		value any
	}{
		{"networkReceiveBytes", networkBytes(expected, "network_receive_bytes", req.Source)},
		{"networkTransferBytes", networkBytes(expected, "network_transfer_bytes", req.Source)},
		{"gpuCount", gpuCount},
		{"gpuHours", orZero(expected["gpu_hours"])},
	} {
		if err := closeRounded(item[field.key], field.value, 0, ""); err != nil {
			return "", err
		}
	}
	if hasKey(inputs, "gpu") {
		got := asMap(item["gpuAllocation"])
		shared := false
		if v, ok := gpu["shared"].(bool); ok {
			shared = v
		}
		flag, ok := got["isGPUShared"].(bool)
		if got == nil || !ok || flag != shared {
			return "", fmt.Errorf("GPU sharing identity mismatch")
		}
		if err := closeRaw(got["gpuUsageAverage"], gpu["usage"], 1e-6, ""); err != nil {
			return "", err
		}
		alloc := gpu["count"]
		if hasKey(gpu, "allocation") {
			alloc = gpu["allocation"]
		}
		if err := closeRaw(got["gpuRequestAverage"], alloc, 0, ""); err != nil {
			return "", err
		}
	}
	for _, field := range []struct {
		key   string
		value any
	}{
		{"cpuCost", expected["cpu_cost"]},
		{"ramCost", expected["memory_cost"]},
		{"networkCost", orZero(expected["network_cost"])},
		{"networkCrossZoneCost", orZero(expected["network_zone_cost"])},
		{"networkCrossRegionCost", orZero(expected["network_region_cost"])},
		{"networkInternetCost", orZero(expected["network_internet_cost"])},
		{"pvCost", orZero(expected["pv_cost"])},
		{"gpuCost", orZero(expected["gpu_cost"])},
		{"totalCost", expected["workload_total"]},
	} {
		if !sameRounded(item[field.key], field.value) {
			want, _ := expectRounded(field.value)
			return "", fmt.Errorf("%s: expected rounded %s, got %v", field.key, want.text, item[field.key])
		}
	}
	assetData := asMap(asMap(assets)["data"])
	expectedAssets := 1
	if hasKey(inputs, "volume") {
		expectedAssets = 2
	}
	if len(assetData) != expectedAssets {
		return "", fmt.Errorf("expected %d assets", expectedAssets)
	}
	nodes := filterAssets(assetData, "node-000000")
	if len(nodes) != 1 {
		return "", fmt.Errorf("expected exactly one node asset")
	}
	asset := nodes[0]
	if hasKey(inputs, "volume") {
		if err := checkVolume(inputs, expected, assetData, item); err != nil {
			return "", err
		}
	}
	for k, v := range map[string]string{"name": "node-000000", "cluster": "pilot", "providerID": "pilot-provider"} {
		if asString(asMap(asset["properties"])[k]) != v {
			return "", fmt.Errorf("node identity mismatch")
		}
	}
	nodeWindow := asMap(asset["window"])
	if asString(nodeWindow["start"]) != start || asString(nodeWindow["end"]) != end {
		return "", fmt.Errorf("node window mismatch")
	}
	gpuNode := orZero(expected["gpu_cost"])
	if hasKey(expected, "gpu_node_cost") {
		gpuNode = expected["gpu_node_cost"]
	}
	nodeGPUCount := orZero(gpu["count"])
	nodeGPUHours := 0.0
	if c, ok := floatOf(nodeGPUCount); ok {
		nodeGPUHours = c * 24
	}
	for _, field := range []struct {
		key       string
		value     any
		tolerance float64
	}{
		{"cpuCores", 2, 1e-6},
		{"ramBytes", 4294967296, 0},
		{"cpuCoreHours", 48, 1e-6},
		{"ramByteHours", 103079215104, 0},
		{"cpuCost", 1.517328, 1e-6},
		{"ramCost", 0.406752, 1e-6},
		{"gpuCount", nodeGPUCount, 1e-6},
		{"GPUHours", nodeGPUHours, 1e-6},
		{"gpuCost", gpuNode, 1e-6},
		{"totalCost", expected["node_total"], 1e-6},
	} {
		tol := field.tolerance
		if strings.Contains(field.key, "Bytes") || strings.Contains(field.key, "ByteHours") {
			tol = 0
		}
		if err := closeRaw(asset[field.key], field.value, tol, ""); err != nil {
			return "", err
		}
	}
	assetTotal, _ := floatOf(asset["totalCost"])
	itemTotal, _ := floatOf(item["totalCost"])
	nodeRounded, _ := round5(expected["node_total"])
	workRounded, _ := round5(expected["workload_total"])
	diff := new(big.Rat).Sub(nodeRounded, workRounded)
	diffFloat, _ := diff.Float64()
	if err := closeTo(assetTotal-itemTotal, expect{text: formatPlaces(diff, 5), f: diffFloat}, 1e-6, ""); err != nil {
		return "", err
	}
	summary, err := ReadJSON(req.Summary)
	if err != nil {
		return "", err
	}
	if !codeOK(summary) || !windowEqual(asMap(asMap(summary)["data"])["window"], start, end) {
		return "", fmt.Errorf("summary response or window mismatch")
	}
	summarySets := asList(asMap(asMap(summary)["data"])["sets"])
	if len(summarySets) != 1 || !windowEqual(asMap(summarySets[0])["window"], start, end) {
		return "", fmt.Errorf("expected one matching daily summary set")
	}
	summaryAllocations := asMap(asMap(summarySets[0])["allocations"])
	if !sameKeys(summaryAllocations, asMap(sets[0])) {
		return "", fmt.Errorf("summary allocation identities do not match allocation response")
	}
	summaryItem := firstValue(summaryAllocations)
	if asString(summaryItem["start"]) != activeStart || asString(summaryItem["end"]) != activeEnd {
		return "", fmt.Errorf("summary allocation interval mismatch")
	}
	for _, field := range []struct {
		key       string
		value     any
		tolerance float64
	}{
		{"cpuCoreRequestAverage", inputs["container_cpu_request_cores"], 1e-6},
		{"cpuCoreUsageAverage", cpuUsage, 1e-6},
		{"ramByteRequestAverage", inputs["container_memory_request_bytes"], 0},
		{"ramByteUsageAverage", inputs["container_memory_usage_bytes"], 0},
		{"cpuCost", expected["cpu_cost"], 1e-6},
		{"ramCost", expected["memory_cost"], 1e-6},
		{"networkCost", orZero(expected["network_cost"]), 1e-6},
		{"pvCost", orZero(expected["pv_cost"]), 1e-6},
		{"gpuCost", orZero(expected["gpu_cost"]), 1e-6},
	} {
		tol := field.tolerance
		if strings.Contains(field.key, "Byte") {
			tol = 0
		}
		if err := closeRaw(summaryItem[field.key], field.value, tol, ""); err != nil {
			return "", err
		}
	}
	if req.QueryDir != "" {
		if err := checkQueries(req, expected, inputs, expectedLabels, start, end, activeStart, activeEnd, active, record); err != nil {
			return "", err
		}
	}
	lines, err := readLines(req.Metrics)
	if err != nil {
		return "", err
	}
	for name, value := range map[string]float64{"node_cpu_hourly_cost": 0.031611, "node_ram_hourly_cost": 0.004237} {
		if err := checkMetric(lines, name, req.NodeUID, value); err != nil {
			return "", err
		}
	}
	if hasKey(inputs, "gpu") {
		for _, field := range []struct {
			name  string
			value any
		}{
			{"node_gpu_count", gpu["count"]},
			{"node_gpu_hourly_cost", gpu["price_per_hour"]},
		} {
			f, _ := floatOf(field.value)
			if err := checkMetric(lines, field.name, req.NodeUID, f); err != nil {
				return "", err
			}
		}
	}
	if req.CSVDisabled {
		if _, err := os.Stat(req.CSV); err == nil {
			return "", fmt.Errorf("CSV file exists while export is disabled")
		} else if !os.IsNotExist(err) {
			return "", err
		}
		return "Baseline API and metrics match independent expectations; native CSV is absent", nil
	}
	if err := checkCSV(req, mode, expected, inputs, expectedLabels, cpuUsage, gpuCount, pod, record); err != nil {
		return "", err
	}
	return "Baseline allocation, summary, node asset, emitted prices and native CSV match independent expectations", nil
}

func closeField(actual, expected any, rounded bool, tolerance float64, label string) error {
	if rounded {
		return closeRounded(actual, expected, tolerance, label)
	}
	return closeRaw(actual, expected, tolerance, label)
}

func firstValue(m map[string]any) map[string]any {
	for _, v := range m {
		return asMap(v)
	}
	return nil
}

func sameKeys(a, b map[string]any) bool {
	if len(a) != len(b) {
		return false
	}
	for k := range a {
		if _, ok := b[k]; !ok {
			return false
		}
	}
	return true
}

func windowEqual(v any, start, end string) bool {
	m := asMap(v)
	return asString(m["start"]) == start && asString(m["end"]) == end
}

func activeEndTime(stamp string) time.Time {
	t, err := time.Parse("2006-01-02T15:04:05Z", stamp)
	if err != nil {
		return time.Time{}
	}
	return t
}

func activeBounds(anchor time.Time, active any, start, end string) (string, string, map[string]any) {
	m := asMap(active)
	if m == nil {
		return start, end, nil
	}
	sh, _ := floatOf(m["start_hours_before_T"])
	eh, _ := floatOf(m["end_hours_before_T"])
	return hoursBefore(anchor, sh), hoursBefore(anchor, eh), m
}

func hoursBefore(anchor time.Time, hours float64) string {
	return anchor.Add(-time.Duration(hours * float64(time.Hour))).UTC().Format("2006-01-02T15:04:05Z")
}

func nestedOr(m map[string]any, key string, fallback any) any {
	if m == nil {
		return fallback
	}
	if v, ok := m[key]; ok {
		return v
	}
	return fallback
}

func networkBytes(expected map[string]any, key, source string) any {
	value, ok := expected[key]
	if !ok {
		return 0
	}
	if m := asMap(value); m != nil {
		return m[source]
	}
	return value
}

func filterAssets(data map[string]any, name string) []map[string]any {
	var out []map[string]any
	for _, v := range data {
		asset := asMap(v)
		if asString(asMap(asset["properties"])["name"]) == name {
			out = append(out, asset)
		}
	}
	return out
}

func checkVolume(inputs, expected map[string]any, assets, item map[string]any) error {
	volume := asMap(inputs["volume"])
	disks := filterAssets(assets, asString(volume["pv_name"]))
	if len(disks) != 1 || asString(asMap(disks[0]["properties"])["providerID"]) != asString(volume["provider_id"]) {
		return fmt.Errorf("volume asset identity mismatch")
	}
	disk := disks[0]
	if err := closeRaw(disk["totalCost"], expected["pv_asset_cost"], 1e-6, ""); err != nil {
		return err
	}
	bytes, _ := floatOf(volume["bytes"])
	used, _ := floatOf(volume["used_bytes"])
	requested, _ := floatOf(volume["requested_bytes"])
	if err := closeRaw(disk["byteHours"], bytes*24, 0, ""); err != nil {
		return err
	}
	if err := closeRaw(disk["byteHoursUsed"], used*24, 0, ""); err != nil {
		return err
	}
	if err := closeRaw(disk["byteUsageMax"], volume["used_bytes"], 0, ""); err != nil {
		return err
	}
	if asString(disk["storageClass"]) != asString(volume["storage_class"]) || asString(disk["claimName"]) != asString(volume["pvc_name"]) || asString(disk["claimNamespace"]) != "default" {
		return fmt.Errorf("volume asset claim metadata mismatch")
	}
	pvKey := "cluster=pilot:name=" + asString(volume["pv_name"])
	pvs := asMap(item["pvs"])
	if len(pvs) != 1 || !hasKey(pvs, pvKey) || asString(asMap(pvs[pvKey])["providerID"]) != asString(volume["provider_id"]) {
		return fmt.Errorf("mounted volume allocation identity mismatch")
	}
	if err := closeRaw(asMap(pvs[pvKey])["byteHours"], requested*24, 0, ""); err != nil {
		return err
	}
	return closeRaw(asMap(pvs[pvKey])["cost"], expected["pv_cost"], 1e-6, "")
}

func checkMetric(lines []string, name, nodeUID string, value float64) error {
	var series []string
	prefix := name + "{"
	for _, line := range lines {
		if strings.HasPrefix(line, prefix) {
			series = append(series, line)
		}
	}
	if len(series) != 1 || !strings.Contains(series[0], `node="node-000000"`) || !strings.Contains(series[0], fmt.Sprintf(`uid="%s"`, nodeUID)) {
		return fmt.Errorf("%s emitted identity mismatch", name)
	}
	fields := strings.Fields(series[0])
	return closeRaw(fields[len(fields)-1], value, 1e-9, "")
}

func mustRat(v any) *big.Rat {
	r, ok := ratOf(v)
	if !ok {
		return big.NewRat(0, 1)
	}
	return r
}

func decimalText(r *big.Rat) string {
	return r.FloatString(10)
}

func checkCSV(req BaselineRequest, mode string, expected, inputs map[string]any, labels map[string]string, cpuUsage, gpuCount any, pod string, record Defect) error {
	f, err := os.Open(req.CSV)
	if err != nil {
		return err
	}
	defer f.Close()
	reader := csv.NewReader(f)
	reader.FieldsPerRecord = -1
	header, err := reader.Read()
	if err != nil {
		return fmt.Errorf("CSV header mismatch")
	}
	want := append([]string{}, CSVHeader...)
	if mode == "all" || mode == "both" {
		want = append(want, "Labels")
	}
	if mode == "list" || mode == "both" {
		want = append(want, "Label_team", "Label_environment")
	}
	if !stringsEqual(header, want) {
		return fmt.Errorf("CSV header mismatch")
	}
	records, err := reader.ReadAll()
	if err != nil {
		return err
	}
	rows := make([]map[string]string, len(records))
	for i, rec := range records {
		row := map[string]string{}
		for c, name := range header {
			if c < len(rec) {
				row[name] = rec[c]
			}
		}
		rows[i] = row
	}
	day := req.Anchor.Add(-24 * time.Hour).UTC().Format("2006-01-02")
	if len(rows) != 1 {
		var complete, current []map[string]string
		anchorDay := req.Anchor.UTC().Format("2006-01-02")
		for _, row := range rows {
			if row["Date"] == day {
				complete = append(complete, row)
			}
			if row["Date"] == anchorDay {
				current = append(current, row)
			}
		}
		same := len(rows) == 2 && len(complete) == 1 && len(current) == 1
		if same {
			for _, key := range []string{"Namespace", "Cluster", "Pod", "Container"} {
				if current[0][key] != complete[0][key] {
					same = false
				}
			}
		}
		if req.Source == "collector" && same {
			if err := record("issue #4374", "native CSV includes the incomplete current UTC day"); err != nil {
				return err
			}
			rows = complete
		} else {
			return fmt.Errorf("expected one completed-day CSV row, got %d", len(rows))
		}
	}
	row := rows[0]
	for k, v := range map[string]string{"Date": day, "Namespace": "default", "Cluster": "pilot", "ControllerKind": "", "ControllerName": "", "Pod": pod, "Container": req.Container} {
		if row[k] != v {
			return fmt.Errorf("CSV date or identity mismatch")
		}
	}
	if mode == "all" || mode == "both" {
		if len(labels) > 0 {
			var parsed map[string]any
			if err := json.Unmarshal([]byte(row["Labels"]), &parsed); err != nil || !sameStringMap(parsed, labels) {
				return fmt.Errorf("CSV all-label JSON mismatch")
			}
		} else if row["Labels"] != "" {
			return fmt.Errorf("CSV all-label field must be empty when labels are absent")
		}
	}
	if mode == "list" || mode == "both" {
		team, env := "", ""
		if labels != nil {
			team, env = labels["team"], labels["environment"]
		}
		if row["Label_team"] != team || row["Label_environment"] != env {
			return fmt.Errorf("CSV selected labels mismatch")
		}
	}
	pvBytes := orZero(expected["pv_bytes"])
	for _, field := range []struct {
		key   string
		value any
	}{
		{"CPUCoreUsageAverage", cpuUsage},
		{"CPUCoreRequestAverage", inputs["container_cpu_request_cores"]},
		{"RAMBytesUsageAverage", inputs["container_memory_usage_bytes"]},
		{"RAMBytesRequestAverage", inputs["container_memory_request_bytes"]},
		{"NetworkReceiveBytes", networkBytes(expected, "network_receive_bytes", req.Source)},
		{"NetworkTransferBytes", networkBytes(expected, "network_transfer_bytes", req.Source)},
		{"GPUs", gpuCount},
		{"PVBytes", pvBytes},
		{"CPUCost", expected["cpu_cost"]},
		{"RAMCost", expected["memory_cost"]},
		{"NetworkCost", orZero(expected["network_cost"])},
		{"PVCost", orZero(expected["pv_cost"])},
		{"GPUCost", orZero(expected["gpu_cost"])},
		{"TotalCost", expected["workload_total"]},
	} {
		tol := 1e-6
		if strings.Contains(field.key, "Bytes") && field.key != "NetworkReceiveBytes" && field.key != "NetworkTransferBytes" {
			tol = 0
		}
		if err := closeRaw(row[field.key], field.value, tol, ""); err != nil {
			return err
		}
	}
	return nil
}
