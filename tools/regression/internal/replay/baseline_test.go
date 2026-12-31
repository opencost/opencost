package replay

import (
	"bytes"
	"encoding/json"
	"errors"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

const anchorDay = "2026-12-13T00:00:00Z"

func baselineParams(t *testing.T, mutate func(*BaselineParams)) BaselineParams {
	t.Helper()
	anchor, err := ParseAnchor(anchorDay)
	if err != nil {
		t.Fatal(err)
	}
	params := BaselineParams{Anchor: anchor, NodeUID: "node-uid", PodUID: "pod-uid", NamespaceUID: "namespace-uid", Container: "container-0"}
	if mutate != nil {
		mutate(&params)
	}
	return params
}

func replayLines(t *testing.T, fixture string, mutate func(*BaselineParams)) []string {
	t.Helper()
	loaded, err := LoadFixture("../../" + fixture)
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := GenerateBaseline(&out, loaded, baselineParams(t, mutate)); err != nil {
		t.Fatalf("%s: %v", fixture, err)
	}
	return strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
}

func withPrefix(lines []string, prefix string) []string {
	var found []string
	for _, line := range lines {
		if strings.HasPrefix(line, prefix) {
			found = append(found, line)
		}
	}
	return found
}

func atTimestamp(lines []string, prefix string, timestamp int64) []string {
	var found []string
	for _, line := range withPrefix(lines, prefix) {
		if strings.HasSuffix(line, " "+strconv.FormatInt(timestamp, 10)) {
			found = append(found, line)
		}
	}
	return found
}

func lineValue(t *testing.T, line string) float64 {
	t.Helper()
	fields := strings.Split(line, " ")
	value, err := strconv.ParseFloat(fields[len(fields)-2], 64)
	if err != nil {
		t.Fatalf("no value in %q: %v", line, err)
	}
	return value
}

func lineTimestamp(t *testing.T, line string) int64 {
	t.Helper()
	fields := strings.Split(line, " ")
	timestamp, err := strconv.ParseInt(fields[len(fields)-1], 10, 64)
	if err != nil {
		t.Fatalf("no timestamp in %q: %v", line, err)
	}
	return timestamp
}

var (
	sampleLine = regexp.MustCompile(`^(\w+)\{(.*)\} ([^ ]+) ([0-9]+)$`)
	labelPair  = regexp.MustCompile(`(\w+)=("(?:[^"\\]|\\.)*")`)
)

type sample struct {
	labels    map[string]string
	value     float64
	timestamp int64
}

func parseSample(t *testing.T, line string) sample {
	t.Helper()
	match := sampleLine.FindStringSubmatch(line)
	if match == nil {
		t.Fatalf("not a sample: %q", line)
	}
	labels := map[string]string{}
	for _, pair := range labelPair.FindAllStringSubmatch(match[2], -1) {
		var value string
		if err := json.Unmarshal([]byte(pair[2]), &value); err != nil {
			t.Fatal(err)
		}
		labels[pair[1]] = value
	}
	value, _ := strconv.ParseFloat(match[3], 64)
	timestamp, _ := strconv.ParseInt(match[4], 10, 64)
	return sample{labels, value, timestamp}
}

func mapsEqual(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for key, value := range a {
		if other, ok := b[key]; !ok || other != value {
			return false
		}
	}
	return true
}

const (
	dayEnd   = 1797120000
	dayStart = dayEnd - 86400
	warmup   = dayStart - 600
)

func realIdentities(p *BaselineParams) {
	p.NodeUID, p.PodUID, p.NamespaceUID = "0ee8aa3f-6505-4fc4-b57a-b2529e06ccf6", "46b8ab45-46f6-431b-8bd3-ef823620c994", "e6fa905a-50c7-4b70-81bd-b3c8fb0efb9f"
}

// Source: test_prometheus_scenarios.py check_request_and_usage_scenarios.
func TestRequestAndUsageScenarios(t *testing.T) {
	for _, tc := range []struct {
		fixture, cpuMetric, cpuValue, memoryMetric, memoryValue string
		zeroRequests                                            bool
	}{
		{"usage-equal.json", "container_cpu_usage_seconds_total", "43500.0", "container_memory_working_set_bytes", "1073741824", false},
		{"usage-above.json", "container_cpu_allocation", "1.0", "container_memory_allocation_bytes", "2147483648", false},
		{"zero-request.json", "container_cpu_allocation", "0.25", "container_memory_allocation_bytes", "805306368", true},
	} {
		t.Run(tc.fixture, func(t *testing.T) {
			lines := replayLines(t, tc.fixture, func(p *BaselineParams) { p.Container = "app" })
			for _, check := range []struct{ name, value string }{{tc.cpuMetric, tc.cpuValue}, {tc.memoryMetric, tc.memoryValue}} {
				samples := withPrefix(lines, check.name+"{")
				if len(samples) != 291 {
					t.Fatalf("%s: %d samples, want 291", check.name, len(samples))
				}
				if last := samples[len(samples)-1]; !strings.HasSuffix(last, " "+check.value+" 1797120000") {
					t.Errorf("%s last sample %q, want value %s at 1797120000", check.name, last, check.value)
				}
			}
			if !tc.zeroRequests {
				return
			}
			requests := withPrefix(lines, "kube_pod_container_resource_requests{")
			if len(requests) != 582 {
				t.Fatalf("%d request samples, want 582", len(requests))
			}
			for _, line := range requests {
				if fields := strings.Split(line, " "); fields[len(fields)-2] != "0" {
					t.Fatalf("request not zero: %q", line)
				}
			}
		})
	}
}

// Source: test_prometheus_scenarios.py check_baseline_replays_usage_and_identity.
func TestBaselineReplaysUsageAndIdentity(t *testing.T) {
	lines := replayLines(t, "baseline.json", func(p *BaselineParams) { p.Container = "app" })
	counters := withPrefix(lines, "container_cpu_usage_seconds_total{")
	if len(counters) != 291 {
		t.Fatalf("%d counter samples, want 291", len(counters))
	}
	for _, want := range []string{`pod="pod-000000"`, `uid="pod-uid"`} {
		if !strings.Contains(counters[0], want) {
			t.Errorf("first counter %q lacks %s", counters[0], want)
		}
	}
	if !strings.HasSuffix(counters[0], " 0.0 1797033000") {
		t.Errorf("first counter %q", counters[0])
	}
	if !strings.HasSuffix(counters[len(counters)-1], " 21750.0 1797120000") {
		t.Errorf("last counter %q", counters[len(counters)-1])
	}
	labels := withPrefix(lines, "kube_pod_labels{")
	if len(labels) != 291 {
		t.Fatalf("%d pod label samples, want 291", len(labels))
	}
	fixture, err := LoadFixture("../../baseline.json")
	if err != nil {
		t.Fatal(err)
	}
	for key, value := range fixture.Inputs.PodLabels {
		if want := "label_" + key + "=" + quoteLabel(value); !strings.Contains(labels[0], want) {
			t.Errorf("pod labels %q lack %s", labels[0], want)
		}
	}
	if !strings.Contains(labels[0], `uid="pod-uid"`) {
		t.Errorf("pod labels %q lack the pod uid", labels[0])
	}
	if lines[len(lines)-1] != "# EOF" {
		t.Errorf("last line %q, want # EOF", lines[len(lines)-1])
	}
}

// Source: test_prometheus_scenarios.py check_replay_requires_utc_midnight.
func TestReplayRequiresUTCMidnight(t *testing.T) {
	for _, anchor := range []string{"2026-12-13T01:00:00Z", "2026-12-13T00:00:00+02:00", "2026-12-13T00:00:30Z"} {
		if _, err := ParseAnchor(anchor); !errors.Is(err, ErrAnchor) {
			t.Errorf("%s: err = %v, want %v", anchor, err, ErrAnchor)
		}
	}
	if _, err := ParseAnchor(anchorDay); err != nil {
		t.Errorf("UTC midnight rejected: %v", err)
	}
}

// Source: test_prometheus_scenarios.py check_full_model_identities.
func TestFullModelIdentities(t *testing.T) {
	const cluster = "f0a7d654-283e-4478-b1fd-abf4ccf186d0"
	lines := replayLines(t, "baseline.json", func(p *BaselineParams) { p.ClusterUID = cluster })
	for _, tc := range []struct{ metric, identity string }{{"cluster_info", cluster}, {"namespace_info", "namespace-uid"}, {"node_info", "node-uid"}} {
		samples := withPrefix(lines, tc.metric+"{")
		if len(samples) != 291 {
			t.Fatalf("%s: %d samples, want 291", tc.metric, len(samples))
		}
		if want := `uid="` + tc.identity + `"`; !strings.Contains(samples[0], want) {
			t.Errorf("%s %q lacks %s", tc.metric, samples[0], want)
		}
	}
	if first := withPrefix(lines, "cluster_info{")[0]; !strings.Contains(first, `kubemodel_version="3"`) {
		t.Errorf("cluster_info %q lacks the model version", first)
	}
	var capacity bool
	for _, line := range withPrefix(lines, "kube_node_status_capacity{") {
		capacity = capacity || strings.Contains(line, `resource="cpu"`) && strings.Contains(line, " 2 ")
	}
	if !capacity {
		t.Error("no cpu capacity sample of 2 cores")
	}
}

// Source: test_prometheus_scenarios.py check_replay_remains_discoverable_during_anchor_day.
func TestReplayRemainsDiscoverableDuringAnchorDay(t *testing.T) {
	timestamps := map[int64]bool{}
	var latest int64
	for _, line := range withPrefix(replayLines(t, "baseline.json", nil), `up{job="fixture"}`) {
		timestamp := lineTimestamp(t, line)
		timestamps[timestamp] = true
		latest = max(latest, timestamp)
	}
	if latest != 1797206400 {
		t.Errorf("latest up sample at %d, want 1797206400", latest)
	}
	for _, want := range []int64{1797120000, 1797130800, 1797206100} {
		if !timestamps[want] {
			t.Errorf("no up sample at %d", want)
		}
	}
}

// Source: test_prometheus_scenarios.py check_dedicated_gpu_samples.
func TestDedicatedGPUSamples(t *testing.T) {
	lines := replayLines(t, "gpu-dedicated.json", nil)
	for _, tc := range []struct {
		name, identity string
		value          float64
	}{
		{"node_gpu_count", `uid="node-uid"`, 1},
		{"node_gpu_hourly_cost", `uid="node-uid"`, 0.95},
		{"container_gpu_allocation", `uid="pod-uid"`, 1},
		{"DCGM_FI_PROF_GR_ENGINE_ACTIVE", `pod_uid="pod-uid"`, 0.4},
	} {
		last := atTimestamp(lines, tc.name+"{", dayEnd)
		if len(last) != 1 {
			t.Fatalf("%s: %d samples at the end, want 1", tc.name, len(last))
		}
		if !strings.Contains(last[0], tc.identity) {
			t.Errorf("%s %q lacks %s", tc.name, last[0], tc.identity)
		}
		if got := lineValue(t, last[0]); got != tc.value {
			t.Errorf("%s = %v, want %v", tc.name, got, tc.value)
		}
	}
	var requests []string
	for _, line := range atTimestamp(lines, "kube_pod_container_resource_requests{", dayEnd) {
		if strings.Contains(line, `resource="nvidia_com_gpu"`) {
			requests = append(requests, line)
		}
	}
	if len(requests) != 1 || !strings.Contains(requests[0], `unit="integer"`) || lineValue(t, requests[0]) != 1 {
		t.Errorf("gpu request samples = %q, want one integer request of 1", requests)
	}
}

// Source: test_prometheus_scenarios.py check_shared_gpu_allocation_and_label.
func TestSharedGPUAllocationAndLabel(t *testing.T) {
	lines := replayLines(t, "gpu-shared.json", nil)
	gpu := atTimestamp(lines, "container_gpu_allocation{", dayEnd)
	var request []string
	for _, line := range atTimestamp(lines, "kube_pod_container_resource_requests{", dayEnd) {
		if strings.Contains(line, `resource="nvidia_com_gpu_shared"`) {
			request = append(request, line)
		}
	}
	if len(gpu) != 1 || len(request) != 1 {
		t.Fatalf("allocation samples %d, shared request samples %d, want one each", len(gpu), len(request))
	}
	if !strings.Contains(gpu[0], `uid="pod-uid"`) || !strings.Contains(request[0], `unit="integer"`) {
		t.Errorf("identities: %q %q", gpu[0], request[0])
	}
	if got := lineValue(t, gpu[0]); got != 0.5 {
		t.Errorf("allocation = %v, want 0.5", got)
	}
	if got := lineValue(t, request[0]); got != 1 {
		t.Errorf("request = %v, want 1", got)
	}
}

// Source: test_prometheus_scenarios.py check_namespace_labels_preserve_identity_and_day and
// check_node_labels_preserve_identity_and_day.
func TestLabelSeriesPreserveIdentityAndDay(t *testing.T) {
	for _, tc := range []struct {
		fixture, metric string
		want            map[string]string
	}{
		{"namespace-labels.json", "kube_namespace_labels", map[string]string{"cluster_id": "pilot", "namespace": "default", "uid": "e6fa905a-50c7-4b70-81bd-b3c8fb0efb9f", "label_team": "platform", "label_cost_center": "engineering"}},
		{"node-labels.json", "kube_node_labels", map[string]string{"cluster_id": "pilot", "node": "node-000000", "uid": "0ee8aa3f-6505-4fc4-b57a-b2529e06ccf6", "provider_id": "pilot-provider", "instance_type": "simulated", "label_team": "core-infrastructure", "label_cost_center": "operations", "label_nodepool": "batch"}},
	} {
		t.Run(tc.metric, func(t *testing.T) {
			lines := withPrefix(replayLines(t, tc.fixture, realIdentities), tc.metric+"{")
			if len(lines) != 291 {
				t.Fatalf("%d samples, want 291", len(lines))
			}
			first, last := parseSample(t, lines[0]), parseSample(t, lines[len(lines)-1])
			for _, got := range []sample{first, last} {
				if !mapsEqual(got.labels, tc.want) || got.value != 1 {
					t.Errorf("sample labels %v value %v, want %v value 1", got.labels, got.value, tc.want)
				}
			}
			if first.timestamp != 1797033000 || last.timestamp != 1797120000 {
				t.Errorf("timestamps %d..%d, want 1797033000..1797120000", first.timestamp, last.timestamp)
			}
		})
	}
}

// Source: test_prometheus_scenarios.py check_daily_network_counters_and_identity.
func TestDailyNetworkCountersAndIdentity(t *testing.T) {
	lines := replayLines(t, "network-traffic.json", realIdentities)
	for _, tc := range []struct {
		direction string
		final     float64
	}{{"receive", 870000000}, {"transmit", 1740000000}} {
		name := "container_network_" + tc.direction + "_bytes_total"
		samples := withPrefix(lines, name+"{")
		if len(samples) != 291 {
			t.Fatalf("%s: %d samples, want 291", name, len(samples))
		}
		for _, check := range []struct {
			line      string
			value     float64
			timestamp int64
		}{{samples[0], 0, 1797033000}, {samples[len(samples)-1], tc.final, 1797120000}} {
			got := parseSample(t, check.line)
			if got.labels["uid"] != "46b8ab45-46f6-431b-8bd3-ef823620c994" || got.labels["interface"] != "eth0" {
				t.Errorf("%s labels %v", name, got.labels)
			}
			if got.value != check.value || got.timestamp != check.timestamp {
				t.Errorf("%s = %v at %d, want %v at %d", name, got.value, got.timestamp, check.value, check.timestamp)
			}
		}
	}
}

// Source: test_prometheus_scenarios.py check_routes_counters_and_prices.
func TestRoutesCountersAndPrices(t *testing.T) {
	lines := replayLines(t, "network-cost.json", realIdentities)
	for _, tc := range []struct {
		direction string
		value     string
	}{{"egress", "91226112000"}, {"ingress", "45613056000"}} {
		routes := map[[2]string]bool{}
		for _, line := range atTimestamp(lines, "kubecost_pod_network_"+tc.direction+"_bytes_total{", dayEnd) {
			got := parseSample(t, line)
			if !strings.Contains(line, " "+tc.value+" ") {
				t.Errorf("%q lacks value %s", line, tc.value)
			}
			if got.labels["pod_name"] != "pod-000000" || got.labels["service"] != "external-api" || got.labels["same_zone"] != "false" {
				t.Errorf("route labels %v", got.labels)
			}
			routes[[2]string{got.labels["internet"], got.labels["same_region"]}] = true
		}
		want := map[[2]string]bool{{"false", "true"}: true, {"false", "false"}: true, {"true", "false"}: true}
		if len(routes) != len(want) {
			t.Errorf("%s routes = %v, want %v", tc.direction, routes, want)
		}
		for route := range want {
			if !routes[route] {
				t.Errorf("%s lacks route %v", tc.direction, route)
			}
		}
	}
	for _, tc := range []struct{ destination, value string }{{"zone", "0.01"}, {"region", "0.02"}, {"internet", "0.08"}} {
		want := `kubecost_network_` + tc.destination + `_egress_cost{cluster_id="pilot"} ` + tc.value + " 1797120000"
		if !contains(lines, want) {
			t.Errorf("no line %q", want)
		}
	}
}

func contains(lines []string, want string) bool {
	for _, line := range lines {
		if line == want {
			return true
		}
	}
	return false
}

// Source: test_prometheus_scenarios.py check_two_interface_counters.
func TestTwoInterfaceCounters(t *testing.T) {
	lines := replayLines(t, "network-interfaces.json", nil)
	for _, tc := range []struct {
		direction string
		values    map[string]float64
	}{
		{"receive", map[string]float64{"eth0": 870000000, "eth1": 348000000}},
		{"transmit", map[string]float64{"eth0": 1740000000, "eth1": 522000000}},
	} {
		name := "container_network_" + tc.direction + "_bytes_total"
		found := atTimestamp(lines, name+"{", dayEnd)
		if len(found) != 2 {
			t.Fatalf("%s: %d samples at the end, want 2", name, len(found))
		}
		for iface, want := range tc.values {
			var match string
			for _, line := range found {
				if strings.Contains(line, `interface="`+iface+`"`) {
					match = line
				}
			}
			if match == "" || !strings.Contains(match, `uid="pod-uid"`) || lineValue(t, match) != want {
				t.Errorf("%s %s = %q, want %v for pod-uid", name, iface, match, want)
			}
		}
	}
}

// Source: test_prometheus_scenarios.py check_midday_counter_reset.
func TestMiddayCounterReset(t *testing.T) {
	lines := replayLines(t, "network-reset.json", nil)
	for _, tc := range []struct {
		direction     string
		before, after float64
	}{{"receive", 435000000, 3000000}, {"transmit", 870000000, 6000000}} {
		name := "container_network_" + tc.direction + "_bytes_total"
		for _, step := range []struct {
			timestamp int64
			want      float64
		}{{1797076500, tc.before}, {1797076800, 0}, {1797077100, tc.after}} {
			found := atTimestamp(lines, name+"{", step.timestamp)
			if len(found) != 1 {
				t.Fatalf("%s at %d: %d samples, want 1", name, step.timestamp, len(found))
			}
			if got := lineValue(t, found[0]); got != step.want {
				t.Errorf("%s at %d = %v, want %v", name, step.timestamp, got, step.want)
			}
		}
	}
}

// Source: test_prometheus_scenarios.py check_partial_lifetime_limits_workload_samples.
func TestPartialLifetimeLimitsWorkloadSamples(t *testing.T) {
	lines := replayLines(t, "partial-lifetime.json", func(p *BaselineParams) { p.Container = "app" })
	for _, name := range []string{"kube_pod_container_status_running", "container_cpu_usage_seconds_total", "container_memory_allocation_bytes"} {
		t.Run(name, func(t *testing.T) {
			samples := withPrefix(lines, name+"{")
			if len(samples) != 145 {
				t.Fatalf("%d samples, want 145", len(samples))
			}
			if first, last := lineTimestamp(t, samples[0]), lineTimestamp(t, samples[len(samples)-1]); first != 1797055200 || last != 1797098400 {
				t.Errorf("samples span %d..%d, want 1797055200..1797098400", first, last)
			}
		})
	}
	if node := withPrefix(lines, "kube_node_status_capacity_cpu_cores{"); len(node) != 291 {
		t.Errorf("%d node capacity samples, want 291", len(node))
	}
}

// Source: test_prometheus_scenarios.py check_bound_volume_samples.
func TestBoundVolumeSamples(t *testing.T) {
	lines := replayLines(t, "pv-bound.json", func(p *BaselineParams) { p.PVUID, p.PVCUID = "pv-uid", "pvc-uid" })
	for _, tc := range []struct{ name, identity, value string }{
		{"kube_persistentvolume_capacity_bytes", `uid="pv-uid"`, " 10737418240 1797120000"},
		{"pv_hourly_cost", `volumename="pv-regression"`, " 0.01 1797120000"},
		{"kube_persistentvolumeclaim_info", `uid="pvc-uid"`, " 1 1797120000"},
		{"kube_persistentvolumeclaim_resource_requests_storage_bytes", `uid="pvc-uid"`, " 8589934592 1797120000"},
		{"kubelet_volume_stats_used_bytes", `uid="pvc-uid"`, " 3221225472 1797120000"},
		{"pod_pvc_allocation", `persistentvolumeclaim="claim-regression"`, " 10737418240 1797120000"},
	} {
		last := atTimestamp(lines, tc.name+"{", dayEnd)
		if len(last) != 1 {
			t.Fatalf("%s: %d samples at the end, want 1", tc.name, len(last))
		}
		if !strings.Contains(last[0], tc.identity) || !strings.HasSuffix(last[0], tc.value) {
			t.Errorf("%s %q, want %s ending %q", tc.name, last[0], tc.identity, tc.value)
		}
	}
}

// Source: test_prometheus_scenarios.py check_one_minute_cadence.
func TestOneMinuteCadence(t *testing.T) {
	samples := withPrefix(replayLines(t, "resolution-1m.json", nil), "container_cpu_usage_seconds_total{")
	if len(samples) != 1451 {
		t.Fatalf("%d samples, want 1451", len(samples))
	}
	if first, last := lineTimestamp(t, samples[0]), lineTimestamp(t, samples[len(samples)-1]); first != 1797033000 || last != 1797120000 {
		t.Errorf("samples span %d..%d, want 1797033000..1797120000", first, last)
	}
	for i := 1; i < len(samples); i++ {
		if step := lineTimestamp(t, samples[i]) - lineTimestamp(t, samples[i-1]); step != 60 {
			t.Fatalf("step %d between samples %d and %d, want 60", step, i-1, i)
		}
	}
}

// Source: test_prometheus_scenarios.py check_absent_and_pending_pod_replay_no_workload.
func TestAbsentAndPendingPodReplayNoWorkload(t *testing.T) {
	workload := []string{"container_cpu_allocation{", "container_memory_allocation_bytes{", "kube_pod_container_resource_requests{", "container_memory_working_set_bytes{", "pod_info{", "kube_pod_labels{"}
	for _, tc := range []struct {
		fixture string
		pending bool
	}{{"empty-input.json", false}, {"pending-pod.json", true}} {
		t.Run(tc.fixture, func(t *testing.T) {
			lines := replayLines(t, tc.fixture, nil)
			for _, prefix := range workload {
				found := len(withPrefix(lines, prefix)) > 0
				if want := tc.pending && prefix == "kube_pod_labels{"; found != want {
					t.Errorf("%s present = %v, want %v", prefix, found, want)
				}
			}
			if len(withPrefix(lines, "kube_node_status_capacity_cpu_cores{")) == 0 {
				t.Error("no node capacity samples")
			}
			for _, line := range withPrefix(lines, "kube_pod_labels{") {
				if strings.Contains(line, "node=") {
					t.Errorf("pending pod labels %q name a node", line)
				}
			}
		})
	}
}

// Source: test_prometheus_scenarios.py check_missing_request_drops_request_series.
func TestMissingRequestDropsRequestSeries(t *testing.T) {
	missing := replayLines(t, "missing-request.json", nil)
	if found := withPrefix(missing, "kube_pod_container_resource_requests{"); len(found) != 0 {
		t.Errorf("%d request samples, want none", len(found))
	}
	if len(withPrefix(missing, "container_cpu_allocation{")) == 0 {
		t.Error("no allocation samples")
	}
	if len(withPrefix(replayLines(t, "zero-request.json", nil), "kube_pod_container_resource_requests{")) == 0 {
		t.Error("zero-request fixture lost its request series")
	}
}

// The Python generator rejected these inputs through argparse and ValueError.
func TestGenerateBaselineRejectsInvalidInputs(t *testing.T) {
	for _, tc := range []struct {
		name    string
		mutate  func(*Fixture)
		params  func(*BaselineParams)
		wantErr string
	}{
		{"unsupported cadence", func(f *Fixture) { n := Int(120); f.Inputs.ResolutionSeconds = &n }, nil, "supported replay cadences are one and five minutes"},
		{"active window outside the day", func(f *Fixture) { f.ActiveWindow = &ActiveWindow{StartHoursBeforeT: Int(30), EndHoursBeforeT: Int(6)} }, nil, "active window must lie within the replay day"},
		{"empty active window", func(f *Fixture) { f.ActiveWindow = &ActiveWindow{StartHoursBeforeT: Int(6), EndHoursBeforeT: Int(6)} }, nil, "active window must lie within the replay day"},
		{"unknown pod phase", func(f *Fixture) { phase := "running"; f.Inputs.PodPhase = &phase }, nil, "pod_phase must be absent or pending"},
		{"volume without identities", func(f *Fixture) { f.Inputs.Volume = &VolumeInputs{PVName: "pv", PVCName: "pvc"} }, nil, "requires the actual simulated PV and PVC UIDs"},
		{"volume with only a PV identity", func(f *Fixture) { f.Inputs.Volume = &VolumeInputs{PVName: "pv", PVCName: "pvc"} }, func(p *BaselineParams) { p.PVUID = "pv-uid" }, "requires the actual simulated PV and PVC UIDs"},
		{"missing input", func(f *Fixture) { f.Inputs.NodeCPUCores = nil }, nil, "missing input node_cpu_cores"},
		{"egress prices without a rate", func(f *Fixture) { f.Inputs.NetworkEgressPrices = &orderedNums{} }, nil, "network_egress_bytes_per_second"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture, err := LoadFixture("../../baseline.json")
			if err != nil {
				t.Fatal(err)
			}
			tc.mutate(fixture)
			var out bytes.Buffer
			err = GenerateBaseline(&out, fixture, baselineParams(t, tc.params))
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %v, want it to contain %q", err, tc.wantErr)
			}
			if out.Len() != 0 {
				t.Errorf("wrote %d bytes before failing", out.Len())
			}
		})
	}
}
