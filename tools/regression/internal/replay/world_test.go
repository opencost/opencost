package replay

import (
	"bytes"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"
)

var anchor = time.Date(2026, 12, 17, 0, 0, 0, 0, time.UTC)

// Real output of the world-lifecycle scenario against the Prometheus source.
const lifecycleCapture = "../../testdata/world-lifecycle"

// Source: test_world.py test_colliding_label_keys_keep_both_values_with_a_conflict_suffix.
func TestCollidingLabelKeysKeepBothValuesWithAConflictSuffix(t *testing.T) {
	got := SanitizedLabels(map[string]string{"app.kubernetes.io/name": "a", "app_kubernetes_io_name": "b"})
	want := Labels{"label_app_kubernetes_io_name": "a", "label_app_kubernetes_io_name_conflict1": "b"}
	if !mapsEqual(got, want) {
		t.Errorf("labels = %v, want %v", got, want)
	}
}

// Source: test_world.py test_pod_cost_is_hours_times_the_larger_of_request_and_usage_times_price.
func TestPodCostIsHoursTimesTheLargerOfRequestAndUsageTimesPrice(t *testing.T) {
	pod := Pod{Active: [2]int64{24, 12}, CPURequest: Float(0.25), CPUUsage: Float(0.5), MemoryRequest: Int(2 * GiB), MemoryUsage: Int(GiB)}
	cost := PodCost(pod, Prices{CPU: 0.04, Memory: 0.01})
	for _, tc := range []struct {
		name      string
		got, want float64
	}{{"cpu", cost.CPU, 12 * 0.5 * 0.04}, {"ram", cost.RAM, 12 * 2 * 0.01}, {"gpu", cost.GPU, 0}, {"hours", cost.Hours, 12}} {
		if math.Abs(tc.got-tc.want) > 1e-9 {
			t.Errorf("%s = %v, want %v", tc.name, tc.got, tc.want)
		}
	}
}

// Source: test_world.py test_openmetrics_replay_has_one_sample_per_step_and_ends_with_eof.
func TestOpenMetricsReplayHasOneSamplePerStepAndEndsWithEOF(t *testing.T) {
	world, err := LoadResolved(lifecycleCapture + "/world.json")
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := EmitOpenMetrics(&out, world, anchor.Unix()); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
	if lines[len(lines)-1] != "# EOF" {
		t.Errorf("last line %q, want # EOF", lines[len(lines)-1])
	}
	var steady int
	for _, line := range withPrefix(lines, "container_cpu_usage_seconds_total") {
		if strings.Contains(line, `pod="steady"`) {
			steady++
		}
	}
	if want := 24*12 + 1; steady != want {
		t.Errorf("%d steady samples, want %d (both ends of the window are sampled)", steady, want)
	}
	reborn := map[string]bool{}
	for _, pod := range world.Pods {
		if pod.Name == "reborn" {
			reborn[pod.UID] = true
		}
	}
	if len(reborn) != 2 {
		t.Fatalf("%d reborn incarnations, want 2", len(reborn))
	}
	for uid := range reborn {
		var seen bool
		for _, line := range lines {
			seen = seen || strings.Contains(line, fmt.Sprintf(`uid=%q`, uid))
		}
		if !seen {
			t.Errorf("no sample for incarnation %s", uid)
		}
	}
}

// The replay files must keep the text the earlier generator wrote: Python float repr and
// ASCII-only JSON string quoting.
func TestReplayNumberAndLabelFormatting(t *testing.T) {
	for _, tc := range []struct {
		name string
		got  string
		want string
	}{
		{"whole float keeps its fraction", Float(21750).String(), "21750.0"},
		{"integer stays bare", Int(2).String(), "2"},
		{"small float", Float(0.08017).String(), "0.08017"},
		{"large float switches to an exponent", Float(1e16).String(), "1e+16"},
		{"tiny float switches to an exponent", Float(0.00001).String(), "1e-05"},
		{"integer times float is a float", Int(300).Mul(Float(0.25)).String(), "75.0"},
		{"quote and backslash", quoteLabel(`a"b\c`), `"a\"b\\c"`},
		{"non-ASCII is escaped", quoteLabel("é😀"), `"\u00e9\ud83d\ude00"`},
		{"control character", quoteLabel("a\x01\n"), `"a\u0001\n"`},
		{"angle brackets stay literal", quoteLabel("<none>"), `"<none>"`},
	} {
		if tc.got != tc.want {
			t.Errorf("%s: got %s, want %s", tc.name, tc.got, tc.want)
		}
	}
}
