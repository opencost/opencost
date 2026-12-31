package parser

import (
	"strings"
	"testing"
)

func TestParseLeadingUnderscoreMetricAndLabels(t *testing.T) {
	metrics, err := Parse(strings.NewReader(`_metric{__foo="bar"} 1`))
	if err != nil {
		t.Fatalf("Parse() error = %v", err)
	}
	if len(metrics) != 1 {
		t.Fatalf("Parse() returned %d metrics, want 1", len(metrics))
	}

	metric := metrics[0]
	if metric.Name != "_metric" {
		t.Errorf("metric name = %q, want %q", metric.Name, "_metric")
	}
	if got := metric.Labels["__foo"]; got != "bar" {
		t.Errorf("label %q = %q, want %q (all labels: %v)", "__foo", got, "bar", metric.Labels)
	}
}

func TestParseUnderscoreDigitMetricAndLabels(t *testing.T) {
	metrics, err := Parse(strings.NewReader("_123 1\n__42{_7=\"bar\"} ___5\n_9 2\n"))
	if err != nil {
		t.Fatalf("Parse() error = %v", err)
	}

	want := []struct {
		name  string
		value float64
	}{{"_123", 1}, {"__42", 5}, {"_9", 2}}
	if len(metrics) != len(want) {
		t.Fatalf("Parse() returned %d metrics, want %d", len(metrics), len(want))
	}
	for i, w := range want {
		if metrics[i].Name != w.name || metrics[i].Value != w.value {
			t.Errorf("metric %d = %s %v, want %s %v", i, metrics[i].Name, metrics[i].Value, w.name, w.value)
		}
		if metrics[i].Timestamp != nil {
			t.Errorf("metric %d has unexpected timestamp %v", i, metrics[i].Timestamp)
		}
	}
	if got := metrics[1].Labels["_7"]; got != "bar" {
		t.Errorf("label %q = %q, want %q (all labels: %v)", "_7", got, "bar", metrics[1].Labels)
	}
}
