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
