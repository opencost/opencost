package collector

import (
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/source"
)

// TestNetZoneGiBCollectorSeriesChanges checks that a destination series which shows
// up, stops or restarts during the window changes the pod's increase only by that
// series' own growth.
func TestNetZoneGiBCollectorSeriesChanges(t *testing.T) {
	start := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	at := func(minutes int) time.Time { return start.Add(time.Duration(minutes) * time.Minute) }

	series := func(service string) map[string]string {
		return map[string]string{
			source.NamespaceLabel:  "ns",
			source.PodNameLabel:    "pod",
			source.UIDLabel:        "uid",
			source.ServiceLabel:    service,
			source.InternetLabel:   "false",
			source.SameZoneLabel:   "false",
			source.SameRegionLabel: "true",
			source.NatGatewayLabel: "false",
		}
	}

	c := NewNetZoneGiBMetricCollector()
	// svc-a grows by 10 per minute for the whole window.
	c.Update(series("svc-a"), 100, at(0), nil)
	c.Update(series("svc-a"), 110, at(1), nil)
	c.Update(series("svc-a"), 120, at(2), nil)
	c.Update(series("svc-a"), 130, at(3), nil)
	// svc-b first shows up at minute 1 with a large running total, grows by 5, then stops.
	c.Update(series("svc-b"), 5000, at(1), nil)
	c.Update(series("svc-b"), 5005, at(2), nil)
	// svc-c restarts between minute 2 and 3.
	c.Update(series("svc-c"), 40, at(0), nil)
	c.Update(series("svc-c"), 50, at(2), nil)
	c.Update(series("svc-c"), 7, at(3), nil)

	results := c.Get()
	if len(results) != 1 {
		t.Fatalf("got %d results, want 1", len(results))
	}
	// svc-a 30, svc-b 5, svc-c 10 then 7 after the restart.
	want := 52.0
	if got := results[0].Values[0].Value; got != want {
		t.Errorf("increase = %v, want %v", got, want)
	}
}
