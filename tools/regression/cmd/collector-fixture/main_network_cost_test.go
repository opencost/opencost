package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/opencost/opencost/modules/collector-source/pkg/metric"
)

func TestApprovedNetworkCostReplay(t *testing.T) {
	root := t.TempDir()
	if err := run("2026-12-13T00:00:00Z", root, "../../network-cost.json", "0ee8aa3f-6505-4fc4-b57a-b2529e06ccf6", "46b8ab45-46f6-431b-8bd3-ef823620c994", "e6fa905a-50c7-4b70-81bd-b3c8fb0efb9f", "container-0"); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "Opencost", "pilot", "collector")
	files, err := os.ReadDir(path)
	if err != nil || len(files) != 289 {
		t.Fatalf("expected a day of five-minute WAL updates, got %d: %v", len(files), err)
	}
	data, err := os.ReadFile(filepath.Join(path, files[len(files)-1].Name()))
	if err != nil {
		t.Fatal(err)
	}
	var set metric.UpdateSet
	if err := set.UnmarshalBinary(data); err != nil {
		t.Fatal(err)
	}
	wantPrices := map[string]float64{metric.KubecostNetworkZoneEgressCost: 0.01, metric.KubecostNetworkRegionEgressCost: 0.02, metric.KubecostNetworkInternetEgressCost: 0.08}
	wantRoutes := map[string]bool{"false/true": true, "false/false": true, "true/false": true}
	for _, update := range set.Updates {
		if expected, ok := wantPrices[update.Name]; ok {
			if update.Value != expected {
				t.Fatalf("%s price is %g, want %g", update.Name, update.Value, expected)
			}
			delete(wantPrices, update.Name)
		}
		if update.Name == metric.KubecostPodNetworkEgressBytesTotal {
			route := update.Labels["internet"] + "/" + update.Labels["same_region"]
			if !wantRoutes[route] || update.Labels["same_zone"] != "false" || update.Labels["pod_name"] != "pod-000000" || update.Value != 90596966400 {
				t.Fatalf("unexpected egress counter: %+v", update)
			}
			delete(wantRoutes, route)
		}
	}
	if len(wantPrices) != 0 || len(wantRoutes) != 0 {
		t.Fatalf("missing prices %v or routes %v", wantPrices, wantRoutes)
	}
}
