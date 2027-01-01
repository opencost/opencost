package gcp

import (
	"testing"
	"time"

	"cloud.google.com/go/bigquery"
)

func loadTestRow(t *testing.T, enabled bool, sku string) *CloudCostLoader {
	t.Helper()
	schema := bigquery.Schema{
		{Name: UsageDateColumnName},
		{Name: ProjectIDColumnName},
		{Name: ServiceDescriptionColumnName},
		{Name: SKUDescriptionColumnName},
		{Name: ResourceNameColumnName},
		{Name: CostColumnName},
	}
	values := []bigquery.Value{
		time.Date(2026, 11, 15, 0, 0, 0, 0, time.UTC), "project-1", "Compute Engine", sku,
		"projects/project-1/zones/europe-west4-a/instances/node-1", 3.5,
	}
	ccl := &CloudCostLoader{ProviderPropertiesEnabled: enabled}
	if err := ccl.Load(values, schema); err != nil {
		t.Fatal(err)
	}
	return ccl
}

func TestCloudCostLoader_ProviderProperties(t *testing.T) {
	sku := "N2 Instance Core running in Netherlands"

	disabled := loadTestRow(t, false, sku)
	if disabled.CloudCost.Properties.ProviderProperties != nil {
		t.Errorf("ProviderProperties = %v, want nil when disabled", disabled.CloudCost.Properties.ProviderProperties)
	}

	enabled := loadTestRow(t, true, sku)
	if got := enabled.CloudCost.Properties.ProviderProperties["skuDescription"]; got != sku {
		t.Errorf("skuDescription = %q, want %q", got, sku)
	}

	// everything else is unchanged
	d, e := disabled.CloudCost, enabled.CloudCost
	if d.Properties.Service != e.Properties.Service || d.Properties.Category != e.Properties.Category ||
		d.Properties.ProviderID != e.Properties.ProviderID || d.NetCost != e.NetCost || d.ListCost != e.ListCost {
		t.Errorf("enabling provider properties changed other fields:\n disabled %+v\n enabled  %+v", d, e)
	}

	if loadTestRow(t, true, "").CloudCost.Properties.ProviderProperties != nil {
		t.Errorf("an empty SKU must not create provider properties")
	}
}
