package opencost

import (
	"encoding/hex"
	"hash/fnv"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	ccfilter "github.com/opencost/opencost/core/pkg/filter/cloudcost"
)

// hashKeyWithoutProviderProperties is the hash key as computed before ProviderProperties existed.
func hashKeyWithoutProviderProperties(ccp *CloudCostProperties) string {
	builder := strings.Builder{}
	for _, s := range []string{ccp.ProviderID, ccp.Provider, ccp.AccountID, ccp.AccountName, ccp.InvoiceEntityID,
		ccp.InvoiceEntityName, ccp.RegionID, ccp.AvailabilityZone, ccp.Service, ccp.Category} {
		builder.WriteString(s)
	}
	keys := make([]string, 0, len(ccp.Labels))
	for k := range ccp.Labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		builder.WriteString(k)
		builder.WriteString(ccp.Labels[k])
	}
	hasher := fnv.New64a()
	hasher.Write([]byte(builder.String()))
	return hex.EncodeToString(hasher.Sum(nil))
}

func testProps(pp CloudCostLabels) *CloudCostProperties {
	return &CloudCostProperties{
		ProviderID: "vm-1", Provider: AzureProvider, AccountID: "sub-1", Service: "Microsoft.Compute",
		Category: ComputeCategory, Labels: CloudCostLabels{"env": "dev"}, ProviderProperties: pp,
	}
}

func TestCloudCostProperties_ProviderProperties_hashKeyUnchangedWhenEmpty(t *testing.T) {
	for name, pp := range map[string]CloudCostLabels{"nil": nil, "empty": {}} {
		ccp := testProps(pp)
		if got, want := ccp.hashKey(), hashKeyWithoutProviderProperties(ccp); got != want {
			t.Errorf("%s provider properties: hashKey = %s, want the previous key %s", name, got, want)
		}
	}

	a := testProps(CloudCostLabels{"meterName": "E8ads v5"})
	b := testProps(CloudCostLabels{"meterName": "P10 LRS Disk"})
	if a.hashKey() == b.hashKey() {
		t.Errorf("rows that differ in provider properties must not share a hash key")
	}
	if a.hashKey() == testProps(nil).hashKey() {
		t.Errorf("provider properties must be part of the hash key")
	}
	// keys and values must not run into each other
	for _, pair := range [][2]CloudCostLabels{
		{{"meterName": "diskmeterSubCategorypremium"}, {"meterName": "disk", "meterSubCategory": "premium"}},
		{{"a": "bc"}, {"ab": "c"}},
		{{"a": "b", "c": "d"}, {"a": "bc", "": "d"}},
	} {
		if testProps(pair[0]).hashKey() == testProps(pair[1]).hashKey() {
			t.Errorf("provider properties %v and %v must not produce the same hash key", pair[0], pair[1])
		}
	}

	// a label and a provider property with the same key/value must not collide
	labelOnly := testProps(nil)
	labelOnly.Labels = CloudCostLabels{"env": "dev", "meterName": "E8ads v5"}
	if labelOnly.hashKey() == a.hashKey() {
		t.Errorf("label and provider property with the same key/value must not produce the same hash key")
	}
}

func TestParseCloudCostProperty_ProviderProperty(t *testing.T) {
	p, err := ParseCloudCostProperty("property:meterName")
	if err != nil || string(p) != "property:meterName" || !p.IsProviderProperty() {
		t.Fatalf("ParseCloudCostProperty(property:meterName) = %q, %v", p, err)
	}
	if _, err := ParseCloudCostProperty("property:"); err == nil {
		t.Errorf("expected an error for a provider property without key")
	}
	// existing properties are unaffected
	for _, in := range []string{"service", "label:env", "providerID"} {
		if _, err := ParseCloudCostProperty(in); err != nil {
			t.Errorf("ParseCloudCostProperty(%s): %v", in, err)
		}
	}
}

func TestCloudCostProperties_GenerateKey_ProviderProperty(t *testing.T) {
	ccp := testProps(CloudCostLabels{"resourceGroup": "rg-a", "meterName": "E8ads v5"})
	if got := ccp.GenerateKey([]string{"property:resourceGroup", "service"}); got != "rg-a/Microsoft.Compute" {
		t.Errorf("GenerateKey = %s", got)
	}
	if got := ccp.GenerateKey([]string{"property:chargeType"}); got != UnallocatedSuffix {
		t.Errorf("missing provider property: GenerateKey = %s, want %s", got, UnallocatedSuffix)
	}
	if got := testProps(nil).GenerateKey([]string{"property:resourceGroup"}); got != UnallocatedSuffix {
		t.Errorf("nil provider properties: GenerateKey = %s, want %s", got, UnallocatedSuffix)
	}
}

func TestCloudCostProperties_ProviderProperties_EqualCloneIntersection(t *testing.T) {
	a := testProps(CloudCostLabels{"resourceGroup": "rg-a", "meterName": "E8ads v5"})
	b := testProps(CloudCostLabels{"resourceGroup": "rg-a", "meterName": "P10 LRS Disk"})

	if a.Equal(b) {
		t.Errorf("properties with different provider properties must not be equal")
	}
	if !testProps(nil).Equal(testProps(CloudCostLabels{})) {
		t.Errorf("nil and empty provider properties must be equal")
	}

	clone := a.Clone()
	if !clone.Equal(a) {
		t.Errorf("clone differs from original")
	}
	clone.ProviderProperties["meterName"] = "changed"
	if a.ProviderProperties["meterName"] != "E8ads v5" {
		t.Errorf("clone shares the provider properties map with the original")
	}
	if testProps(nil).Clone().ProviderProperties != nil {
		t.Errorf("clone of nil provider properties must stay nil")
	}

	got := a.Intersection(b).ProviderProperties
	if len(got) != 1 || got["resourceGroup"] != "rg-a" {
		t.Errorf("Intersection provider properties = %v, want only resourceGroup=rg-a", got)
	}
	if got := a.Intersection(testProps(nil)).ProviderProperties; len(got) != 0 {
		t.Errorf("Intersection with nil provider properties = %v, want empty", got)
	}
}

func TestCloudCostSet_AggregateByProviderProperty(t *testing.T) {
	start := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(24 * time.Hour)
	ccs := NewCloudCostSet(start, end)
	add := func(pp CloudCostLabels, cost float64) {
		props := testProps(pp)
		if err := ccs.Insert(&CloudCost{Properties: props, Window: NewClosedWindow(start, end), NetCost: CostMetric{Cost: cost}}); err != nil {
			t.Fatal(err)
		}
	}
	add(CloudCostLabels{"resourceGroup": "rg-a", "meterName": "E8ads v5"}, 10)
	add(CloudCostLabels{"resourceGroup": "rg-a", "meterName": "P10 LRS Disk"}, 2)
	add(CloudCostLabels{"resourceGroup": "rg-b", "meterName": "E8ads v5"}, 5)
	add(nil, 1)

	if len(ccs.CloudCosts) != 4 {
		t.Fatalf("rows differing in provider properties must stay separate: got %d items", len(ccs.CloudCosts))
	}

	agg, err := ccs.Aggregate([]string{"property:resourceGroup"})
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]float64{"rg-a": 12, "rg-b": 5, UnallocatedSuffix: 1}
	for key, cost := range want {
		cc, ok := agg.CloudCosts[key]
		if !ok || cc.NetCost.Cost != cost {
			t.Errorf("aggregate %s = %v, want %v", key, cc, cost)
		}
	}
	if rg := agg.CloudCosts["rg-a"].Properties.ProviderProperties["resourceGroup"]; rg != "rg-a" {
		t.Errorf("aggregated item should keep the common provider property, got %q", rg)
	}
}

func TestCloudCostFilter_ProviderProperty(t *testing.T) {
	compiler := NewCloudCostMatchCompiler()
	parse := func(f string) CloudCostMatcher {
		t.Helper()
		tree, err := ccfilter.NewCloudCostFilterParser().Parse(f)
		if err != nil {
			t.Fatalf("parse %s: %v", f, err)
		}
		m, err := compiler.Compile(tree)
		if err != nil {
			t.Fatalf("compile %s: %v", f, err)
		}
		return m
	}
	withRG := &CloudCost{Properties: testProps(CloudCostLabels{"resourceGroup": "rg-a"})}
	without := &CloudCost{Properties: testProps(nil)}

	cases := []struct {
		filter      string
		withRG, old bool
	}{
		{`property[resourceGroup]:"rg-a"`, true, false},
		{`property[resourceGroup]!:"rg-a"`, false, true},
		{`property[resourceGroup]:"__unallocated__"`, false, true},
		{`property[resourceGroup]~:"rg"`, true, false},
		{`label[env]:"dev"`, true, true}, // labels unaffected
	}
	for _, c := range cases {
		m := parse(c.filter)
		if got := m.Matches(withRG); got != c.withRG {
			t.Errorf("%s on item with resourceGroup: %v, want %v", c.filter, got, c.withRG)
		}
		if got := m.Matches(without); got != c.old {
			t.Errorf("%s on item without provider properties: %v, want %v", c.filter, got, c.old)
		}
	}
}

func TestCloudCost_ProviderProperties_BinaryRoundTrip(t *testing.T) {
	start := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(24 * time.Hour)
	ccs := NewCloudCostSet(start, end)
	pp := CloudCostLabels{"resourceGroup": "rg-a", "meterName": "E8ads v5"}
	if err := ccs.Insert(&CloudCost{Properties: testProps(pp), Window: NewClosedWindow(start, end), NetCost: CostMetric{Cost: 10}}); err != nil {
		t.Fatal(err)
	}
	b, err := ccs.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	decoded := &CloudCostSet{}
	if err := decoded.UnmarshalBinary(b); err != nil {
		t.Fatal(err)
	}
	for _, cc := range decoded.CloudCosts {
		if !cc.Properties.ProviderProperties.Equal(pp) {
			t.Errorf("provider properties after round trip = %v, want %v", cc.Properties.ProviderProperties, pp)
		}
	}
}

// Data written before provider properties existed (codec version 3) must still decode.
func TestCloudCostSet_DecodeVersion3(t *testing.T) {
	data, err := os.ReadFile("testdata/cloudcostset-v3.bingen")
	if err != nil {
		t.Fatalf("reading fixture: %v", err)
	}
	ccs := &CloudCostSet{}
	if err := ccs.UnmarshalBinary(data); err != nil {
		t.Fatalf("UnmarshalBinary: %v", err)
	}
	if len(ccs.CloudCosts) != 1 {
		t.Fatalf("got %d cloud costs, want 1", len(ccs.CloudCosts))
	}
	for key, cc := range ccs.CloudCosts {
		p := cc.Properties
		if p.ProviderID != "vm-1" || p.Service != "Microsoft.Compute" || p.Labels["env"] != "dev" || cc.NetCost.Cost != 10 {
			t.Errorf("unexpected decoded cloud cost: %+v", cc)
		}
		if p.ProviderProperties != nil {
			t.Errorf("provider properties of version 3 data = %v, want nil", p.ProviderProperties)
		}
		if key != p.hashKey() {
			t.Errorf("stored key %s differs from hashKey %s: keys of existing data would change", key, p.hashKey())
		}
	}
}
