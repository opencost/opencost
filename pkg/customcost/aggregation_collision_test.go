package customcost

import (
	"testing"

	"github.com/opencost/opencost/core/pkg/opencost"
)

func assertCustomCostAggregation(
	t *testing.T,
	costs []*CustomCost,
	properties []CustomCostProperty,
	expected map[[2]string]CustomCost,
) {
	t.Helper()

	set := &CustomCostSet{CustomCosts: costs}

	if err := set.Aggregate(properties); err != nil {
		t.Fatal(err)
	}

	for _, cost := range set.CustomCosts {
		t.Logf("Aggregate=%q Account=%q Resource=%q Cost=%v",
			cost.Aggregate, cost.AccountName, cost.ResourceName, cost.Cost)
	}

	if len(set.CustomCosts) != len(expected) {
		t.Fatalf("expected %d distinct groups, got %d",
			len(expected), len(set.CustomCosts))
	}

	for _, cost := range set.CustomCosts {
		key := [2]string{cost.AccountName, cost.ResourceName}
		want, exists := expected[key]

		if !exists {
			t.Fatalf("unexpected aggregation group: %v", key)
		}

		if cost.Cost != want.Cost || cost.Aggregate != want.Aggregate {
			t.Errorf("group %v: expected cost %v and aggregate %q, got cost %v and aggregate %q",
				key, want.Cost, want.Aggregate, cost.Cost, cost.Aggregate)
		}

		delete(expected, key)
	}
}

func TestCustomCostAggregateDistinctSlashComponents(t *testing.T) {
	assertCustomCostAggregation(t,
		[]*CustomCost{
			{AccountName: "team/platform", ResourceName: "db", Cost: 10},
			{AccountName: "team", ResourceName: "platform/db", Cost: 20},
		},
		[]CustomCostProperty{
			CustomCostAccountNameProp,
			CustomCostResourceNameProp,
		},
		map[[2]string]CustomCost{
			{"team/platform", "db"}: {Cost: 10, Aggregate: "team/platform/db"},
			{"team", "platform/db"}: {Cost: 20, Aggregate: "team/platform/db"},
		},
	)
}

func TestCustomCostAggregateIdenticalSlashComponents(t *testing.T) {
	assertCustomCostAggregation(t,
		[]*CustomCost{
			{AccountName: "team/platform", ResourceName: "db", Cost: 10},
			{AccountName: "team/platform", ResourceName: "db", Cost: 5},
		},
		[]CustomCostProperty{
			CustomCostAccountNameProp,
			CustomCostResourceNameProp,
		},
		map[[2]string]CustomCost{
			{"team/platform", "db"}: {Cost: 15, Aggregate: "team/platform/db"},
		},
	)
}

func TestCustomCostAggregateOrdinaryComponents(t *testing.T) {
	assertCustomCostAggregation(t,
		[]*CustomCost{
			{AccountName: "team", ResourceName: "db", Cost: 10},
			{AccountName: "team", ResourceName: "db", Cost: 5},
			{AccountName: "team", ResourceName: "cache", Cost: 20},
			{AccountName: "", ResourceName: "db", Cost: 7},
		},
		[]CustomCostProperty{
			CustomCostAccountNameProp,
			CustomCostResourceNameProp,
		},
		map[[2]string]CustomCost{
			{"team", "db"}:    {Cost: 15, Aggregate: "team/db"},
			{"team", "cache"}: {Cost: 20, Aggregate: "team/cache"},
			{"", "db"}:        {Cost: 7, Aggregate: opencost.UnallocatedSuffix + "/db"},
		},
	)
}

func TestCustomCostAggregateSingleProperty(t *testing.T) {
	assertCustomCostAggregation(t,
		[]*CustomCost{
			{AccountName: "team/platform", ResourceName: "db", Cost: 10},
			{AccountName: "team/platform", ResourceName: "cache", Cost: 5},
			{AccountName: "team", ResourceName: "db", Cost: 20},
		},
		[]CustomCostProperty{
			CustomCostAccountNameProp,
		},
		map[[2]string]CustomCost{
			{"team/platform", ""}: {Cost: 15, Aggregate: "team/platform"},
			{"team", "db"}:        {Cost: 20, Aggregate: "team"},
		},
	)
}
