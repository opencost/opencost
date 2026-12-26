package gcp

import (
	"testing"
	"time"

	"cloud.google.com/go/bigquery"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBigQueryIntegrationTypes_Load(t *testing.T) {
	// Test the Load method for CloudCostLoader
	ccl := &CloudCostLoader{}

	// Test with empty values
	var values []bigquery.Value
	var schema bigquery.Schema
	err := ccl.Load(values, schema)
	assert.Error(t, err) // Expect error due to empty data
}

func TestBigQueryIntegrationTypes_LoadWithValidData(t *testing.T) {
	// Test with some valid data
	ccl := &CloudCostLoader{}

	values := []bigquery.Value{"test"}
	schema := bigquery.Schema{
		&bigquery.FieldSchema{Name: "test"},
	}

	err := ccl.Load(values, schema)
	// This will likely fail due to invalid structure, but we can test the function
	assert.Error(t, err) // Expect error due to invalid structure
}

func TestBigQueryIntegrationTypes_LoadWithInvalidJSON(t *testing.T) {
	// Test with invalid data
	ccl := &CloudCostLoader{}

	values := []bigquery.Value{nil}
	schema := bigquery.Schema{
		&bigquery.FieldSchema{Name: "test"},
	}

	err := ccl.Load(values, schema)
	assert.Error(t, err) // Expect error due to invalid data
}

// The rows of one hour of a $0.216 an hour commitment, before and after Google moved spend-based commitments to
// discounted prices: https://docs.cloud.google.com/docs/cuds-multiprice-datamodel, "Underutilized CUD scenario".
// Google bills $0.216 for that hour in both forms, so OpenCost's amortized costs should come to $0.216 in both.
func TestCloudCostLoader_SpendBasedCommitment(t *testing.T) {
	const (
		legacyFee    = "Commitment - dollar based v1: GCE for 1 year"
		fee          = "Compute Flexible Committed Use Discounts - 1 Year"
		ram          = "E2 Instance Ram running in Americas"
		core         = "E2 Instance Core running in Americas"
		legacyCredit = "COMMITTED_USAGE_DISCOUNT_DOLLAR_BASE"
		feeOffset    = "FEE_UTILIZATION_OFFSET"
	)
	type row struct {
		sku        string
		cost       float64
		creditType string
		credit     float64
	}
	day := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	schema := bigquery.Schema{
		{Name: UsageDateColumnName}, {Name: SKUDescriptionColumnName}, {Name: CostColumnName}, {Name: CreditsColumnName},
	}

	legacyRows := []row{
		{sku: legacyFee, cost: 0.022994},
		{sku: legacyFee, cost: 0.125637},
		{sku: legacyFee, cost: 0.067369},
		{ram, 0.174496, legacyCredit, -0.174496},
		{core, 0.093568, legacyCredit, -0.093568},
	}
	// fees paid over credits received, as GetFlexibleCUDRates works it out
	legacyRates := map[time.Time]FlexibleCUDRates{day: {NetRate: 0.216 / -0.268064, Rate: 0.216 / -0.268064}}
	discountRows := []row{
		{sku: fee, cost: 0.022994},
		{fee, 0.125637, feeOffset, -0.1256348},
		{fee, 0.067369, feeOffset, -0.0673581},
		{sku: ram, cost: 0.125637},
		{sku: core, cost: 0.067369},
	}

	for name, tc := range map[string]struct {
		rows  []row
		rates map[time.Time]FlexibleCUDRates
		want  float64
	}{
		"credits on usage":                {legacyRows, legacyRates, 0.216},
		"discounted usage, offset on fee": {discountRows, nil, 0.216},
		// some products keep the credits, so one account can have both forms on one day
		"both on one day": {append(append([]row{}, legacyRows...), discountRows...), legacyRates, 0.432},
	} {
		t.Run(name, func(t *testing.T) {
			var net, amortizedNet, amortized float64
			for _, r := range tc.rows {
				credits := []bigquery.Value{}
				if r.creditType != "" {
					// name, amount, full_name, id, type
					credits = append(credits, []bigquery.Value{"", r.credit, "", "", r.creditType})
				}
				ccl := &CloudCostLoader{FlexibleCUDRates: tc.rates}
				require.NoError(t, ccl.Load([]bigquery.Value{day, r.sku, r.cost, credits}, schema))
				net += ccl.CloudCost.NetCost.Cost
				amortizedNet += ccl.CloudCost.AmortizedNetCost.Cost
				amortized += ccl.CloudCost.AmortizedCost.Cost
			}
			// Google's example rounds the offsets, which leaves 0.000013 over
			assert.InDelta(t, tc.want, net, 0.0001, "net cost")
			assert.InDelta(t, tc.want, amortizedNet, 0.0001, "amortized net cost")
			assert.InDelta(t, tc.want, amortized, 0.0001, "amortized cost")
		})
	}
}
