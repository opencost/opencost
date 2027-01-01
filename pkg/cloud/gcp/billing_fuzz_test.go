package gcp

import (
	"testing"
	"time"

	"cloud.google.com/go/bigquery"
)

// The fuzz target in this file is self-contained, so that tools which build it outside
// of "go test" do not need the package's other test files.

var fuzzBigQuerySchema = bigquery.Schema{
	{Name: UsageDateColumnName},
	{Name: BillingAccountIDColumnName},
	{Name: ProjectIDColumnName},
	{Name: ServiceDescriptionColumnName},
	{Name: SKUDescriptionColumnName},
	{Name: LabelsColumnName},
	{Name: ResourceNameColumnName},
	{Name: ResourceGlobalNameColumnName},
	{Name: CostColumnName},
	{Name: CreditsColumnName},
}

// FuzzBigQueryCloudCostRow loads a billing export row whose text columns, including the
// labels JSON, come from the fuzzer.
func FuzzBigQueryCloudCostRow(f *testing.F) {
	for _, s := range []struct{ service, description, labels, resource, globalResource string }{
		{"Compute Engine", "N2 Instance Core running in Americas", `[{"key":"goog-k8s-cluster-name","value":"my-cluster"},{"key":"team","value":"platform"}]`, "projects/my-project/zones/us-central1-a/instances/gke-node-1", ""},
		{"Compute Engine", "Commitment v1: Cpu in Americas for 1 Year", `[]`, "", "//compute.googleapis.com/projects/my-project/zones/us-central1-a/disks/pvc-1234"},
		{"Kubernetes Engine", "Commitment - dollar based v1: GKE", `[{"key":"k"}]`, "", ""},
		{"Cloud Storage", "Standard Storage US Multi-region", `[{"key":"a","value":"b","extra":1}]`, "bucket", ""},
		{"", "", `null`, "/", "/"},
		{"", "", `[{"key":1}]`, "", ""},
		{"", "", `{"key":"not-a-list"}`, "", ""},
		{"", "", `[{"key":"unterminated"`, "", ""},
	} {
		f.Add(s.service, s.description, s.labels, s.resource, s.globalResource)
	}

	usageDate := time.Date(2024, time.September, 1, 0, 0, 0, 0, time.UTC)
	rates := map[time.Time]FlexibleCUDRates{usageDate: {NetRate: 0.5, Rate: 0.6}}

	f.Fuzz(func(t *testing.T, service, description, labels, resource, globalResource string) {
		values := []bigquery.Value{
			usageDate,
			"012345-6789AB-CDEF01",
			"my-project",
			service,
			description,
			labels,
			resource,
			globalResource,
			1.25,
			[]bigquery.Value{
				[]bigquery.Value{"name", -0.25, "full name", "id", "COMMITTED_USAGE_DISCOUNT"},
				[]bigquery.Value{"name", -0.1, "full name", "id", "COMMITTED_USAGE_DISCOUNT_DOLLAR_BASE"},
				[]bigquery.Value{"name", -0.05, "full name", "id", "PROMOTION"},
			},
		}

		for _, ccl := range []*CloudCostLoader{{}, {FlexibleCUDRates: rates}} {
			_ = ccl.Load(values, fuzzBigQuerySchema)
		}
	})
}
