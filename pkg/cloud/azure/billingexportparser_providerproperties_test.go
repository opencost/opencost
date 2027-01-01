package azure

import (
	"testing"
	"time"

	"github.com/opencost/opencost/pkg/env"
)

// headers and a row in the format of an Azure cost-management export (amortized cost, MCA)
var providerPropertyTestHeaders = []string{
	"date", "subscriptionId", "subscriptionName", "resourceGroupName", "ResourceId", "resourceLocation",
	"meterCategory", "meterSubCategory", "meterName", "meterId", "ProductName", "consumedService",
	"chargeType", "pricingModel", "unitOfMeasure", "benefitName", "publisherType", "tags", "additionalInfo",
	"costInBillingCurrency", "paygCostInBillingCurrency",
}

var providerPropertyTestRow = []string{
	"11/15/2026", "sub-1", "Sub One", "RG-DHL-DNA-WE-Kubeflow", "/subscriptions/sub-1/resourceGroups/RG-DHL-DNA-WE-Kubeflow/providers/Microsoft.Compute/virtualMachineScaleSets/aks-default-vmss",
	"westeurope", "Virtual Machines", "Eadsv5 Series", "E8ads v5", "meter-1", "Virtual Machines Eadsv5 Series - E8ads v5 - EU West",
	"Microsoft.Compute", "Usage", "Reservation", "1 Hour", "VM_RI_01", "Microsoft", `"aks-managed-poolName": "default"`, "",
	"10.5", "0",
}

func TestBillingExportParser_ProviderPropertiesDisabledByDefault(t *testing.T) {
	t.Setenv(env.CloudCostProviderPropertiesEnabledEnvVar, "")
	abp, err := NewBillingParseSchema(append([]string(nil), providerPropertyTestHeaders...))
	if err != nil {
		t.Fatal(err)
	}
	if len(abp.ProviderProperties) != 0 {
		t.Errorf("provider property columns must not be read when disabled: %v", abp.ProviderProperties)
	}
	row := abp.ParseRow(time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC), providerPropertyTestRow)
	if row == nil {
		t.Fatal("row was not parsed")
	}
	if row.ProviderProperties != nil {
		t.Errorf("ProviderProperties = %v, want nil when disabled", row.ProviderProperties)
	}
}

func TestBillingExportParser_ProviderProperties(t *testing.T) {
	t.Setenv(env.CloudCostProviderPropertiesEnabledEnvVar, "true")
	abp, err := NewBillingParseSchema(append([]string(nil), providerPropertyTestHeaders...))
	if err != nil {
		t.Fatal(err)
	}
	row := abp.ParseRow(time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC), providerPropertyTestRow)
	if row == nil {
		t.Fatal("row was not parsed")
	}

	want := map[string]string{
		"resourceGroup":    "rg-dhl-dna-we-kubeflow", // lower-cased: Azure resource group names are case-insensitive
		"meterId":          "meter-1",
		"meterCategory":    "Virtual Machines",
		"meterSubCategory": "Eadsv5 Series",
		"meterName":        "E8ads v5",
		"productName":      "Virtual Machines Eadsv5 Series - E8ads v5 - EU West",
		"chargeType":       "Usage",
		"pricingModel":     "Reservation",
		"unitOfMeasure":    "1 Hour",
		"benefitName":      "VM_RI_01",
		"publisherType":    "Microsoft",
	}
	if len(row.ProviderProperties) != len(want) {
		t.Errorf("ProviderProperties = %v, want %v", row.ProviderProperties, want)
	}
	for k, v := range want {
		if row.ProviderProperties[k] != v {
			t.Errorf("ProviderProperties[%s] = %q, want %q", k, row.ProviderProperties[k], v)
		}
	}

	// the existing fields are unchanged
	if row.Service != "Microsoft.Compute" || row.MeterCategory != "Virtual Machines" || row.NetCost != 10.5 || row.Tags["aks-managed-poolName"] != "default" {
		t.Errorf("existing fields changed: %+v", row)
	}
}

func TestBillingExportParser_ProviderPropertiesMissingColumnsAndEmptyValues(t *testing.T) {
	t.Setenv(env.CloudCostProviderPropertiesEnabledEnvVar, "true")
	// a minimal export without any optional column
	headers := []string{"date", "subscriptionId", "resourceLocation", "ResourceId", "meterCategory", "consumedService", "tags", "additionalInfo", "costInBillingCurrency"}
	abp, err := NewBillingParseSchema(headers)
	if err != nil {
		t.Fatal(err)
	}
	row := abp.ParseRow(time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC),
		[]string{"11/15/2026", "sub-1", "westeurope", "/subscriptions/sub-1/resourcegroups/rg/providers/x/y/z", "Storage", "Microsoft.Storage", "", "", "1"})
	if row == nil {
		t.Fatal("row was not parsed")
	}
	// meterCategory is a required export column; the optional ones are simply absent
	if len(row.ProviderProperties) != 1 || row.ProviderProperties["meterCategory"] != "Storage" {
		t.Errorf("ProviderProperties = %v, want only meterCategory without optional columns", row.ProviderProperties)
	}

	// empty values are left out
	abp, err = NewBillingParseSchema(append([]string(nil), providerPropertyTestHeaders...))
	if err != nil {
		t.Fatal(err)
	}
	record := append([]string(nil), providerPropertyTestRow...)
	record[15] = "" // benefitName
	row = abp.ParseRow(time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC), record)
	if _, ok := row.ProviderProperties["benefitName"]; ok {
		t.Errorf("empty benefitName must be left out: %v", row.ProviderProperties)
	}
}

func TestBillingExportParser_ProviderPropertiesFallbackColumn(t *testing.T) {
	t.Setenv(env.CloudCostProviderPropertiesEnabledEnvVar, "true")
	// an export with both benefitName and reservationName, as in test_azure_billing.csv
	headers := append(append([]string(nil), providerPropertyTestHeaders...), "reservationName")
	abp, err := NewBillingParseSchema(headers)
	if err != nil {
		t.Fatal(err)
	}
	start, end := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

	// benefitName is preferred when set
	record := append(append([]string(nil), providerPropertyTestRow...), "RI_FALLBACK")
	if got := abp.ParseRow(start, end, record).ProviderProperties["benefitName"]; got != "VM_RI_01" {
		t.Errorf("benefitName = %q, want %q", got, "VM_RI_01")
	}

	// reservationName is used when benefitName is empty on the row
	record[15] = ""
	if got := abp.ParseRow(start, end, record).ProviderProperties["benefitName"]; got != "RI_FALLBACK" {
		t.Errorf("benefitName = %q, want fallback %q", got, "RI_FALLBACK")
	}

	// left out when both are empty
	record[len(record)-1] = ""
	if _, ok := abp.ParseRow(start, end, record).ProviderProperties["benefitName"]; ok {
		t.Error("benefitName must be left out when all its columns are empty")
	}
}
