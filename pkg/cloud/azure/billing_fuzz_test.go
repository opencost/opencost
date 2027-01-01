package azure

import (
	"bytes"
	"context"
	"encoding/csv"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/profiles/2020-09-01/commerce/mgmt/commerce"
	"github.com/opencost/opencost/core/pkg/opencost"
)

// The fuzz targets in this file are self-contained, so that tools which build them outside
// of "go test" do not need the package's other test files.

var (
	fuzzBillingStart = time.Date(2021, time.January, 25, 0, 0, 0, 0, time.UTC)
	fuzzBillingEnd   = time.Date(2021, time.February, 5, 0, 0, 0, 0, time.UTC)
)

// fuzzBillingExportSeeds returns the package's sample billing exports. They are read once per
// process, because some fuzzing engines call the fuzz function once per input, and from a
// working directory that does not hold them.
var fuzzBillingExportSeeds = sync.OnceValue(func() [][]byte {
	var seeds [][]byte
	for _, pattern := range []string{
		"resources/billingexports/headersets/*.csv",
		"resources/billingexports/values/*.csv",
	} {
		paths, _ := filepath.Glob(pattern)
		for _, path := range paths {
			b, err := os.ReadFile(path)
			if err != nil || len(b) > 8*1024 {
				continue
			}
			seeds = append(seeds, b)
		}
	}
	return seeds
})

// loadFuzzBillingRow converts a parsed row the way AzureStorageIntegration.GetCloudCost does.
func loadFuzzBillingRow(ccsr *opencost.CloudCostSetRange, abv *BillingRowValues) {
	s := abv.Date
	e := abv.Date.Add(24 * time.Hour)

	k8sPct := 0.0
	if AzureIsK8s(abv.Tags) {
		k8sPct = 1.0
	}

	providerID, _ := AzureSetProviderID(abv)
	category := SelectAzureCategory(abv.MeterCategory)
	_ = abv.IsCompute(category)

	ccsr.LoadCloudCost(&opencost.CloudCost{
		Properties: &opencost.CloudCostProperties{
			ProviderID:        providerID,
			Provider:          opencost.AzureProvider,
			AccountID:         abv.SubscriptionID,
			AccountName:       abv.SubscriptionName,
			InvoiceEntityID:   abv.InvoiceEntityID,
			InvoiceEntityName: abv.InvoiceEntityName,
			RegionID:          abv.Region,
			Service:           abv.Service,
			Category:          category,
			Labels:            abv.Tags,
		},
		Window:   opencost.NewWindow(&s, &e),
		ListCost: opencost.CostMetric{Cost: abv.Cost, KubernetesPercent: k8sPct},
		NetCost:  opencost.CostMetric{Cost: abv.NetCost, KubernetesPercent: k8sPct},
	})
}

func FuzzAzureBillingExportCSV(f *testing.F) {
	for _, s := range fuzzBillingExportSeeds() {
		f.Add(s)
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		ccsr, err := opencost.NewCloudCostSetRange(fuzzBillingStart, fuzzBillingEnd, opencost.AccumulateOptionDay, "fuzz")
		if err != nil {
			t.Fatalf("NewCloudCostSetRange: %v", err)
		}

		asbp := &AzureStorageBillingParser{}
		_ = asbp.parseCSV(fuzzBillingStart, fuzzBillingEnd, csv.NewReader(bytes.NewReader(data)), func(abv *BillingRowValues) error {
			loadFuzzBillingRow(ccsr, abv)
			return nil
		})
	})
}

// fuzzBillingRowHeaders is a minimal billing export header. The fuzz target below varies the
// columns that hold free-form text and JSON.
var fuzzBillingRowHeaders = []string{
	"UsageDateTime", "SubscriptionId", "MeterCategory", "ResourceLocation", "InstanceId",
	"Tags", "AdditionalInfo", "ConsumedService", "CostInBillingCurrency",
}

func FuzzAzureBillingRowJSON(f *testing.F) {
	vmss := "/subscriptions/11111111-12ab-34dc-56ef-123456abcdef/resourceGroups/Example-Resource-Group/providers/Microsoft.Compute/virtualMachineScaleSets/aks-nodepool1-12345678-vmss"
	disk := "/subscriptions/11111111-12ab-34dc-56ef-123456abcdef/resourceGroups/MC_RG/providers/Microsoft.Compute/disks/pvc-1234"
	for _, s := range []struct{ meterCategory, instanceID, tags, additionalInfo string }{
		{"Virtual Machines", vmss, `{"creationSource":"aks-aks-nodepool1-12345678-vmss"}`, `{"ServiceType":"Standard_DS2_v2","VMName":"aks-nodepool1-12345678-vmss_0","VCPUs":2}`},
		{"Virtual Machines", vmss, `"aks-managed-creationSource":"vmssclient-aks-nodepool1-12345678-vmss"`, `"VmName":"aks-nodepool1-12345678-vmss_3"`},
		{"Storage", disk, `{"kubernetes.io-created-for-pvc-name":"data","creationSource":"aks-x"}`, ``},
		{"Storage", disk, `{"aks-managed-creationSource":"vmssclient-aks-nodepool1"}`, `{"DiskSize":128}`},
		{"Bandwidth", vmss, ``, ``},
		{"Virtual Network", vmss, `{}`, `{"IpAddress":"10.0.0.4"}`},
		{"Load Balancer", "", `{"a":1,"b":null,"c":[1,2],"d":{"e":"f"}}`, `{`},
		{"", "no-slash", `{"k":"v"`, `}`},
	} {
		f.Add(s.meterCategory, s.instanceID, s.tags, s.additionalInfo)
	}

	f.Fuzz(func(t *testing.T, meterCategory, instanceID, tags, additionalInfo string) {
		bep, err := NewBillingParseSchema(slices.Clone(fuzzBillingRowHeaders))
		if err != nil {
			t.Fatalf("NewBillingParseSchema: %v", err)
		}

		record := []string{"2021-02-01", "11111111-12ab-34dc-56ef-123456abcdef", meterCategory, "US East", instanceID, tags, additionalInfo, "Microsoft.Compute", "1.5"}
		abv := bep.ParseRow(fuzzBillingStart, fuzzBillingEnd, record)
		if abv == nil {
			return
		}

		ccsr, err := opencost.NewCloudCostSetRange(fuzzBillingStart, fuzzBillingEnd, opencost.AccumulateOptionDay, "fuzz")
		if err != nil {
			t.Fatalf("NewCloudCostSetRange: %v", err)
		}
		loadFuzzBillingRow(ccsr, abv)
	})
}

const fuzzPriceSheetHeader = "Meter ID,Meter name,Meter category,Meter sub-category,Meter region,Unit,Unit of measure,Part number,Unit price,Currency code,Included quantity,Offer Id,Term,Price type\n"

func FuzzAzurePriceSheetCSV(f *testing.F) {
	preamble := "Price Sheet Report for billing period - 202304\n\n"
	for _, rows := range []string{
		"",
		"d4236f8f-3ba6-5a9a-8c6b-14556538c44c,DC96as_v4,Virtual Machines,DCasv4 Series,US East,10 Hours,10 Hours,AAF-70822,105.050000000000000,USD,0.00,fuzz-offer,,Consumption\n",
		"e47a2c4c-4dc4-55d5-a8d7-ec5b1dcc9c08,D2s v3,Virtual Machines,D2 Series Windows,Japan West,100 Hours,100 Hours,AAF-70890,21.9,USD,0.000,fuzz-offer,,Consumption\n" +
			"cb8d72c0-2b02-5b41-9ac9-2809c04f17ff,DC16as_v4,Virtual Machines,DCasv4 Series,US East,10 Hours,10 Hours,AAF-70911,17.51,USD,0.00,fuzz-offer,,Savings Plan\n",
		"a,P10 LRS Disk,Storage,Premium SSD Managed Disks,US East,1/Month,1/Month,AAA,19.71,USD,0,fuzz-offer,,Consumption\n" +
			"b,E2 v3,Virtual Machines,Ev3 Series,Norway West,1 Hour,1 Hour,BBB,not-a-number,USD,0,fuzz-offer,,Consumption\n",
	} {
		f.Add([]byte(preamble + fuzzPriceSheetHeader + rows))
	}
	f.Add([]byte("\n\nMeter ID, Meter name, Meter category, Meter sub-category\n"))

	regions := map[string]string{
		"useast":             "US East",
		"japanwest":          "Japan West",
		"australiasoutheast": "Australia Southeast",
		"norwaywest":         "Norway West",
	}
	d := &PriceSheetDownloader{
		OfferID: "fuzz-offer",
		ConvertMeterInfo: func(info commerce.MeterInfo) (map[string]*AzurePricing, error) {
			return convertMeterToPricings(info, regions, "0.04")
		},
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		_, _ = d.readPricesheet(context.Background(), bytes.NewReader(data))
	})
}
