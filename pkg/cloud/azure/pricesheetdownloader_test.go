package azure

import (
	"archive/zip"
	"context"
	"fmt"
	"io"
	"net/url"
	"os"
	"strings"
	"testing"

	"github.com/Azure/azure-sdk-for-go/profiles/2020-09-01/commerce/mgmt/commerce"
	"github.com/opencost/opencost/pkg/cloud/models"
	"github.com/stretchr/testify/require"
)

func TestDownloader(t *testing.T) {
	d := PriceSheetDownloader{
		TenantID:         "test-tenant-id",
		ClientID:         "test-client-id",
		ClientSecret:     "test-client-secret",
		BillingAccount:   "test-billing-account",
		OfferID:          "my-offer-id",
		ConvertMeterInfo: convertMeter,
	}

	t.Run("read prices", func(t *testing.T) {
		results, err := d.readPricesheet(context.Background(), strings.NewReader(pricesheetData))
		require.NoError(t, err)

		// Units and prices are normalised.
		// Info for saving plans and other offers is skipped.
		expected := map[string]*AzurePricing{
			"DC96as_v4 1 Hour": {Node: &models.Node{Cost: "10.505"}},
			"DC2as_v4 1 Hour":  {Node: &models.Node{Cost: "0.219"}},
			"VM1 1 Hour":       {Node: &models.Node{Cost: "1.0"}},
			"VM2 1 Hour":       {Node: &models.Node{Cost: "2.0"}},
		}
		require.Equal(t, expected, results)
	})

	t.Run("bad header", func(t *testing.T) {
		data := "\n\nMeter ID,Meter name,Meter category,Something else,Meter region,Unit,Unit price,Price type\n"
		_, err := d.readPricesheet(context.Background(), strings.NewReader(data))
		require.ErrorContains(t, err, "pricesheet header missing columns: MeterSubCategory")
	})

	t.Run("short header", func(t *testing.T) {
		data := "\n\nMeter ID, Meter name, Unit price, Meter sub-category\n"
		_, err := d.readPricesheet(context.Background(), strings.NewReader(data))
		require.ErrorContains(t, err, "pricesheet header missing columns: MeterCategory, MeterRegion, UnitOfMeasure, PriceType")
	})

	t.Run("BOM with quoted header", func(t *testing.T) {
		data := "\ufeff" + `"BasePrice","CurrencyCode","MeterId","MeterCategory","MeterName","MeterSubCategory","MeterRegion","PriceType","UnitOfMeasure","UnitPrice"` + "\r\n" +
			`"110.0","USD","d4236f8f","Virtual Machines","DC96as_v4","DCasv4 Series","US East","Consumption","10 Hours","105.05"` + "\r\n"
		results, err := d.readPricesheet(context.Background(), strings.NewReader(data))
		require.NoError(t, err)
		require.Equal(t, map[string]*AzurePricing{
			"DC96as_v4 1 Hour": {Node: &models.Node{Cost: "10.505"}},
		}, results)
	})

	t.Run("no header", func(t *testing.T) {
		data := "\n\nnot,a,price,sheet\n1,2,3,4\n"
		_, err := d.readPricesheet(context.Background(), strings.NewReader(data))
		require.ErrorContains(t, err, "no header row found")
	})

	// The Cost Management price sheet (2023-05-01 schema) has different
	// column names and order, no offer column, a UnitOfMeasure column
	// instead of Unit, and reserved instance rows whose UnitPrice is the
	// whole term cost.
	t.Run("read cost management prices", func(t *testing.T) {
		results, err := d.readPricesheet(context.Background(), strings.NewReader(costManagementPricesheetData))
		require.NoError(t, err)

		expected := map[string]*AzurePricing{
			"DC96as_v4 1 Hour": {Node: &models.Node{Cost: "10.505"}},
			"DC2as_v4 1 Hour":  {Node: &models.Node{Cost: "0.219"}},
			"VM1 1 Hour":       {Node: &models.Node{Cost: "1.0"}},
			"VM2 1 Hour":       {Node: &models.Node{Cost: "2.0"}},
		}
		require.Equal(t, expected, results)
	})

	t.Run("read cost management zip", func(t *testing.T) {
		// The download is a zip of CSV files, each with its own header.
		lines := strings.SplitAfter(costManagementPricesheetData, "\n")
		header := lines[0]
		part1 := header + strings.Join(lines[1:4], "")
		part2 := header + strings.Join(lines[4:], "")

		f := writeZip(t, map[string]string{
			"pricesheet_1.csv": part1,
			"pricesheet_2.csv": part2,
			"README.txt":       "not a csv",
		})
		results, err := d.readPricesheetFile(context.Background(), f)
		require.NoError(t, err)
		require.Equal(t, map[string]*AzurePricing{
			"DC96as_v4 1 Hour": {Node: &models.Node{Cost: "10.505"}},
			"DC2as_v4 1 Hour":  {Node: &models.Node{Cost: "0.219"}},
			"VM1 1 Hour":       {Node: &models.Node{Cost: "1.0"}},
			"VM2 1 Hour":       {Node: &models.Node{Cost: "2.0"}},
		}, results)
	})

	t.Run("zip without csv", func(t *testing.T) {
		f := writeZip(t, map[string]string{"README.txt": "nothing here"})
		_, err := d.readPricesheetFile(context.Background(), f)
		require.ErrorContains(t, err, "no CSV files found in pricesheet zip")
	})

	t.Run("plain csv file", func(t *testing.T) {
		f, err := os.CreateTemp(t.TempDir(), "pricesheet")
		require.NoError(t, err)
		defer f.Close()
		_, err = f.WriteString(pricesheetData)
		require.NoError(t, err)
		_, err = f.Seek(0, io.SeekStart)
		require.NoError(t, err)

		results, err := d.readPricesheetFile(context.Background(), f)
		require.NoError(t, err)
		require.Len(t, results, 4)
	})

	t.Run("no matching prices", func(t *testing.T) {
		d := PriceSheetDownloader{
			TenantID:       "test-tenant-id",
			ClientID:       "test-client-id",
			ClientSecret:   "test-client-secret",
			BillingAccount: "test-billing-account",
			OfferID:        "my-offer-id",
			ConvertMeterInfo: func(commerce.MeterInfo) (map[string]*AzurePricing, error) {
				return nil, nil
			},
		}
		_, err := d.readPricesheet(context.Background(), strings.NewReader(pricesheetData))
		require.ErrorContains(t, err, "no matching pricing from price sheet")
	})
}

func convertMeter(info commerce.MeterInfo) (map[string]*AzurePricing, error) {
	switch *info.MeterName {
	case "skip-this":
		return nil, nil
	case "multiple-prices":
		return map[string]*AzurePricing{
			"VM1 1 Hour": {Node: &models.Node{Cost: "1.0"}},
			"VM2 1 Hour": {Node: &models.Node{Cost: "2.0"}},
		}, nil
	case "error":
		return nil, fmt.Errorf("there was an error handling this row!")
	default:
		return map[string]*AzurePricing{
			*info.MeterName + " " + *info.Unit: {
				Node: &models.Node{Cost: fmt.Sprintf("%0.3f", *info.MeterRates["0"])},
			},
		}, nil
	}
}

const pricesheetData = `Price Sheet Report for billing period - 202304

Meter ID,Meter name,Meter category,Meter sub-category,Meter region,Unit,Unit of measure,Part number,Unit price,Currency code,Included quantity,Offer Id,Term,Price type
d4236f8f-3ba6-5a9a-8c6b-14556538c44c,DC96as_v4,Virtual Machines,DCasv4 Series,US East,10 Hours,10 Hours,AAF-70822,105.050000000000000,USD,0.00,my-offer-id,,Consumption
d4236f8f-3ba6-5a9a-8c6b-14556538c44c,DC96as_v4,Virtual Machines,DCasv4 Series,US East,10 Hours,10 Hours,AAF-70831,60.890000000000000,USD,0.00,other-offer-id,,Consumption
e47a2c4c-4dc4-55d5-a8d7-ec5b1dcc9c08,DC2as_v4,Virtual Machines,DCasv4 Series,US East,100 Hours,100 Hours,AAF-70890,21.900000000000000,USD,0.000,my-offer-id,,Consumption
e47a2c4c-4dc4-55d5-a8d7-ec5b1dcc9c08,DC2as_v4,Virtual Machines,DCasv4 Series,US East,100 Hours,100 Hours,AAF-70886,12.700000000000000,USD,0.000,other-offer-id,,Consumption
cb8d72c0-2b02-5b41-9ac9-2809c04f17ff,DC16as_v4,Virtual Machines,DCasv4 Series,US East,10 Hours,10 Hours,AAF-70911,17.510000000000000,USD,0.00,my-offer-id,,Savings Plan
cb8d72c0-2b02-5b41-9ac9-2809c04f17ff,DC16as_v4,Virtual Machines,DCasv4 Series,US East,10 Hours,10 Hours,AAF-70910,10.150000000000000,USD,0.00,other-offer-id,,Consumption
d4236f8f-3ba6-5a9a-8c6b-14556538c44c,skip-this,Virtual Machines,DCasv4 Series,US East,10 Hours,10 Hours,AAF-70822,105.050000000000000,USD,0.00,my-offer-id,,Consumption
d4236f8f-3ba6-5a9a-8c6b-14556538c44c,multiple-prices,Virtual Machines,DCasv4 Series,US East,10 Hours,10 Hours,AAF-70822,105.050000000000000,USD,0.00,my-offer-id,,Consumption
d4236f8f-3ba6-5a9a-8c6b-14556538c44c,error,Virtual Machines,DCasv4 Series,US East,10 Hours,10 Hours,AAF-70822,105.050000000000000,USD,0.00,my-offer-id,,Consumption
`

// writeZip writes files into a zip archive in a temp file and returns it
// open at the start.
func writeZip(t *testing.T, files map[string]string) *os.File {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "pricesheet*.zip")
	require.NoError(t, err)
	t.Cleanup(func() { f.Close() })

	zw := zip.NewWriter(f)
	for name, content := range files {
		w, err := zw.Create(name)
		require.NoError(t, err)
		_, err = w.Write([]byte(content))
		require.NoError(t, err)
	}
	require.NoError(t, zw.Close())
	_, err = f.Seek(0, io.SeekStart)
	require.NoError(t, err)
	return f
}

// costManagementPricesheetData follows the column list of the EA price
// sheet schema (version 2023-05-01, with the trailing PriceFactors column
// that downloads include) from
// https://learn.microsoft.com/azure/cost-management-billing/dataset-schema/price-sheet-ea
// with a UTF-8 byte order mark and CRLF line endings.
const costManagementPricesheetData = "\ufeff" + `BasePrice,CurrencyCode,EffectiveEndDate,EffectiveStartDate,IncludedQuantity,MarketPrice,MeterId,MeterCategory,MeterName,MeterSubCategory,MeterRegion,MeterType,PartNumber,PriceType,Product,ProductID,ServiceFamily,SkuID,Term,UnitOfMeasure,UnitPrice,PriceFactors` + "\r\n" +
	`110.0,USD,2026-12-31,2026-12-01,0,110.0,d4236f8f-3ba6-5a9a-8c6b-14556538c44c,Virtual Machines,DC96as_v4,DCasv4 Series,US East,10 Hours,AAF-70822,Consumption,Virtual Machines DCasv4 Series,DZH318Z0BQ4L,Compute,DZH318Z0BQ4L/00G1,,10 Hours,105.05,` + "\r\n" +
	`22.0,USD,2026-12-31,2026-12-01,0,22.0,e47a2c4c-4dc4-55d5-a8d7-ec5b1dcc9c08,Virtual Machines,DC2as_v4,DCasv4 Series,US East,100 Hours,AAF-70890,Consumption,Virtual Machines DCasv4 Series,DZH318Z0BQ4L,Compute,DZH318Z0BQ4L/00G2,,100 Hours,21.9,` + "\r\n" +
	`17.51,USD,2026-12-31,2026-12-01,0,17.51,cb8d72c0-2b02-5b41-9ac9-2809c04f17ff,Virtual Machines,DC16as_v4,DCasv4 Series,US East,10 Hours,AAF-70911,SavingsPlan,Virtual Machines DCasv4 Series,DZH318Z0BQ4L,Compute,DZH318Z0BQ4L/00G3,P1Y,10 Hours,10.15,` + "\r\n" +
	`9000,USD,2026-12-31,2026-12-01,0,9000,cb8d72c0-2b02-5b41-9ac9-2809c04f17aa,Virtual Machines,DC16as_v4,DCasv4 Series,US East,1 Hour,AAF-70912,ReservedInstance,Virtual Machines DCasv4 Series,DZH318Z0BQ4L,Compute,DZH318Z0BQ4L/00G4,P1Y,1 Hour,8000,` + "\r\n" +
	`110.0,USD,2026-12-31,2026-12-01,0,110.0,d4236f8f-3ba6-5a9a-8c6b-14556538c44c,Virtual Machines,skip-this,DCasv4 Series,US East,10 Hours,AAF-70822,Consumption,Virtual Machines DCasv4 Series,DZH318Z0BQ4L,Compute,DZH318Z0BQ4L/00G1,,10 Hours,105.05,` + "\r\n" +
	`110.0,USD,2026-12-31,2026-12-01,0,110.0,d4236f8f-3ba6-5a9a-8c6b-14556538c44c,Virtual Machines,multiple-prices,DCasv4 Series,US East,10 Hours,AAF-70822,Consumption,Virtual Machines DCasv4 Series,DZH318Z0BQ4L,Compute,DZH318Z0BQ4L/00G1,,10 Hours,105.05,"[{""group"":1}]"` + "\r\n" +
	`110.0,USD,2026-12-31,2026-12-01,0,110.0,d4236f8f-3ba6-5a9a-8c6b-14556538c44c,Virtual Machines,error,DCasv4 Series,US East,10 Hours,AAF-70822,Consumption,Virtual Machines DCasv4 Series,DZH318Z0BQ4L,Compute,DZH318Z0BQ4L/00G1,,10 Hours,105.05,` + "\r\n"

func TestSaveDataRedactsSASToken(t *testing.T) {
	const sas = "sv=2015-04-05&sig=SUPERSECRETSIGNATURE"
	d := PriceSheetDownloader{}

	t.Run("failed request", func(t *testing.T) {
		// Nothing listens on port 1, so the request fails with a *url.Error.
		_, err := d.saveData(context.Background(), "http://127.0.0.1:1/container/pricesheet.zip?"+sas, "pricesheet")
		require.Error(t, err)
		require.NotContains(t, err.Error(), "SUPERSECRETSIGNATURE")
		require.NotContains(t, err.Error(), "sig=")
		require.Contains(t, err.Error(), "http://127.0.0.1:1/container/pricesheet.zip?[redacted]")
		var urlErr *url.Error
		require.ErrorAs(t, err, &urlErr)
	})

	t.Run("invalid URL", func(t *testing.T) {
		_, err := d.saveData(context.Background(), "http://bad host/pricesheet.zip?"+sas, "pricesheet")
		require.Error(t, err)
		require.NotContains(t, err.Error(), "SUPERSECRETSIGNATURE")
	})
}

func TestRedactURL(t *testing.T) {
	require.Equal(t, "https://acct.blob.core.windows.net/c/f.zip?[redacted]", redactURL("https://acct.blob.core.windows.net/c/f.zip?sv=1&sig=abc"))
	require.Equal(t, "https://acct.blob.core.windows.net/c/f.zip", redactURL("https://acct.blob.core.windows.net/c/f.zip"))
	require.Equal(t, "[redacted]", redactURL("http://bad host/?sig=abc"))
}
