package azure

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"strings"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/arm"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/cloud"
	"github.com/opencost/opencost/pkg/cloud/models"
	"github.com/stretchr/testify/require"
)

func TestDownloader(t *testing.T) {
	d := PriceSheetDownloader{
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
		data := "\n\nMeter ID,Meter name,Meter category,Something else,,,,,,,,,,,,,,\n"
		_, err := d.readPricesheet(context.Background(), strings.NewReader(data))
		require.ErrorContains(t, err, `unexpected header at col 3 "Something else", expected "Meter sub-category"`)
	})

	t.Run("short header", func(t *testing.T) {
		data := "\n\nMeter ID, Meter name, Meter category, Meter sub-category\n"
		_, err := d.readPricesheet(context.Background(), strings.NewReader(data))
		require.ErrorContains(t, err, "too few header columns: got 4, expected 14")
	})

	t.Run("no matching prices", func(t *testing.T) {
		d := PriceSheetDownloader{
			BillingAccount: "test-billing-account",
			OfferID:        "my-offer-id",
			ConvertMeterInfo: func(MeterInfo) (map[string]*AzurePricing, error) {
				return nil, nil
			},
		}
		_, err := d.readPricesheet(context.Background(), strings.NewReader(pricesheetData))
		require.ErrorContains(t, err, "no matching pricing from price sheet")
	})
}

func convertMeter(info MeterInfo) (map[string]*AzurePricing, error) {
	switch info.MeterName {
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
			info.MeterName + " " + info.Unit: {
				Node: &models.Node{Cost: fmt.Sprintf("%0.3f", info.MeterRates["0"])},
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

func listDir(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

func TestPriceSheetDownloaderDownload(t *testing.T) {
	d := PriceSheetDownloader{}

	t.Run("saves to a private, uniquely named temp file removed on close", func(t *testing.T) {
		tmp := t.TempDir()
		t.Setenv("TMPDIR", tmp)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			io.WriteString(w, "sheet-data")
		}))
		defer srv.Close()

		rc, err := d.download(context.Background(), srv.URL, "pricesheet")
		require.NoError(t, err)
		files := listDir(t, tmp)
		require.Len(t, files, 1)
		require.True(t, strings.HasPrefix(files[0], "pricesheet"))
		require.NotEqual(t, "pricesheet", files[0], "name must not be fixed")
		if runtime.GOOS != "windows" {
			info, err := os.Stat(rc.(*removeOnClose).Name())
			require.NoError(t, err)
			require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
		}
		data, err := io.ReadAll(rc)
		require.NoError(t, err)
		require.Equal(t, "sheet-data", string(data))
		require.NoError(t, rc.Close())
		require.Empty(t, listDir(t, tmp))

		// a second download gets a different file
		rc1, err := d.download(context.Background(), srv.URL, "pricesheet")
		require.NoError(t, err)
		rc2, err := d.download(context.Background(), srv.URL, "pricesheet")
		require.NoError(t, err)
		require.NotEqual(t, rc1.(*removeOnClose).Name(), rc2.(*removeOnClose).Name())
		rc1.Close()
		rc2.Close()
	})

	t.Run("failed download leaves no temp file", func(t *testing.T) {
		tmp := t.TempDir()
		t.Setenv("TMPDIR", tmp)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "nope", http.StatusForbidden)
		}))
		defer srv.Close()

		_, err := d.download(context.Background(), srv.URL, "pricesheet")
		require.ErrorContains(t, err, "unexpected HTTP status 403")
		require.Empty(t, listDir(t, tmp))

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err = d.download(ctx, srv.URL, "pricesheet")
		require.Error(t, err)
		require.Empty(t, listDir(t, tmp))
	})
}

// An allowed blob endpoint must not be able to bounce the download to another host.
func TestPriceSheetDownloaderRefusesRedirectToNonBlobHost(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp)

	var targetHits int
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		targetHits++
		io.WriteString(w, "sheet-data")
	}))
	defer target.Close()
	redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+"/?sig=topsecret", http.StatusFound)
	}))
	defer redirector.Close()

	_, err := PriceSheetDownloader{}.download(context.Background(), redirector.URL, "pricesheet")
	require.ErrorContains(t, err, "refusing redirect")
	require.NotContains(t, err.Error(), "topsecret")
	require.Zero(t, targetHits, "the redirect target must never be contacted")
	require.Empty(t, listDir(t, tmp), "a refused redirect must leave no temp file")
}

func TestCheckBlobRedirect(t *testing.T) {
	mkReq := func(u string) *http.Request {
		r, err := http.NewRequest(http.MethodGet, u, nil)
		require.NoError(t, err)
		return r
	}

	require.NoError(t, checkBlobRedirect(mkReq("https://acct.blob.core.windows.net/c/f.csv?sig=x"), nil))
	require.NoError(t, checkBlobRedirect(mkReq("https://acct.blob.core.usgovcloudapi.net/c/f.csv"), []*http.Request{{}}))

	for _, bad := range []string{
		"http://acct.blob.core.windows.net/c/f.csv",
		"https://evil.example.com/c/f.csv",
		"https://acct.blob.core.windows.net.evil.com/c/f.csv",
		"https://acct.blob.core.windows.net@evil.com/c/f.csv",
		"https://acct.blob.core.windows.net:8443/c/f.csv",
	} {
		require.ErrorContains(t, checkBlobRedirect(mkReq(bad), nil), "refusing redirect", bad)
	}

	via := make([]*http.Request, maxBlobRedirects+1)
	require.ErrorContains(t, checkBlobRedirect(mkReq("https://acct.blob.core.windows.net/"), via), "redirects")
}

func TestPriceSheetDownloaderRefusesNonBlobURL(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp)
	var hits int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { hits++ }))
	defer srv.Close()

	d := PriceSheetDownloader{}
	for _, u := range []string{
		srv.URL,
		"https://evil.com/.blob.core.windows.net/x",
		"https://x.blob.core.windows.net.evil.com/x",
		"https://x@evil.com/x",
		"https://x.blob.core.windows.net@evil.com/x",
		"http://x.blob.core.windows.net/x",
	} {
		_, err := d.saveData(context.Background(), u, "pricesheet")
		require.ErrorContains(t, err, "refusing pricesheet download", u)
	}
	require.Zero(t, hits)
	require.Empty(t, listDir(t, tmp))
}

func TestPriceSheetDownloaderGetPricingDoesNotLeakSecrets(t *testing.T) {
	const (
		secret = "fake~client.secret_0123456789"
		sig    = "FakeSasSignature%2Fabc%3D"
	)
	d := PriceSheetDownloader{
		clientSecret: secret,
		getURL: func(context.Context) (string, error) {
			return "https://acct.blob.core.windows.net/c/pricesheet.csv?se=2030-01-01&sig=" + sig, nil
		},
	}
	// A canceled context makes the download fail after the URL has been used
	// to build the request, with no network access.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := d.GetPricing(ctx)
	require.Error(t, err)
	require.NotContains(t, err.Error(), sig)
	require.NotContains(t, err.Error(), "2030-01-01")
	require.Contains(t, err.Error(), "acct.blob.core.windows.net")
	require.True(t, errors.Is(err, context.Canceled))

	t.Run("download URL lookup failure", func(t *testing.T) {
		d := PriceSheetDownloader{
			clientSecret: secret,
			getURL: func(context.Context) (string, error) {
				return "", fmt.Errorf("token request failed for secret %s", secret)
			},
		}
		_, err := d.GetPricing(context.Background())
		require.ErrorContains(t, err, "getting download URL")
		require.NotContains(t, err.Error(), secret)
	})

	t.Run("URL outside Azure Blob is refused", func(t *testing.T) {
		d := PriceSheetDownloader{getURL: func(context.Context) (string, error) {
			return "https://evil.com/x?sig=" + sig, nil
		}}
		_, err := d.GetPricing(context.Background())
		require.ErrorContains(t, err, "refusing pricesheet download")
		require.NotContains(t, err.Error(), sig)
	})
}

func TestMakeMeterInfo(t *testing.T) {
	row := make([]string, len(pricesheetCols))
	row[pricesheetMeterName] = "D2s v3"
	row[pricesheetMeterCategory] = "Virtual Machines"
	row[pricesheetMeterSubCategory] = "Dsv3 Series"
	row[pricesheetMeterRegion] = "US East"
	row[pricesheetUnit] = "100 Hours"
	row[pricesheetUnitPrice] = "9.6"
	info, err := makeMeterInfo(row)
	require.NoError(t, err)
	require.Equal(t, "1 Hour", info.Unit)
	require.InDelta(t, 0.096, info.MeterRates["0"], 1e-12)

	row[pricesheetUnitPrice] = "abc"
	_, err = makeMeterInfo(row)
	require.ErrorContains(t, err, "parsing unit price")
}

func TestDownloaderUsesCredentialAndCloud(t *testing.T) {
	billing := &recordingTransport{handle: func(r *http.Request, _ string) (int, string) {
		return http.StatusOK, `{"status":"Completed","properties":{"downloadUrl":"https://download.example/pricesheet.csv"}}`
	}}
	d := PriceSheetDownloader{
		Credential: &mockCredential{},
		ClientOptions: &arm.ClientOptions{ClientOptions: azcore.ClientOptions{
			Cloud:     cloud.AzureChina,
			Transport: billing,
		}},
		BillingAccount: "test-billing-account",
	}

	downloadURL, err := d.getDownloadURL(context.Background())
	require.NoError(t, err)
	require.Equal(t, "https://download.example/pricesheet.csv", downloadURL)
	require.Len(t, billing.requests, 1)
	require.Equal(t, "management.chinacloudapi.cn", billing.requests[0].url.Host)
	require.Equal(t, "Bearer mock-token", billing.requests[0].header.Get("Authorization"))
}
