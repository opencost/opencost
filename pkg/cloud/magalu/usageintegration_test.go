package magalu

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/opencost/opencost/pkg/cloud"
)

func TestUsageIntegrationConcurrentStatus(t *testing.T) {
	ui := &UsageIntegration{}
	start := time.Date(2026, 8, 20, 0, 0, 0, 0, time.UTC)
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, _ = ui.GetCloudCost(start, start.AddDate(0, 0, 1))
		}()
		go func() {
			defer wg.Done()
			_ = ui.GetStatus()
		}()
	}
	wg.Wait()
	if got := ui.GetStatus(); got != cloud.InvalidConfiguration {
		t.Fatalf("status = %q, want %q", got, cloud.InvalidConfiguration)
	}
}

const testAccountID = "81591409-07b2-4185-bf91-4d36b97c23c9"

func testRow(day, list, billed, effective string) string {
	return fmt.Sprintf(`{"BillingAccountId":%q,"BillingCurrency":"BRL","ResourceId":"resource-1","SkuId":"sku-1","ServiceName":"Containers","ServiceCategory":"Compute","RegionName":"br-se1","AvailabilityZone":"br-se1-a","ChargePeriodStart":%q,"ChargePeriodEnd":%q,"ListCost":%q,"BilledCost":%q,"EffectiveCost":%q,"Tags":{"team":"platform"}}`, testAccountID, day+"T00:00:00-03:00", day+"T00:00:00-03:00", list, billed, effective)
}

func TestUsageIntegrationPaginationAndDailyCosts(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if r.Header.Get("x-api-key") != "secret" || q.Get("start_date") != "2026-08-20" || q.Get("end_date") != "2026-08-21" || q.Get("limit") != "1000" || q.Has("include_sub_accounts") {
			t.Errorf("unexpected request: %s", r.URL)
		}
		switch q.Get("offset") {
		case "0":
			fmt.Fprintf(w, `{"results":[%s],"meta":{"page":{"total":2}}}`, testRow("2026-08-20", "2", "1.5", "1.25"))
		case "1":
			fmt.Fprintf(w, `{"results":[%s],"meta":{"page":{"total":2}}}`, testRow("2026-08-21", "3", "2.5", "2.25"))
		default:
			t.Errorf("unexpected offset: %s", q.Get("offset"))
		}
	}))
	defer server.Close()
	ui := &UsageIntegration{UsageConfiguration: UsageConfiguration{AccountID: testAccountID, APIKey: "secret"}, client: server.Client(), endpoint: server.URL}
	start := time.Date(2026, 8, 20, 0, 0, 0, 0, time.UTC)
	result, err := ui.GetCloudCost(start, start.AddDate(0, 0, 2))
	if err != nil {
		t.Fatal(err)
	}
	if len(result.CloudCostSets) != 2 || ui.GetStatus() != "Connection Successful" {
		t.Fatalf("unexpected result/status: %d, %s", len(result.CloudCostSets), ui.GetStatus())
	}
	for day, expected := range []struct{ list, billed, effective float64 }{{2, 1.5, 1.25}, {3, 2.5, 2.25}} {
		set := result.CloudCostSets[day]
		if len(set.CloudCosts) != 1 {
			t.Fatalf("day %d has %d costs", day, len(set.CloudCosts))
		}
		for _, cc := range set.CloudCosts {
			if cc.ListCost.Cost != expected.list || cc.NetCost.Cost != expected.billed || cc.InvoicedCost.Cost != expected.billed || cc.AmortizedNetCost.Cost != expected.effective || cc.AmortizedCost.Cost != expected.list {
				t.Errorf("day %d: incorrect cost metrics: %+v", day, cc)
			}
			if cc.Properties.ProviderID != "resource-1" || cc.Properties.AccountID != testAccountID || cc.Properties.RegionID != "br-se1" || cc.Properties.Category != "Compute" || cc.Properties.Labels["sku_id"] != "sku-1" || cc.Properties.Labels["team"] != "platform" {
				t.Errorf("day %d: incorrect properties: %+v", day, cc.Properties)
			}
		}
	}
}

func TestUsageIntegrationEmptyAndFailures(t *testing.T) {
	start := time.Date(2026, 8, 20, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name, body string
		status     int
		wantError  bool
	}{
		{"empty", `{"results":[],"meta":{"page":{"total":0}}}`, 200, false},
		{"http error", ``, 401, true},
		{"invalid json", `{`, 200, true},
		{"partial page", `{"results":[],"meta":{"page":{"total":2}}}`, 200, true},
		{"bad amount", fmt.Sprintf(`{"results":[%s],"meta":{"page":{"total":1}}}`, testRow("2026-08-20", "NaN", "1", "1")), 200, true},
		{"wrong account", `{"results":[{"BillingAccountId":"other","BillingCurrency":"BRL"}],"meta":{"page":{"total":1}}}`, 200, true},
		{"wrong currency", fmt.Sprintf(`{"results":[%s],"meta":{"page":{"total":1}}}`, testRow("2026-08-20", "1", "1", "1")), 200, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				body := tc.body
				if tc.name == "wrong currency" {
					body = fmt.Sprintf(`{"results":[{"BillingAccountId":%q,"BillingCurrency":"USD","ChargePeriodStart":"2026-08-20T00:00:00Z","ListCost":"1","BilledCost":"1","EffectiveCost":"1"}],"meta":{"page":{"total":1}}}`, testAccountID)
				}
				fmt.Fprint(w, body)
			}))
			defer server.Close()
			ui := &UsageIntegration{UsageConfiguration: UsageConfiguration{AccountID: testAccountID, APIKey: "secret"}, client: server.Client(), endpoint: server.URL}
			result, err := ui.GetCloudCost(start, start.AddDate(0, 0, 1))
			if (err != nil) != tc.wantError {
				t.Fatalf("result %v, error %v", result, err)
			}
			if tc.wantError && result != nil {
				t.Fatal("partial result returned on error")
			}
			if !tc.wantError && (!result.IsEmpty() || ui.GetStatus() != "Data Missing") {
				t.Fatalf("empty response: %v, %s", result, ui.GetStatus())
			}
		})
	}
}

func TestUsageIntegrationDoesNotReturnFirstPageOnLaterFailure(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("offset") == "0" {
			fmt.Fprintf(w, `{"results":[%s],"meta":{"page":{"total":2}}}`, testRow("2026-08-20", "1", "1", "1"))
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()
	ui := &UsageIntegration{UsageConfiguration: UsageConfiguration{AccountID: testAccountID, APIKey: "secret"}, client: server.Client(), endpoint: server.URL}
	start := time.Date(2026, 8, 20, 0, 0, 0, 0, time.UTC)
	result, err := ui.GetCloudCost(start, start.AddDate(0, 0, 1))
	if err == nil || result != nil {
		t.Fatalf("partial result returned: %v, %v", result, err)
	}
}
