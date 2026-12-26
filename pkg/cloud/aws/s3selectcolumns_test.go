package aws

import (
	"bytes"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws/protocol/eventstream"
)

// newCURSelectServer serves a one-object CUR bucket. Like S3 Select, it returns only the columns the
// query asks for, and no header row.
func newCURSelectServer(t *testing.T, header []string, rows [][]string) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			fmt.Fprint(w, `<ListBucketResult><Contents><Key>cur/report/20240101-20240201/report-00001.csv.gz</Key></Contents></ListBucketResult>`)
			return
		}
		body, _ := io.ReadAll(r.Body)
		var request struct{ Expression string }
		if err := xml.Unmarshal(body, &request); err != nil {
			t.Errorf("reading select request: %s", err)
		}

		var records strings.Builder
		if strings.Contains(request.Expression, "LIMIT 1") {
			records.WriteString(strings.Join(header, ",") + "\n")
		} else {
			selectList, _, _ := strings.Cut(strings.TrimPrefix(request.Expression, "SELECT "), " FROM s3object")
			for _, row := range rows {
				var values []string
				for _, column := range strings.Split(selectList, ", ") {
					name := strings.TrimSuffix(strings.TrimPrefix(column, `s."`), `"`)
					for i, h := range header {
						if h == name {
							values = append(values, row[i])
						}
					}
				}
				records.WriteString(strings.Join(values, ",") + "\n")
			}
		}

		var out bytes.Buffer
		for _, event := range []struct{ name, payload string }{{"Records", records.String()}, {"End", ""}} {
			err := eventstream.NewEncoder().Encode(&out, eventstream.Message{
				Headers: eventstream.Headers{
					{Name: ":message-type", Value: eventstream.StringValue("event")},
					{Name: ":event-type", Value: eventstream.StringValue(event.name)},
				},
				Payload: []byte(event.payload),
			})
			if err != nil {
				t.Errorf("encoding event: %s", err)
			}
		}
		w.Write(out.Bytes())
	}))
}

func TestS3SelectIntegration_GetCloudCost_UsesNetAndAmortizedColumns(t *testing.T) {
	header := []string{
		"lineItem/UsageStartDate", "bill/PayerAccountId", "lineItem/UsageAccountId", "lineItem/ResourceId",
		"lineItem/LineItemType", "lineItem/ProductCode", "lineItem/UsageType", "product/regionCode",
		"lineItem/AvailabilityZone", "lineItem/UnblendedCost", "lineItem/NetUnblendedCost",
		"reservation/EffectiveCost", "reservation/NetEffectiveCost",
		"savingsPlan/SavingsPlanEffectiveCost", "savingsPlan/NetSavingsPlanEffectiveCost",
	}
	row := func(resourceID, itemType, unblended, netUnblended, ri, netRI, sp, netSP string) []string {
		return []string{
			"2024-01-01T00:00:00Z", "111111111111", "222222222222", resourceID, itemType, "AmazonEC2",
			"BoxUsage:m5.large", "us-east-1", "us-east-1a", unblended, netUnblended, ri, netRI, sp, netSP,
		}
	}
	rows := [][]string{
		// GetCloudCost skips the first record.
		row("i-filler", "Usage", "0", "0", "", "", "", ""),
		row("i-ondemand", "Usage", "10", "9", "", "", "", ""),
		// CUR reports 0 unblended cost for usage covered by a reservation.
		row("i-reserved", TypeDiscountedUsage, "0", "0", "6", "5", "", ""),
		// and the on-demand price for usage covered by a savings plan.
		row("i-savingsplan", TypeSavingsPlanCoveredUsage, "10", "9", "", "", "7", "6"),
		// Net columns are empty on lines that no discount applies to.
		row("i-nodiscount", "Usage", "4", "", "", "", "", ""),
		row("i-reserved-nodiscount", TypeDiscountedUsage, "0", "", "3", "", "", ""),
	}

	server := newCURSelectServer(t, header, rows)
	defer server.Close()
	t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)

	integration := &S3SelectIntegration{S3SelectQuerier: S3SelectQuerier{S3Connection: S3Connection{
		S3Configuration: S3Configuration{
			Bucket:     "cur",
			Region:     "us-east-1",
			Account:    "111111111111",
			Authorizer: &AccessKey{ID: "id", Secret: "secret"},
		},
	}}}

	start := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	ccsr, err := integration.GetCloudCost(start, start.AddDate(0, 0, 1))
	if err != nil {
		t.Fatalf("GetCloudCost: %s", err)
	}

	// list, net, amortized, amortized net
	want := map[string][4]float64{
		"i-ondemand":            {10, 9, 10, 9},
		"i-reserved":            {0, 0, 6, 5},
		"i-savingsplan":         {10, 9, 7, 6},
		"i-nodiscount":          {4, 4, 4, 4},
		"i-reserved-nodiscount": {0, 0, 3, 3},
	}
	got := map[string][4]float64{}
	for _, cc := range ccsr.CloudCostSets[0].CloudCosts {
		got[cc.Properties.ProviderID] = [4]float64{cc.ListCost.Cost, cc.NetCost.Cost, cc.AmortizedCost.Cost, cc.AmortizedNetCost.Cost}
	}
	for id, costs := range want {
		if got[id] != costs {
			t.Errorf("%s: list/net/amortized/amortizedNet = %v, want %v", id, got[id], costs)
		}
	}
}
