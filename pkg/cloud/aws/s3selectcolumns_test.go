package aws

import (
	"bytes"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws/protocol/eventstream"
	"github.com/opencost/opencost/core/pkg/opencost"
)

// curObject is a CUR file.
type curObject struct {
	header []string
	rows   [][]string
}

// newCURSelectServer serves a CUR bucket with the given objects by key. Like S3 Select, it returns only
// the columns the query asks for, without a header row, and rejects a column the object does not have.
func newCURSelectServer(t *testing.T, objects map[string]curObject) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			fmt.Fprint(w, "<ListBucketResult>")
			for key := range objects {
				fmt.Fprintf(w, "<Contents><Key>%s</Key></Contents>", key)
			}
			fmt.Fprint(w, "</ListBucketResult>")
			return
		}
		object, ok := objects[strings.TrimPrefix(r.URL.Path, "/cur/")]
		if !ok {
			t.Errorf("unexpected object: %s", r.URL.Path)
		}
		body, _ := io.ReadAll(r.Body)
		var request struct{ Expression string }
		if err := xml.Unmarshal(body, &request); err != nil {
			t.Errorf("reading select request: %s", err)
		}

		var records strings.Builder
		if strings.Contains(request.Expression, "LIMIT 1") {
			records.WriteString(strings.Join(object.header, ",") + "\n")
		} else {
			selectList, _, _ := strings.Cut(strings.TrimPrefix(request.Expression, "SELECT "), " FROM s3object")
			var indexes []int
			for _, column := range strings.Split(selectList, ", ") {
				index := slices.Index(object.header, strings.TrimSuffix(strings.TrimPrefix(column, `s."`), `"`))
				if index == -1 {
					w.WriteHeader(http.StatusBadRequest)
					fmt.Fprint(w, "<Error><Code>MissingHeaders</Code></Error>")
					return
				}
				indexes = append(indexes, index)
			}
			for _, row := range object.rows {
				var values []string
				for _, index := range indexes {
					values = append(values, row[index])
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

// getCURCloudCost runs GetCloudCost from 2024-01-01 to end on a CUR bucket with the given objects.
func getCURCloudCost(t *testing.T, objects map[string]curObject, end time.Time) *opencost.CloudCostSetRange {
	server := newCURSelectServer(t, objects)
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
	ccsr, err := integration.GetCloudCost(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC), end)
	if err != nil {
		t.Fatalf("GetCloudCost: %s", err)
	}
	return ccsr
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

	ccsr := getCURCloudCost(t, map[string]curObject{
		"report/20240101-20240201/report-00001.csv.gz": {header, rows},
	}, time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC))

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

func TestS3SelectIntegration_GetCloudCost_ColumnsDifferByMonth(t *testing.T) {
	header := []string{
		"bill/PayerAccountId", "lineItem/UsageAccountId", "lineItem/LineItemType", "lineItem/ProductCode",
		"lineItem/UsageType", "product/regionCode", "lineItem/AvailabilityZone", "lineItem/UsageStartDate",
		"lineItem/ResourceId", "lineItem/UnblendedCost",
	}
	row := func(values ...string) []string {
		return append([]string{
			"111111111111", "222222222222", "Usage", "AmazonEC2", "BoxUsage:m5.large", "us-east-1", "us-east-1a",
		}, values...)
	}
	withoutNet := func(date string) curObject {
		// GetCloudCost skips the first record.
		return curObject{header, [][]string{row(date, "i-filler", "0"), row(date, "i-plain", "10")}}
	}
	withNet := func(date string) curObject {
		return curObject{
			append(slices.Clone(header), "lineItem/NetUnblendedCost"),
			[][]string{row(date, "i-filler", "0", "0"), row(date, "i-discounted", "10", "9")},
		}
	}
	january, february := "2024-01-01T00:00:00Z", "2024-02-01T00:00:00Z"

	for name, months := range map[string][2]curObject{
		"net column added":   {withoutNet(january), withNet(february)},
		"net column removed": {withNet(january), withoutNet(february)},
	} {
		t.Run(name, func(t *testing.T) {
			ccsr := getCURCloudCost(t, map[string]curObject{
				"report/20240101-20240201/report-00001.csv.gz": months[0],
				"report/20240201-20240301/report-00001.csv.gz": months[1],
			}, time.Date(2024, 2, 2, 0, 0, 0, 0, time.UTC))

			got := map[string]float64{}
			for _, ccs := range ccsr.CloudCostSets {
				for _, cc := range ccs.CloudCosts {
					got[cc.Properties.ProviderID] = cc.NetCost.Cost
				}
			}
			if got["i-plain"] != 10 || got["i-discounted"] != 9 {
				t.Errorf("net costs = %v, want i-plain:10 i-discounted:9", got)
			}
		})
	}
}
