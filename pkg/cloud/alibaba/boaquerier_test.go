package alibaba

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	bssopenapi "github.com/alibabacloud-go/bssopenapi-20171214/v5/client"
	openapi "github.com/alibabacloud-go/darabonba-openapi/v2/client"
	"github.com/alibabacloud-go/tea/tea"
	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/pkg/cloud"
)

func TestBoaQuerier_GetStatus(t *testing.T) {
	testCases := map[string]struct {
		querier        BoaQuerier
		expectedStatus cloud.ConnectionStatus
	}{
		"initial status": {
			querier:        BoaQuerier{},
			expectedStatus: cloud.InitialStatus,
		},
		"existing status": {
			querier: BoaQuerier{
				ConnectionStatus: cloud.SuccessfulConnection,
			},
			expectedStatus: cloud.SuccessfulConnection,
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			status := testCase.querier.GetStatus()
			if status != testCase.expectedStatus {
				t.Errorf("expected status %v, got %v", testCase.expectedStatus, status)
			}
		})
	}
}

func TestBoaQuerier_Equals(t *testing.T) {
	baseQuerier := BoaQuerier{
		BOAConfiguration: BOAConfiguration{
			Account: "account1",
			Region:  "region1",
			Authorizer: &AccessKey{
				AccessKeyID:     "id1",
				AccessKeySecret: "secret1",
			},
		},
		ConnectionStatus: cloud.SuccessfulConnection,
	}

	testCases := map[string]struct {
		left     BoaQuerier
		right    cloud.Config
		expected bool
	}{
		"matching queriers": {
			left: baseQuerier,
			right: &BoaQuerier{
				BOAConfiguration: BOAConfiguration{
					Account: "account1",
					Region:  "region1",
					Authorizer: &AccessKey{
						AccessKeyID:     "id1",
						AccessKeySecret: "secret1",
					},
				},
				ConnectionStatus: cloud.SuccessfulConnection,
			},
			expected: true,
		},
		"different config": {
			left: baseQuerier,
			right: &BOAConfiguration{
				Account: "account1",
				Region:  "region1",
			},
			expected: false,
		},
		"nil config": {
			left:     baseQuerier,
			right:    nil,
			expected: false,
		},
		"different account": {
			left: baseQuerier,
			right: &BoaQuerier{
				BOAConfiguration: BOAConfiguration{
					Account: "account2",
					Region:  "region1",
					Authorizer: &AccessKey{
						AccessKeyID:     "id1",
						AccessKeySecret: "secret1",
					},
				},
			},
			expected: false,
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			result := testCase.left.Equals(testCase.right)
			if result != testCase.expected {
				t.Errorf("expected %t, got %t", testCase.expected, result)
			}
		})
	}
}

// newTestBSSClient returns a BSS Open API V2 client that talks plain HTTP to the given test server.
func newTestBSSClient(t *testing.T, srv *httptest.Server) *bssopenapi.Client {
	t.Helper()
	client, err := bssopenapi.NewClient(&openapi.Config{
		AccessKeyId:     tea.String(fakeAccessKeyID),
		AccessKeySecret: tea.String(fakeAccessKeySecret),
		Endpoint:        tea.String(strings.TrimPrefix(srv.URL, "http://")),
		Protocol:        tea.String("HTTP"),
		ConnectTimeout:  tea.Int(alibabaConnectTimeoutMs),
		ReadTimeout:     tea.Int(alibabaReadTimeoutMs),
	})
	if err != nil {
		t.Fatalf("failed to create BSS client: %v", err)
	}
	return client
}

func newTestQuerier() *BoaQuerier {
	return &BoaQuerier{
		BOAConfiguration: BOAConfiguration{
			Account:    "test-account",
			Region:     "test-region",
			Authorizer: &AccessKey{AccessKeyID: fakeAccessKeyID, AccessKeySecret: fakeAccessKeySecret},
		},
	}
}

// bssPage renders a QueryInstanceBill response body.
func bssPage(total, pageSize int, instanceIDs ...string) string {
	items := make([]string, 0, len(instanceIDs))
	for _, id := range instanceIDs {
		items = append(items, fmt.Sprintf(`{"InstanceID":%q,"ProductCode":"ecs"}`, id))
	}
	return fmt.Sprintf(`{"Code":"200","Success":true,"RequestId":"req","Data":{"TotalCount":%d,"PageSize":%d,"Items":{"Item":[%s]}}}`, total, pageSize, strings.Join(items, ","))
}

func TestBoaQuerier_QueryInstanceBill(t *testing.T) {
	var gotQuery url.Values
	var gotAuth, gotAction, gotVersion string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		gotQuery = r.Form
		gotAuth = r.Header.Get("Authorization")
		gotAction, gotVersion = r.Header.Get("X-Acs-Action"), r.Header.Get("X-Acs-Version")
		_, _ = w.Write([]byte(bssPage(1, 20, "i-abc")))
	}))
	defer srv.Close()

	querier := newTestQuerier()
	resp, err := querier.QueryInstanceBill(newTestBSSClient(t, srv), true, "https", "DAILY", "2023-01", "2023-01-01", 3)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := tea.Int32Value(resp.Body.Data.TotalCount); got != 1 {
		t.Errorf("expected total count 1, got %d", got)
	}
	if got := tea.StringValue(resp.Body.Data.Items.Item[0].InstanceID); got != "i-abc" {
		t.Errorf("expected instance i-abc, got %q", got)
	}
	for k, v := range map[string]string{
		"BillingCycle":  "2023-01",
		"BillingDate":   "2023-01-01",
		"Granularity":   "DAILY",
		"IsBillingItem": "true",
		"PageNum":       "3",
	} {
		if gotQuery.Get(k) != v {
			t.Errorf("expected request parameter %s=%q, got %q", k, v, gotQuery.Get(k))
		}
	}
	if gotAction != "QueryInstanceBill" || gotVersion != "2017-12-14" {
		t.Errorf("unexpected action/version %q %q", gotAction, gotVersion)
	}
	if !strings.Contains(gotAuth, fakeAccessKeyID) {
		t.Errorf("expected the request to be signed with the access key id, got Authorization %q", gotAuth)
	}
	if strings.Contains(gotAuth, fakeAccessKeySecret) || strings.Contains(gotQuery.Encode(), fakeAccessKeySecret) {
		t.Errorf("the access key secret must never be sent on the wire")
	}
}

func TestBoaQuerier_QueryInstanceBill_Errors(t *testing.T) {
	querier := newTestQuerier()

	if _, err := querier.QueryInstanceBill(nil, true, "https", "DAILY", "2023-01", "2023-01-01", 1); err == nil {
		t.Error("expected error with nil client")
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		// a misbehaving endpoint that echoes the credentials back must not leak them through the error
		_, _ = fmt.Fprintf(w, `{"Code":"Forbidden","Message":"bad key %s secret %s","RequestId":"r"}`, fakeAccessKeyID, fakeAccessKeySecret)
	}))
	defer srv.Close()
	client := newTestBSSClient(t, srv)

	if _, err := querier.QueryInstanceBill(client, true, "http", "DAILY", "2023-01", "2023-01-01", 1); err == nil || !strings.Contains(err.Error(), "only https") {
		t.Errorf("expected plain http to be refused, got %v", err)
	}

	_, err := querier.QueryInstanceBill(client, true, "https", "DAILY", "2023-01", "2023-01-01", 1)
	if err == nil {
		t.Fatal("expected error for a 403 response")
	}
	assertNoSecrets(t, err.Error())
	if !strings.Contains(err.Error(), cloud.Redacted) {
		t.Errorf("expected the echoed credentials to be redacted, got %q", err.Error())
	}

	empty := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"Code":"200"}`))
	}))
	defer empty.Close()
	if _, err := querier.QueryInstanceBill(newTestBSSClient(t, empty), true, "", "DAILY", "2023-01", "2023-01-01", 1); err == nil || !strings.Contains(err.Error(), "empty response") {
		t.Errorf("expected empty response error, got %v", err)
	}
}

func TestBoaQuerier_QueryBoaPaginated(t *testing.T) {
	var pages []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		page := r.Form.Get("PageNum")
		pages = append(pages, page)
		switch page {
		case "1":
			_, _ = w.Write([]byte(bssPage(3, 2, "i-1", "d-2")))
		default:
			_, _ = w.Write([]byte(bssPage(3, 2, "i-3")))
		}
	}))
	defer srv.Close()

	var seen []string
	fn := GetBoaQueryInstanceBillFunc(func(item *BoaItem) error {
		seen = append(seen, tea.StringValue(item.InstanceID))
		return nil
	}, "2023-01-01")
	err := newTestQuerier().QueryBoaPaginated(newTestBSSClient(t, srv), true, "https", "DAILY", "2023-01", "2023-01-01", fn)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if strings.Join(pages, ",") != "1,2" {
		t.Errorf("expected pages 1,2 to be requested, got %v", pages)
	}
	if strings.Join(seen, ",") != "i-1,d-2,i-3" {
		t.Errorf("expected all items to be processed, got %v", seen)
	}
}

func TestBoaQuerier_QueryBoaPaginated_Errors(t *testing.T) {
	querier := newTestQuerier()
	noop := func(*bssopenapi.QueryInstanceBillResponse) bool { return true }

	if err := querier.QueryBoaPaginated(nil, true, "https", "DAILY", "2023-01", "2023-01-01", noop); err == nil {
		t.Error("expected error with nil client")
	}

	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		// a page size of 0 can never make progress and must not loop forever
		_, _ = w.Write([]byte(bssPage(5, 0, "i-1")))
	}))
	defer srv.Close()
	if err := querier.QueryBoaPaginated(newTestBSSClient(t, srv), true, "https", "DAILY", "2023-01", "2023-01-01", noop); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if calls != 1 {
		t.Errorf("expected a single request for a zero page size, got %d", calls)
	}
}

func TestGetBoaQueryInstanceBillFunc(t *testing.T) {
	withItems := &bssopenapi.QueryInstanceBillResponse{Body: &bssopenapi.QueryInstanceBillResponseBody{
		Data: &bssopenapi.QueryInstanceBillResponseBodyData{
			TotalCount: tea.Int32(2),
			Items: &bssopenapi.QueryInstanceBillResponseBodyDataItems{
				Item: []*BoaItem{{InstanceID: tea.String("i-1")}, nil},
			},
		},
	}}
	testCases := map[string]struct {
		response       *bssopenapi.QueryInstanceBillResponse
		expectedReturn bool
		callCount      int
	}{
		"nil response":     {response: nil},
		"empty response":   {response: &bssopenapi.QueryInstanceBillResponse{}},
		"nil data":         {response: &bssopenapi.QueryInstanceBillResponse{Body: &bssopenapi.QueryInstanceBillResponseBody{}}},
		"zero total count": {response: &bssopenapi.QueryInstanceBillResponse{Body: &bssopenapi.QueryInstanceBillResponseBody{Data: &bssopenapi.QueryInstanceBillResponseBodyData{}}}},
		"total without items": {
			response:       &bssopenapi.QueryInstanceBillResponse{Body: &bssopenapi.QueryInstanceBillResponseBody{Data: &bssopenapi.QueryInstanceBillResponseBodyData{TotalCount: tea.Int32(1)}}},
			expectedReturn: true,
		},
		"valid response with items (nil item skipped)": {response: withItems, expectedReturn: true, callCount: 1},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			callCount := 0
			handler := func(item *BoaItem) error {
				callCount++
				return nil
			}

			processor := GetBoaQueryInstanceBillFunc(handler, "2023-01-01")
			result := processor(testCase.response)

			if result != testCase.expectedReturn {
				t.Errorf("expected return %t, got %t", testCase.expectedReturn, result)
			}
			if callCount != testCase.callCount {
				t.Errorf("expected %d calls to handler, got %d", testCase.callCount, callCount)
			}
		})
	}
}

func TestSelectAlibabaCategory(t *testing.T) {
	testCases := map[string]struct {
		item             *BoaItem
		expectedCategory string
	}{
		"nil item": {
			item:             nil,
			expectedCategory: opencost.OtherCategory,
		},
		"empty item": {
			item:             &BoaItem{},
			expectedCategory: opencost.OtherCategory,
		},
		"node instance": {
			item: &BoaItem{
				InstanceID: tea.String("i-test123"),
			},
			expectedCategory: opencost.ComputeCategory,
		},
		"disk instance": {
			item: &BoaItem{
				InstanceID: tea.String("d-test123"),
			},
			expectedCategory: opencost.StorageCategory,
		},
		"network usage": {
			item: &BoaItem{
				UsageUnit: tea.String("piece"),
			},
			expectedCategory: opencost.NetworkCategory,
		},
		"SLB product": {
			item: &BoaItem{
				ProductCode: tea.String("slb"),
			},
			expectedCategory: opencost.NetworkCategory,
		},
		"EIP product": {
			item: &BoaItem{
				ProductCode: tea.String("eip"),
			},
			expectedCategory: opencost.NetworkCategory,
		},
		"NIS product": {
			item: &BoaItem{
				ProductCode: tea.String("nis"),
			},
			expectedCategory: opencost.NetworkCategory,
		},
		"GTM product": {
			item: &BoaItem{
				ProductCode: tea.String("gtm"),
			},
			expectedCategory: opencost.NetworkCategory,
		},
		"ECS product": {
			item: &BoaItem{
				ProductCode: tea.String("ecs"),
			},
			expectedCategory: opencost.ComputeCategory,
		},
		"EDS product": {
			item: &BoaItem{
				ProductCode: tea.String("eds"),
			},
			expectedCategory: opencost.ComputeCategory,
		},
		"SAS product": {
			item: &BoaItem{
				ProductCode: tea.String("sas"),
			},
			expectedCategory: opencost.ComputeCategory,
		},
		"ACK product": {
			item: &BoaItem{
				ProductCode: tea.String("ack"),
			},
			expectedCategory: opencost.ManagementCategory,
		},
		"EBS product": {
			item: &BoaItem{
				ProductCode: tea.String("ebs"),
			},
			expectedCategory: opencost.StorageCategory,
		},
		"OSS product": {
			item: &BoaItem{
				ProductCode: tea.String("oss"),
			},
			expectedCategory: opencost.StorageCategory,
		},
		"SCU product": {
			item: &BoaItem{
				ProductCode: tea.String("scu"),
			},
			expectedCategory: opencost.StorageCategory,
		},
		"unknown product": {
			item: &BoaItem{
				ProductCode: tea.String("unknown"),
			},
			expectedCategory: opencost.OtherCategory,
		},
		"case insensitive product code": {
			item: &BoaItem{
				ProductCode: tea.String("SLB"),
			},
			expectedCategory: opencost.NetworkCategory,
		},
		"node with network usage (node takes precedence)": {
			item: &BoaItem{
				InstanceID: tea.String("i-test123"),
				UsageUnit:  tea.String("piece"),
			},
			expectedCategory: opencost.ComputeCategory,
		},
		"disk with network usage (disk takes precedence)": {
			item: &BoaItem{
				InstanceID: tea.String("d-test123"),
				UsageUnit:  tea.String("piece"),
			},
			expectedCategory: opencost.StorageCategory,
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			result := SelectAlibabaCategory(testCase.item)
			if result != testCase.expectedCategory {
				t.Errorf("expected category %s, got %s", testCase.expectedCategory, result)
			}
		})
	}
}

func TestBoaQuerier_Integration(t *testing.T) {
	// Test that BoaQuerier properly embeds BOAConfiguration
	querier := BoaQuerier{
		BOAConfiguration: BOAConfiguration{
			Account: "test-account",
			Region:  "test-region",
			Authorizer: &AccessKey{
				AccessKeyID:     "test-id",
				AccessKeySecret: "test-secret",
			},
		},
		ConnectionStatus: cloud.SuccessfulConnection,
	}

	// Test that we can access BOAConfiguration methods
	if querier.Account != "test-account" {
		t.Errorf("expected account test-account, got %s", querier.Account)
	}

	if querier.Region != "test-region" {
		t.Errorf("expected region test-region, got %s", querier.Region)
	}

	// Test Key method from embedded BOAConfiguration
	key := querier.Key()
	expectedKey := "test-account/test-region"
	if key != expectedKey {
		t.Errorf("expected key %s, got %s", expectedKey, key)
	}

	// Test Provider method from embedded BOAConfiguration
	provider := querier.Provider()
	if provider != opencost.AlibabaProvider {
		t.Errorf("expected provider %s, got %s", opencost.AlibabaProvider, provider)
	}
}

func TestBoaQuerier_secrets(t *testing.T) {
	if got := (&BoaQuerier{}).secrets(); got != nil {
		t.Errorf("expected no secrets without an authorizer, got %v", got)
	}
	if got := newTestQuerier().secrets(); len(got) != 2 || got[1] != fakeAccessKeySecret {
		t.Errorf("unexpected secrets %v", got)
	}
}
