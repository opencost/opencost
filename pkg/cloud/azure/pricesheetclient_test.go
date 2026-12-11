package azure

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/arm"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/cloud"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// mockCredential implements azcore.TokenCredential for testing
type mockCredential struct{}

func (m *mockCredential) GetToken(ctx context.Context, options policy.TokenRequestOptions) (azcore.AccessToken, error) {
	return azcore.AccessToken{
		Token:     "mock-token",
		ExpiresOn: time.Now().Add(time.Hour),
	}, nil
}

// TestPriceSheetClient_CreateRequest tests the core HTTP method fix
// This test directly validates the createRequest method to ensure POST is used
func TestPriceSheetClient_CreateRequest_HTTPMethod(t *testing.T) {
	tests := []struct {
		name              string
		billingAccountID  string
		billingPeriodName string
		expectedMethod    string
		expectedPath      string
	}{
		{
			name:              "POST method for valid billing account",
			billingAccountID:  "test-billing-account",
			billingPeriodName: "202308",
			expectedMethod:    "POST",
			expectedPath:      "/providers/Microsoft.Billing/billingAccounts/test-billing-account/billingPeriods/202308/providers/Microsoft.CostManagement/pricesheets/default/download",
		},
		{
			name:              "POST method for different billing period",
			billingAccountID:  "another-account",
			billingPeriodName: "202401",
			expectedMethod:    "POST",
			expectedPath:      "/providers/Microsoft.Billing/billingAccounts/another-account/billingPeriods/202401/providers/Microsoft.CostManagement/pricesheets/default/download",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cred := &mockCredential{}
			client, err := NewPriceSheetClient(tt.billingAccountID, cred, nil)
			require.NoError(t, err)

			// Test the createRequest method directly
			req, err := client.downloadByBillingPeriodCreateRequest(context.Background(), tt.billingPeriodName)
			require.NoError(t, err)

			// Validate HTTP method - this is the core fix validation
			assert.Equal(t, tt.expectedMethod, req.Raw().Method, "HTTP method must be POST, not GET (fix for Azure billing API issue #3326)")

			// Validate URL path construction
			assert.Contains(t, req.Raw().URL.Path, tt.expectedPath)

			// Validate query parameters
			assert.Equal(t, "2025-03-01", req.Raw().URL.Query().Get("api-version"))
			assert.False(t, req.Raw().URL.Query().Has("ln"), "ln is not a Cost Management price sheet parameter")

			// Validate Accept header
			assert.Equal(t, []string{"*/*"}, req.Raw().Header["Accept"])
		})
	}
}

// TestPriceSheetClient_Validation tests parameter validation
func TestPriceSheetClient_Validation(t *testing.T) {
	cred := &mockCredential{}

	tests := []struct {
		name              string
		billingAccountID  string
		billingPeriodName string
		expectError       bool
		expectedError     string
	}{
		{
			name:              "empty billing account ID",
			billingAccountID:  "",
			billingPeriodName: "202308",
			expectError:       true,
			expectedError:     "parameter client.billingAccountID cannot be empty",
		},
		{
			name:              "empty billing period name",
			billingAccountID:  "test-account",
			billingPeriodName: "",
			expectError:       true,
			expectedError:     "parameter billingPeriodName cannot be empty",
		},
		{
			name:              "valid parameters",
			billingAccountID:  "test-account",
			billingPeriodName: "202308",
			expectError:       false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, err := NewPriceSheetClient(tt.billingAccountID, cred, nil)
			require.NoError(t, err)

			// Test the createRequest method directly for validation
			_, err = client.downloadByBillingPeriodCreateRequest(context.Background(), tt.billingPeriodName)

			if tt.expectError {
				assert.Error(t, err)
				assert.Contains(t, err.Error(), tt.expectedError)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

// TestPriceSheetClient_URLConstruction tests URL path construction
func TestPriceSheetClient_URLConstruction(t *testing.T) {
	tests := []struct {
		name              string
		billingAccountID  string
		billingPeriodName string
		expectedPath      string
	}{
		{
			name:              "standard billing account and period",
			billingAccountID:  "123456789",
			billingPeriodName: "202308",
			expectedPath:      "/providers/Microsoft.Billing/billingAccounts/123456789/billingPeriods/202308/providers/Microsoft.CostManagement/pricesheets/default/download",
		},
		{
			name:              "billing account with dashes",
			billingAccountID:  "account-with-dashes",
			billingPeriodName: "202308",
			expectedPath:      "/providers/Microsoft.Billing/billingAccounts/account-with-dashes/billingPeriods/202308/providers/Microsoft.CostManagement/pricesheets/default/download",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cred := &mockCredential{}
			client, err := NewPriceSheetClient(tt.billingAccountID, cred, nil)
			require.NoError(t, err)

			req, err := client.downloadByBillingPeriodCreateRequest(context.Background(), tt.billingPeriodName)
			require.NoError(t, err)

			// Verify URL path construction
			assert.Contains(t, req.Raw().URL.Path, tt.expectedPath)
		})
	}
}

// TestPriceSheetClient_MethodRegression ensures the HTTP method fix doesn't regress
// This test would fail if someone accidentally changed POST back to GET
func TestPriceSheetClient_MethodRegression(t *testing.T) {
	// This test specifically prevents regression of issue #3326
	// where Azure billing API was incorrectly using GET instead of POST
	cred := &mockCredential{}
	client, err := NewPriceSheetClient("test-billing-account", cred, nil)
	require.NoError(t, err)

	req, err := client.downloadByBillingPeriodCreateRequest(context.Background(), "202308")
	require.NoError(t, err)

	// Critical assertion: must be POST, never GET
	// This is the core fix for Azure billing account pricing API
	assert.Equal(t, "POST", req.Raw().Method, "REGRESSION: HTTP method changed back to GET - this will cause 404 errors with Azure billing API")
	assert.NotEqual(t, "GET", req.Raw().Method, "HTTP method must not be GET for Azure pricesheet download endpoint")
}

// newTestPriceSheetClient returns a client that sends requests to srv.
func newTestPriceSheetClient(t *testing.T, srv *httptest.Server, billingAccountID string) *PriceSheetClient {
	t.Helper()
	opts := &arm.ClientOptions{
		ClientOptions: policy.ClientOptions{
			Cloud: cloud.Configuration{
				ActiveDirectoryAuthorityHost: "https://login.microsoftonline.com/",
				Services: map[cloud.ServiceName]cloud.ServiceConfiguration{
					cloud.ResourceManager: {
						Audience: "https://management.core.windows.net/",
						Endpoint: srv.URL,
					},
				},
			},
			Transport: srv.Client(),
			Retry:     policy.RetryOptions{MaxRetries: -1},
		},
	}
	client, err := NewPriceSheetClient(billingAccountID, &mockCredential{}, opts)
	require.NoError(t, err)
	return client
}

// TestPriceSheetClient_DownloadLongRunningOperation exercises the async
// flow documented for the Cost Management API: the POST returns 202 with
// a Location header, polling it returns 202 until the file is ready and
// then 200 with the OperationStatus body.
func TestPriceSheetClient_DownloadLongRunningOperation(t *testing.T) {
	const opPath = "/providers/Microsoft.Billing/billingAccounts/12345/providers/Microsoft.CostManagement/operationResults/op-1"

	tests := []struct {
		name        string
		finalBody   string
		expectedURL string
		expectedErr string
	}{
		{
			name:        "reportUrl (2025-03-01 example)",
			finalBody:   `{"properties":{"reportUrl":"https://blob.example/pricesheet.zip?sig=x","validUntil":"2026-12-01T17:32:28Z"},"status":"Completed"}`,
			expectedURL: "https://blob.example/pricesheet.zip?sig=x",
		},
		{
			name:        "downloadUrl (2024-08-01 example)",
			finalBody:   `{"status":"Completed","properties":{"downloadUrl":"https://blob.example/pricesheet.zip?sig=y","validTill":"2026-12-01T17:32:28Z"}}`,
			expectedURL: "https://blob.example/pricesheet.zip?sig=y",
		},
		{
			name:        "failed operation",
			finalBody:   `{"status":"Failed","properties":{}}`,
			expectedErr: "pricesheet generation failed",
		},
		{
			name:        "completed without URL",
			finalBody:   `{"status":"Completed","properties":{}}`,
			expectedErr: "returned no download URL",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var polls atomic.Int32
			var srv *httptest.Server
			srv = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, "Bearer mock-token", r.Header.Get("Authorization"))
				switch {
				case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/Microsoft.CostManagement/pricesheets/default/download"):
					assert.Equal(t, "/providers/Microsoft.Billing/billingAccounts/12345/billingPeriods/202612/providers/Microsoft.CostManagement/pricesheets/default/download", r.URL.Path)
					assert.Equal(t, "2025-03-01", r.URL.Query().Get("api-version"))
					w.Header().Set("Location", srv.URL+opPath+"?api-version=2023-09-01")
					w.Header().Set("Retry-After", "1")
					w.WriteHeader(http.StatusAccepted)
				case r.Method == http.MethodGet && r.URL.Path == opPath:
					if polls.Add(1) == 1 {
						w.Header().Set("Location", srv.URL+opPath+"?api-version=2023-09-01")
						w.Header().Set("Retry-After", "1")
						w.WriteHeader(http.StatusAccepted)
						return
					}
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(tt.finalBody))
				default:
					t.Errorf("unexpected request %s %s", r.Method, r.URL)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer srv.Close()

			client := newTestPriceSheetClient(t, srv, "12345")
			got, err := downloadURLFromClient(context.Background(), client, "202612", time.Second)
			if tt.expectedErr != "" {
				require.ErrorContains(t, err, tt.expectedErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.expectedURL, got)
			assert.Equal(t, int32(2), polls.Load(), "should poll the Location URL until it stops returning 202")
		})
	}
}

// TestPriceSheetClient_DownloadErrorResponse checks that an authorization
// failure on the initial request is surfaced as an error.
func TestPriceSheetClient_DownloadErrorResponse(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"error":{"code":"AuthorizationFailed","message":"no access"}}`))
	}))
	defer srv.Close()

	client := newTestPriceSheetClient(t, srv, "12345")
	_, err := downloadURLFromClient(context.Background(), client, "202612", time.Second)
	require.Error(t, err)
	var respErr *azcore.ResponseError
	require.ErrorAs(t, err, &respErr)
	assert.Equal(t, http.StatusForbidden, respErr.StatusCode)
	assert.Equal(t, "AuthorizationFailed", respErr.ErrorCode)
}
