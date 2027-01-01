package config

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/julienschmidt/httprouter"
	"github.com/opencost/opencost/core/pkg/util/json"
	"github.com/opencost/opencost/pkg/cloud"
	"github.com/opencost/opencost/pkg/cloud/aws"
	"github.com/opencost/opencost/pkg/cloud/azure"
	"github.com/opencost/opencost/pkg/cloud/gcp"
	"github.com/opencost/opencost/pkg/cloud/ibm"
	"github.com/opencost/opencost/pkg/cloud/oracle"
)

func Test_ParseConfig_InvalidType(t *testing.T) {
	body := strings.NewReader("{}")

	_, err := ParseConfig("invalid_type", body)
	if err == nil {
		t.Fatalf("expected error, got none")
	}
}

func Test_ParseConfig_S3(t *testing.T) {
	config := &aws.S3Configuration{
		Bucket:  "bucket",
		Region:  "region",
		Account: "account",
		Authorizer: &aws.AccessKey{
			ID:     "id",
			Secret: "secret",
		},
	}

	configBytes, err := json.Marshal(config)
	if err != nil {
		t.Fatalf("failed to marshal config: %v", err)
	}

	parsedConfig, err := ParseConfig(S3ConfigType, bytes.NewReader(configBytes))
	if err != nil {
		t.Fatalf("failed to parse config: %v", err)
	}

	if !reflect.DeepEqual(config, parsedConfig) {
		t.Fatalf("parsed config does not match original config:\n%+v\n%+v", parsedConfig, config)
	}
}

func Test_ParseConfig_Athena(t *testing.T) {
	config := &aws.AthenaConfiguration{
		Bucket:    "bucket",
		Region:    "region",
		Database:  "database",
		Catalog:   "catalog",
		Table:     "table",
		Workgroup: "workgroup",
		Account:   "account",
		Authorizer: &aws.AccessKey{
			ID:     "id",
			Secret: "secret",
		},
	}

	configBytes, err := json.Marshal(config)
	if err != nil {
		t.Fatalf("failed to marshal config: %v", err)
	}

	parsedConfig, err := ParseConfig(AthenaConfigType, bytes.NewReader(configBytes))
	if err != nil {
		t.Fatalf("failed to parse config: %v", err)
	}

	if !reflect.DeepEqual(config, parsedConfig) {
		t.Fatalf("parsed config does not match original config:\n%+v\n%+v", parsedConfig, config)
	}
}

func Test_ParseConfig_BigQuery(t *testing.T) {
	config := &gcp.BigQueryConfiguration{
		ProjectID:            "projectid",
		Dataset:              "dataset",
		Table:                "table",
		ExcludePartitionTime: false,
		Authorizer: &gcp.ServiceAccountKey{
			Key: map[string]string{
				"key": "value",
			},
		},
	}

	configBytes, err := json.Marshal(config)
	if err != nil {
		t.Fatalf("failed to marshal config: %v", err)
	}

	parsedConfig, err := ParseConfig(BigQueryConfigType, bytes.NewReader(configBytes))
	if err != nil {
		t.Fatalf("failed to parse config: %v", err)
	}

	if !reflect.DeepEqual(config, parsedConfig) {
		t.Fatalf("parsed config does not match original config:\n%+v\n%+v", parsedConfig, config)
	}
}

func Test_ParseConfig_Azure(t *testing.T) {
	config := &azure.StorageConfiguration{
		SubscriptionID: "subscriptionid",
		Account:        "account",
		Container:      "container",
		Path:           "path",
		Cloud:          "cloud",
		Authorizer: &azure.SharedKeyCredential{
			AccessKey: "accesskey",
			Account:   "account",
		},
	}

	configBytes, err := json.Marshal(config)
	if err != nil {
		t.Fatalf("failed to marshal config: %v", err)
	}

	parsedConfig, err := ParseConfig(AzureStorageConfigType, bytes.NewReader(configBytes))
	if err != nil {
		t.Fatalf("failed to parse config: %v", err)
	}

	if !reflect.DeepEqual(config, parsedConfig) {
		t.Fatalf("parsed config does not match original config:\n%+v\n%+v", parsedConfig, config)
	}
}

func Test_ParseConfig_IBM(t *testing.T) {
	config := &ibm.UsageConfiguration{
		AccountID: "account-id",
		Authorizer: &ibm.APIKey{
			Key: "api-key",
		},
	}

	configBytes, err := json.Marshal(config)
	if err != nil {
		t.Fatalf("failed to marshal config: %v", err)
	}

	parsedConfig, err := ParseConfig(IBMUsageConfigType, bytes.NewReader(configBytes))
	if err != nil {
		t.Fatalf("failed to parse config: %v", err)
	}

	if !config.Equals(parsedConfig) {
		t.Fatalf("parsed config does not match original config:\n%+v\n%+v", parsedConfig, config)
	}
}

func Test_ParseConfig_OCI(t *testing.T) {
	config := &oracle.UsageApiConfiguration{
		TenancyID: "ocid1.tenancy.oc1..tenancyID",
		Region:    "us-ashburn-1",
		Authorizer: &oracle.RawConfigProvider{
			TenancyID:   "ocid1.tenancy.oc1..tenancyID",
			UserID:      "ocid1.user.oc1..userID",
			Region:      "us-ashburn-1",
			Fingerprint: "00:00:00:00:00:00:00:00:00:00:00:00:00:00:00:00",
			PrivateKey:  "dummy-private-key",
		},
	}

	configBytes, err := json.Marshal(config)
	if err != nil {
		t.Fatalf("failed to marshal config: %v", err)
	}

	parsedConfig, err := ParseConfig(UsageApiConfigType, bytes.NewReader(configBytes))
	if err != nil {
		t.Fatalf("failed to parse config: %v", err)
	}

	if !config.Equals(parsedConfig) {
		t.Fatalf("parsed config does not match original config:\n%+v\n%+v", parsedConfig, config)
	}
}

func Test_ParseConfig_OCI_NonObjectJSON(t *testing.T) {
	controller := &Controller{storage: &MemoryControllerStorage{}}
	addHandler := controller.GetAddConfigHandler()
	updateHandler := controller.GetUpdateConfigHandler()
	inputs := []string{"null", "[]", "123", `"text"`, "true"}
	for _, input := range inputs {
		t.Run(input, func(t *testing.T) {
			if _, err := ParseConfig(UsageApiConfigType, strings.NewReader(input)); err == nil {
				t.Fatalf("expected error for input %s, got nil", input)
			}
			for name, handler := range map[string]func(http.ResponseWriter, *http.Request, httprouter.Params){
				"add":    addHandler,
				"update": updateHandler,
			} {
				req := httptest.NewRequest("POST", "/?type="+UsageApiConfigType, strings.NewReader(input))
				w := httptest.NewRecorder()
				handler(w, req, nil)
				if w.Code != http.StatusBadRequest {
					t.Fatalf("%s handler for %s: expected 400, got %d: %s", name, input, w.Code, w.Body.String())
				}
			}
		})
	}
}

func Test_GetAddConfigHandler(t *testing.T) {
	controller := &Controller{
		storage: &MemoryControllerStorage{},
	}

	handler := controller.GetAddConfigHandler()
	if handler == nil {
		t.Fatalf("expected handler, got nil")
	}

	// Test no type param
	req := httptest.NewRequest("GET", "/", nil)
	w := httptest.NewRecorder()
	handler(w, req, nil)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 status code, got %v: %v", w.Code, w.Body.String())
	}

	// Test no config body
	req = httptest.NewRequest("GET", "/?type="+S3ConfigType, nil)
	w = httptest.NewRecorder()
	handler(w, req, nil)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 status code, got %v: %v", w.Code, w.Body.String())
	}

	// Test with config body
	mockConfig := aws.S3Configuration{
		Bucket:  "bucket",
		Region:  "region",
		Account: "account",
		Authorizer: &aws.AccessKey{
			ID:     "id",
			Secret: "secret",
		},
	}
	configBytes, err := json.Marshal(mockConfig)
	if err != nil {
		t.Fatalf("failed to marshal config: %v", err)
	}

	req = httptest.NewRequest("GET", "/?type="+S3ConfigType, bytes.NewReader(configBytes))
	w = httptest.NewRecorder()
	handler(w, req, nil)
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 status code, got %v: %v", w.Code, w.Body.String())
	}

	ociConfig := oracle.UsageApiConfiguration{
		TenancyID: "ocid1.tenancy.oc1..tenancyID",
		Region:    "us-ashburn-1",
		Authorizer: &oracle.RawConfigProvider{
			TenancyID:   "ocid1.tenancy.oc1..tenancyID",
			UserID:      "ocid1.user.oc1..userID",
			Region:      "us-ashburn-1",
			Fingerprint: "00:00:00:00:00:00:00:00:00:00:00:00:00:00:00:00",
			PrivateKey:  "dummy-private-key",
		},
	}
	ociConfigBytes, err := json.Marshal(ociConfig)
	if err != nil {
		t.Fatalf("failed to marshal OCI config: %v", err)
	}

	req = httptest.NewRequest("POST", "/?type="+UsageApiConfigType, bytes.NewReader(ociConfigBytes))
	w = httptest.NewRecorder()
	handler(w, req, nil)
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 status code for OCI config, got %v: %v", w.Code, w.Body.String())
	}

	exported, err := controller.ExportConfigs(ociConfig.Key())
	if err != nil {
		t.Fatalf("failed to export OCI config: %v", err)
	}
	if exported.OCI == nil || len(exported.OCI.UsageAPI) != 1 {
		t.Fatalf("expected 1 exported OCI config, got %+v", exported.OCI)
	}
	if got := exported.OCI.UsageAPI[0].Authorizer.(*oracle.RawConfigProvider).PrivateKey; got != cloud.Redacted {
		t.Fatalf("expected exported private key to be redacted, got %q", got)
	}
}

func TestParseConfig_ErrorsDoNotCarryCredentials(t *testing.T) {
	bodies := map[string]string{
		AthenaConfigType:   `{"bucket":"b","region":"r","database":"d","table":"t","workgroup":"w","account":"a","authorizer":{"authorizerType":"AWSAccessKey","id":"AKIDFAKE","secret":"SUPERSECRETACCESSKEY"},"x" 1}`,
		BigQueryConfigType: `{"projectID":"p","dataset":"d","table":"t","authorizer":{"authorizerType":"GCPServiceAccountKey","key":{"private_key":"SUPERSECRETPRIVATEKEY","n":5}}}`,
		S3ConfigType:       `{"bucket":"b","authorizer":{"authorizerType":"AWSAccessKey","id":"AKIDFAKE","secret":"SUPERSECRETACCESSKEY"},"x" 1}`,
		UsageApiConfigType: `{"tenancyID":"t","region":"r","authorizer":{"authorizerType":"OCIRawConfigProvider","tenancyID":"t","userID":"u","region":"r","fingerprint":"f","privateKey":"SUPERSECRETPRIVATEKEY"},"x" 1}`,
	}
	for configType, body := range bodies {
		_, err := ParseConfig(configType, strings.NewReader(body))
		if err == nil {
			t.Errorf("%s: expected an error", configType)
			continue
		}
		if strings.Contains(err.Error(), "SUPERSECRET") {
			t.Errorf("%s: error leaks credentials: %s", configType, err)
		}
	}
}
