package aws

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/opencost/opencost/core/pkg/cloud"
	"github.com/opencost/opencost/core/pkg/pricing"
	"github.com/opencost/opencost/core/pkg/unit"
)

func TestApprovedRegressionAWSGetPricingRejectsCapacityBlockFirst(t *testing.T) {
	fixture, err := os.ReadFile(filepath.Join("..", "..", "..", "..", "pkg", "cloud", "aws", "testdata", "pricing-us-east-1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var recorded struct {
		Products map[string]json.RawMessage `json:"products"`
		Terms    json.RawMessage            `json:"terms"`
	}
	if err := json.Unmarshal(fixture, &recorded); err != nil {
		t.Fatal(err)
	}
	capacity := recorded.Products["YSXJGN78QTXNVGDQ"]
	onDemand := recorded.Products["H7NGEAC6UEHNTKSJ"]
	if len(capacity) == 0 || len(onDemand) == 0 || len(recorded.Terms) == 0 {
		t.Fatal("recorded capacity-block or on-demand product is missing")
	}
	body := fmt.Sprintf(`{"products":{"YSXJGN78QTXNVGDQ":%s,"H7NGEAC6UEHNTKSJ":%s},"terms":%s}`, capacity, onDemand, recorded.Terms)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/" {
			http.Error(w, "unexpected pricing request", http.StatusNotFound)
			return
		}
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(server.Close)
	t.Setenv("AWS_PRICING_URL", server.URL)
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	for _, key := range []string{"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_PROFILE", "AWS_WEB_IDENTITY_TOKEN_FILE", "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", "AWS_CONTAINER_CREDENTIALS_FULL_URI"} {
		t.Setenv(key, "")
	}
	t.Setenv("AWS_CONFIG_FILE", filepath.Join(t.TempDir(), "config"))
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "credentials"))

	set, err := NewAWSPricingSource(AWSPricingSourceConfig{CurrencyCode: "USD"}).GetPricing()
	if err != nil {
		t.Fatal(err)
	}
	if len(set.NodePricing) != 1 {
		t.Fatalf("got %d node prices, want only the recorded on-demand product", len(set.NodePricing))
	}
	node := set.NodePricing[0]
	if node.Properties.Provider != cloud.ProviderAWS || node.Properties.Region != "us-east-1" || node.Properties.InstanceType != "p4d.24xlarge" || node.Properties.Provisioning != pricing.ProvisioningOnDemand {
		t.Fatalf("unexpected node properties: %+v", node.Properties)
	}
	price, ok := node.Prices[pricing.ResourceNode]
	if !ok || price.Unit != unit.Hour || price.Price != 32.7726 {
		t.Fatalf("got node price %+v, want $32.7726 per hour", price)
	}
}
