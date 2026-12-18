package cloudcost

import (
	"testing"

	"github.com/opencost/opencost/pkg/cloud/magalu"
)

func TestMagaluIntegrationFromConfig(t *testing.T) {
	config := &magalu.UsageConfiguration{AccountID: "account-1", APIKey: "secret"}
	integration, ok := GetIntegrationFromConfig(config).(*magalu.UsageIntegration)
	if !ok || integration.Key() != config.Key() {
		t.Fatalf("Magalu integration not registered: %#v", integration)
	}
}
