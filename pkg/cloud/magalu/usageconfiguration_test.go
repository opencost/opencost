package magalu

import (
	"testing"

	"github.com/opencost/opencost/pkg/cloud"
)

func TestUsageConfiguration(t *testing.T) {
	good := &UsageConfiguration{AccountID: testAccountID, APIKey: "secret"}
	if err := good.Validate(); err != nil || good.Key() != testAccountID || good.Provider() != "Magalu" {
		t.Fatalf("valid config: %v", err)
	}
	if sanitized := good.Sanitize().(*UsageConfiguration); sanitized.APIKey != cloud.Redacted || sanitized.AccountID != testAccountID {
		t.Fatalf("secret not redacted: %+v", sanitized)
	}
	for _, bad := range []UsageConfiguration{{APIKey: "secret"}, {AccountID: "../other", APIKey: "secret"}, {AccountID: testAccountID}, {AccountID: testAccountID, APIKey: cloud.Redacted}} {
		if err := bad.Validate(); err == nil {
			t.Errorf("accepted invalid config: %+v", bad)
		}
	}
	if !good.Equals(&UsageConfiguration{AccountID: testAccountID, APIKey: "secret"}) || good.Equals(&UsageConfiguration{AccountID: testAccountID, APIKey: "other"}) {
		t.Fatal("configuration equality is wrong")
	}
}
