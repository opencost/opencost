package magalu

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/pkg/cloud"
)

var accountIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

// UsageConfiguration connects an account to the Magalu Consumption API.
type UsageConfiguration struct {
	AccountID string `json:"accountID"`
	APIKey    string `json:"apiKey"`
}

func (c *UsageConfiguration) Validate() error {
	if !accountIDPattern.MatchString(c.AccountID) {
		return fmt.Errorf("Magalu usage configuration: accountID must be a nonempty path-safe identifier")
	}
	if strings.TrimSpace(c.APIKey) == "" || c.APIKey == cloud.Redacted {
		return fmt.Errorf("Magalu usage configuration: missing apiKey")
	}
	return nil
}

func (c *UsageConfiguration) Equals(other cloud.Config) bool {
	that, ok := other.(*UsageConfiguration)
	return ok && c.AccountID == that.AccountID && c.APIKey == that.APIKey
}

func (c *UsageConfiguration) Sanitize() cloud.Config {
	return &UsageConfiguration{AccountID: c.AccountID, APIKey: cloud.Redacted}
}

func (c *UsageConfiguration) Key() string      { return c.AccountID }
func (c *UsageConfiguration) Provider() string { return opencost.MagaluProvider }
