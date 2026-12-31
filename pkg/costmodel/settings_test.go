package costmodel

import (
	"testing"

	"github.com/opencost/opencost/pkg/cloud/models"
	"github.com/patrickmn/go-cache"
)

type settingsTestProvider struct {
	models.Provider
	cfg *models.CustomPricing
}

func (p *settingsTestProvider) GetConfig() (*models.CustomPricing, error) {
	return p.cfg, nil
}

func TestCustomPricingHasChangedDetectsSpotGPU(t *testing.T) {
	cfg := &models.CustomPricing{
		CPU:                 "1.0",
		SpotCPU:             "0.5",
		RAM:                 "0.1",
		SpotRAM:             "0.05",
		GPU:                 "2.0",
		SpotGPU:             "1.0",
		Storage:             "0.01",
		CurrencyCode:        "USD",
		CustomPricesEnabled: "true",
	}
	a := &Accesses{
		CloudProvider: &settingsTestProvider{cfg: cfg},
		SettingsCache: cache.New(cache.NoExpiration, cache.NoExpiration),
	}

	if a.customPricingHasChanged() {
		t.Fatal("first call should seed the cache and report no change")
	}

	cfg.SpotGPU = "1.5"

	if !a.customPricingHasChanged() {
		t.Fatal("expected a SpotGPU change to be reported")
	}
}
