package otc

import (
	"errors"
	"sync"
	"testing"

	"github.com/opencost/opencost/pkg/cloud/models"
	"github.com/opencost/opencost/pkg/config"
)

// otcMockConfig implements models.ProviderConfig for testing.
type otcMockConfig struct {
	customPricing *models.CustomPricing
	err           error
}

func (m *otcMockConfig) GetCustomPricingData() (*models.CustomPricing, error) {
	return m.customPricing, m.err
}

func (m *otcMockConfig) Update(_ func(*models.CustomPricing) error) (*models.CustomPricing, error) {
	return nil, nil
}

func (m *otcMockConfig) UpdateFromMap(_ map[string]string) (*models.CustomPricing, error) {
	return nil, nil
}

func (m *otcMockConfig) ConfigFileManager() *config.ConfigFileManager {
	return nil
}

func TestOTCRefreshCustomPricing(t *testing.T) {
	cp := &models.CustomPricing{
		CPU:       "0.025",
		RAM:       "0.003",
		GPU:       "1.0",
		ProjectID: "my-project",
	}
	o := &OTC{Config: &otcMockConfig{customPricing: cp}}
	if err := o.RefreshCustomPricing(); err != nil {
		t.Fatalf("OTC.RefreshCustomPricing() unexpected error: %v", err)
	}
	if o.BaseCPUPrice != cp.CPU {
		t.Errorf("BaseCPUPrice = %q, want %q", o.BaseCPUPrice, cp.CPU)
	}
	if o.BaseRAMPrice != cp.RAM {
		t.Errorf("BaseRAMPrice = %q, want %q", o.BaseRAMPrice, cp.RAM)
	}
	if o.BaseGPUPrice != cp.GPU {
		t.Errorf("BaseGPUPrice = %q, want %q", o.BaseGPUPrice, cp.GPU)
	}
	if o.projectID != cp.ProjectID {
		t.Errorf("projectID = %q, want %q", o.projectID, cp.ProjectID)
	}
}

func TestOTCDownloadPricingData_ConfigError(t *testing.T) {
	wantErr := errors.New("config unavailable")
	o := &OTC{Config: &otcMockConfig{err: wantErr}}

	err := o.DownloadPricingData()
	if !errors.Is(err, wantErr) {
		t.Fatalf("DownloadPricingData() error = %v, want %v", err, wantErr)
	}
}

func TestOTCDownloadPricingData_NilConfig(t *testing.T) {
	o := &OTC{Config: &otcMockConfig{customPricing: nil}}

	if err := o.DownloadPricingData(); err == nil {
		t.Fatal("DownloadPricingData() expected error for nil custom pricing data, got nil")
	}
}

func TestOTCNodePricing_NilNodeAttributes(t *testing.T) {
	tests := []struct {
		name  string
		entry *OTCPricing
	}{
		{name: "nil OTCPricing entry", entry: nil},
		{name: "nil NodeAttributes", entry: &OTCPricing{PVAttributes: &OTCPVAttributes{Type: "vss.ssd", Price: "7.3"}}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			key := &otcKey{
				Labels: map[string]string{
					"topology.kubernetes.io/region":    "eu-de",
					"node.kubernetes.io/instance-type": "s3.medium.1",
					"kubernetes.io/os":                 "linux",
				},
			}
			o := &OTC{
				Pricing: map[string]*OTCPricing{
					key.Features(): tc.entry,
				},
			}

			node, _, err := o.NodePricing(key)
			if err == nil {
				t.Fatalf("NodePricing() expected error, got node=%+v", node)
			}
			if node != nil {
				t.Errorf("NodePricing() expected nil node on error, got %+v", node)
			}
		})
	}
}

func TestOTCPVPricing_NilPVAttributesFallback(t *testing.T) {
	t.Run("falls back to default when primary has nil PVAttributes", func(t *testing.T) {
		o := &OTC{
			Pricing: map[string]*OTCPricing{
				"eu-de,custom-sc": {NodeAttributes: &OTCNodeAttributes{Type: "s3.medium.1", Price: "0.05"}},
				"eu-de,vss.ssd":   {PVAttributes: &OTCPVAttributes{Type: "vss.ssd", Price: "7.3"}},
			},
		}
		pvk := &otcPVKey{RegionID: "eu-de", Type: "custom-sc"}

		pv, err := o.PVPricing(pvk)
		if err != nil {
			t.Fatalf("PVPricing() unexpected error: %v", err)
		}
		if pv.Class != "vss.ssd" {
			t.Errorf("pv.Class = %q, want %q", pv.Class, "vss.ssd")
		}
		if pv.Cost == "" {
			t.Error("pv.Cost is empty, want non-empty hourly cost")
		}
	})

	t.Run("returns empty PV when both primary and fallback have nil PVAttributes", func(t *testing.T) {
		o := &OTC{
			Pricing: map[string]*OTCPricing{
				"eu-de,custom-sc": nil,
				"eu-de,vss.ssd":   {NodeAttributes: &OTCNodeAttributes{Type: "s3.medium.1", Price: "0.05"}},
			},
		}
		pvk := &otcPVKey{RegionID: "eu-de", Type: "custom-sc"}

		pv, err := o.PVPricing(pvk)
		if err != nil {
			t.Fatalf("PVPricing() unexpected error: %v", err)
		}
		if pv.Cost != "" || pv.Class != "" {
			t.Errorf("PVPricing() = %+v, want empty PV", pv)
		}
	})
}

func TestOTCPVPricingAndSummary_ConcurrentAccess(t *testing.T) {
	o := &OTC{
		Pricing: map[string]*OTCPricing{
			"eu-de,vss.ssd": {PVAttributes: &OTCPVAttributes{Type: "vss.ssd", Price: "7.3"}},
		},
	}
	pvk := &otcPVKey{RegionID: "eu-de", Type: "vss.ssd"}

	const iterations = 100
	var wg sync.WaitGroup
	wg.Add(3)

	// Writer simulating DownloadPricingData replacing and populating otc.Pricing under write lock.
	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			o.DownloadPricingDataLock.Lock()
			o.Pricing = map[string]*OTCPricing{
				"eu-de,vss.ssd": {PVAttributes: &OTCPVAttributes{Type: "vss.ssd", Price: "7.3"}},
			}
			o.DownloadPricingDataLock.Unlock()
		}
	}()

	// Reader calling PVPricing concurrently.
	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			pv, err := o.PVPricing(pvk)
			if err != nil {
				t.Errorf("PVPricing() unexpected error: %v", err)
				return
			}
			if pv == nil {
				t.Error("PVPricing() returned nil")
				return
			}
		}
	}()

	// Reader calling PricingSourceSummary and iterating over the returned snapshot concurrently.
	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			summary, ok := o.PricingSourceSummary().(map[string]*OTCPricing)
			if !ok {
				t.Error("PricingSourceSummary() did not return map[string]*OTCPricing")
				return
			}
			for range summary {
			}
		}
	}()

	wg.Wait()
}
