package magalu

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/opencost/opencost/core/pkg/clustercache"
	coreenv "github.com/opencost/opencost/core/pkg/env"
	"github.com/opencost/opencost/core/pkg/log"
	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/core/pkg/util"
	coreJSON "github.com/opencost/opencost/core/pkg/util/json"
	"github.com/opencost/opencost/pkg/cloud/models"
	"github.com/opencost/opencost/pkg/cloud/utils"
	"github.com/opencost/opencost/pkg/env"
)

const MagaluCatalogPricing = "Magalu SKU Catalog"

// Magalu prices Kubernetes nodes and block volumes from the public Magalu SKU catalog.
type Magalu struct {
	Clientset     clustercache.ClusterCache
	Config        models.ProviderConfig
	ClusterRegion string
	DownloadLock  sync.RWMutex
	catalog       *catalog
	client        *http.Client
	catalogURL    string
}

func (m *Magalu) DownloadPricingData() error {
	m.DownloadLock.Lock()
	defer m.DownloadLock.Unlock()
	client := m.client
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	url := m.catalogURL
	if url == "" {
		url = catalogURL
	}
	resp, err := client.Get(url)
	if err != nil {
		return fmt.Errorf("fetch Magalu SKU catalog: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("Magalu SKU catalog returned status %d", resp.StatusCode)
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("read Magalu SKU catalog: %w", err)
	}
	c, err := parseCatalog(data)
	if err != nil {
		return err
	}
	m.catalog = c
	log.Infof("Loaded Magalu SKU catalog: %d node SKUs, %d block storage SKUs", len(c.nodes), len(c.volumes))
	return nil
}

func (m *Magalu) NodePricing(key models.Key) (*models.Node, models.PricingMetadata, error) {
	m.DownloadLock.RLock()
	defer m.DownloadLock.RUnlock()
	meta := models.PricingMetadata{Source: MagaluCatalogPricing, Currency: "BRL"}
	if m.catalog == nil {
		return nil, meta, fmt.Errorf("Magalu SKU catalog has not been loaded")
	}
	features := strings.Split(key.Features(), ",")
	if len(features) < 2 {
		return nil, meta, fmt.Errorf("Magalu: invalid node pricing key %q", key.Features())
	}
	region, identity := normalizeRegion(features[0]), features[1]
	sku := key.ID()
	if len(features) > 2 && features[2] != "" {
		sku = features[2]
	}
	var matches []nodePrice
	if sku != "" {
		for _, p := range m.catalog.nodes {
			if p.Region == region && strings.EqualFold(sku, p.SKU) {
				matches = append(matches, p)
			}
		}
	}
	if len(matches) == 0 {
		for _, p := range m.catalog.nodes {
			if p.Region == region && strings.EqualFold(identity, p.Flavor) {
				matches = append(matches, p)
			}
		}
	}
	if len(matches) == 0 && len(features) >= 5 {
		vcpu, vcpuErr := strconv.Atoi(features[3])
		ram, ramErr := strconv.ParseFloat(features[4], 64)
		if vcpuErr == nil && ramErr == nil && vcpu > 0 && ram > 0 {
			for _, p := range m.catalog.nodes {
				if p.Region == region && p.VCPU == vcpu && p.RAM == ram {
					matches = append(matches, p)
				}
			}
		}
	}
	if len(matches) != 1 {
		matchIdentity := identity
		if sku != "" {
			matchIdentity = sku
		}
		return nil, meta, fmt.Errorf("Magalu: expected one node SKU for region %q and identity %q, found %d", region, matchIdentity, len(matches))
	}
	p := matches[0]
	return &models.Node{Cost: strconv.FormatFloat(p.Hourly, 'f', -1, 64), VCPU: strconv.Itoa(p.VCPU), RAM: strconv.FormatFloat(p.RAM, 'f', -1, 64), RAMBytes: strconv.FormatInt(int64(p.RAM*1024*1024*1024), 10), Storage: strconv.FormatFloat(p.Disk, 'f', -1, 64), GPU: strconv.Itoa(p.GPU), InstanceType: p.Flavor, Region: p.Region, ProviderID: p.SKU, PricingType: models.DefaultPrices}, meta, nil
}

func (m *Magalu) PVPricing(key models.PVKey) (*models.PV, error) {
	m.DownloadLock.RLock()
	defer m.DownloadLock.RUnlock()
	if m.catalog == nil {
		return nil, fmt.Errorf("Magalu SKU catalog has not been loaded")
	}
	features := strings.Split(key.Features(), ",")
	if len(features) < 2 {
		return nil, fmt.Errorf("Magalu: invalid volume pricing key %q", key.Features())
	}
	region, volumeType := normalizeRegion(features[0]), features[1]
	var matches []volumePrice
	for _, p := range m.catalog.volumes {
		if p.Region == region && strings.EqualFold(p.Type, volumeType) {
			matches = append(matches, p)
		}
	}
	if len(matches) > 1 {
		var current []volumePrice
		for _, p := range matches {
			// Current block storage SKUs end in 1GB; older catalog entries do not.
			if strings.HasSuffix(p.SKU, "1GB") {
				current = append(current, p)
			}
		}
		matches = current
	}
	if len(matches) != 1 {
		return nil, fmt.Errorf("Magalu: expected one block storage SKU for region %q and type %q, found %d", region, volumeType, len(matches))
	}
	return &models.PV{Cost: strconv.FormatFloat(matches[0].Hourly, 'f', -1, 64), Class: key.GetStorageClass(), Region: region, ProviderID: matches[0].SKU}, nil
}

type nodeKey struct {
	labels map[string]string
	node   *clustercache.Node
}

func (k nodeKey) ID() string {
	if v := k.labels["magalu.cloud/sku"]; v != "" {
		return v
	}
	if k.node != nil {
		return k.node.SpecProviderID
	}
	return ""
}
func (k nodeKey) Features() string {
	region, _ := util.GetRegion(k.labels)
	instance, _ := util.GetInstanceType(k.labels)
	vcpu, ram := k.labels["magalu.cloud/vcpu"], k.labels["magalu.cloud/ram-gb"]
	if k.node != nil {
		if q, ok := k.node.Status.Capacity["cpu"]; ok && vcpu == "" {
			vcpu = q.String()
		}
		if q, ok := k.node.Status.Capacity["memory"]; ok && ram == "" {
			ram = strconv.FormatFloat(float64(q.Value())/1024/1024/1024, 'f', 3, 64)
		}
	}
	return strings.Join([]string{normalizeRegion(region), instance, k.labels["magalu.cloud/sku"], vcpu, ram}, ",")
}
func (nodeKey) GPUType() string { return "" }
func (nodeKey) GPUCount() int   { return 0 }

type volumeKey struct{ class, region, volumeType, providerID string }

func (k volumeKey) ID() string              { return k.providerID }
func (k volumeKey) GetStorageClass() string { return k.class }
func (k volumeKey) Features() string {
	return strings.Join([]string{normalizeRegion(k.region), k.volumeType}, ",")
}

func (m *Magalu) GetKey(labels map[string]string, node *clustercache.Node) models.Key {
	return nodeKey{labels: labels, node: node}
}
func (m *Magalu) GetPVKey(pv *clustercache.PersistentVolume, parameters map[string]string, defaultRegion string) models.PVKey {
	region := defaultRegion
	providerID := ""
	if pv.Spec.CSI != nil {
		providerID = pv.Spec.CSI.VolumeHandle
		parts := strings.Split(pv.Spec.CSI.VolumeHandle, "/")
		if len(parts) > 0 && (strings.EqualFold(parts[0], "br-se1") || strings.EqualFold(parts[0], "br-ne1") || strings.EqualFold(parts[0], "se1") || strings.EqualFold(parts[0], "ne1")) {
			region = parts[0]
		}
	}
	volumeType := parameters["type"]
	if volumeType == "" {
		volumeType = "cloud_nvme5k"
	}
	return volumeKey{class: pv.Spec.StorageClassName, region: region, volumeType: volumeType, providerID: providerID}
}

func (m *Magalu) AllNodePricing() (interface{}, error) {
	m.DownloadLock.RLock()
	defer m.DownloadLock.RUnlock()
	if m.catalog == nil {
		return nil, errors.New("Magalu SKU catalog has not been loaded")
	}
	return m.catalog.nodes, nil
}
func (m *Magalu) PricingSourceSummary() interface{} {
	m.DownloadLock.RLock()
	defer m.DownloadLock.RUnlock()
	if m.catalog == nil {
		return nil
	}
	return struct {
		Nodes   []nodePrice   `json:"nodes"`
		Volumes []volumePrice `json:"volumes"`
	}{Nodes: m.catalog.nodes, Volumes: m.catalog.volumes}
}
func (m *Magalu) PricingSourceStatus() map[string]*models.PricingSource {
	m.DownloadLock.RLock()
	defer m.DownloadLock.RUnlock()
	return map[string]*models.PricingSource{MagaluCatalogPricing: {Name: MagaluCatalogPricing, Enabled: true, Available: m.catalog != nil}}
}
func (m *Magalu) GetConfig() (*models.CustomPricing, error) {
	c, err := m.Config.GetCustomPricingData()
	if err != nil {
		return nil, err
	}
	if c.CurrencyCode == "" {
		c.CurrencyCode = "BRL"
	}
	if c.Discount == "" {
		c.Discount = "0%"
	}
	if c.NegotiatedDiscount == "" {
		c.NegotiatedDiscount = "0%"
	}
	if c.ZoneNetworkEgress == "" {
		c.ZoneNetworkEgress = "0"
	}
	if c.RegionNetworkEgress == "" {
		c.RegionNetworkEgress = "0"
	}
	if c.InternetNetworkEgress == "" {
		c.InternetNetworkEgress = "0"
	}
	if c.NatGatewayEgress == "" {
		c.NatGatewayEgress = "0"
	}
	if c.NatGatewayIngress == "" {
		c.NatGatewayIngress = "0"
	}
	if c.DefaultLBPrice == "" {
		c.DefaultLBPrice = "0"
	}
	return c, nil
}
func (m *Magalu) UpdateConfig(r io.Reader, updateType string) (*models.CustomPricing, error) {
	return m.Config.Update(func(c *models.CustomPricing) error {
		values := make(map[string]interface{})
		if err := coreJSON.NewDecoder(r).Decode(&values); err != nil {
			return err
		}
		for key, value := range values {
			text, ok := value.(string)
			if !ok {
				return fmt.Errorf("type error while updating config for %s", key)
			}
			if err := models.SetCustomPricingField(c, utils.ToTitle.String(key), text); err != nil {
				return fmt.Errorf("setting custom pricing field: %w", err)
			}
		}
		return nil
	})
}
func (m *Magalu) UpdateConfigFromConfigMap(v map[string]string) (*models.CustomPricing, error) {
	return m.Config.UpdateFromMap(v)
}
func (m *Magalu) RefreshCustomPricing() error { return nil }
func (m *Magalu) ClusterInfo() (map[string]string, error) {
	c, err := m.GetConfig()
	if err != nil {
		return nil, err
	}
	name := c.ClusterName
	if name == "" {
		name = "Magalu Cluster #1"
	}
	return map[string]string{"name": name, "provider": opencost.MagaluProvider, "region": m.ClusterRegion, "remoteReadEnabled": strconv.FormatBool(env.IsRemoteEnabled()), "id": coreenv.GetClusterID()}, nil
}
func (m *Magalu) GetAddresses() ([]byte, error) { return nil, nil }
func (m *Magalu) GetDisks() ([]byte, error)     { return nil, nil }
func (m *Magalu) GetOrphanedResources() ([]models.OrphanedResource, error) {
	return nil, errors.New("not implemented")
}
func (m *Magalu) GpuPricing(map[string]string) (string, error) { return "", nil }
func (m *Magalu) NetworkPricing() (*models.Network, error) {
	c, err := m.GetConfig()
	if err != nil {
		return nil, err
	}
	parse := func(name, value string) (float64, error) {
		cost, err := strconv.ParseFloat(value, 64)
		if err != nil {
			return 0, fmt.Errorf("parse Magalu %s network price: %w", name, err)
		}
		return cost, nil
	}
	zone, err := parse("zone egress", c.ZoneNetworkEgress)
	if err != nil {
		return nil, err
	}
	region, err := parse("region egress", c.RegionNetworkEgress)
	if err != nil {
		return nil, err
	}
	internet, err := parse("internet egress", c.InternetNetworkEgress)
	if err != nil {
		return nil, err
	}
	natEgress, err := parse("NAT Gateway egress", c.NatGatewayEgress)
	if err != nil {
		return nil, err
	}
	natIngress, err := parse("NAT Gateway ingress", c.NatGatewayIngress)
	if err != nil {
		return nil, err
	}
	return &models.Network{
		ZoneNetworkEgressCost:     zone,
		RegionNetworkEgressCost:   region,
		InternetNetworkEgressCost: internet,
		NatGatewayEgressCost:      natEgress,
		NatGatewayIngressCost:     natIngress,
	}, nil
}
func (m *Magalu) LoadBalancerPricing() (*models.LoadBalancer, error) {
	c, err := m.GetConfig()
	if err != nil {
		return nil, err
	}
	cost, err := strconv.ParseFloat(c.DefaultLBPrice, 64)
	if err != nil {
		return nil, fmt.Errorf("parse Magalu load balancer price: %w", err)
	}
	return &models.LoadBalancer{Cost: cost}, nil
}
func (m *Magalu) GetManagementPlatform() (string, error)             { return "", nil }
func (m *Magalu) ClusterManagementPricing() (string, float64, error) { return "", 0, nil }
func (m *Magalu) CombinedDiscountForNode(_ string, _ bool, defaultDiscount, negotiatedDiscount float64) float64 {
	return 1 - (1-defaultDiscount)*(1-negotiatedDiscount)
}
func (m *Magalu) Regions() []string                                    { return []string{"br-se1", "br-ne1"} }
func (m *Magalu) ApplyReservedInstancePricing(map[string]*models.Node) {}
func (m *Magalu) ServiceAccountStatus() *models.ServiceAccountStatus {
	return &models.ServiceAccountStatus{Checks: []*models.ServiceAccountCheck{}}
}

var _ models.Provider = (*Magalu)(nil)
