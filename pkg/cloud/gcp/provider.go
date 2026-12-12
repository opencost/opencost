package gcp

import (
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	coreenv "github.com/opencost/opencost/core/pkg/env"
	"github.com/opencost/opencost/pkg/cloud/aws"
	"github.com/opencost/opencost/pkg/cloud/diskperf"
	"github.com/opencost/opencost/pkg/cloud/httputil"
	"github.com/opencost/opencost/pkg/cloud/models"
	"github.com/opencost/opencost/pkg/cloud/utils"

	"github.com/opencost/opencost/core/pkg/clustercache"
	"github.com/opencost/opencost/core/pkg/log"
	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/core/pkg/util"
	"github.com/opencost/opencost/core/pkg/util/fileutil"
	"github.com/opencost/opencost/core/pkg/util/json"
	"github.com/opencost/opencost/core/pkg/util/timeutil"
	"github.com/opencost/opencost/pkg/env"
	"github.com/rs/zerolog"

	"cloud.google.com/go/bigquery"
	"cloud.google.com/go/compute/metadata"
	"golang.org/x/oauth2/google"
	"google.golang.org/api/compute/v1"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

const GKE_GPU_TAG = "cloud.google.com/gke-accelerator"
const BigqueryUpdateType = "bigqueryupdate"
const BillingAPIURL = "https://cloudbilling.googleapis.com/v1/services/6F81-5844-456A/skus"
const GCPCloudOAuthScope = "https://www.googleapis.com/auth/cloud-platform"

const (
	bytesPerGiB = 1024 * 1024 * 1024
	bytesPerMiB = 1024 * 1024

	GCPHourlyPublicIPCost = 0.01

	GCPMonthlyBasicDiskCost = 0.04
	GCPMonthlySSDDiskCost   = 0.17
	GCPMonthlyGP2DiskCost   = 0.1

	GKEPreemptibleLabel = "cloud.google.com/gke-preemptible"
	GKESpotLabel        = "cloud.google.com/gke-spot"
)

// List obtained by installing the `gcloud` CLI tool,
// logging into gcp account, and running command
// `gcloud compute regions list`
var gcpRegions = []string{
	"asia-east1",
	"asia-east2",
	"asia-northeast1",
	"asia-northeast2",
	"asia-northeast3",
	"asia-south1",
	"asia-south2",
	"asia-southeast1",
	"asia-southeast2",
	"australia-southeast1",
	"australia-southeast2",
	"europe-central2",
	"europe-north1",
	"europe-southwest1",
	"europe-west1",
	"europe-west10",
	"europe-west12",
	"europe-west2",
	"europe-west3",
	"europe-west4",
	"europe-west6",
	"europe-west8",
	"europe-west9",
	"me-central1",
	"me-central2",
	"me-west1",
	"northamerica-northeast1",
	"northamerica-northeast2",
	"southamerica-east1",
	"southamerica-west1",
	"us-central1",
	"us-east1",
	"us-east4",
	"us-east5",
	"us-south1",
	"us-west1",
	"us-west2",
	"us-west3",
	"us-west4",
}

var (
	// gce://guestbook-12345/...
	//  => guestbook-12345
	gceRegex = regexp.MustCompile("gce://([^/]*)/*")
)

// GCP implements a provider interface for GCP
type GCP struct {
	Pricing                 map[string]*GCPPricing
	diskPerfSnapshot        *diskperf.Snapshot[diskperf.Performance]
	diskPerfOnce            sync.Once
	Clientset               clustercache.ClusterCache
	APIKey                  string
	BaseCPUPrice            string
	ProjectID               string
	BillingDataDataset      string
	DownloadPricingDataLock sync.RWMutex
	ReservedInstances       []*GCPReservedInstance
	Config                  models.ProviderConfig
	ServiceKeyProvided      bool
	ValidPricingKeys        map[string]bool
	MetadataClient          *metadata.Client
	clusterManagementPrice  float64
	ClusterRegion           string
	ClusterAccountID        string
	ClusterProjectID        string
	clusterProvisioner      string
	computeService          *compute.Service
}

type gcpAllocation struct {
	Aggregator  bigquery.NullString
	Environment bigquery.NullString
	Service     string
	Cost        float64
}

type multiKeyGCPAllocation struct {
	Keys    bigquery.NullString
	Service string
	Cost    float64
}

func (gcp *GCP) GetConfig() (*models.CustomPricing, error) {
	c, err := gcp.Config.GetCustomPricingData()
	if err != nil {
		return nil, err
	}
	if c.Discount == "" {
		c.Discount = "30%"
	}
	if c.NegotiatedDiscount == "" {
		c.NegotiatedDiscount = "0%"
	}
	if c.CurrencyCode == "" {
		c.CurrencyCode = "USD"
	}
	return c, nil
}

// BigQueryConfig contain the required config and credentials to access OOC resources for GCP
// Deprecated: v1.104 Use BigQueryConfiguration instead
type BigQueryConfig struct {
	ProjectID            string            `json:"projectID"`
	BillingDataDataset   string            `json:"billingDataDataset"`
	Key                  map[string]string `json:"key"`
	ExcludePartitionTime bool              `json:"excludePartitionTime"`
}

// IsEmpty returns true if all fields in config are empty, false if not.
func (bqc *BigQueryConfig) IsEmpty() bool {
	return bqc.ProjectID == "" &&
		bqc.BillingDataDataset == "" &&
		(bqc.Key == nil || len(bqc.Key) == 0)
}
func (gcp *GCP) GetManagementPlatform() (string, error) {
	nodes := gcp.Clientset.GetAllNodes()

	if len(nodes) > 0 {
		n := nodes[0]
		version := n.Status.NodeInfo.KubeletVersion
		if strings.Contains(version, "gke") {
			return "gke", nil
		}
	}
	return "", nil
}

// Attempts to load a GCP auth secret and copy the contents to the key file.
func (*GCP) loadGCPAuthSecret() {
	keyPath := env.GetGCPAuthSecretFilePath()
	keyExists, _ := fileutil.FileExists(keyPath)
	if keyExists {
		log.Info("GCP Auth Key already exists, no need to load from secret")
		return
	}

	exists, err := fileutil.FileExists(models.AuthSecretPath)
	if !exists || err != nil {
		errMessage := "Secret does not exist"
		if err != nil {
			errMessage = err.Error()
		}

		log.DedupedDebugf(1, "Failed to load auth secret, or was not mounted: %s", errMessage)
		return
	}

	result, err := os.ReadFile(models.AuthSecretPath)
	if err != nil {
		log.Warnf("Failed to load auth secret, or was not mounted: %s", err.Error())
		return
	}

	err = os.WriteFile(keyPath, result, 0644)
	if err != nil {
		log.Warnf("Failed to copy auth secret to %s: %s", keyPath, err.Error())
	}
}

func (gcp *GCP) UpdateConfigFromConfigMap(a map[string]string) (*models.CustomPricing, error) {
	return gcp.Config.UpdateFromMap(a)
}

func (gcp *GCP) UpdateConfig(r io.Reader, updateType string) (*models.CustomPricing, error) {
	return gcp.Config.Update(func(c *models.CustomPricing) error {
		if updateType == BigqueryUpdateType {
			a := BigQueryConfig{}
			err := json.NewDecoder(r).Decode(&a)
			if err != nil {
				return err
			}

			c.ProjectID = a.ProjectID
			c.BillingDataDataset = a.BillingDataDataset

			if len(a.Key) > 0 {
				j, err := json.Marshal(a.Key)
				if err != nil {
					return err
				}

				keyPath := env.GetGCPAuthSecretFilePath()
				err = os.WriteFile(keyPath, j, 0644)
				if err != nil {
					return err
				}
				gcp.ServiceKeyProvided = true
			}
		} else if updateType == aws.AthenaInfoUpdateType {
			a := aws.AwsAthenaInfo{}
			err := json.NewDecoder(r).Decode(&a)
			if err != nil {
				return err
			}
			c.AthenaBucketName = a.AthenaBucketName
			c.AthenaRegion = a.AthenaRegion
			c.AthenaDatabase = a.AthenaDatabase
			c.AthenaCatalog = a.AthenaCatalog
			c.AthenaTable = a.AthenaTable
			c.AthenaWorkgroup = a.AthenaWorkgroup
			c.AwsServiceKeyName = a.ServiceKeyName
			c.AwsServiceKeySecret = a.ServiceKeySecret
			c.AthenaProjectID = a.AccountID
		} else {
			a := make(map[string]interface{})
			err := json.NewDecoder(r).Decode(&a)
			if err != nil {
				return err
			}
			for k, v := range a {
				kUpper := utils.ToTitle.String(k) // Just so we consistently supply / receive the same values, uppercase the first letter.
				vstr, ok := v.(string)
				if ok {
					err := models.SetCustomPricingField(c, kUpper, vstr)
					if err != nil {
						return err
					}
				} else {
					return fmt.Errorf("type error while updating config for %s", kUpper)
				}
			}
		}

		if env.IsRemoteEnabled() {
			err := utils.UpdateClusterMeta(coreenv.GetClusterID(), c.ClusterName)
			if err != nil {
				return err
			}
		}

		return nil
	})
}

// ClusterInfo returns information on the GKE cluster, as provided by metadata.
func (gcp *GCP) ClusterInfo() (map[string]string, error) {
	remoteEnabled := env.IsRemoteEnabled()

	attribute, err := gcp.MetadataClient.InstanceAttributeValue("cluster-name")
	if err != nil {
		log.Infof("Error loading metadata cluster-name: %s", err.Error())
	}

	c, err := gcp.GetConfig()
	if err != nil {
		log.Errorf("Error opening config: %s", err.Error())
	}
	if c.ClusterName != "" {
		attribute = c.ClusterName
	}

	// Use a default name if none has been set until this point
	if attribute == "" {
		attribute = "GKE Cluster #1"
	}

	m := make(map[string]string)
	m["name"] = attribute
	m["provider"] = opencost.GCPProvider
	m["region"] = gcp.ClusterRegion
	m["account"] = gcp.ClusterAccountID
	m["project"] = gcp.ClusterProjectID
	m["provisioner"] = gcp.clusterProvisioner
	m["id"] = coreenv.GetClusterID()
	m["remoteReadEnabled"] = strconv.FormatBool(remoteEnabled)
	return m, nil
}

func (gcp *GCP) ClusterManagementPricing() (string, float64, error) {
	return gcp.clusterProvisioner, gcp.clusterManagementPrice, nil
}

func (gcp *GCP) getAllAddresses() (*compute.AddressAggregatedList, error) {
	projID, err := gcp.MetadataClient.ProjectID()
	if err != nil {
		return nil, err
	}

	client, err := google.DefaultClient(context.TODO(),
		"https://www.googleapis.com/auth/compute.readonly")
	if err != nil {
		return nil, err
	}

	svc, err := compute.New(client)
	if err != nil {
		return nil, err
	}

	res, err := svc.Addresses.AggregatedList(projID).Do()

	if err != nil {
		return nil, err
	}

	return res, nil
}

func (gcp *GCP) GetAddresses() ([]byte, error) {
	res, err := gcp.getAllAddresses()
	if err != nil {
		return nil, err
	}

	return json.Marshal(res)
}

func (gcp *GCP) isAddressOrphaned(address *compute.Address) bool {
	// Consider address orphaned if it has 0 users
	return len(address.Users) == 0
}

func (gcp *GCP) diskService(ctx context.Context) (*compute.Service, error) {
	if gcp.computeService != nil {
		return gcp.computeService, nil
	}

	client, err := google.DefaultClient(ctx, compute.ComputeReadonlyScope)
	if err != nil {
		return nil, err
	}
	return compute.New(client)
}

func (gcp *GCP) getAllDisks(ctx context.Context) (*compute.DiskAggregatedList, error) {
	return gcp.listDisks(ctx, "")
}

func (gcp *GCP) listDisks(ctx context.Context, filter string) (*compute.DiskAggregatedList, error) {
	projID, err := gcp.MetadataClient.ProjectIDWithContext(ctx)
	if err != nil {
		return nil, err
	}

	svc, err := gcp.diskService(ctx)
	if err != nil {
		return nil, err
	}

	// A scope can span pages, so its disks are accumulated rather than replaced.
	var res *compute.DiskAggregatedList
	items := map[string]compute.DisksScopedList{}
	var unreachables []string
	call := svc.Disks.AggregatedList(projID)
	if filter != "" {
		call = call.Filter(filter)
	}
	err = call.Pages(ctx, func(page *compute.DiskAggregatedList) error {
		for scope, scoped := range page.Items {
			if prev, ok := items[scope]; ok {
				scoped.Disks = append(prev.Disks, scoped.Disks...)
				if prev.Warning != nil && listingIncomplete(prev.Warning.Code) {
					scoped.Warning = prev.Warning
				}
			}
			if len(scoped.Disks) > 0 && scoped.Warning != nil && scoped.Warning.Code == "NO_RESULTS_ON_PAGE" {
				scoped.Warning = nil
			}
			items[scope] = scoped
		}
		unreachables = append(unreachables, page.Unreachables...)
		if res != nil && res.Warning != nil && (page.Warning == nil || listingIncomplete(res.Warning.Code)) {
			page.Warning = res.Warning
		}
		res = page
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("listing GCP disks: %w", err)
	}

	slices.Sort(unreachables)
	res.Items = items
	res.Unreachables = slices.Compact(unreachables)
	res.NextPageToken = ""
	return res, nil
}

// listingIncomplete reports whether a disk listing warning means disks may be missing,
// which a later page must not overwrite.
func listingIncomplete(code string) bool {
	return code == "PARTIAL_SUCCESS" || code == "UNREACHABLE"
}

// GetDisks returns the GCP disks backing PVs. Useful because sometimes k8s will not clean up PVs correctly. Requires a json config in /var/configs with key region.
func (gcp *GCP) GetDisks() ([]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), env.GetDiskListingTimeout())
	defer cancel()

	res, err := gcp.getAllDisks(ctx)
	if err != nil {
		return nil, err
	}

	return json.Marshal(res)
}

func (gcp *GCP) isDiskOrphaned(disk *compute.Disk) (bool, error) {
	// Do not consider disk orphaned if it has more than 0 users
	if len(disk.Users) > 0 {
		return false, nil
	}

	// Do not consider disk orphaned if it was used within the last hour
	threshold := time.Now().Add(time.Duration(-1) * time.Hour)
	if disk.LastDetachTimestamp != "" {
		lastUsed, err := time.Parse(time.RFC3339, disk.LastDetachTimestamp)
		if err != nil {
			// This can return false since errors are checked before the bool
			return false, fmt.Errorf("error parsing time: %s", err)
		}
		if threshold.Before(lastUsed) {
			return false, nil
		}
	}
	return true, nil
}

func (gcp *GCP) GetOrphanedResources() ([]models.OrphanedResource, error) {
	ctx, cancel := context.WithTimeout(context.Background(), env.GetDiskListingTimeout())
	defer cancel()

	disks, err := gcp.getAllDisks(ctx)
	if err != nil {
		return nil, err
	}

	addresses, err := gcp.getAllAddresses()
	if err != nil {
		return nil, err
	}

	var orphanedResources []models.OrphanedResource

	for _, diskList := range disks.Items {
		if len(diskList.Disks) == 0 {
			continue
		}

		for _, disk := range diskList.Disks {
			isOrphaned, err := gcp.isDiskOrphaned(disk)
			if err != nil {
				return nil, err
			}
			if isOrphaned {
				cost, err := gcp.findCostForDisk(disk)
				if err != nil {
					return nil, err
				}

				// GCP gives us description as a string formatted as a map[string]string, so we need to
				// deconstruct it back into a map[string]string to match the OR struct
				desc := map[string]string{}
				if disk.Description != "" {
					if err := json.Unmarshal([]byte(disk.Description), &desc); err != nil {
						log.Errorf("ignoring orphaned disk %s, failed to convert disk description to map: %s", disk.Name, err)
						continue
					}
				}

				// Converts https://www.googleapis.com/compute/v1/projects/xxxxx/zones/us-central1-c to us-central1-c
				zone := path.Base(disk.Zone)
				if zone == "." {
					zone = ""
				}

				or := models.OrphanedResource{
					Kind:        "disk",
					Region:      zone,
					Description: desc,
					Size:        &disk.SizeGb,
					DiskName:    disk.Name,
					Url:         disk.SelfLink,
					MonthlyCost: cost,
				}
				orphanedResources = append(orphanedResources, or)
			}
		}
	}

	for _, addressList := range addresses.Items {
		if len(addressList.Addresses) == 0 {
			continue
		}

		for _, address := range addressList.Addresses {
			if gcp.isAddressOrphaned(address) {
				//todo: use GCP pricing
				cost := GCPHourlyPublicIPCost * timeutil.HoursPerMonth

				// Converts https://www.googleapis.com/compute/v1/projects/xxxxx/regions/us-central1 to us-central1
				region := path.Base(address.Region)
				if region == "." {
					region = ""
				}

				or := models.OrphanedResource{
					Kind:   "address",
					Region: region,
					Description: map[string]string{
						"type": address.AddressType,
					},
					Address:     address.Address,
					Url:         address.SelfLink,
					MonthlyCost: &cost,
				}
				orphanedResources = append(orphanedResources, or)
			}
		}
	}

	return orphanedResources, nil
}

func (gcp *GCP) findCostForDisk(disk *compute.Disk) (*float64, error) {
	diskType := path.Base(disk.Type)
	region := gcpDiskRegion(disk)
	dt, known := gcpDiskTypeFor(diskType)

	gcp.DownloadPricingDataLock.RLock()
	defer gcp.DownloadPricingDataLock.RUnlock()

	// An orphaned disk still owes its provisioned performance.
	monthlyPerformance := 0.0
	if known {
		performance := diskperf.Performance{
			IOPS:            float64(disk.ProvisionedIops),
			ThroughputMiBps: float64(disk.ProvisionedThroughput),
		}
		monthlyPerformance = gcp.performanceHourlyCost(region, dt, disk.Name, performance) * timeutil.HoursPerMonth

		key := region + "," + dt.keyToken
		if disk.Region != "" && dt.hasRegional {
			key += regionalDiskKeySuffix
		}
		if hourlyPrice, ok := gcp.pricedRate(key); ok {
			cost := hourlyPrice*timeutil.HoursPerMonth*float64(disk.SizeGb) + monthlyPerformance
			return &cost, nil
		}
	}

	price := GCPMonthlyBasicDiskCost
	if strings.Contains(diskType, "ssd") {
		price = GCPMonthlySSDDiskCost
	}
	if strings.Contains(diskType, "gp2") {
		price = GCPMonthlyGP2DiskCost
	}
	cost := price*float64(disk.SizeGb) + monthlyPerformance
	return &cost, nil
}

// gcpDiskRegion resolves the region a disk is billed in; a zonal disk reports only its zone.
func gcpDiskRegion(disk *compute.Disk) string {
	if disk.Region != "" {
		return path.Base(disk.Region)
	}
	return zoneRegion(path.Base(disk.Zone))
}

func zoneRegion(zone string) string {
	if i := strings.LastIndex(zone, "-"); i > 0 {
		return zone[:i]
	}
	return zone
}

// GCPPricing represents GCP pricing data for a SKU
type GCPPricing struct {
	Name                string           `json:"name"`
	SKUID               string           `json:"skuId"`
	Description         string           `json:"description"`
	Category            *GCPResourceInfo `json:"category"`
	ServiceRegions      []string         `json:"serviceRegions"`
	PricingInfo         []*PricingInfo   `json:"pricingInfo"`
	ServiceProviderName string           `json:"serviceProviderName"`
	Node                *models.Node     `json:"node"`
	PV                  *models.PV       `json:"pv"`
}

// PricingInfo contains metadata about a cost.
type PricingInfo struct {
	Summary                string             `json:"summary"`
	PricingExpression      *PricingExpression `json:"pricingExpression"`
	CurrencyConversionRate float64            `json:"currencyConversionRate"`
	EffectiveTime          string             `json:""`
}

// PricingExpression contains metadata about a cost.
type PricingExpression struct {
	UsageUnit                string         `json:"usageUnit"`
	UsageUnitDescription     string         `json:"usageUnitDescription"`
	BaseUnit                 string         `json:"baseUnit"`
	BaseUnitConversionFactor int64          `json:"-"`
	DisplayQuantity          int            `json:"displayQuantity"`
	TieredRates              []*TieredRates `json:"tieredRates"`
}

// TieredRates contain data about variable pricing.
type TieredRates struct {
	StartUsageAmount int            `json:"startUsageAmount"`
	UnitPrice        *UnitPriceInfo `json:"unitPrice"`
}

// UnitPriceInfo contains data about the actual price being charged.
type UnitPriceInfo struct {
	CurrencyCode string  `json:"currencyCode"`
	Units        string  `json:"units"`
	Nanos        float64 `json:"nanos"`
}

// GCPResourceInfo contains metadata about the node.
type GCPResourceInfo struct {
	ServiceDisplayName string `json:"serviceDisplayName"`
	ResourceFamily     string `json:"resourceFamily"`
	ResourceGroup      string `json:"resourceGroup"`
	UsageType          string `json:"usageType"`
}

func (gcp *GCP) parsePage(r io.Reader, inputKeys map[string]models.Key, pvKeys map[string]models.PVKey) (map[string]*GCPPricing, string, error) {
	gcpPricingList := make(map[string]*GCPPricing)
	var nextPageToken string
	dec := json.NewDecoder(r)
	for {
		t, err := dec.Token()
		if err == io.EOF {
			break
		} else if err != nil {
			return nil, "", fmt.Errorf("error parsing GCP pricing page: %s", err)
		}
		if t == "error" {
			errReader := dec.Buffered()
			buf := new(strings.Builder)
			_, err = io.Copy(buf, errReader)
			if err != nil {
				return nil, "", fmt.Errorf("error respnse: could not be read %s", err)
			}

			return nil, "", fmt.Errorf("error respnse: %s", buf.String())
		}
		if t == "skus" {
			_, err := dec.Token() // consumes [
			if err != nil {
				return nil, "", err
			}
			for dec.More() {

				product := &GCPPricing{}
				err := dec.Decode(&product)
				if err != nil {
					return nil, "", err
				}

				usageType := strings.ToLower(product.Category.UsageType)
				instanceType := strings.ToLower(product.Category.ResourceGroup)

				// Persistent disk capacity SKUs (all disk types, zonal and regional).
				if product.Category != nil && product.Category.ResourceFamily == "Storage" {
					if keyToken, ok := diskKeyTokenFromSKU(product.Description); ok {
						hourlyPrice, ok := skuHourlyPricePerGiB(product)
						if !ok {
							continue
						}
						for _, region := range product.ServiceRegions {
							candidateKey := region + "," + keyToken
							if _, ok := pvKeys[candidateKey]; ok {
								product.PV = &models.PV{
									Cost: strconv.FormatFloat(hourlyPrice, 'f', -1, 64),
								}
								gcpPricingList[candidateKey] = product
							}
						}
						continue
					}
					if perfKeySuffix, keyToken, ok := diskPerformanceKeyFromSKU(product.Description); ok {
						hourlyPrice, ok := skuHourlyPricePerUnit(product, performanceUsageUnit)
						if !ok {
							continue
						}
						for _, region := range product.ServiceRegions {
							if _, ok := pvKeys[region+","+keyToken]; ok {
								product.PV = &models.PV{
									Cost: strconv.FormatFloat(hourlyPrice, 'f', -1, 64),
								}
								gcpPricingList[region+","+keyToken+perfKeySuffix] = product
							}
						}
						continue
					}
				}

				if (instanceType == "ram" || instanceType == "cpu") && strings.Contains(strings.ToUpper(product.Description), "CUSTOM") {
					instanceType = "custom"
				}

				if (instanceType == "ram" || instanceType == "cpu") && strings.Contains(strings.ToUpper(product.Description), "N2") && !strings.Contains(strings.ToUpper(product.Description), "PREMIUM") {
					if (instanceType == "ram" || instanceType == "cpu") && strings.Contains(strings.ToUpper(product.Description), "N2D AMD") {
						instanceType = "n2dstandard"
					} else {
						instanceType = "n2standard"
					}
				}

				if (instanceType == "ram" || instanceType == "cpu") && strings.Contains(strings.ToUpper(product.Description), "N4 INSTANCE") {
					instanceType = "n4standard"
				}

				if (instanceType == "ram" || instanceType == "cpu") && strings.Contains(strings.ToUpper(product.Description), "C4 INSTANCE") {
					instanceType = "c4standard"
				}

				if (instanceType == "ram" || instanceType == "cpu") && strings.Contains(strings.ToUpper(product.Description), "A2 INSTANCE") {
					instanceType = "a2"
				}

				if (instanceType == "ram" || instanceType == "cpu") && strings.Contains(strings.ToUpper(product.Description), "COMPUTE OPTIMIZED") {
					instanceType = "c2standard"
				}

				if (instanceType == "ram" || instanceType == "cpu") && strings.Contains(strings.ToUpper(product.Description), "E2 INSTANCE") {
					instanceType = "e2"
				}
				partialCPUMap := make(map[string]float64)
				partialCPUMap["e2micro"] = 0.25
				partialCPUMap["e2small"] = 0.5
				partialCPUMap["e2medium"] = 1

				if (instanceType == "ram" || instanceType == "cpu") && strings.Contains(strings.ToUpper(product.Description), "T2D AMD") {
					instanceType = "t2dstandard"
				}
				if (instanceType == "ram" || instanceType == "cpu") && strings.Contains(strings.ToUpper(product.Description), "T2A ARM") {
					instanceType = "t2astandard"
				}

				gpuType := NormalizeGPULabel(product.Description)
				if gpuType != "" {
					log.Debugf("GCP Billing API: normalized GPU type: %q", gpuType)
				}

				candidateKeys := []string{}
				if gcp.ValidPricingKeys == nil {
					gcp.ValidPricingKeys = make(map[string]bool)
				}

				for _, region := range product.ServiceRegions {
					switch instanceType {
					case "e2":
						candidateKeys = append(candidateKeys, region+","+"e2micro"+","+usageType)
						candidateKeys = append(candidateKeys, region+","+"e2small"+","+usageType)
						candidateKeys = append(candidateKeys, region+","+"e2medium"+","+usageType)
						candidateKeys = append(candidateKeys, region+","+"e2standard"+","+usageType)
						candidateKeys = append(candidateKeys, region+","+"e2custom"+","+usageType)
					case "a2":
						candidateKeys = append(candidateKeys, region+","+"a2highgpu"+","+usageType)
						candidateKeys = append(candidateKeys, region+","+"a2megagpu"+","+usageType)
						candidateKeys = append(candidateKeys, region+","+"a2ultragpu"+","+usageType)
					default:
						candidateKey := region + "," + instanceType + "," + usageType
						candidateKeys = append(candidateKeys, candidateKey)
					}
				}

				for _, candidateKey := range candidateKeys {
					instanceType = strings.Split(candidateKey, ",")[1] // we may have overridden this while generating candidate keys
					region := strings.Split(candidateKey, ",")[0]
					candidateKeyGPU := candidateKey + ",gpu"
					gcp.ValidPricingKeys[candidateKey] = true
					gcp.ValidPricingKeys[candidateKeyGPU] = true
					if gpuType != "" {
						lastRateIndex := len(product.PricingInfo[0].PricingExpression.TieredRates) - 1
						var nanos float64
						var unitsBaseCurrency int
						if lastRateIndex > -1 && len(product.PricingInfo) > 0 {
							nanos = product.PricingInfo[0].PricingExpression.TieredRates[lastRateIndex].UnitPrice.Nanos
							unitsBaseCurrency, err = strconv.Atoi(product.PricingInfo[0].PricingExpression.TieredRates[lastRateIndex].UnitPrice.Units)
							if err != nil {
								return nil, "", fmt.Errorf("error parsing base unit price for gpu: %w", err)
							}
						} else {
							continue
						}

						// as per https://cloud.google.com/billing/v1/how-tos/catalog-api
						// the hourly price is the whole currency price + the fractional currency price
						hourlyPrice := (nanos * math.Pow10(-9)) + float64(unitsBaseCurrency)

						// GPUs with an hourly price of 0 are reserved versions of GPUs
						// (E.g., SKU "2013-37B4-22EA")
						// and are excluded from cost computations
						if hourlyPrice == 0 {
							log.Debugf("GCP Billing API: excluding reserved GPU SKU #%s", product.SKUID)
							continue
						}

						for k, key := range inputKeys {
							if key.GPUType() == gpuType+","+usageType {
								if region == strings.Split(k, ",")[0] {
									matchedKey := key.Features()
									log.Debugf("GCP Billing API: matched GPU to node: %s: %s", matchedKey, product.Description)
									if pl, ok := gcpPricingList[matchedKey]; ok {
										pl.Node.GPUName = gpuType
										pl.Node.GPUCost = strconv.FormatFloat(hourlyPrice, 'f', -1, 64)
										pl.Node.GPU = "1"
									} else {
										product.Node = &models.Node{
											GPUName: gpuType,
											GPUCost: strconv.FormatFloat(hourlyPrice, 'f', -1, 64),
											GPU:     "1",
										}
										gcpPricingList[matchedKey] = product
									}
								}
							}
						}
					} else {
						_, ok := inputKeys[candidateKey]
						_, ok2 := inputKeys[candidateKeyGPU]
						if ok || ok2 {
							var nanos float64
							var unitsBaseCurrency int
							if len(product.PricingInfo) > 0 {
								lastRateIndex := len(product.PricingInfo[0].PricingExpression.TieredRates) - 1
								if lastRateIndex >= 0 {
									nanos = product.PricingInfo[0].PricingExpression.TieredRates[lastRateIndex].UnitPrice.Nanos
									unitsBaseCurrency, err = strconv.Atoi(product.PricingInfo[0].PricingExpression.TieredRates[lastRateIndex].UnitPrice.Units)
									if err != nil {
										return nil, "", fmt.Errorf("error parsing base unit price for instance: %w", err)
									}
								} else {
									continue
								}
							} else {
								continue
							}

							// as per https://cloud.google.com/billing/v1/how-tos/catalog-api
							// the hourly price is the whole currency price + the fractional currency price
							hourlyPrice := (nanos * math.Pow10(-9)) + float64(unitsBaseCurrency)

							if hourlyPrice == 0 {
								continue
							} else if strings.Contains(strings.ToUpper(product.Description), "RAM") {
								if instanceType == "custom" {
									log.Debugf("GCP Billing API: RAM custom sku '%s'", product.Name)
								}
								if _, ok := gcpPricingList[candidateKey]; ok {
									log.Debugf("GCP Billing API: key '%s': RAM price: %f", candidateKey, hourlyPrice)
									gcpPricingList[candidateKey].Node.RAMCost = strconv.FormatFloat(hourlyPrice, 'f', -1, 64)
								} else {
									log.Debugf("GCP Billing API: key '%s': RAM price: %f", candidateKey, hourlyPrice)
									pricing := &GCPPricing{}
									pricing.Node = &models.Node{
										RAMCost: strconv.FormatFloat(hourlyPrice, 'f', -1, 64),
									}
									partialCPU, pcok := partialCPUMap[instanceType]
									if pcok {
										pricing.Node.VCPU = fmt.Sprintf("%f", partialCPU)
									}
									pricing.Node.UsageType = usageType
									gcpPricingList[candidateKey] = pricing
								}
								if _, ok := gcpPricingList[candidateKeyGPU]; ok {
									log.Debugf("GCP Billing API: key '%s': RAM price: %f", candidateKeyGPU, hourlyPrice)
									gcpPricingList[candidateKeyGPU].Node.RAMCost = strconv.FormatFloat(hourlyPrice, 'f', -1, 64)
								} else {
									log.Debugf("GCP Billing API: key '%s': RAM price: %f", candidateKeyGPU, hourlyPrice)
									pricing := &GCPPricing{}
									pricing.Node = &models.Node{
										RAMCost: strconv.FormatFloat(hourlyPrice, 'f', -1, 64),
									}
									partialCPU, pcok := partialCPUMap[instanceType]
									if pcok {
										pricing.Node.VCPU = fmt.Sprintf("%f", partialCPU)
									}
									pricing.Node.UsageType = usageType
									gcpPricingList[candidateKeyGPU] = pricing
								}
							} else {
								if _, ok := gcpPricingList[candidateKey]; ok {
									log.Debugf("GCP Billing API: key '%s': CPU price: %f", candidateKey, hourlyPrice)
									gcpPricingList[candidateKey].Node.VCPUCost = strconv.FormatFloat(hourlyPrice, 'f', -1, 64)
								} else {
									log.Debugf("GCP Billing API: key '%s': CPU price: %f", candidateKey, hourlyPrice)
									pricing := &GCPPricing{}
									pricing.Node = &models.Node{
										VCPUCost: strconv.FormatFloat(hourlyPrice, 'f', -1, 64),
									}
									partialCPU, pcok := partialCPUMap[instanceType]
									if pcok {
										pricing.Node.VCPU = fmt.Sprintf("%f", partialCPU)
									}
									pricing.Node.UsageType = usageType
									gcpPricingList[candidateKey] = pricing
								}
								if _, ok := gcpPricingList[candidateKeyGPU]; ok {
									log.Debugf("GCP Billing API: key '%s': CPU price: %f", candidateKeyGPU, hourlyPrice)
									gcpPricingList[candidateKeyGPU].Node.VCPUCost = strconv.FormatFloat(hourlyPrice, 'f', -1, 64)
								} else {
									log.Debugf("GCP Billing API: key '%s': CPU price: %f", candidateKeyGPU, hourlyPrice)
									pricing := &GCPPricing{}
									pricing.Node = &models.Node{
										VCPUCost: strconv.FormatFloat(hourlyPrice, 'f', -1, 64),
									}
									partialCPU, pcok := partialCPUMap[instanceType]
									if pcok {
										pricing.Node.VCPU = fmt.Sprintf("%f", partialCPU)
									}
									pricing.Node.UsageType = usageType
									gcpPricingList[candidateKeyGPU] = pricing
								}
							}
						}
					}
				}
			}
		}
		if t == "nextPageToken" {
			pageToken, err := dec.Token()
			if err != nil {
				log.Errorf("Error parsing nextpage token: %s", err)
				return nil, "", err
			}
			if pageToken.(string) != "" {
				nextPageToken = pageToken.(string)
			} else {
				nextPageToken = "done"
			}
		}
	}
	return gcpPricingList, nextPageToken, nil
}

func (gcp *GCP) buildBillingAPIURL(apiKey, currencyCode string) *url.URL {
	url, err := url.Parse(BillingAPIURL)
	if err != nil {
		panic("BillingAPIURL must be a valid URL")
	}

	query := url.Query()
	query.Add("currencyCode", currencyCode)

	if apiKey != "" {
		query.Add("key", apiKey)
	}

	url.RawQuery = query.Encode()

	return url
}

func (gcp *GCP) getBillingAPIClientAndURL(apiKey, currencyCode string) (*http.Client, string, error) {
	url := gcp.buildBillingAPIURL(apiKey, currencyCode)

	if apiKey != "" {
		// Shared client carries a request timeout so a hung billing endpoint
		// can't block the pricing refresh.
		return httputil.BoundedClient(), url.String(), nil
	}

	googleHttpClient, err := google.DefaultClient(context.TODO(), GCPCloudOAuthScope)
	if err != nil {
		log.Errorf("GCP Billing API: Workload Identity detected but failed to create authenticated client: %v", err)
		return nil, "", err
	}
	// google.DefaultClient has no timeout by default; bound it to match the keyed path.
	googleHttpClient.Timeout = httputil.PricingTimeout

	return googleHttpClient, url.String(), nil
}

// fetchAndParsePage fetches a single GCP Billing API page, validates the HTTP
// status code, and parses the body. The response body is always closed before
// returning, so paginating the full catalog no longer leaks a connection per
// page.
func (gcp *GCP) fetchAndParsePage(client *http.Client, reqURL string, inputKeys map[string]models.Key, pvKeys map[string]models.PVKey) (map[string]*GCPPricing, string, error) {
	resp, err := client.Get(reqURL)
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, "", fmt.Errorf("GCP Billing API responded with error status code %d", resp.StatusCode)
	}

	return gcp.parsePage(resp.Body, inputKeys, pvKeys)
}

func (gcp *GCP) parsePages(inputKeys map[string]models.Key, pvKeys map[string]models.PVKey) (map[string]*GCPPricing, error) {
	c, err := gcp.GetConfig()
	if err != nil {
		return nil, err
	}

	httpClient, url, err := gcp.getBillingAPIClientAndURL(gcp.APIKey, c.CurrencyCode)
	if err != nil {
		return nil, err
	}

	return gcp.parsePagesWithClient(httpClient, url, inputKeys, pvKeys)
}

// parsePagesWithClient pages through the billing API at url using httpClient,
// parsing each page of SKUs and merging the results.
func (gcp *GCP) parsePagesWithClient(httpClient *http.Client, url string, inputKeys map[string]models.Key, pvKeys map[string]models.PVKey) (map[string]*GCPPricing, error) {
	var pages []map[string]*GCPPricing

	var parsePagesHelper func(string) error
	parsePagesHelper = func(pageToken string) error {
		if pageToken == "done" {
			return nil
		}
		// Build the URL per request; appending to the shared url would accumulate
		// pageToken params across pages.
		reqURL := url
		if pageToken != "" {
			reqURL = url + "&pageToken=" + pageToken
		}
		page, token, err := gcp.fetchAndParsePage(httpClient, reqURL, inputKeys, pvKeys)
		if err != nil {
			return err
		}
		pages = append(pages, page)
		return parsePagesHelper(token)
	}
	err := parsePagesHelper("")
	if err != nil {
		return nil, err
	}
	returnPages := make(map[string]*GCPPricing)
	for _, page := range pages {
		for k, v := range page {
			if val, ok := returnPages[k]; ok { //keys may need to be merged
				if val.Node != nil {
					if val.Node.VCPUCost == "" {
						val.Node.VCPUCost = v.Node.VCPUCost
					}
					if val.Node.RAMCost == "" {
						val.Node.RAMCost = v.Node.RAMCost
					}
					if val.Node.GPUCost == "" {
						val.Node.GPUCost = v.Node.GPUCost
						val.Node.GPU = v.Node.GPU
						val.Node.GPUName = v.Node.GPUName
					}
				}
				if val.PV != nil {
					if val.PV.Cost == "" {
						val.PV.Cost = v.PV.Cost
					}
				}
			} else {
				returnPages[k] = v
			}
		}
	}

	log.Debugf("ALL PAGES: %+v", returnPages)
	for k, v := range returnPages {
		if v.Node != nil {
			log.Debugf("Returned Page: %s : %+v", k, v.Node)
		}
		if v.PV != nil {
			log.Debugf("Returned Page: %s : %+v", k, v.PV)
		}
	}
	return returnPages, err
}

// DownloadPricingData fetches data from the GCP Pricing API. Requires a key-- a kubecost key is provided for quickstart, but should be replaced by a users.
func (gcp *GCP) DownloadPricingData() error {
	if err := gcp.downloadPricingData(); err != nil {
		return err
	}
	// Outside the pricing lock, so a slow Compute API doesn't block pricing reads.
	gcp.diskPerformance().Refresh(context.Background())
	return nil
}

func (gcp *GCP) downloadPricingData() error {
	gcp.DownloadPricingDataLock.Lock()
	defer gcp.DownloadPricingDataLock.Unlock()
	c, err := gcp.Config.GetCustomPricingData()
	if err != nil {
		log.Errorf("Error downloading default pricing data: %s", err.Error())
		return err
	}
	gcp.loadGCPAuthSecret()

	gcp.BaseCPUPrice = c.CPU
	gcp.ProjectID = c.ProjectID
	gcp.BillingDataDataset = c.BillingDataDataset

	nodeList := gcp.Clientset.GetAllNodes()
	inputkeys := make(map[string]models.Key)

	defaultRegion := "" // Sometimes, PVs may be missing the region label. In that case assume that they are in the same region as the nodes
	nodeRegions := make(map[string]struct{})
	for _, n := range nodeList {
		labels := n.Labels
		if _, ok := labels["cloud.google.com/gke-nodepool"]; ok { // The node is part of a GKE nodepool, so you're paying a cluster management cost
			gcp.clusterManagementPrice = 0.10
			gcp.clusterProvisioner = "GKE"
		}
		r, _ := util.GetRegion(labels)
		if r != "" {
			defaultRegion = r
			nodeRegions[r] = struct{}{}
		}
		key := gcp.GetKey(labels, n)
		inputkeys[key.Features()] = key
	}

	pvkeys := gcp.pvPricingKeys(nodeRegions, defaultRegion)

	reserved, err := gcp.getReservedInstances()
	if err != nil {
		log.DedupedWarningf(1, "Failed to lookup reserved instance data: %s", err.Error())
	} else {
		gcp.ReservedInstances = reserved

		if zerolog.GlobalLevel() <= zerolog.DebugLevel {
			log.Debugf("Found %d reserved instances", len(reserved))
			for _, r := range reserved {
				log.Debugf("%s", r)
			}
		}
	}

	pages, err := gcp.parsePages(inputkeys, pvkeys)

	if err != nil {
		return err
	}
	gcp.Pricing = pages
	return nil
}

func (gcp *GCP) GpuPricing(nodeLabels map[string]string) (string, error) {
	return "", nil
}

func (gcp *GCP) PVPricing(pvk models.PVKey) (*models.PV, error) {
	gcp.DownloadPricingDataLock.RLock()
	defer gcp.DownloadPricingDataLock.RUnlock()
	capacity := &models.PV{}
	if pricing, ok := gcp.Pricing[pvk.Features()]; ok && pricing.PV != nil {
		capacity = pricing.PV
	} else {
		log.Debugf("Persistent Volume pricing not found for %s: %s", pvk.GetStorageClass(), pvk.Features())
	}

	key, ok := pvk.(*pvKey)
	if !ok {
		return capacity, nil
	}
	performanceCost := gcp.provisionedPerformanceHourlyCost(key)
	if performanceCost == 0 {
		return capacity, nil
	}

	rate := capacity.Cost
	if rate == "" {
		// GetPVCost would replace an empty price with the configured default and drop
		// the performance charge, so it is added to that default here.
		cfg, err := gcp.GetConfig()
		if err != nil {
			return capacity, nil
		}
		rate = cfg.Storage
	}
	capacityRate, err := strconv.ParseFloat(rate, 64)
	if err != nil {
		log.DedupedWarningf(5, "GCP: capacity price %q for %s is unparseable, reporting it without provisioned performance: %s", rate, pvk.Features(), err)
		return capacity, nil
	}

	amortized := *capacity
	amortized.Cost = strconv.FormatFloat(diskperf.AmortizedHourlyRate(capacityRate, performanceCost, key.SizeGiB), 'f', -1, 64)
	return &amortized, nil
}

// provisionedPerformanceHourlyCost returns the hourly cost of the IOPS and throughput a
// PV's disk provisions, read from the live disk when the Compute API lists it and from
// its StorageClass otherwise.
func (gcp *GCP) provisionedPerformanceHourlyCost(key *pvKey) float64 {
	dt, ok := gcpDiskTypeFor(key.StorageClassParameters["type"])
	if !ok || !dt.provisionsPerformance() || key.SizeGiB <= 0 {
		return 0
	}

	performance := parseProvisionedPerformance(key.StorageClassParameters, "storage class "+key.StorageClass)
	if key.diskID == "" {
		log.DedupedWarningf(5, "GCP: disk %s has no zone or region in its volume source, so its provisioned performance falls back to storage class parameters", key.ProviderID)
	} else if live, known, covered := gcp.diskPerformance().Lookup(key.diskID); known {
		performance = live
	} else if covered {
		log.DedupedWarningf(5, "GCP: disk %s is absent from the Compute API listing, so its provisioned performance falls back to storage class parameters", key.ProviderID)
	}

	if performance.IsZero() {
		log.DedupedWarningf(5, "GCP: %s is a %s disk, which always provisions performance, but none was found for it; its cost may exclude the provisioned IOPS and throughput charges",
			key.ProviderID, dt.storageClassType)
		return 0
	}
	return gcp.performanceHourlyCost(key.region(), dt, key.ProviderID, performance)
}

// performanceHourlyCost prices the IOPS and throughput a disk provisions above its type's
// baseline. The caller holds the pricing read lock.
func (gcp *GCP) performanceHourlyCost(region string, dt gcpDiskType, diskName string, performance diskperf.Performance) float64 {
	billable := performance.Billable(dt.baseline)
	cost := 0.0
	for _, charge := range []struct {
		suffix string
		units  float64
	}{
		{iopsDiskKeySuffix, billable.IOPS},
		{throughputDiskKeySuffix, billable.ThroughputMiBps},
	} {
		if charge.units == 0 {
			continue
		}
		pricingKey := region + "," + dt.keyToken + charge.suffix
		rate, ok := gcp.pricedRate(pricingKey)
		if !ok {
			log.DedupedWarningf(5, "GCP: no SKU found for pricing key %s (disk %s); its cost excludes that charge", pricingKey, diskName)
			continue
		}
		cost += rate * charge.units
	}
	return cost
}

// pricedRate returns the hourly rate stored under a disk pricing key. The caller holds
// the pricing read lock.
func (gcp *GCP) pricedRate(pricingKey string) (float64, bool) {
	pricing, ok := gcp.Pricing[pricingKey]
	if !ok || pricing.PV == nil {
		return 0, false
	}
	rate, err := strconv.ParseFloat(pricing.PV.Cost, 64)
	if err != nil {
		log.DedupedWarningf(5, "GCP: price %q for %s is unparseable: %s", pricing.PV.Cost, pricingKey, err)
		return 0, false
	}
	return rate, true
}

const (
	provisionedIOPSParam       = "provisioned-iops-on-create"
	provisionedThroughputParam = "provisioned-throughput-on-create"
)

// parseProvisionedPerformance reads the GCE PD CSI driver's provisioned performance
// parameters. Throughput is a quantity in bytes per second, e.g. "2400Mi".
func parseProvisionedPerformance(parameters map[string]string, source string) diskperf.Performance {
	var performance diskperf.Performance
	if raw, ok := parameters[provisionedIOPSParam]; ok {
		if iops, err := strconv.ParseFloat(raw, 64); err == nil {
			performance.IOPS = iops
		} else {
			log.DedupedWarningf(5, "GCP: %s has an unparseable %s %q: %s", source, provisionedIOPSParam, raw, err)
		}
	}
	if raw, ok := parameters[provisionedThroughputParam]; ok {
		if quantity, err := resource.ParseQuantity(raw); err == nil {
			performance.ThroughputMiBps = float64(quantity.Value()) / bytesPerMiB
		} else {
			log.DedupedWarningf(5, "GCP: %s has an unparseable %s %q: %s", source, provisionedThroughputParam, raw, err)
		}
	}
	return performance
}

func (gcp *GCP) diskPerformance() *diskperf.Snapshot[diskperf.Performance] {
	gcp.diskPerfOnce.Do(func() {
		gcp.diskPerfSnapshot = diskperf.NewSnapshot(
			"GCP",
			gcp.clusterDiskIDs,
			gcp.readDiskPerformance,
			env.GetDiskPerformanceRefreshInterval(),
			env.GetDiskListingTimeout(),
		)
	})
	return gcp.diskPerfSnapshot
}

func (gcp *GCP) clusterDiskIDs() []string {
	if gcp.Clientset == nil {
		return nil
	}
	seen := map[string]bool{}
	ids := []string{}
	for _, pv := range gcp.Clientset.GetAllPersistentVolumes() {
		id := diskID(pv)
		if id == "" || seen[id] {
			continue
		}
		seen[id] = true
		ids = append(ids, id)
	}
	return ids
}

// diskFilterBatch bounds the number of names in one Compute API filter.
const diskFilterBatch = 50

// diskNameFilter matches any of names: eq takes an RE2 expression that must match the
// whole field, where = compares literally.
func diskNameFilter(names []string) string {
	quoted := make([]string, 0, len(names))
	for _, name := range names {
		quoted = append(quoted, regexp.QuoteMeta(name))
	}
	return `name eq "(` + strings.Join(quoted, "|") + `)"`
}

// readDiskPerformance reads the provisioned performance of the disks with the given
// IDs (see diskID). It needs compute.disks.list, which GetDisks already uses. A listing
// that may be incomplete fails the read rather than reporting its disks as gone.
func (gcp *GCP) readDiskPerformance(ctx context.Context, ids []string) (map[string]diskperf.Performance, error) {
	projID, err := gcp.MetadataClient.ProjectIDWithContext(ctx)
	if err != nil {
		return nil, err
	}
	projectPrefix := "projects/" + projID + "/"

	requested := make(map[string]bool, len(ids))
	seen := map[string]bool{}
	names := make([]string, 0, len(ids))
	for _, id := range ids {
		// Only the cluster's project is listed, so a disk in another project could only
		// match a same-named disk that isn't it.
		if strings.HasPrefix(id, "projects/") && !strings.HasPrefix(id, projectPrefix) {
			log.DedupedWarningf(5, "GCP: disk %s is not in the cluster's project %s, so its provisioned performance falls back to storage class parameters", id, projID)
			continue
		}
		requested[id] = true
		name := id[strings.LastIndex(id, "/")+1:]
		if !seen[name] {
			seen[name] = true
			names = append(names, name)
		}
	}

	performance := make(map[string]diskperf.Performance, len(ids))
	for start := 0; start < len(names); start += diskFilterBatch {
		disks, err := gcp.listDisks(ctx, diskNameFilter(names[start:min(start+diskFilterBatch, len(names))]))
		if err != nil {
			return nil, err
		}
		if len(disks.Unreachables) > 0 {
			return nil, fmt.Errorf("listing disks could not reach %s", strings.Join(disks.Unreachables, ", "))
		}
		if disks.Warning != nil && listingIncomplete(disks.Warning.Code) {
			return nil, fmt.Errorf("listing disks warned %s: %s", disks.Warning.Code, disks.Warning.Message)
		}
		for scope, scoped := range disks.Items {
			if scoped.Warning != nil && listingIncomplete(scoped.Warning.Code) {
				return nil, fmt.Errorf("listing disks in %s warned %s: %s", scope, scoped.Warning.Code, scoped.Warning.Message)
			}
			for _, disk := range scoped.Disks {
				// The filter matches names, so same-named disks elsewhere are listed too.
				// In-tree IDs carry no project; CSI IDs carry the cluster's.
				for _, id := range []string{scope + "/" + disk.Name, projectPrefix + scope + "/" + disk.Name} {
					if requested[id] {
						performance[id] = diskperf.Performance{
							IOPS:            float64(disk.ProvisionedIops),
							ThroughputMiBps: float64(disk.ProvisionedThroughput),
						}
					}
				}
			}
		}
	}
	return performance, nil
}

var gcpDiskHandleRegex = regexp.MustCompile(`(projects/[^/]+/)((?:zones|regions)/[^/]+)/disks/([^/]+)$`)

// diskID is a disk's name qualified by the zone or region the Compute API lists it
// under, since names are only unique within one, and for a CSI volume by its project.
// Empty when the PV doesn't say which zone or region.
func diskID(pv *clustercache.PersistentVolume) string {
	if pv.Spec.CSI != nil {
		if match := gcpDiskHandleRegex.FindStringSubmatch(pv.Spec.CSI.VolumeHandle); match != nil {
			return match[1] + match[2] + "/" + match[3]
		}
		return ""
	}
	if pv.Spec.GCEPersistentDisk != nil {
		// A regional in-tree disk is labelled with both of its zones joined by "__".
		if zone, ok := util.GetZone(pv.Labels); ok && zone != "" && !strings.Contains(zone, "__") {
			return "zones/" + zone + "/" + pv.Spec.GCEPersistentDisk.PDName
		}
	}
	return ""
}

// diskIDRegion is the region of a diskID's zone or region, or "" when it has neither.
func diskIDRegion(id string) string {
	if strings.HasPrefix(id, "projects/") {
		_, id, _ = strings.Cut(strings.TrimPrefix(id, "projects/"), "/")
	}
	scope, rest, _ := strings.Cut(id, "/")
	location, _, _ := strings.Cut(rest, "/")
	switch scope {
	case "regions":
		return location
	case "zones":
		return zoneRegion(location)
	}
	return ""
}

// Stubbed NetworkPricing for GCP. Pull directly from gcp.json for now
func (gcp *GCP) NetworkPricing() (*models.Network, error) {
	cpricing, err := gcp.Config.GetCustomPricingData()
	if err != nil {
		return nil, err
	}
	znec, err := strconv.ParseFloat(cpricing.ZoneNetworkEgress, 64)
	if err != nil {
		return nil, err
	}
	rnec, err := strconv.ParseFloat(cpricing.RegionNetworkEgress, 64)
	if err != nil {
		return nil, err
	}
	inec, err := strconv.ParseFloat(cpricing.InternetNetworkEgress, 64)
	if err != nil {
		return nil, err
	}
	nge, err := strconv.ParseFloat(cpricing.NatGatewayEgress, 64)
	if err != nil {
		return nil, err
	}
	ngi, err := strconv.ParseFloat(cpricing.NatGatewayIngress, 64)
	if err != nil {
		return nil, err
	}

	return &models.Network{
		ZoneNetworkEgressCost:     znec,
		RegionNetworkEgressCost:   rnec,
		InternetNetworkEgressCost: inec,
		NatGatewayEgressCost:      nge,
		NatGatewayIngressCost:     ngi,
	}, nil
}

func (gcp *GCP) LoadBalancerPricing() (*models.LoadBalancer, error) {
	fffrc := 0.025
	afrc := 0.010
	lbidc := 0.008

	numForwardingRules := 1.0
	dataIngressGB := 0.0

	var totalCost float64
	if numForwardingRules < 5 {
		totalCost = fffrc*numForwardingRules + lbidc*dataIngressGB
	} else {
		totalCost = fffrc*5 + afrc*(numForwardingRules-5) + lbidc*dataIngressGB
	}
	return &models.LoadBalancer{
		Cost: totalCost,
	}, nil
}

const (
	GCPReservedInstanceResourceTypeRAM string = "MEMORY"
	GCPReservedInstanceResourceTypeCPU string = "VCPU"
	GCPReservedInstanceStatusActive    string = "ACTIVE"
	GCPReservedInstancePlanOneYear     string = "TWELVE_MONTH"
	GCPReservedInstancePlanThreeYear   string = "THIRTY_SIX_MONTH"
)

type GCPReservedInstancePlan struct {
	Name    string
	CPUCost float64
	RAMCost float64
}

type GCPReservedInstance struct {
	ReservedRAM int64
	ReservedCPU int64
	Plan        *GCPReservedInstancePlan
	StartDate   time.Time
	EndDate     time.Time
	Region      string
}

func (r *GCPReservedInstance) String() string {
	return fmt.Sprintf("[CPU: %d, RAM: %d, Region: %s, Start: %s, End: %s]", r.ReservedCPU, r.ReservedRAM, r.Region, r.StartDate.String(), r.EndDate.String())
}

type GCPReservedCounter struct {
	RemainingCPU int64
	RemainingRAM int64
	Instance     *GCPReservedInstance
}

func newReservedCounter(instance *GCPReservedInstance) *GCPReservedCounter {
	return &GCPReservedCounter{
		RemainingCPU: instance.ReservedCPU,
		RemainingRAM: instance.ReservedRAM,
		Instance:     instance,
	}
}

// Two available Reservation plans for GCP, 1-year and 3-year
var gcpReservedInstancePlans map[string]*GCPReservedInstancePlan = map[string]*GCPReservedInstancePlan{
	GCPReservedInstancePlanOneYear: {
		Name:    GCPReservedInstancePlanOneYear,
		CPUCost: 0.019915,
		RAMCost: 0.002669,
	},
	GCPReservedInstancePlanThreeYear: {
		Name:    GCPReservedInstancePlanThreeYear,
		CPUCost: 0.014225,
		RAMCost: 0.001907,
	},
}

func (gcp *GCP) ApplyReservedInstancePricing(nodes map[string]*models.Node) {
	numReserved := len(gcp.ReservedInstances)

	// Early return if no reserved instance data loaded
	if numReserved == 0 {
		log.Debug("[Reserved] No Reserved Instances")
		return
	}

	now := time.Now()

	counters := make(map[string][]*GCPReservedCounter)
	for _, r := range gcp.ReservedInstances {
		if now.Before(r.StartDate) || now.After(r.EndDate) {
			log.Infof("[Reserved] Skipped Reserved Instance due to dates")
			continue
		}

		_, ok := counters[r.Region]
		counter := newReservedCounter(r)
		if !ok {
			counters[r.Region] = []*GCPReservedCounter{counter}
		} else {
			counters[r.Region] = append(counters[r.Region], counter)
		}
	}

	gcpNodes := make(map[string]*clustercache.Node)
	currentNodes := gcp.Clientset.GetAllNodes()

	// Create a node name -> node map
	for _, gcpNode := range currentNodes {
		gcpNodes[gcpNode.Name] = gcpNode
	}

	// go through all provider nodes using k8s nodes for region
	for nodeName, node := range nodes {
		// Reset reserved allocation to prevent double allocation
		node.Reserved = nil

		kNode, ok := gcpNodes[nodeName]
		if !ok {
			log.Debugf("[Reserved] Could not find K8s Node with name: %s", nodeName)
			continue
		}

		nodeRegion, ok := util.GetRegion(kNode.Labels)
		if !ok {
			log.Debug("[Reserved] Could not find node region")
			continue
		}

		reservedCounters, ok := counters[nodeRegion]
		if !ok {
			log.Debugf("[Reserved] Could not find counters for region: %s", nodeRegion)
			continue
		}

		node.Reserved = &models.ReservedInstanceData{
			ReservedCPU: 0,
			ReservedRAM: 0,
		}

		for _, reservedCounter := range reservedCounters {
			if reservedCounter.RemainingCPU != 0 {
				nodeCPU, _ := strconv.ParseInt(node.VCPU, 10, 64)
				nodeCPU -= node.Reserved.ReservedCPU
				node.Reserved.CPUCost = reservedCounter.Instance.Plan.CPUCost

				if reservedCounter.RemainingCPU >= nodeCPU {
					reservedCounter.RemainingCPU -= nodeCPU
					node.Reserved.ReservedCPU += nodeCPU
				} else {
					node.Reserved.ReservedCPU += reservedCounter.RemainingCPU
					reservedCounter.RemainingCPU = 0
				}
			}

			if reservedCounter.RemainingRAM != 0 {
				nodeRAMF, _ := strconv.ParseFloat(node.RAMBytes, 64)
				nodeRAM := int64(nodeRAMF)
				nodeRAM -= node.Reserved.ReservedRAM
				node.Reserved.RAMCost = reservedCounter.Instance.Plan.RAMCost

				if reservedCounter.RemainingRAM >= nodeRAM {
					reservedCounter.RemainingRAM -= nodeRAM
					node.Reserved.ReservedRAM += nodeRAM
				} else {
					node.Reserved.ReservedRAM += reservedCounter.RemainingRAM
					reservedCounter.RemainingRAM = 0
				}
			}
		}
	}
}

func (gcp *GCP) getReservedInstances() ([]*GCPReservedInstance, error) {
	var results []*GCPReservedInstance

	ctx := context.Background()
	computeService, err := compute.NewService(ctx)
	if err != nil {
		return nil, err
	}

	projID := gcp.ProjectID
	if projID == "" {
		if gcp.MetadataClient == nil {
			return nil, fmt.Errorf("metadata client was nil")
		}

		projID, err = gcp.MetadataClient.ProjectID()
		if err != nil {
			return nil, err
		}
	}

	commitments, err := computeService.RegionCommitments.AggregatedList(projID).Do()
	if err != nil {
		return nil, err
	}

	for regionKey, commitList := range commitments.Items {
		for _, commit := range commitList.Commitments {
			if commit.Status != GCPReservedInstanceStatusActive {
				continue
			}

			var vcpu int64 = 0
			var ram int64 = 0
			for _, resource := range commit.Resources {
				switch resource.Type {
				case GCPReservedInstanceResourceTypeRAM:
					ram = resource.Amount * 1024 * 1024
				case GCPReservedInstanceResourceTypeCPU:
					vcpu = resource.Amount
				default:
					log.Debugf("Failed to handle resource type: %s", resource.Type)
				}
			}

			var region string
			regionStr := strings.Split(regionKey, "/")
			if len(regionStr) == 2 {
				region = regionStr[1]
			}

			timeLayout := "2006-01-02T15:04:05Z07:00"
			startTime, err := time.Parse(timeLayout, commit.StartTimestamp)
			if err != nil {
				log.Warnf("Failed to parse start date: %s", commit.StartTimestamp)
				continue
			}

			endTime, err := time.Parse(timeLayout, commit.EndTimestamp)
			if err != nil {
				log.Warnf("Failed to parse end date: %s", commit.EndTimestamp)
				continue
			}

			// Look for a plan based on the name. Default to One Year if it fails
			plan, ok := gcpReservedInstancePlans[commit.Plan]
			if !ok {
				plan = gcpReservedInstancePlans[GCPReservedInstancePlanOneYear]
			}

			results = append(results, &GCPReservedInstance{
				Region:      region,
				ReservedRAM: ram,
				ReservedCPU: vcpu,
				Plan:        plan,
				StartDate:   startTime,
				EndDate:     endTime,
			})
		}
	}

	return results, nil
}

// pvPricingKeys returns the PV pricing keys to request from the billing catalog: one for
// each persistent volume in the cluster, plus every supported disk type in each of the
// given regions. Pricing is downloaded again only for an unknown node type or on
// /refreshPricing, so without the latter a PV whose disk type first appears after the
// download would keep the default storage price until then.
func (gcp *GCP) pvPricingKeys(regions map[string]struct{}, defaultRegion string) map[string]models.PVKey {
	pvList := gcp.Clientset.GetAllPersistentVolumes()
	storageClasses := gcp.Clientset.GetAllStorageClasses()
	storageClassMap := make(map[string]map[string]string)
	for _, storageClass := range storageClasses {
		params := storageClass.Parameters
		storageClassMap[storageClass.Name] = params
		if storageClass.Annotations["storageclass.kubernetes.io/is-default-class"] == "true" || storageClass.Annotations["storageclass.beta.kubernetes.io/is-default-class"] == "true" {
			storageClassMap["default"] = params
			storageClassMap[""] = params
		}
	}

	pvkeys := make(map[string]models.PVKey)
	for _, pv := range pvList {
		params, ok := storageClassMap[pv.Spec.StorageClassName]
		if !ok {
			log.DedupedWarningf(5, "Unable to find params for storageClassName %s", pv.Name)
			continue
		}
		key := gcp.GetPVKey(pv, params, defaultRegion)
		pvkeys[key.Features()] = key
	}

	for region := range regions {
		for _, dt := range gcpDiskTypes {
			replicationTypes := []string{"none"}
			if dt.hasRegional {
				replicationTypes = append(replicationTypes, "regional-pd")
			}
			for _, rt := range replicationTypes {
				key := &pvKey{
					StorageClass:           dt.storageClassType,
					StorageClassParameters: map[string]string{"type": dt.storageClassType, "replication-type": rt},
					DefaultRegion:          region,
				}
				if _, ok := pvkeys[key.Features()]; !ok {
					pvkeys[key.Features()] = key
				}
			}
		}
	}
	return pvkeys
}

// gcpDiskType describes a Compute Engine disk type: the StorageClass "type" parameter
// that provisions it, the token that represents it in PV pricing keys, and the
// Cloud Billing Catalog descriptions of its SKUs.
type gcpDiskType struct {
	storageClassType string // StorageClass parameter "type", e.g. "pd-balanced"
	keyToken         string // token in PV pricing keys, e.g. "pdbalanced"
	skuDescription   string // capacity SKU description, without the " in <location>" suffix
	hasRegional      bool   // also sold as a regional disk, described as "Regional " + skuDescription

	iopsSKUDescription       string // provisioned IOPS SKU description, if the type bills IOPS
	throughputSKUDescription string // provisioned throughput SKU description, if the type bills throughput
	// Performance included at no charge. Neither the catalog nor the Compute API
	// publishes it, so it comes from GCP's Hyperdisk documentation.
	baseline diskperf.Performance
}

// provisionsPerformance reports whether GCP always provisions performance for this type,
// defaulting it from the disk's size when the StorageClass names none.
func (dt gcpDiskType) provisionsPerformance() bool {
	return dt.iopsSKUDescription != "" || dt.throughputSKUDescription != ""
}

// gcpDiskTypes lists the disk types priced from the billing catalog.
// Note that the catalog files most of these under resourceGroup "SSD", so they are matched by
// description, not by resource group.
var gcpDiskTypes = []gcpDiskType{
	{storageClassType: "pd-standard", keyToken: "pdstandard", skuDescription: "Storage PD Capacity", hasRegional: true},
	{storageClassType: "pd-balanced", keyToken: "pdbalanced", skuDescription: "Balanced PD Capacity", hasRegional: true},
	{storageClassType: "pd-ssd", keyToken: "ssd", skuDescription: "SSD backed PD Capacity", hasRegional: true},
	{storageClassType: "pd-extreme", keyToken: "pdextreme", skuDescription: "Extreme PD Capacity",
		iopsSKUDescription: "Extreme PD IOPS"},
	{storageClassType: "hyperdisk-balanced", keyToken: "hyperdiskbalanced", skuDescription: "Hyperdisk Balanced Capacity",
		iopsSKUDescription: "Hyperdisk Balanced IOPS", throughputSKUDescription: "Hyperdisk Balanced Throughput",
		baseline: diskperf.Performance{IOPS: 3000, ThroughputMiBps: 140}},
	// The catalog spells this type's IOPS SKU "Iops".
	{storageClassType: "hyperdisk-balanced-high-availability", keyToken: "hyperdiskbalancedha", skuDescription: "Hyperdisk Balanced High Availability Capacity",
		iopsSKUDescription: "Hyperdisk Balanced High Availability Iops", throughputSKUDescription: "Hyperdisk Balanced High Availability Throughput",
		baseline: diskperf.Performance{IOPS: 3000, ThroughputMiBps: 140}},
	{storageClassType: "hyperdisk-extreme", keyToken: "hyperdiskextreme", skuDescription: "Hyperdisk Extreme Capacity",
		iopsSKUDescription: "Hyperdisk Extreme IOPS"},
	{storageClassType: "hyperdisk-ml", keyToken: "hyperdiskml", skuDescription: "Hyperdisk ML Capacity",
		throughputSKUDescription: "Hyperdisk ML Throughput"},
	{storageClassType: "hyperdisk-throughput", keyToken: "hyperdiskthroughput", skuDescription: "Hyperdisk Throughput Capacity",
		throughputSKUDescription: "Hyperdisk Throughput Throughput"},
}

const (
	regionalDiskKeySuffix   = ",regional"
	iopsDiskKeySuffix       = ",iops"
	throughputDiskKeySuffix = ",throughput"

	// Provisioned IOPS and throughput are priced per unit per month.
	performanceUsageUnit = "mo"
)

func gcpDiskTypeFor(storageClassType string) (gcpDiskType, bool) {
	for _, dt := range gcpDiskTypes {
		if dt.storageClassType == storageClassType {
			return dt, true
		}
	}
	return gcpDiskType{}, false
}

func skuDescriptionMatches(description, base string) bool {
	return base != "" && (description == base || strings.HasPrefix(description, base+" in "))
}

// diskPerformanceKeyFromSKU returns the pricing key suffix and disk type token for a
// provisioned IOPS or throughput SKU description, or false if it is neither.
func diskPerformanceKeyFromSKU(description string) (suffix, keyToken string, ok bool) {
	for _, dt := range gcpDiskTypes {
		if skuDescriptionMatches(description, dt.iopsSKUDescription) {
			return iopsDiskKeySuffix, dt.keyToken, true
		}
		if skuDescriptionMatches(description, dt.throughputSKUDescription) {
			return throughputDiskKeySuffix, dt.keyToken, true
		}
	}
	return "", "", false
}

// diskKeyTokenFromSKU returns the PV pricing key token for a disk capacity SKU description,
// with ",regional" appended for regional disks, or false if the SKU is not disk capacity.
// Descriptions are matched exactly, apart from a " in <location>" suffix, so that look-alikes
// such as "Hyperdisk Balanced Capacity Confidential Mode" or "Extreme PD IOPS" don't match.
func diskKeyTokenFromSKU(description string) (string, bool) {
	matches := func(base string) bool {
		return skuDescriptionMatches(description, base)
	}
	for _, dt := range gcpDiskTypes {
		if matches(dt.skuDescription) {
			return dt.keyToken, true
		}
		if dt.hasRegional && matches("Regional "+dt.skuDescription) {
			return dt.keyToken + regionalDiskKeySuffix, true
		}
	}
	return "", false
}

// skuHourlyPricePerUnit is skuHourlyPricePerGiB for a SKU priced in usageUnit, which is
// checked so a SKU in another unit can't be misread as this one.
func skuHourlyPricePerUnit(product *GCPPricing, usageUnit string) (float64, bool) {
	if len(product.PricingInfo) == 0 || product.PricingInfo[0] == nil || product.PricingInfo[0].PricingExpression == nil ||
		product.PricingInfo[0].PricingExpression.UsageUnit != usageUnit {
		return 0, false
	}
	return skuHourlyPricePerGiB(product)
}

// skuHourlyPricePerGiB converts a capacity SKU's monthly price per GiB (its last pricing tier)
// to a price per GiB-hour.
func skuHourlyPricePerGiB(product *GCPPricing) (float64, bool) {
	if len(product.PricingInfo) == 0 || product.PricingInfo[0] == nil || product.PricingInfo[0].PricingExpression == nil {
		return 0, false
	}
	rates := product.PricingInfo[0].PricingExpression.TieredRates
	if len(rates) == 0 || rates[len(rates)-1] == nil || rates[len(rates)-1].UnitPrice == nil {
		return 0, false
	}
	unitPrice := rates[len(rates)-1].UnitPrice
	units := 0.0
	if unitPrice.Units != "" {
		var err error
		units, err = strconv.ParseFloat(unitPrice.Units, 64)
		if err != nil {
			return 0, false
		}
	}
	return (units + unitPrice.Nanos*1e-9) / 730, true
}

type pvKey struct {
	ProviderID             string
	Labels                 map[string]string
	StorageClass           string
	StorageClassParameters map[string]string
	DefaultRegion          string
	SizeGiB                float64
	diskID                 string
}

func (key *pvKey) ID() string {
	return key.ProviderID
}

func (key *pvKey) GetStorageClass() string {
	return key.StorageClass
}

func (gcp *GCP) GetPVKey(pv *clustercache.PersistentVolume, parameters map[string]string, defaultRegion string) models.PVKey {
	sizeGiB := 0.0
	if capacity, ok := pv.Spec.Capacity[v1.ResourceStorage]; ok {
		sizeGiB = float64(capacity.Value()) / bytesPerGiB
	}
	return &pvKey{
		ProviderID:             clustercache.GetPVProviderID(pv),
		Labels:                 pv.Labels,
		StorageClass:           pv.Spec.StorageClassName,
		StorageClassParameters: parameters,
		DefaultRegion:          defaultRegion,
		SizeGiB:                sizeGiB,
		diskID:                 diskID(pv),
	}
}

// region falls back to the disk's own zone or region before the cluster's, since a PV
// can be missing its region label.
func (key *pvKey) region() string {
	region, _ := util.GetRegion(key.Labels)
	if region == "" {
		region = diskIDRegion(key.diskID)
	}
	if region == "" {
		region = key.DefaultRegion
	}
	return region
}

func (key *pvKey) Features() string {
	// TODO: regional cluster pricing.
	storageClass := key.StorageClassParameters["type"]
	hasRegional := true // unknown types keep the previous behavior
	if dt, ok := gcpDiskTypeFor(storageClass); ok {
		storageClass = dt.keyToken
		hasRegional = dt.hasRegional
	}
	replicationType := ""
	if rt, ok := key.StorageClassParameters["replication-type"]; ok {
		if rt == "regional-pd" && hasRegional {
			replicationType = regionalDiskKeySuffix
		}
	}
	return key.region() + "," + storageClass + replicationType
}

type gcpKey struct {
	Labels map[string]string
}

func (gcp *GCP) GetKey(labels map[string]string, n *clustercache.Node) models.Key {
	return &gcpKey{
		Labels: labels,
	}
}

func (gcp *gcpKey) ID() string {
	return ""
}

func (k *gcpKey) GPUCount() int {
	return 0
}

func (gcp *gcpKey) GPUType() string {
	if t, ok := gcp.Labels[GKE_GPU_TAG]; ok {
		usageType := getUsageType(gcp.Labels)
		log.Debugf("GPU of type: \"%s\" found", t)
		return t + "," + usageType
	}
	return ""
}

func parseGCPInstanceTypeLabel(it string) string {
	var instanceType string

	splitByDash := strings.Split(it, "-")

	// GKE nodes are labeled with the GCP instance type, but users can deploy on GCP
	// with tools like K3s, whose instance type labels will be "k3s". This logic
	// avoids a panic in the slice operation then there are no dashes (-) in the
	// instance type label value.
	if len(splitByDash) < 2 {
		instanceType = "unknown"
	} else {
		instanceType = strings.ToLower(strings.Join(splitByDash[:2], ""))
		if instanceType == "n1highmem" || instanceType == "n1highcpu" {
			instanceType = "n1standard" // These are priced the same. TODO: support n1ultrahighmem
		} else if instanceType == "n2highmem" || instanceType == "n2highcpu" {
			instanceType = "n2standard"
		} else if instanceType == "n4highmem" || instanceType == "n4highcpu" {
			instanceType = "n4standard" // N4 variants are priced the same per vCPU and RAM
		} else if instanceType == "c4highmem" || instanceType == "c4highcpu" {
			instanceType = "c4standard" // C4 variants are priced the same per vCPU and RAM
		} else if instanceType == "e2highmem" || instanceType == "e2highcpu" {
			instanceType = "e2standard"
		} else if instanceType == "n2dhighmem" || instanceType == "n2dhighcpu" {
			instanceType = "n2dstandard"
		} else if strings.HasPrefix(instanceType, "custom") {
			instanceType = "custom" // The suffix of custom does not matter
		}
	}

	return instanceType
}

// GetKey maps node labels to information needed to retrieve pricing data
func (gcp *gcpKey) Features() string {
	var instanceType string
	it, _ := util.GetInstanceType(gcp.Labels)
	if it == "" {
		log.DedupedErrorf(1, "Missing or Unknown 'node.kubernetes.io/instance-type' node label")
		instanceType = "unknown"
	} else {
		instanceType = parseGCPInstanceTypeLabel(it)
	}

	r, _ := util.GetRegion(gcp.Labels)
	region := strings.ToLower(r)
	usageType := getUsageType(gcp.Labels)

	if _, ok := gcp.Labels[GKE_GPU_TAG]; ok {
		return region + "," + instanceType + "," + usageType + "," + "gpu"
	}

	return region + "," + instanceType + "," + usageType
}

// RefreshCustomPricing reloads base price fields from config.
// Avoids the full node/PV discovery and external GCP API calls in DownloadPricingData.
func (gcp *GCP) RefreshCustomPricing() error {
	gcp.DownloadPricingDataLock.Lock()
	defer gcp.DownloadPricingDataLock.Unlock()
	c, err := gcp.Config.GetCustomPricingData()
	if err != nil {
		return err
	}
	gcp.BaseCPUPrice = c.CPU
	gcp.ProjectID = c.ProjectID
	gcp.BillingDataDataset = c.BillingDataDataset
	return nil
}

// AllNodePricing returns the GCP pricing objects stored
func (gcp *GCP) AllNodePricing() (interface{}, error) {
	gcp.DownloadPricingDataLock.RLock()
	defer gcp.DownloadPricingDataLock.RUnlock()
	return gcp.Pricing, nil
}

func (gcp *GCP) getPricing(key models.Key) (*GCPPricing, bool) {
	gcp.DownloadPricingDataLock.RLock()
	defer gcp.DownloadPricingDataLock.RUnlock()
	n, ok := gcp.Pricing[key.Features()]
	return n, ok
}
func (gcp *GCP) isValidPricingKey(key models.Key) bool {
	gcp.DownloadPricingDataLock.RLock()
	defer gcp.DownloadPricingDataLock.RUnlock()
	_, ok := gcp.ValidPricingKeys[key.Features()]
	return ok
}

// NodePricing returns GCP pricing data for a single node
func (gcp *GCP) NodePricing(key models.Key) (*models.Node, models.PricingMetadata, error) {
	meta := models.PricingMetadata{}

	c, err := gcp.Config.GetCustomPricingData()
	if err != nil {
		meta.Warnings = append(meta.Warnings, fmt.Sprintf("failed to detect currency: %s", err))
	} else {
		meta.Currency = c.CurrencyCode
	}

	if n, ok := gcp.getPricing(key); ok {
		log.Debugf("Returning pricing for node %s: %+v from SKU %s", key, n.Node, n.Name)

		// Add pricing URL, but redact the key (hence, "***"")
		meta.Source = fmt.Sprintf("Downloaded pricing from %s", gcp.buildBillingAPIURL("***", c.CurrencyCode))

		n.Node.BaseCPUPrice = gcp.BaseCPUPrice

		return n.Node, meta, nil
	} else if ok := gcp.isValidPricingKey(key); ok {
		meta.Warnings = append(meta.Warnings, fmt.Sprintf("No pricing found, but key is valid: %s", key.Features()))

		err := gcp.DownloadPricingData()
		if err != nil {
			log.Warnf("no pricing data found for %s", key.Features())

			meta.Warnings = append(meta.Warnings, "Failed to download pricing data")

			return nil, meta, fmt.Errorf("failed to download pricing data: %w", err)
		}
		if n, ok := gcp.getPricing(key); ok {
			log.Debugf("Returning pricing for node %s: %+v from SKU %s", key, n.Node, n.Name)

			// Add pricing URL, but redact the key (hence, "***"")
			meta.Source = fmt.Sprintf("Downloaded pricing from %s", gcp.buildBillingAPIURL("***", c.CurrencyCode))

			n.Node.BaseCPUPrice = gcp.BaseCPUPrice

			return n.Node, meta, nil
		}

		log.Warnf("no pricing data found for %s", key.Features())

		meta.Warnings = append(meta.Warnings, "Failed to find pricing after downloading data, but key is valid")

		return nil, meta, fmt.Errorf("failed to find pricing data: %s", key.Features())
	}

	meta.Warnings = append(meta.Warnings, fmt.Sprintf("No pricing found, and key is not valid: %s", key.Features()))

	return nil, meta, fmt.Errorf("no pricing data found for %s", key.Features())
}

func (gcp *GCP) ServiceAccountStatus() *models.ServiceAccountStatus {
	return &models.ServiceAccountStatus{
		Checks: []*models.ServiceAccountCheck{},
	}
}

func (gcp *GCP) PricingSourceStatus() map[string]*models.PricingSource {
	return make(map[string]*models.PricingSource)
}

func (gcp *GCP) CombinedDiscountForNode(instanceType string, isPreemptible bool, defaultDiscount, negotiatedDiscount float64) float64 {
	class := strings.Split(instanceType, "-")[0]
	return 1.0 - ((1.0 - sustainedUseDiscount(class, defaultDiscount, isPreemptible)) * (1.0 - negotiatedDiscount))
}

func (gcp *GCP) Regions() []string {

	regionOverrides := env.GetRegionOverrideList()

	if len(regionOverrides) > 0 {
		log.Debugf("Overriding GCP regions with configured region list: %+v", regionOverrides)
		return regionOverrides
	}

	return gcpRegions
}

func sustainedUseDiscount(class string, defaultDiscount float64, isPreemptible bool) float64 {
	if isPreemptible {
		return 0.0
	}
	discount := defaultDiscount
	switch class {
	case "e2", "f1", "g1", "n4", "c4":
		discount = 0.0
	case "n2", "n2d":
		discount = 0.2
	}
	return discount
}

func ParseGCPProjectID(id string) string {
	// gce://guestbook-12345/...
	//  => guestbook-12345
	match := gceRegex.FindStringSubmatch(id)
	if len(match) >= 2 {
		return match[1]
	}
	// Return empty string if an account could not be parsed from provided string
	return ""
}

func getUsageType(labels map[string]string) string {
	if t, ok := labels[GKEPreemptibleLabel]; ok && t == "true" {
		return "preemptible"
	} else if t, ok := labels[GKESpotLabel]; ok && t == "true" {
		// https://cloud.google.com/kubernetes-engine/docs/concepts/spot-vms
		return "preemptible"
	} else if t, ok := labels[models.KarpenterCapacityTypeLabel]; ok && t == models.KarpenterCapacitySpotTypeValue {
		return "preemptible"
	}
	return "ondemand"
}

// PricingSourceSummary returns the pricing source summary for the provider.
// The summary represents what was _parsed_ from the pricing source, not
// everything that was _available_ in the pricing source.
func (gcp *GCP) PricingSourceSummary() interface{} {
	return gcp.Pricing
}
