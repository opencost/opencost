package azure

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Azure/azure-sdk-for-go/services/compute/mgmt/2021-11-01/compute"
	"github.com/Azure/azure-sdk-for-go/services/preview/commerce/mgmt/2015-06-01-preview/commerce"
	"github.com/Azure/azure-sdk-for-go/services/resources/mgmt/2016-06-01/subscriptions"
	"github.com/Azure/azure-sdk-for-go/services/resources/mgmt/2018-05-01/resources"
	"github.com/Azure/go-autorest/autorest"
	"github.com/Azure/go-autorest/autorest/azure"
	"github.com/Azure/go-autorest/autorest/azure/auth"
	coreenv "github.com/opencost/opencost/core/pkg/env"

	"github.com/opencost/opencost/core/pkg/clustercache"
	"github.com/opencost/opencost/core/pkg/log"
	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/core/pkg/util"
	"github.com/opencost/opencost/core/pkg/util/fileutil"
	"github.com/opencost/opencost/core/pkg/util/json"
	"github.com/opencost/opencost/core/pkg/util/timeutil"
	"github.com/opencost/opencost/pkg/cloud/httputil"
	"github.com/opencost/opencost/pkg/cloud/models"
	"github.com/opencost/opencost/pkg/cloud/utils"
	"github.com/opencost/opencost/pkg/env"
)

const (
	AzureFilePremiumStorageClass     = "premium_smb"
	AzureFileStandardStorageClass    = "standard_smb"
	AzureDiskPremiumSSDStorageClass  = "premium_ssd"
	AzureDiskStandardSSDStorageClass = "standard_ssd"
	AzureDiskStandardStorageClass    = "standard_hdd"
	defaultSpotLabel                 = "kubernetes.azure.com/scalesetpriority"
	defaultSpotLabelValue            = "spot"
	AzureStorageUpdateType           = "AzureStorage"
)

var (
	regionCodeMappings = map[string]string{
		"ap": "asia",
		"au": "australia",
		"br": "brazil",
		"ca": "canada",
		"eu": "europe",
		"fr": "france",
		"in": "india",
		"ja": "japan",
		"kr": "korea",
		"uk": "uk",
		"us": "us",
		"za": "southafrica",
		"no": "norway",
		"ch": "switzerland",
		"de": "germany",
		"ue": "uae",
	}

	//mtBasic, _     = regexp.Compile("^BASIC.A\\d+[_Promo]*$")
	//mtStandardA, _ = regexp.Compile("^A\\d+[_Promo]*$")
	mtStandardB, _ = regexp.Compile(`^Standard_B\d+m?[_v\d]*[_Promo]*$`)
	mtStandardD, _ = regexp.Compile(`^Standard_D\d[_v\d]*[_Promo]*$`)
	mtStandardE, _ = regexp.Compile(`^Standard_E\d+i?[_v\d]*[_Promo]*$`)
	mtStandardF, _ = regexp.Compile(`^Standard_F\d+[_v\d]*[_Promo]*$`)
	mtStandardG, _ = regexp.Compile(`^Standard_G\d+[_v\d]*[_Promo]*$`)
	mtStandardL, _ = regexp.Compile(`^Standard_L\d+[_v\d]*[_Promo]*$`)
	mtStandardM, _ = regexp.Compile(`^Standard_M\d+[m|t|l]*s[_v\d]*[_Promo]*$`)
	mtStandardN, _ = regexp.Compile(`^Standard_N[C|D|V]\d+r?[_v\d]*[_Promo]*$`)

	// azure:///subscriptions/0badafdf-1234-abcd-wxyz-123456789/...
	//  => 0badafdf-1234-abcd-wxyz-123456789
	azureSubRegex = regexp.MustCompile("azure:///subscriptions/([^/]*)/*")
)

// List obtained by installing the Azure CLI tool "az", described here:
// https://docs.microsoft.com/en-us/cli/azure/install-azure-cli-linux?pivots=apt
// logging into an Azure account, and running command `az account list-locations`
var azureRegions = []string{
	"eastus",
	"eastus2",
	"southcentralus",
	"westus2",
	"westus3",
	"australiaeast",
	"southeastasia",
	"northeurope",
	"swedencentral",
	"uksouth",
	"westeurope",
	"centralus",
	"northcentralus",
	"westus",
	"southafricanorth",
	"centralindia",
	"eastasia",
	"japaneast",
	"jioindiawest",
	"koreacentral",
	"canadacentral",
	"francecentral",
	"germanywestcentral",
	"norwayeast",
	"switzerlandnorth",
	"uaenorth",
	"brazilsouth",
	"centralusstage",
	"eastusstage",
	"eastus2stage",
	"northcentralusstage",
	"southcentralusstage",
	"westusstage",
	"westus2stage",
	"asia",
	"asiapacific",
	"australia",
	"brazil",
	"canada",
	"europe",
	"france",
	"germany",
	"global",
	"india",
	"japan",
	"korea",
	"norway",
	"southafrica",
	"switzerland",
	"uae",
	"uk",
	"unitedstates",
	"eastasiastage",
	"southeastasiastage",
	"centraluseuap",
	"eastus2euap",
	"westcentralus",
	"southafricawest",
	"australiacentral",
	"australiacentral2",
	"australiasoutheast",
	"japanwest",
	"jioindiacentral",
	"koreasouth",
	"southindia",
	"westindia",
	"canadaeast",
	"francesouth",
	"germanynorth",
	"norwaywest",
	"switzerlandwest",
	"ukwest",
	"uaecentral",
	"brazilsoutheast",
	"usgovarizona",
	"usgoviowa",
	"usgovvirginia",
	"usgovtexas",
}

type regionParts []string

func (r regionParts) String() string {
	var result string
	for _, p := range r {
		result += p
	}
	return result
}

func getRegions(service string, subscriptionsClient subscriptions.Client, providersClient resources.ProvidersClient, subscriptionID string) (map[string]string, error) {

	allLocations := make(map[string]string)
	supLocations := make(map[string]string)

	// retrieve all locations for the subscription id (some of them may not be supported by the required provider)
	if locations, err := subscriptionsClient.ListLocations(context.TODO(), subscriptionID); err == nil {
		// fill up the map: DisplayName - > Name
		for _, loc := range *locations.Value {
			allLocations[*loc.DisplayName] = *loc.Name
		}
	} else {
		return nil, err
	}

	// identify supported locations for the namespace and resource type
	const (
		providerNamespaceForCompute = "Microsoft.Compute"
		resourceTypeForCompute      = "locations/vmSizes"
		providerNamespaceForAks     = "Microsoft.ContainerService"
		resourceTypeForAks          = "managedClusters"
	)

	switch service {
	case "aks":
		if providers, err := providersClient.Get(context.TODO(), providerNamespaceForAks, ""); err == nil {
			for _, pr := range *providers.ResourceTypes {
				if *pr.ResourceType == resourceTypeForAks {
					for _, displName := range *pr.Locations {
						if loc, ok := allLocations[displName]; ok {
							supLocations[loc] = displName
						} else {
							log.Warnf("unsupported cloud region %q", displName)
						}
					}
					break
				}
			}
		} else {
			return nil, err
		}
		return supLocations, nil
	default:
		if providers, err := providersClient.Get(context.TODO(), providerNamespaceForCompute, ""); err == nil {
			for _, pr := range *providers.ResourceTypes {
				if *pr.ResourceType == resourceTypeForCompute {
					for _, displName := range *pr.Locations {
						if loc, ok := allLocations[displName]; ok {
							supLocations[loc] = displName
						} else {
							log.Warnf("unsupported cloud region %q", displName)
						}
					}
					break
				}
			}
		} else {
			return nil, err
		}

		return supLocations, nil
	}
}

// odataQuote escapes a value for use inside a single quoted OData string literal
// (the filter syntax of the retail prices and rate card APIs), so a value taken
// from config or a node label cannot close the literal and add filter terms.
func odataQuote(v string) string {
	return strings.ReplaceAll(v, "'", "''")
}

func buildAzureRetailPricesURL(region string, skuName string, currencyCode string) string {
	pricingURL := "https://prices.azure.com/api/retail/prices?$skip=0"

	if currencyCode != "" {
		pricingURL += fmt.Sprintf("&currencyCode='%s'", url.QueryEscape(currencyCode))
	}

	var filterParams []string

	if region != "" {
		regionParam := fmt.Sprintf("armRegionName eq '%s'", odataQuote(region))
		filterParams = append(filterParams, regionParam)
	}

	if skuName != "" {
		skuNameParam := fmt.Sprintf("armSkuName eq '%s'", odataQuote(skuName))
		filterParams = append(filterParams, skuNameParam)
	}

	// Make sure only service name with Virtual Machines are parsed with skuName
	filterParams = append(filterParams, "serviceFamily eq 'Compute'")

	// Add type eq 'Consumption' to the filter to avoid reservation cost
	filterParams = append(filterParams, "type eq 'Consumption'")

	// Exclude Low Priority instances[Azure has special computes that let you run workloads on spare capacity at a deeply discounted price in exchange for no SLA and the possibility of being evicted]
	filterParams = append(filterParams, "contains(meterName,'Low Priority') eq false")

	filterParamsEscaped := url.QueryEscape(strings.Join(filterParams[:], " and "))
	pricingURL += fmt.Sprintf("&$filter=%s", filterParamsEscaped)

	return pricingURL
}

func extractAzureVMRetailAndSpotPrices(resp *http.Response) (linuxRetailPrice string, windowsRetailPrice string, spotPrice string, windowsSpotPrice string, err error) {
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", "", "", "", fmt.Errorf("error getting response: %w", err)
	}

	pricingPayload := AzureRetailPricing{}
	jsonErr := json.Unmarshal(body, &pricingPayload)
	if jsonErr != nil {
		return "", "", "", "", fmt.Errorf("error unmarshalling data: %w", jsonErr)
	}
	for _, item := range pricingPayload.Items {
		skuLower := strings.ToLower(item.SkuName)
		productLower := strings.ToLower(item.ProductName)
		isWindowsProduct := strings.Contains(productLower, "windows")
		if strings.Contains(skuLower, " spot") {
			if isWindowsProduct {
				windowsSpotPrice = fmt.Sprintf("%f", item.RetailPrice)
			} else {
				spotPrice = fmt.Sprintf("%f", item.RetailPrice)
			}
		} else if !(strings.Contains(skuLower, "low priority") || strings.Contains(productLower, "cloud services") || strings.Contains(productLower, "cloudservices")) {
			if isWindowsProduct {
				windowsRetailPrice = fmt.Sprintf("%f", item.RetailPrice)
			} else {
				linuxRetailPrice = fmt.Sprintf("%f", item.RetailPrice)
			}
		}
	}
	return linuxRetailPrice, windowsRetailPrice, spotPrice, windowsSpotPrice, nil
}

func getRetailPrice(region string, skuName string, currencyCode string, spot bool, isWindows bool) (string, error) {
	pricingURL := buildAzureRetailPricesURL(region, skuName, currencyCode)
	log.Infof("starting download retail price payload from \"%s\"", pricingURL)

	// Single SKU lookup returns a small payload, so the shared bounded client
	// keeps a hung endpoint from blocking pricing without risking truncation.
	client := httputil.BoundedClient()
	resp, err := client.Get(pricingURL)
	if err != nil {
		return "", fmt.Errorf("failed to fetch retail price with URL \"%s\": %w", pricingURL, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return "", fmt.Errorf("retail price responded with error status code %d", resp.StatusCode)
	}

	linuxRetailPrice, windowsRetailPrice, spotPrice, windowsSpotPrice, err := extractAzureVMRetailAndSpotPrices(resp)
	if err != nil {
		return "", fmt.Errorf("failed to extract azure prices: %w", err)
	}

	log.DedupedInfof(5, "done parsing retail price payload from \"%s\"\n", pricingURL)

	return selectRetailPrice(region, skuName, linuxRetailPrice, windowsRetailPrice, spotPrice, windowsSpotPrice, spot, isWindows)
}

// selectRetailPrice picks the price matching the node OS and pricing model.
// Windows nodes prefer the Windows-specific price; when it is absent the Linux
// price is used as a best-effort estimate and the fallback is logged so the
// substitution is not silent.
func selectRetailPrice(region, skuName, linuxRetailPrice, windowsRetailPrice, spotPrice, windowsSpotPrice string, spot, isWindows bool) (string, error) {
	if spot {
		if isWindows && windowsSpotPrice != "" {
			return windowsSpotPrice, nil
		}
		if spotPrice != "" {
			if isWindows {
				log.Warnf("no Windows spot price for %q in %q region; falling back to Linux spot price", skuName, region)
			}
			return spotPrice, nil
		}
	}

	selectedRetail := linuxRetailPrice
	if isWindows && windowsRetailPrice != "" {
		selectedRetail = windowsRetailPrice
	} else if isWindows && linuxRetailPrice != "" {
		log.Warnf("no Windows retail price for %q in %q region; falling back to Linux retail price", skuName, region)
	}
	if selectedRetail == "" {
		return "", fmt.Errorf("couldn't find price for product %q in %q region", skuName, region)
	}

	return selectedRetail, nil
}

func toRegionID(meterRegion string, regions map[string]string) (string, error) {
	var rp regionParts = strings.Split(strings.ToLower(meterRegion), " ")
	regionCode := regionCodeMappings[rp[0]]
	lastPart := rp[len(rp)-1]
	var regionIds []string
	if regionID, ok := regionIdByDisplayName[meterRegion]; ok {
		regionIds = []string{
			regionID,
		}
	} else if _, err := strconv.Atoi(lastPart); err == nil {
		regionIds = []string{
			fmt.Sprintf("%s%s%s", regionCode, rp[1:len(rp)-1], lastPart),
			fmt.Sprintf("%s%s%s", rp[1:len(rp)-1], regionCode, lastPart),
		}
	} else {
		regionIds = []string{
			fmt.Sprintf("%s%s", regionCode, rp[1:]),
			fmt.Sprintf("%s%s", rp[1:], regionCode),
		}
	}
	for _, regionID := range regionIds {
		if checkRegionID(regionID, regions) {
			return regionID, nil
		}
	}
	return "", fmt.Errorf("Couldn't find region %q", meterRegion)
}

// azure has very inconsistent naming standards between display names from the rate card api and display names from the regions api
// this map is to connect display names from the ratecard api to the appropriate id.
var regionIdByDisplayName = map[string]string{
	"US Gov AZ": "usgovarizona",
	"US Gov TX": "usgovtexas",
	"US Gov":    "usgovvirginia",
}

func checkRegionID(regionID string, regions map[string]string) bool {
	for region := range regions {
		if regionID == region {
			return true
		}
	}
	return false
}

// AzureRetailPricing struct for unmarshalling Azure Retail pricing api JSON response
type AzureRetailPricing struct {
	BillingCurrency    string                         `json:"BillingCurrency"`
	CustomerEntityId   string                         `json:"CustomerEntityId"`
	CustomerEntityType string                         `json:"CustomerEntityType"`
	Items              []AzureRetailPricingAttributes `json:"Items"`
	NextPageLink       string                         `json:"NextPageLink"`
	Count              int                            `json:"Count"`
}

// AzureRetailPricingAttributes struct for unmarshalling Azure Retail pricing api JSON response
type AzureRetailPricingAttributes struct {
	CurrencyCode         string     `json:"currencyCode"`
	TierMinimumUnits     float32    `json:"tierMinimumUnits"`
	RetailPrice          float32    `json:"retailPrice"`
	UnitPrice            float32    `json:"unitPrice"`
	ArmRegionName        string     `json:"armRegionName"`
	Location             string     `json:"location"`
	EffectiveStartDate   *time.Time `json:"effectiveStartDate"`
	EffectiveEndDate     *time.Time `json:"effectiveEndDate"`
	MeterId              string     `json:"meterId"`
	MeterName            string     `json:"meterName"`
	ProductId            string     `json:"productId"`
	SkuId                string     `json:"skuId"`
	ProductName          string     `json:"productName"`
	SkuName              string     `json:"skuName"`
	ServiceName          string     `json:"serviceName"`
	ServiceId            string     `json:"serviceId"`
	ServiceFamily        string     `json:"serviceFamily"`
	UnitOfMeasure        string     `json:"unitOfMeasure"`
	Type                 string     `json:"type"`
	IsPrimaryMeterRegion bool       `json:"isPrimaryMeterRegion"`
	ArmSkuName           string     `json:"armSkuName"`
}

// AzurePricing either contains a Node or PV
type AzurePricing struct {
	Node *models.Node
	PV   *models.PV
}

type Azure struct {
	Pricing                 map[string]*AzurePricing
	managedDiskTierHourly   map[string]float64
	DownloadPricingDataLock sync.RWMutex
	Clientset               clustercache.ClusterCache
	Config                  models.ProviderConfig
	ServiceAccountChecks    *models.ServiceAccountChecks
	ClusterAccountID        string
	ClusterRegion           string

	pricingSource                  string
	rateCardPricingError           error
	priceSheetPricingError         error
	loadedAzureSecret              bool
	azureSecret                    *AzureServiceKey
	loadedAzureStorageConfigSecret bool
	azureStorageConfig             *AzureStorageConfig
}

// PricingSourceSummary returns the pricing source summary for the provider.
// The summary represents what was _parsed_ from the pricing source, not
// everything that was _available_ in the pricing source.
func (az *Azure) PricingSourceSummary() interface{} {
	return az.pricingSnapshot()
}

// azureWindowsOS is the node OS label value that identifies a Windows node and
// the suffix used to qualify Windows-specific pricing keys.
const azureWindowsOS = "windows"

// isWindowsNode reports whether the node labels identify a Windows node. It
// centralizes the OS detection shared by azureKey.Features and NodePricing.
func isWindowsNode(labels map[string]string) bool {
	osLabel, ok := util.GetOperatingSystem(labels)
	return ok && strings.ToLower(osLabel) == azureWindowsOS
}

type azureKey struct {
	Labels        map[string]string
	GPULabel      string
	GPULabelValue string
}

func (k *azureKey) Features() string {
	r, _ := util.GetRegion(k.Labels)
	region := strings.ToLower(r)
	instance, _ := util.GetInstanceType(k.Labels)
	usageType := "ondemand"
	if isWindowsNode(k.Labels) {
		return fmt.Sprintf("%s,%s,%s,%s", region, instance, usageType, azureWindowsOS)
	}
	return fmt.Sprintf("%s,%s,%s", region, instance, usageType)
}

func (k *azureKey) GPUCount() int {
	return 0
}

// GPUType returns value of GPULabel if present
func (k *azureKey) GPUType() string {
	if t, ok := k.Labels[k.GPULabel]; ok {
		return t
	}
	return ""
}

func (k *azureKey) isValidGPUNode() bool {
	return k.GPUType() == k.GPULabelValue && k.GetGPUCount() != "0"
}

func (k *azureKey) ID() string {
	return ""
}

func (k *azureKey) GetGPUCount() string {
	instance, _ := util.GetInstanceType(k.Labels)
	// Double digits that could get matches lower in logic
	if strings.Contains(instance, "NC64") {
		return "4"
	}
	if strings.Contains(instance, "ND96") ||
		strings.Contains(instance, "ND40") {
		return "8"
	}

	// Ordered asc because of some series have different gpu counts on different versions
	if strings.Contains(instance, "NC6") ||
		strings.Contains(instance, "NC4") ||
		strings.Contains(instance, "NC8") ||
		strings.Contains(instance, "NC16") ||
		strings.Contains(instance, "ND6") ||
		strings.Contains(instance, "NV12s") ||
		strings.Contains(instance, "NV6") {
		return "1"
	}

	if strings.Contains(instance, "NC12") ||
		strings.Contains(instance, "ND12") ||
		strings.Contains(instance, "NV24s") ||
		strings.Contains(instance, "NV12") {
		return "2"
	}
	if strings.Contains(instance, "NC24") ||
		strings.Contains(instance, "ND24") ||
		strings.Contains(instance, "NV48s") ||
		strings.Contains(instance, "NV24") {
		return "4"
	}
	return "0"
}

// AzureStorageConfig Represents an azure storage config
// Deprecated: v1.104 Use StorageConfiguration instead
type AzureStorageConfig struct {
	SubscriptionId string `json:"azureSubscriptionID"`
	AccountName    string `json:"azureStorageAccount"`
	AccessKey      string `json:"azureStorageAccessKey"`
	ContainerName  string `json:"azureStorageContainer"`
	ContainerPath  string `json:"azureContainerPath"`
	AzureCloud     string `json:"azureCloud"`
}

// IsEmpty returns true if all fields in config are empty, false if not.
func (asc *AzureStorageConfig) IsEmpty() bool {
	return asc.SubscriptionId == "" &&
		asc.AccountName == "" &&
		asc.AccessKey == "" &&
		asc.ContainerName == "" &&
		asc.ContainerPath == "" &&
		asc.AzureCloud == ""
}

// Represents an azure app key
type AzureAppKey struct {
	AppID       string `json:"appId"`
	DisplayName string `json:"displayName"`
	Name        string `json:"name"`
	Password    string `json:"password"`
	Tenant      string `json:"tenant"`
}

// AzureServiceKey service key for a specific subscription
// Deprecated: v1.104 Use ServiceKey instead
type AzureServiceKey struct {
	SubscriptionID string       `json:"subscriptionId"`
	ServiceKey     *AzureAppKey `json:"serviceKey"`
}

// Validity check on service key
func (ask *AzureServiceKey) IsValid() bool {
	return ask.SubscriptionID != "" &&
		ask.ServiceKey != nil &&
		ask.ServiceKey.AppID != "" &&
		ask.ServiceKey.Password != "" &&
		ask.ServiceKey.Tenant != ""
}

// Loads the azure authentication via configuration or a secret set at install time.
func (az *Azure) getAzureRateCardAuth(forceReload bool, cp *models.CustomPricing) (subscriptionID, clientID, clientSecret, tenantID string) {
	// 1. Check for secret (secret values will always be used if they are present)
	s, _ := az.loadAzureAuthSecret(forceReload)
	if s != nil && s.IsValid() {
		subscriptionID = s.SubscriptionID
		clientID = s.ServiceKey.AppID
		clientSecret = s.ServiceKey.Password
		tenantID = s.ServiceKey.Tenant
		return
	}
	// 2. Check config values (set though endpoint)
	if cp.AzureSubscriptionID != "" && cp.AzureClientID != "" && cp.AzureClientSecret != "" && cp.AzureTenantID != "" {
		subscriptionID = cp.AzureSubscriptionID
		clientID = cp.AzureClientID
		clientSecret = cp.AzureClientSecret
		tenantID = cp.AzureTenantID
		return
	}
	// 3. Check if AzureSubscriptionID is set in config (set though endpoint)
	// MSI credentials will be attempted if the subscription ID is set, but clientID, clientSecret and tenantID are not
	if cp.AzureSubscriptionID != "" {
		subscriptionID = cp.AzureSubscriptionID
		return
	}
	// 4. Empty values
	return "", "", "", ""

}

// GetAzureStorageConfig retrieves storage config from secret and sets default values
func (az *Azure) GetAzureStorageConfig(forceReload bool, cp *models.CustomPricing) (*AzureStorageConfig, error) {
	// default subscription id
	defaultSubscriptionID := cp.AzureSubscriptionID

	// 1. Check Config for storage set up
	asc := &AzureStorageConfig{
		SubscriptionId: cp.AzureStorageSubscriptionID,
		AccountName:    cp.AzureStorageAccount,
		AccessKey:      cp.AzureStorageAccessKey,
		ContainerName:  cp.AzureStorageContainer,
		ContainerPath:  cp.AzureContainerPath,
		AzureCloud:     cp.AzureCloud,
	}

	// check for required fields
	if asc != nil && asc.AccessKey != "" && asc.AccountName != "" && asc.ContainerName != "" && asc.SubscriptionId != "" {
		az.ServiceAccountChecks.Set("hasStorage", &models.ServiceAccountCheck{
			Message: "Azure Storage Config exists",
			Status:  true,
		})
		return asc, nil
	}

	// 2. Check for secret
	asc, err := az.loadAzureStorageConfig(forceReload)
	if err != nil {
		log.Errorf("Error, %s", err.Error())
	} else if asc != nil {
		// To support already configured users, subscriptionID may not be set in secret in which case, the subscriptionID
		// for the rate card API is used
		if asc.SubscriptionId == "" {
			asc.SubscriptionId = defaultSubscriptionID
		}
		// check for required fields
		if asc.AccessKey != "" && asc.AccountName != "" && asc.ContainerName != "" && asc.SubscriptionId != "" {
			az.ServiceAccountChecks.Set("hasStorage", &models.ServiceAccountCheck{
				Message: "Azure Storage Config exists",
				Status:  true,
			})

			return asc, nil
		}
	}

	az.ServiceAccountChecks.Set("hasStorage", &models.ServiceAccountCheck{
		Message: "Azure Storage Config exists",
		Status:  false,
	})
	return nil, fmt.Errorf("azure storage config not found")

}

// Load once and cache the result (even on failure). This is an install time secret, so
// we don't expect the secret to change. If it does, however, we can force reload using
// the input parameter.
func (az *Azure) loadAzureAuthSecret(force bool) (*AzureServiceKey, error) {
	if !force && az.loadedAzureSecret {
		return az.azureSecret, nil
	}
	az.loadedAzureSecret = true

	exists, err := fileutil.FileExists(models.AuthSecretPath)
	if !exists || err != nil {
		return nil, fmt.Errorf("Failed to locate service account file: %s", models.AuthSecretPath)
	}

	result, err := os.ReadFile(models.AuthSecretPath)
	if err != nil {
		return nil, err
	}

	var ask AzureServiceKey
	err = json.Unmarshal(result, &ask)
	if err != nil {
		return nil, err
	}

	az.azureSecret = &ask
	return &ask, nil
}

// Load once and cache the result (even on failure). This is an install time secret, so
// we don't expect the secret to change. If it does, however, we can force reload using
// the input parameter.
func (az *Azure) loadAzureStorageConfig(force bool) (*AzureStorageConfig, error) {
	if !force && az.loadedAzureStorageConfigSecret {
		return az.azureStorageConfig, nil
	}
	az.loadedAzureStorageConfigSecret = true

	exists, err := fileutil.FileExists(models.StorageConfigSecretPath)
	if !exists || err != nil {
		return nil, fmt.Errorf("Failed to locate azure storage config file: %s", models.StorageConfigSecretPath)
	}

	result, err := os.ReadFile(models.StorageConfigSecretPath)
	if err != nil {
		return nil, err
	}

	var asc AzureStorageConfig
	err = json.Unmarshal(result, &asc)
	if err != nil {
		return nil, err
	}

	az.azureStorageConfig = &asc
	return &asc, nil
}

func (az *Azure) GetKey(labels map[string]string, n *clustercache.Node) models.Key {
	cfg, err := az.GetConfig()
	if err != nil {
		log.Infof("Error loading azure custom pricing information")
	}
	// azure defaults, see https://docs.microsoft.com/en-us/azure/aks/gpu-cluster
	gpuLabel := "accelerator"
	gpuLabelValue := "nvidia"
	if cfg.GpuLabel != "" {
		gpuLabel = cfg.GpuLabel
	}
	if cfg.GpuLabelValue != "" {
		gpuLabelValue = cfg.GpuLabelValue
	}
	return &azureKey{
		Labels:        labels,
		GPULabel:      gpuLabel,
		GPULabelValue: gpuLabelValue,
	}
}

// CreateString builds strings effectively
func createString(keys ...string) string {
	var b strings.Builder
	for _, key := range keys {
		b.WriteString(key)
	}
	return b.String()
}

// getConfigSource returns a human-readable string indicating the source of configuration
func getConfigSource(envVarName, envValue, defaultSource string) string {
	if envValue != "" {
		return "env:" + envVarName
	}
	return defaultSource
}

func transformMachineType(subCategory string, mt []string) []string {
	switch {
	case strings.Contains(subCategory, "Basic"):
		return []string{createString("Basic_", mt[0])}
	case len(mt) == 2:
		return []string{createString("Standard_", mt[0]), createString("Standard_", mt[1])}
	default:
		return []string{createString("Standard_", mt[0])}
	}
}

func addSuffix(mt string, suffixes ...string) []string {
	result := make([]string, len(suffixes))
	var suffix string
	parts := strings.Split(mt, "_")
	if len(parts) > 2 {
		for _, p := range parts[2:] {
			suffix = createString(suffix, "_", p)
		}
	}
	for i, s := range suffixes {
		result[i] = createString(parts[0], "_", parts[1], s, suffix)
	}
	return result
}

func getMachineTypeVariants(mt string) []string {
	switch {
	case mtStandardB.MatchString(mt):
		return []string{createString(mt, "s")}
	case mtStandardD.MatchString(mt):
		var result []string
		result = append(result, addSuffix(mt, "s")[0])
		dsType := strings.Replace(mt, "Standard_D", "Standard_DS", -1)
		result = append(result, dsType)
		result = append(result, addSuffix(dsType, "-1", "-2", "-4", "-8")...)
		return result
	case mtStandardE.MatchString(mt):
		return addSuffix(mt, "s", "-2s", "-4s", "-8s", "-16s", "-32s")
	case mtStandardF.MatchString(mt):
		return addSuffix(mt, "s")
	case mtStandardG.MatchString(mt):
		var result []string
		gsType := strings.Replace(mt, "Standard_G", "Standard_GS", -1)
		result = append(result, gsType)
		return append(result, addSuffix(gsType, "-4", "-8", "-16")...)
	case mtStandardL.MatchString(mt):
		return addSuffix(mt, "s")
	case mtStandardM.MatchString(mt) && strings.HasSuffix(mt, "ms"):
		base := strings.TrimSuffix(mt, "ms")
		return addSuffix(base, "-2ms", "-4ms", "-8ms", "-16ms", "-32ms", "-64ms")
	case mtStandardM.MatchString(mt) && (strings.HasSuffix(mt, "ls") || strings.HasSuffix(mt, "ts")):
		return []string{}
	case mtStandardM.MatchString(mt) && strings.HasSuffix(mt, "s"):
		base := strings.TrimSuffix(mt, "s")
		return addSuffix(base, "", "m")
	case mtStandardN.MatchString(mt):
		return addSuffix(mt, "s")
	}
	return []string{}
}

func (az *Azure) GetManagementPlatform() (string, error) {
	nodes := az.Clientset.GetAllNodes()

	if len(nodes) > 0 {
		n := nodes[0]
		providerID := n.SpecProviderID
		if strings.Contains(providerID, "aks") {
			return "aks", nil
		}
	}
	return "", nil
}

// DownloadPricingData uses provided azure "best guesses" for pricing
func (az *Azure) DownloadPricingData() error {
	az.DownloadPricingDataLock.Lock()
	defer az.DownloadPricingDataLock.Unlock()

	config, err := az.GetConfig()
	if err != nil {
		az.rateCardPricingError = err
		return err
	}

	// The environment overrides stay local to this download. The config is shared,
	// and NodePricing reads it without the pricing lock.
	billingAccount := config.AzureBillingAccount
	envBillingAccount := env.GetAzureBillingAccount()
	if envBillingAccount != "" {
		billingAccount = envBillingAccount
	}
	offerID := config.AzureOfferDurableID
	envOfferID := env.GetAzureOfferID()
	if envOfferID != "" {
		offerID = envOfferID
	}

	// Check for Azure rate card filter environment variables with backward compatibility
	locale := env.GetAzureLocale() // Defaults to "en-US"

	envCurrency := env.GetAzureCurrency()
	currency := config.CurrencyCode // Use config default
	if envCurrency != "" {
		currency = envCurrency // Override with environment variable if provided
	}

	envRegionInfo := env.GetAzureRegionInfo()
	regionInfo := config.AzureBillingRegion // Use config default
	if envRegionInfo != "" {
		regionInfo = envRegionInfo // Override with environment variable if provided
	}

	// Debug logging for rate card configuration
	log.Debugf("Azure rate card configuration: locale=%s (source: %s), currency=%s (source: %s), regionInfo=%s (source: %s)",
		locale, getConfigSource("AZURE_LOCALE", locale, "en-US"),
		currency, getConfigSource("AZURE_CURRENCY", envCurrency, "config"),
		regionInfo, getConfigSource("AZURE_REGION_INFO", envRegionInfo, "config"))

	// Load the service provider keys
	subscriptionID, clientID, clientSecret, tenantID := az.getAzureRateCardAuth(false, config)
	config.AzureSubscriptionID = subscriptionID
	config.AzureClientID = clientID
	config.AzureClientSecret = clientSecret
	config.AzureTenantID = tenantID

	var authorizer autorest.Authorizer

	azureEnv := determineCloudByRegion(az.ClusterRegion)

	if config.AzureClientID != "" && config.AzureClientSecret != "" && config.AzureTenantID != "" {
		credentialsConfig := NewClientCredentialsConfig(config.AzureClientID, config.AzureClientSecret, config.AzureTenantID, azureEnv)
		a, err := credentialsConfig.Authorizer()
		if err != nil {
			err = sanitizeError(err, config.AzureClientSecret)
			az.rateCardPricingError = err
			return err
		}
		authorizer = a
	}

	if authorizer == nil {
		a, err := auth.NewAuthorizerFromEnvironment()
		authorizer = a
		if err != nil {
			a, err := auth.NewAuthorizerFromFile(azureEnv.ResourceManagerEndpoint)
			if err != nil {
				err = sanitizeError(err, config.AzureClientSecret)
				az.rateCardPricingError = err
				return err
			}
			authorizer = a
		}
	}

	sClient := subscriptions.NewClientWithBaseURI(azureEnv.ResourceManagerEndpoint)
	sClient.Authorizer = authorizer

	rcClient := commerce.NewRateCardClientWithBaseURI(azureEnv.ResourceManagerEndpoint, config.AzureSubscriptionID)
	rcClient.Authorizer = authorizer

	providersClient := resources.NewProvidersClientWithBaseURI(azureEnv.ResourceManagerEndpoint, config.AzureSubscriptionID)
	providersClient.Authorizer = authorizer

	rateCardFilter := fmt.Sprintf("OfferDurableId eq '%s' and Currency eq '%s' and Locale eq '%s' and RegionInfo eq '%s'", odataQuote(offerID), odataQuote(currency), odataQuote(locale), odataQuote(regionInfo))

	// create a preparer (the same way rcClient.Get() does) so that we can log the azureRateCard URL
	log.Infof("Using azureRateCard query %s", rateCardFilter)
	rcPreparer, err := rcClient.GetPreparer(context.TODO(), rateCardFilter)
	if err != nil {
		// this isn't an error that necessitates a return, as we only need the preparer for an informational log
		log.Infof("Failed to get azureRateCard URL: %s", err)
	} else {
		log.Infof("Using azureRateCard URL %s", rcPreparer.URL.String())
	}

	// rate-card client is old, it can hang indefinitely in some cases
	// this happens on the main thread, so it may block the whole app
	// there is can be a better way to set timeout for the client
	ctx, cancel := context.WithTimeout(context.TODO(), 300*time.Second)
	defer cancel()
	result, err := rcClient.Get(ctx, rateCardFilter)
	if err != nil {
		log.Warnf("Error in pricing download query from API")
		err = sanitizeError(err, config.AzureClientSecret)
		az.rateCardPricingError = err
		return err
	}

	regions, err := getRegions("compute", sClient, providersClient, config.AzureSubscriptionID)
	if err != nil {
		log.Warnf("Error in pricing download regions from API")
		err = sanitizeError(err, config.AzureClientSecret)
		az.rateCardPricingError = err
		return err
	}

	baseCPUPrice := config.CPU
	allPrices := make(map[string]*AzurePricing)

	for _, v := range *result.Meters {
		pricings, err := convertMeterToPricings(v, regions, baseCPUPrice)
		if err != nil {
			log.Warnf("converting meter to pricings: %s", err.Error())
			continue
		}
		for key, pricing := range pricings {
			allPrices[key] = pricing
		}
	}
	addAzureFilePricing(allPrices, regions)
	ensureDiskClassFallbacks(allPrices)
	tierHourly := collectManagedDiskTierHourly(allPrices)
	removeManagedDiskTierEntries(allPrices)

	az.Pricing = allPrices
	az.managedDiskTierHourly = tierHourly
	az.pricingSource = rateCardPricingSource
	az.rateCardPricingError = nil

	// If we've got a billing account set, kick off downloading the custom pricing data.
	if billingAccount != "" {
		downloader := PriceSheetDownloader{
			TenantID:       config.AzureTenantID,
			ClientID:       config.AzureClientID,
			ClientSecret:   config.AzureClientSecret,
			BillingAccount: billingAccount,
			OfferID:        offerID,
			ConvertMeterInfo: func(meterInfo commerce.MeterInfo) (map[string]*AzurePricing, error) {
				return convertMeterToPricings(meterInfo, regions, baseCPUPrice)
			},
		}
		// The price sheet can take 5 minutes to generate, so we don't
		// want to hang onto the lock while we're waiting for it.
		go func() {
			ctx := context.Background()
			allPrices, err := downloader.GetPricing(ctx)

			az.DownloadPricingDataLock.Lock()
			defer az.DownloadPricingDataLock.Unlock()
			if err != nil {
				log.Errorf("Error downloading Azure price sheet: %s", err)
				az.priceSheetPricingError = err
				return
			}
			addAzureFilePricing(allPrices, regions)
			ensureDiskClassFallbacks(allPrices)
			tierHourly := collectManagedDiskTierHourly(allPrices)
			removeManagedDiskTierEntries(allPrices)
			az.Pricing = allPrices
			az.managedDiskTierHourly = tierHourly
			az.pricingSource = priceSheetPricingSource
			az.priceSheetPricingError = nil
		}()
	}

	return nil
}

func convertMeterToPricings(info commerce.MeterInfo, regions map[string]string, baseCPUPrice string) (map[string]*AzurePricing, error) {
	meterName := *info.MeterName
	meterRegion := *info.MeterRegion
	meterCategory := *info.MeterCategory
	meterSubCategory := *info.MeterSubCategory

	region, err := toRegionID(meterRegion, regions)
	if err != nil {
		// Skip this meter if we don't recognize the region.
		return nil, nil
	}

	isWindowsMeter := strings.Contains(meterSubCategory, "Windows")

	if strings.Contains(meterSubCategory, "Cloud Services") || strings.Contains(meterSubCategory, "CloudServices") {
		// This meter doesn't correspond to any pricings.
		return nil, nil
	}

	if strings.Contains(meterCategory, "Storage") {
		if strings.Contains(meterSubCategory, "HDD") || strings.Contains(meterSubCategory, "SSD") || strings.Contains(meterSubCategory, "Premium Files") {
			if len(info.MeterRates) < 1 {
				return nil, fmt.Errorf("missing rate info %+v", map[string]interface{}{"MeterSubCategory": *info.MeterSubCategory, "region": region})
			}
			var priceInUsd float64
			for _, rate := range info.MeterRates {
				priceInUsd += *rate
			}

			// Shared-disk mount fees are not modeled; skip so they cannot overwrite capacity prices.
			if strings.Contains(meterName, "Disk Mount") {
				log.Debugf("Azure shared disk mount pricing is not supported; skipping meter %q in region %s", meterName, region)
				return nil, nil
			}

			results := make(map[string]*AzurePricing)

			if storageClass, redundancy, tier, ok := parseManagedDiskMeter(meterName); ok {
				tierKey := diskTierKey(region, storageClass, redundancy, tier)
				// Store whole-disk hourly cost so AllNodePricing stays in hourly units.
				// PVPricing converts to effective $/GiB-hour using the PV's reported size.
				hourly := tierHourlyFromMonthly(priceInUsd)
				priceStr := formatPrice(hourly)
				log.Debugf("Adding PV tier key: %s, HourlyCost: %s (monthly %g)", tierKey, priceStr, priceInUsd)
				results[tierKey] = &AzurePricing{
					PV: &models.PV{
						Cost:   priceStr,
						Class:  storageClass,
						Region: region,
						Size:   tier,
					},
				}

				// Maintain a class-level linearized $/GiB-hour fallback from the
				// smallest catalog LRS tier so size-unknown PVs still resolve.
				if redundancy == azureDiskRedundancyLRS {
					if smallest, ok := smallestDiskTier(storageClass); ok && smallest.Name == tier {
						rate := effectiveGiBHourRateFromHourly(hourly, float64(smallest.SizeGiB))
						classKey := diskClassKey(region, storageClass)
						rateStr := formatPrice(rate)
						log.Debugf("Adding PV class fallback key: %s, Cost: %s", classKey, rateStr)
						results[classKey] = &AzurePricing{
							PV: &models.PV{
								Cost:   rateStr,
								Class:  storageClass,
								Region: region,
							},
						}
					}
				}
				return results, nil
			}

			if strings.Contains(meterName, "LRS Provisioned") {
				// rate is in disk per month; Premium Files uses provisioned capacity.
				// Keep historical linearization against 32 GiB for Azure Files Premium.
				pricePerHour := priceInUsd / timeutil.HoursPerMonth / 32.0
				priceStr := formatPrice(pricePerHour)
				key := diskClassKey(region, AzureFilePremiumStorageClass)
				log.Debugf("Adding PV.Key: %s, Cost: %s", key, priceStr)
				return map[string]*AzurePricing{
					key: {
						PV: &models.PV{
							Cost:   priceStr,
							Region: region,
						},
					},
				}, nil
			}
		}
	}

	if !strings.Contains(meterCategory, "Virtual Machines") {
		return nil, nil
	}

	usageType := ""
	if !strings.Contains(meterName, "Low Priority") {
		usageType = "ondemand"
	} else {
		usageType = "preemptible"
	}

	var instanceTypes []string
	name := strings.TrimSuffix(meterName, " Low Priority")
	instanceType := strings.Split(name, "/")
	for _, it := range instanceType {
		if strings.Contains(meterSubCategory, "Promo") {
			it = it + " Promo"
		}
		instanceTypes = append(instanceTypes, strings.Replace(it, " ", "_", 1))
	}

	instanceTypes = transformMachineType(meterSubCategory, instanceTypes)
	if strings.Contains(name, "Expired") {
		instanceTypes = []string{}
	}

	var priceInUsd float64

	if len(info.MeterRates) < 1 {
		return nil, fmt.Errorf("missing rate info %+v", map[string]interface{}{"MeterSubCategory": *info.MeterSubCategory, "region": region})
	}
	for _, rate := range info.MeterRates {
		priceInUsd += *rate
	}
	priceStr := fmt.Sprintf("%f", priceInUsd)
	results := make(map[string]*AzurePricing)
	for _, instanceType := range instanceTypes {
		key := fmt.Sprintf("%s,%s,%s", region, instanceType, usageType)
		if isWindowsMeter {
			key = fmt.Sprintf("%s,%s,%s,%s", region, instanceType, usageType, azureWindowsOS)
		}
		pricing := &AzurePricing{
			Node: &models.Node{
				Cost:         priceStr,
				BaseCPUPrice: baseCPUPrice,
				UsageType:    usageType,
			},
		}
		results[key] = pricing
	}
	return results, nil

}

func addAzureFilePricing(prices map[string]*AzurePricing, regions map[string]string) {
	// There is no easy way of supporting Standard Azure-File, because it's billed per used GB
	// this will set the price to "0" as a workaround to not spam with `Persistent Volume pricing not found for` error
	// check https://github.com/opencost/opencost/issues/159 for more information (same problem on AWS)
	zeroPrice := "0.0"
	for region := range regions {
		key := region + "," + AzureFileStandardStorageClass
		log.Debugf("Adding PV.Key: %s, Cost: %s", key, zeroPrice)
		prices[key] = &AzurePricing{
			PV: &models.PV{
				Cost:   zeroPrice,
				Region: region,
			},
		}
	}
}

// ensureDiskClassFallbacks fills missing region,storageClass linearized $/GiB-hour
// keys from the smallest available LRS tier meter for that class. Needed when the
// Rate Card omits the absolute smallest catalog tier (e.g. P1) but includes P4.
// Tier keys store whole-disk hourly cost; class keys store $/GiB-hour.
func ensureDiskClassFallbacks(prices map[string]*AzurePricing) {
	type candidate struct {
		sizeGiB int
		hourly  float64
		region  string
		class   string
	}
	best := map[string]candidate{} // key: region,class

	for key, pricing := range prices {
		if pricing == nil || pricing.PV == nil {
			continue
		}
		parts := strings.Split(key, ",")
		if len(parts) != 4 {
			continue
		}
		region, class, redundancy, tierName := parts[0], parts[1], parts[2], parts[3]
		if redundancy != azureDiskRedundancyLRS {
			continue
		}
		tiers := tiersForStorageClass(class)
		var sizeGiB int
		found := false
		for _, tier := range tiers {
			if tier.Name == tierName {
				sizeGiB = tier.SizeGiB
				found = true
				break
			}
		}
		if !found {
			continue
		}
		hourly, err := parsePrice(pricing.PV.Cost)
		if err != nil {
			continue
		}
		ck := diskClassKey(region, class)
		if existing, ok := best[ck]; ok && existing.sizeGiB <= sizeGiB {
			continue
		}
		best[ck] = candidate{sizeGiB: sizeGiB, hourly: hourly, region: region, class: class}
	}

	for ck, c := range best {
		if existing, ok := prices[ck]; ok && existing != nil && existing.PV != nil && existing.PV.Cost != "" {
			continue
		}
		rate := effectiveGiBHourRateFromHourly(c.hourly, float64(c.sizeGiB))
		rateStr := formatPrice(rate)
		log.Debugf("Adding PV class fallback key from available tiers: %s, Cost: %s", ck, rateStr)
		prices[ck] = &AzurePricing{
			PV: &models.PV{
				Cost:   rateStr,
				Class:  c.class,
				Region: c.region,
			},
		}
	}
}

// collectManagedDiskTierHourly collects the hourly cost of managed disk tiers from the provided pricing data.
func collectManagedDiskTierHourly(prices map[string]*AzurePricing) map[string]float64 {
	tierHourly := map[string]float64{}
	for key, pricing := range prices {
		if !isManagedDiskTierKey(key) || pricing == nil || pricing.PV == nil || pricing.PV.Cost == "" {
			continue
		}
		hourly, err := parsePrice(pricing.PV.Cost)
		if err != nil {
			continue
		}
		tierHourly[key] = hourly
	}
	return tierHourly
}

// removeManagedDiskTierEntries removes managed disk tier entries from the provided pricing data.
func removeManagedDiskTierEntries(prices map[string]*AzurePricing) {
	for key := range prices {
		if isManagedDiskTierKey(key) {
			delete(prices, key)
		}
	}
}

// determineCloudByRegion uses region name to pick the correct Cloud Environment for the azure provider to use
func determineCloudByRegion(region string) azure.Environment {
	lcRegion := strings.ToLower(region)
	if strings.Contains(lcRegion, "china") {
		return azure.ChinaCloud
	}
	if strings.Contains(lcRegion, "gov") || strings.Contains(lcRegion, "dod") {
		return azure.USGovernmentCloud
	}
	// Default to public cloud
	return azure.PublicCloud
}

// NewClientCredentialsConfig creates an AuthorizerConfig object configured to obtain an Authorizer through Client Credentials.
func NewClientCredentialsConfig(clientID string, clientSecret string, tenantID string, env azure.Environment) auth.ClientCredentialsConfig {
	return auth.ClientCredentialsConfig{
		ClientID:     clientID,
		ClientSecret: clientSecret,
		TenantID:     tenantID,
		Resource:     env.ResourceManagerEndpoint,
		AADEndpoint:  env.ActiveDirectoryEndpoint,
	}
}

// addPricing caches azurePricing under features. The caller must hold
// DownloadPricingDataLock for writing.
func (az *Azure) addPricing(features string, azurePricing *AzurePricing) {
	if az.Pricing == nil {
		az.Pricing = map[string]*AzurePricing{}
	}
	az.Pricing[features] = azurePricing
}

// RefreshCustomPricing reloads BaseCPUPrice on all cached entries from config.
// Avoids a full Azure Rate Card API re-download.
func (az *Azure) RefreshCustomPricing() error {
	az.DownloadPricingDataLock.Lock()
	defer az.DownloadPricingDataLock.Unlock()
	config, err := az.GetConfig()
	if err != nil {
		return err
	}
	for _, p := range az.Pricing {
		if p.Node != nil {
			p.Node.BaseCPUPrice = config.CPU
		}
	}
	return nil
}

// AllNodePricing returns the Azure pricing objects stored
func (az *Azure) AllNodePricing() (interface{}, error) {
	return az.pricingSnapshot(), nil
}

// pricingSnapshot copies the cache, including the Node and PV behind each entry,
// so the result can be read after the lock is released while the cache changes.
func (az *Azure) pricingSnapshot() map[string]*AzurePricing {
	az.DownloadPricingDataLock.RLock()
	defer az.DownloadPricingDataLock.RUnlock()

	if az.Pricing == nil {
		return nil
	}
	snapshot := make(map[string]*AzurePricing, len(az.Pricing))
	for key, pricing := range az.Pricing {
		if pricing != nil {
			pricing = &AzurePricing{Node: copyOf(pricing.Node), PV: copyOf(pricing.PV)}
		}
		snapshot[key] = pricing
	}
	return snapshot
}

// copyOf returns a pointer to a shallow copy of *v, or nil if v is nil.
func copyOf[T any](v *T) *T {
	if v == nil {
		return nil
	}
	c := *v
	return &c
}

// cachedNodePricing returns a copy of the node cached under key. The copy is
// taken under the lock because cached nodes are updated in place.
func (az *Azure) cachedNodePricing(key string) (*models.Node, bool) {
	az.DownloadPricingDataLock.RLock()
	defer az.DownloadPricingDataLock.RUnlock()

	pricing, ok := az.Pricing[key]
	if !ok {
		return nil, false
	}
	return copyOf(pricing.Node), true
}

// storeNodePricing caches node under key and returns a copy of the cached node.
// A price stored by someone else while node was being fetched is kept.
func (az *Azure) storeNodePricing(key string, node *models.Node) *models.Node {
	az.DownloadPricingDataLock.Lock()
	defer az.DownloadPricingDataLock.Unlock()

	if pricing, ok := az.Pricing[key]; ok {
		return copyOf(pricing.Node)
	}
	az.addPricing(key, &AzurePricing{Node: node})
	return copyOf(node)
}

// withGPUCount sets the GPU count for azKey on node. The count belongs to the
// Kubernetes node rather than to the price, so node must not be a cached entry.
func withGPUCount(node *models.Node, azKey *azureKey) *models.Node {
	if azKey.isValidGPUNode() {
		node.GPU = azKey.GetGPUCount()
	}
	return node
}

// NodePricing returns Azure pricing data for a single node
func (az *Azure) NodePricing(key models.Key) (*models.Node, models.PricingMetadata, error) {
	meta := models.PricingMetadata{}

	azKey, ok := key.(*azureKey)
	if !ok {
		return nil, meta, fmt.Errorf("azure: NodePricing: key is of type %T", key)
	}
	config, _ := az.GetConfig()

	slv, ok := azKey.Labels[config.SpotLabel]
	isSpot := ok && slv == config.SpotLabelValue && config.SpotLabel != "" && config.SpotLabelValue != ""

	isWindows := isWindowsNode(azKey.Labels)

	features := strings.Split(azKey.Features(), ",")
	region := features[0]
	instance := features[1]
	var featureString string
	if isSpot {
		if isWindows {
			featureString = fmt.Sprintf("%s,%s,spot,%s", region, instance, azureWindowsOS)
		} else {
			featureString = fmt.Sprintf("%s,%s,spot", region, instance)
		}
	} else {
		featureString = azKey.Features()
	}

	if n, ok := az.cachedNodePricing(featureString); ok {
		log.Debugf("Returning pricing for node %s: %+v from key %s", azKey, n, azKey.Features())
		return withGPUCount(n, azKey), meta, nil
	}
	log.Debugf("Could not find pricing for node %s from key %s", azKey, azKey.Features())

	// The lock is not held here, so a slow price lookup doesn't block other callers.
	cost, err := getRetailPrice(region, instance, config.CurrencyCode, isSpot, isWindows)

	if err != nil {
		log.DedupedWarningf(5, "failed to retrieve retail pricing: %s", err)
	} else {
		node := &models.Node{Cost: cost}
		if isSpot {
			node.UsageType = "spot"
		}
		return withGPUCount(az.storeNodePricing(featureString, node), azKey), meta, nil
	}

	log.DedupedWarningf(5, "No pricing data found for node %s from key %s", azKey, azKey.Features())

	c, err := az.GetConfig()
	if err != nil {
		return nil, meta, fmt.Errorf("No default pricing data available")
	}

	var vcpuCost string
	var ramCost string
	var gpuCost string

	if isSpot {
		vcpuCost = c.SpotCPU
		ramCost = c.SpotRAM
		gpuCost = c.SpotGPU
	} else {
		vcpuCost = c.CPU
		ramCost = c.RAM
		gpuCost = c.GPU
	}

	// GPU Node
	if azKey.isValidGPUNode() {
		return &models.Node{
			VCPUCost:         vcpuCost,
			RAMCost:          ramCost,
			UsesBaseCPUPrice: true,
			GPUCost:          gpuCost,
			GPU:              azKey.GetGPUCount(),
		}, meta, nil
	}

	// Serverless Node. This is an Azure Container Instance, and no pods can be
	// scheduled to this node. Azure does not charge for this node. Set costs to
	// zero.
	if azKey.Labels["kubernetes.io/hostname"] == "virtual-node-aci-linux" {
		return &models.Node{
			VCPUCost: "0",
			RAMCost:  "0",
		}, meta, nil
	}

	// Regular Node
	return &models.Node{
		VCPUCost:         vcpuCost,
		RAMCost:          ramCost,
		UsesBaseCPUPrice: true,
	}, meta, nil
}

// Stubbed NetworkPricing for Azure. Pull directly from azure.json for now
func (az *Azure) NetworkPricing() (*models.Network, error) {
	cpricing, err := az.Config.GetCustomPricingData()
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

// LoadBalancerPricing on Azure, LoadBalancer services correspond to public IPs. For now the pricing of LoadBalancer
// services will be that of a standard static public IP https://azure.microsoft.com/en-us/pricing/details/ip-addresses/.
// Azure still has load balancers which follow the standard pricing scheme based on rules
// https://azure.microsoft.com/en-us/pricing/details/load-balancer/, they are created on a per-cluster basis.
func (azr *Azure) LoadBalancerPricing() (*models.LoadBalancer, error) {
	return &models.LoadBalancer{
		Cost: 0.005,
	}, nil
}

type azurePvKey struct {
	Labels                 map[string]string
	StorageClass           string
	StorageDriver          string
	StorageClassParameters map[string]string
	DefaultRegion          string
	ProviderId             string
	SizeGiB                float64
	DiskStorageClass       string // premium_ssd / standard_ssd / standard_hdd when managed disk
	DiskRedundancy         string // LRS / ZRS when managed disk
	IsAzureFiles           bool
}

func (az *Azure) GetPVKey(pv *clustercache.PersistentVolume, parameters map[string]string, defaultRegion string) models.PVKey {
	providerID := ""
	if pv.Spec.AzureDisk != nil {
		providerID = pv.Spec.AzureDisk.DiskName
	}
	storageDriver := ""
	if pv.Spec.CSI != nil {
		storageDriver = pv.Spec.CSI.Driver
	}
	key := &azurePvKey{
		Labels:                 pv.Labels,
		StorageClass:           pv.Spec.StorageClassName,
		StorageDriver:          storageDriver,
		StorageClassParameters: parameters,
		DefaultRegion:          defaultRegion,
		ProviderId:             providerID,
		SizeGiB:                pvSizeGiB(pv),
	}
	key.resolveSKU()
	return key
}

func (key *azurePvKey) ID() string {
	return key.ProviderId
}

func (key *azurePvKey) GetStorageClass() string {
	return key.StorageClass
}

// resolveSKU populates DiskStorageClass / DiskRedundancy / IsAzureFiles from
// StorageClass parameters (CSI skuname, legacy storageaccounttype, or file skuName).
func (key *azurePvKey) resolveSKU() {
	if key.StorageClassParameters == nil {
		return
	}

	switch strings.ToLower(key.StorageDriver) {
	case "file.csi.azure.com":
		// Azure files (StorageAccount) driver
		fileSku := key.StorageClassParameters["skuName"]
		if fileSku == "" {
			fileSku = key.StorageClassParameters["skuname"]
		}
		if strings.EqualFold(fileSku, "Premium_LRS") {
			key.DiskStorageClass = AzureFilePremiumStorageClass
			key.IsAzureFiles = true
		} else if strings.EqualFold(fileSku, "Standard_LRS") {
			key.DiskStorageClass = AzureFileStandardStorageClass
			key.IsAzureFiles = true
		}
	case "disk.csi.azure.com":
		// ManagedDisk driver
		diskSku := key.StorageClassParameters["storageaccounttype"]
		if diskSku == "" {
			diskSku = key.StorageClassParameters["skuname"]
		}
		if diskSku == "" {
			diskSku = key.StorageClassParameters["skuName"]
		}
		if diskSku != "" {
			if sku, ok := resolveDiskSKU(diskSku); ok {
				key.DiskStorageClass = sku.StorageClass
				key.DiskRedundancy = sku.Redundancy
				key.IsAzureFiles = false
			}
		}
	default:
		// legacy detection
		diskParam := key.StorageClassParameters["storageaccounttype"]
		if diskParam == "" {
			diskParam = key.StorageClassParameters["skuname"]
		}
		if diskParam != "" {
			if sku, ok := resolveDiskSKU(diskParam); ok {
				key.DiskStorageClass = sku.StorageClass
				key.DiskRedundancy = sku.Redundancy
				return
			}
		}
		fileSKU := key.StorageClassParameters["skuName"]
		if strings.EqualFold(fileSKU, "Premium_LRS") {
			key.DiskStorageClass = AzureFilePremiumStorageClass
			key.IsAzureFiles = true
		} else if strings.EqualFold(fileSKU, "Standard_LRS") {
			key.DiskStorageClass = AzureFileStandardStorageClass
			key.IsAzureFiles = true
		}
	}
}

func (key *azurePvKey) region() string {
	if region, ok := util.GetRegion(key.Labels); ok {
		return region
	}
	return key.DefaultRegion
}

func (key *azurePvKey) legacyStorageClass() string {
	if key.StorageClassParameters == nil {
		return ""
	}
	storageClass := key.StorageClassParameters["storageaccounttype"]
	if storageClass == "" {
		storageClass = key.StorageClassParameters["skuname"]
	}
	if storageClass != "" {
		return storageClass
	}
	fileSKU := key.StorageClassParameters["skuName"]
	if strings.EqualFold(fileSKU, "Premium_LRS") {
		return AzureFilePremiumStorageClass
	}
	if strings.EqualFold(fileSKU, "Standard_LRS") {
		return AzureFileStandardStorageClass
	}
	return ""
}

func (key *azurePvKey) Features() string {
	if key.DiskStorageClass == "" {
		key.resolveSKU()
	}
	storageClass := key.DiskStorageClass
	if storageClass == "" {
		storageClass = key.legacyStorageClass()
	}
	return diskClassKey(key.region(), storageClass)
}

func (*Azure) GetAddresses() ([]byte, error) {
	return nil, nil
}

func (az *Azure) GetDisks() ([]byte, error) {
	disks, err := az.getDisks()
	if err != nil {
		return nil, err
	}

	return json.Marshal(disks)
}

func (az *Azure) getDisks() ([]*compute.Disk, error) {
	config, err := az.GetConfig()
	if err != nil {
		return nil, err
	}

	// Load the service provider keys
	subscriptionID, clientID, clientSecret, tenantID := az.getAzureRateCardAuth(false, config)
	config.AzureSubscriptionID = subscriptionID
	config.AzureClientID = clientID
	config.AzureClientSecret = clientSecret
	config.AzureTenantID = tenantID

	var authorizer autorest.Authorizer

	azureEnv := determineCloudByRegion(az.ClusterRegion)

	if config.AzureClientID != "" && config.AzureClientSecret != "" && config.AzureTenantID != "" {
		credentialsConfig := NewClientCredentialsConfig(config.AzureClientID, config.AzureClientSecret, config.AzureTenantID, azureEnv)
		a, err := credentialsConfig.Authorizer()
		if err != nil {
			err = sanitizeError(err, config.AzureClientSecret)
			az.rateCardPricingError = err
			return nil, err
		}
		authorizer = a
	}

	if authorizer == nil {
		a, err := auth.NewAuthorizerFromEnvironment()
		authorizer = a
		if err != nil {
			a, err := auth.NewAuthorizerFromFile(azureEnv.ResourceManagerEndpoint)
			if err != nil {
				err = sanitizeError(err, config.AzureClientSecret)
				az.rateCardPricingError = err
				return nil, err
			}
			authorizer = a
		}
	}
	client := compute.NewDisksClient(config.AzureSubscriptionID)
	client.Authorizer = authorizer

	ctx := context.TODO()

	var disks []*compute.Disk

	diskPage, err := client.List(ctx)
	if err != nil {
		return nil, fmt.Errorf("error getting disks: %v", sanitizeError(err, config.AzureClientSecret))
	}

	for diskPage.NotDone() {
		for _, d := range diskPage.Values() {
			d := d
			disks = append(disks, &d)
		}
		err := diskPage.NextWithContext(context.Background())
		if err != nil {
			return nil, fmt.Errorf("error getting next page: %v", sanitizeError(err, config.AzureClientSecret))
		}
	}

	return disks, nil
}

func (az *Azure) isDiskOrphaned(disk *compute.Disk) bool {
	//TODO: needs better algorithm
	return disk.DiskState == "Unattached" || disk.DiskState == "Reserved"
}

func (az *Azure) GetOrphanedResources() ([]models.OrphanedResource, error) {
	disks, err := az.getDisks()
	if err != nil {
		return nil, err
	}

	var orphanedResources []models.OrphanedResource

	for _, d := range disks {
		if az.isDiskOrphaned(d) {
			cost, err := az.findCostForDisk(d)
			if err != nil {
				return nil, err
			}

			diskName := ""
			if d.Name != nil {
				diskName = *d.Name
			}

			diskRegion := ""
			if d.Location != nil {
				diskRegion = *d.Location
			}

			var diskSize int64
			if d.DiskSizeGB != nil {
				diskSize = int64(*d.DiskSizeGB)
			}

			desc := map[string]string{}
			for k, v := range d.Tags {
				if v == nil {
					desc[k] = ""
				} else {
					desc[k] = *v
				}
			}

			or := models.OrphanedResource{
				Kind:        "disk",
				Region:      diskRegion,
				Description: desc,
				Size:        &diskSize,
				DiskName:    diskName,
				MonthlyCost: &cost,
			}
			orphanedResources = append(orphanedResources, or)
		}
	}

	return orphanedResources, nil
}

func (az *Azure) findCostForDisk(d *compute.Disk) (float64, error) {
	az.DownloadPricingDataLock.RLock()
	defer az.DownloadPricingDataLock.RUnlock()

	if d == nil {
		return 0.0, fmt.Errorf("disk is empty")
	}

	if d.Sku == nil {
		return 0.0, fmt.Errorf("disk sku is nil")
	}

	loc := ""
	if d.Location != nil {
		loc = *d.Location
	}

	if d.DiskProperties == nil {
		return 0.0, fmt.Errorf("disk properties are nil")
	}
	if d.DiskSizeGB == nil {
		return 0.0, fmt.Errorf("disk size is nil")
	}
	sizeGiB := float64(*d.DiskSizeGB)

	if sku, ok := resolveDiskSKU(string(d.Sku.Name)); ok {
		tier, ok := selectDiskTier(sku.StorageClass, sizeGiB)
		if !ok {
			return 0.0, fmt.Errorf("failed to select disk tier for sku %s size %g", d.Sku.Name, sizeGiB)
		}
		hasPrice := func(tierName string) bool {
			_, ok := az.managedDiskTierHourly[diskTierKey(loc, sku.StorageClass, sku.Redundancy, tierName)]
			return ok
		}
		pricedTier, ok := pickSizedOrLargerAvailableTier(sku.StorageClass, tier.Name, hasPrice)
		if ok {
			if pricedTier.Name != tier.Name {
				log.Warnf("Azure disk tier meter %s missing for %s %s; using next available larger tier %s",
					tier.Name, sku.StorageClass, sku.Redundancy, pricedTier.Name)
			}
			tierKey := diskTierKey(loc, sku.StorageClass, sku.Redundancy, pricedTier.Name)
			hourly, ok := az.managedDiskTierHourly[tierKey]
			if !ok {
				return 0.0, fmt.Errorf("failed to find pricing for key: %s", tierKey)
			}
			return hourly * timeutil.HoursPerMonth, nil
		}
		if sku.Redundancy == azureDiskRedundancyZRS {
			log.Warnf("Azure ZRS disk pricing unavailable for %s size %g; falling back to LRS class rate", loc, sizeGiB)
		} else {
			log.Warnf("Azure disk tier pricing unavailable for %s; falling back to linearized class rate",
				diskTierKey(loc, sku.StorageClass, sku.Redundancy, tier.Name))
		}
		// Fall back to linearized class rate × size when no tier meter is available.
		classKey := diskClassKey(loc, sku.StorageClass)
		if p, ok := az.Pricing[classKey]; ok && p != nil && p.PV != nil {
			diskPricePerGBHour, err := parsePrice(p.PV.Cost)
			if err != nil {
				return 0.0, fmt.Errorf("error converting to float: %s", err)
			}
			return diskPricePerGBHour * timeutil.HoursPerMonth * sizeGiB, nil
		}
		return 0.0, fmt.Errorf("failed to find pricing for key: %s", diskTierKey(loc, sku.StorageClass, sku.Redundancy, tier.Name))
	}

	// Unknown / custom SKU names: preserve legacy class-key lookup.
	storageClass := string(d.Sku.Name)
	key := loc + "," + storageClass
	if p, ok := az.Pricing[key]; !ok || p == nil {
		return 0.0, fmt.Errorf("failed to find pricing for key: %s", key)
	}
	if az.Pricing[key].PV == nil {
		return 0.0, fmt.Errorf("pricing for key '%s' has nil PV", key)
	}
	diskPricePerGBHour, err := parsePrice(az.Pricing[key].PV.Cost)
	if err != nil {
		return 0.0, fmt.Errorf("error converting to float: %s", err)
	}
	return diskPricePerGBHour * timeutil.HoursPerMonth * sizeGiB, nil
}

func (az *Azure) ClusterInfo() (map[string]string, error) {
	remoteEnabled := env.IsRemoteEnabled()

	m := make(map[string]string)
	m["name"] = "Azure Cluster #1"
	c, err := az.GetConfig()
	if err != nil {
		return nil, err
	}
	if c.ClusterName != "" {
		m["name"] = c.ClusterName
	}
	m["provider"] = opencost.AzureProvider
	m["account"] = az.ClusterAccountID
	m["region"] = az.ClusterRegion
	m["remoteReadEnabled"] = strconv.FormatBool(remoteEnabled)
	m["id"] = coreenv.GetClusterID()
	return m, nil

}

func (az *Azure) UpdateConfigFromConfigMap(a map[string]string) (*models.CustomPricing, error) {
	return az.Config.UpdateFromMap(a)
}

func (az *Azure) UpdateConfig(r io.Reader, updateType string) (*models.CustomPricing, error) {
	return az.Config.Update(func(c *models.CustomPricing) error {
		if updateType == AzureStorageUpdateType {
			asc := &AzureStorageConfig{}
			err := json.NewDecoder(r).Decode(&asc)
			if err != nil {
				return fmt.Errorf("error decoding AzureStorageConfig: %s", err)
			}

			c.AzureStorageSubscriptionID = asc.SubscriptionId
			c.AzureStorageAccount = asc.AccountName
			if asc.AccessKey != "" {
				c.AzureStorageAccessKey = asc.AccessKey
			}
			c.AzureStorageContainer = asc.ContainerName
			c.AzureContainerPath = asc.ContainerPath
			c.AzureCloud = asc.AzureCloud
		} else {
			// This will block if not in a goroutine. It calls GetConfig(), which
			// in turn calls GetCustomPricingData, which acquires the same lock
			// that is acquired by az.Config.Update, which is the function to
			// which this function gets passed, and subsequently called. Booo.
			defer func() {
				go az.DownloadPricingData()
			}()

			a := make(map[string]interface{})
			err := json.NewDecoder(r).Decode(&a)
			if err != nil {
				return fmt.Errorf("error decoding AzureStorageConfig: %s", err)
			}

			for k, v := range a {
				// Just so we consistently supply / receive the same values, uppercase the first letter.
				kUpper := utils.ToTitle.String(k)
				vstr, ok := v.(string)
				if ok {
					err := models.SetCustomPricingField(c, kUpper, vstr)
					if err != nil {
						return fmt.Errorf("error setting custom pricing field on AzureStorageConfig: %s", err)
					}
				} else {
					return fmt.Errorf("type error while updating config for %s", kUpper)
				}
			}
		}

		if env.IsRemoteEnabled() {
			err := utils.UpdateClusterMeta(coreenv.GetClusterID(), c.ClusterName)
			if err != nil {
				return fmt.Errorf("error updating cluster metadata: %s", err)
			}
		}

		return nil
	})
}

func (az *Azure) GetConfig() (*models.CustomPricing, error) {
	c, err := az.Config.GetCustomPricingData()
	if err != nil {
		return nil, err
	}
	if c.Discount == "" {
		c.Discount = "0%"
	}
	if c.NegotiatedDiscount == "" {
		c.NegotiatedDiscount = "0%"
	}
	if c.CurrencyCode == "" {
		c.CurrencyCode = "USD"
	}
	if c.AzureBillingRegion == "" {
		c.AzureBillingRegion = "US"
	}
	// Default to pay-as-you-go Durable offer id
	if c.AzureOfferDurableID == "" {
		c.AzureOfferDurableID = "MS-AZR-0003p"
	}
	if c.SpotLabel == "" {
		c.SpotLabel = defaultSpotLabel
	}
	if c.SpotLabelValue == "" {
		c.SpotLabelValue = defaultSpotLabelValue
	}
	return c, nil
}

func (az *Azure) ApplyReservedInstancePricing(nodes map[string]*models.Node) {

}

func (az *Azure) GpuPricing(nodeLabels map[string]string) (string, error) {
	return "", nil
}

func (az *Azure) PVPricing(pvk models.PVKey) (*models.PV, error) {
	az.DownloadPricingDataLock.RLock()
	defer az.DownloadPricingDataLock.RUnlock()

	if key, ok := pvk.(*azurePvKey); ok {
		return az.pvPricingFromAzureKey(key)
	}

	pricing, ok := az.Pricing[pvk.Features()]
	if !ok {
		log.Debugf("Persistent Volume pricing not found for %s: %s", pvk.GetStorageClass(), pvk.Features())
		return &models.PV{}, nil
	}
	return pricing.PV, nil
}

// pvPricingFromAzureKey returns an effective $/GiB-hour rate for the PV.
// Managed disks use Azure size-tier meters; the rate is chosen so that
// rate × reportedSizeGiB × hours equals the tier's hourly cost.
func (az *Azure) pvPricingFromAzureKey(key *azurePvKey) (*models.PV, error) {
	if key.DiskStorageClass == "" {
		key.resolveSKU()
	}
	region := key.region()

	if key.IsAzureFiles || key.DiskStorageClass == AzureFilePremiumStorageClass || key.DiskStorageClass == AzureFileStandardStorageClass {
		pricing, ok := az.Pricing[diskClassKey(region, key.DiskStorageClass)]
		if !ok || pricing == nil || pricing.PV == nil {
			log.Debugf("Persistent Volume pricing not found for %s (%s): %s", key.GetStorageClass(), key.StorageDriver, key.Features())
			return &models.PV{}, nil
		}
		return pricing.PV, nil
	}

	if key.DiskStorageClass == "" {
		legacyStorageClass := key.legacyStorageClass()
		if legacyStorageClass != "" {
			pricing, ok := az.Pricing[diskClassKey(region, legacyStorageClass)]
			if ok && pricing != nil && pricing.PV != nil {
				return pricing.PV, nil
			}
		}
		log.Debugf("Persistent Volume pricing not found for %s (%s): %s", key.GetStorageClass(), key.StorageDriver, key.Features())
		return &models.PV{}, nil
	}

	redundancy := key.DiskRedundancy
	if redundancy == "" {
		redundancy = azureDiskRedundancyLRS
	}

	if key.SizeGiB > 0 {
		tier, ok := selectDiskTier(key.DiskStorageClass, key.SizeGiB)
		if !ok {
			log.Warnf("No disk tier for storage class %s (%s) size %g; falling back to class rate", key.DiskStorageClass, key.StorageDriver, key.SizeGiB)
			return az.pvClassFallback(region, key.DiskStorageClass, redundancy)
		}
		hasPrice := func(tierName string) bool {
			_, ok := az.managedDiskTierHourly[diskTierKey(region, key.DiskStorageClass, redundancy, tierName)]
			return ok
		}
		pricedTier, ok := pickSizedOrLargerAvailableTier(key.DiskStorageClass, tier.Name, hasPrice)
		if !ok {
			log.Warnf("Persistent Volume tier pricing not found for %s (%s) size %g (%s); falling back to class rate",
				diskTierKey(region, key.DiskStorageClass, redundancy, tier.Name), key.StorageDriver, key.SizeGiB, redundancy)
			return az.pvClassFallback(region, key.DiskStorageClass, redundancy)
		}
		if pricedTier.Name != tier.Name {
			log.Warnf("Azure disk tier meter %s missing for %s; using next available larger tier %s",
				tier.Name, diskClassKey(region, key.DiskStorageClass), pricedTier.Name)
		}
		tierKey := diskTierKey(region, key.DiskStorageClass, redundancy, pricedTier.Name)
		hourly, ok := az.managedDiskTierHourly[tierKey]
		if !ok {
			log.Warnf("Persistent Volume tier pricing not found for %s (%s) size %g (%s); falling back to class rate",
				tierKey, key.StorageDriver, key.SizeGiB, redundancy)
			return az.pvClassFallback(region, key.DiskStorageClass, redundancy)
		}
		rate := effectiveGiBHourRateFromHourly(hourly, key.SizeGiB)
		return &models.PV{
			Cost:   formatPrice(rate),
			Class:  key.DiskStorageClass,
			Region: region,
			Size:   strconv.FormatFloat(key.SizeGiB, 'f', -1, 64),
		}, nil
	}

	if redundancy == azureDiskRedundancyZRS {
		log.Warnf("Persistent Volume size unknown for ZRS volume %s; using LRS linearized class rate", key.Features())
	} else {
		log.Debugf("Persistent Volume size unknown for %s; using linearized class rate", key.Features())
	}
	return az.pvClassFallback(region, key.DiskStorageClass, redundancy)
}

func (az *Azure) pvClassFallback(region, storageClass, redundancy string) (*models.PV, error) {
	if redundancy == azureDiskRedundancyZRS {
		log.Warnf("Azure ZRS class-level pricing is unavailable; using LRS linearized rate for %s,%s", region, storageClass)
	}
	pricing, ok := az.Pricing[diskClassKey(region, storageClass)]
	if !ok || pricing == nil || pricing.PV == nil {
		log.Debugf("Persistent Volume pricing not found for %s,%s", region, storageClass)
		return &models.PV{}, nil
	}
	return pricing.PV, nil
}

func (az *Azure) ServiceAccountStatus() *models.ServiceAccountStatus {
	return az.ServiceAccountChecks.GetStatus()
}

const (
	rateCardPricingSource   = "Rate Card API"
	priceSheetPricingSource = "Price Sheet API"
)

// PricingSourceStatus returns the status of the rate card api
func (az *Azure) PricingSourceStatus() map[string]*models.PricingSource {
	az.DownloadPricingDataLock.Lock()
	defer az.DownloadPricingDataLock.Unlock()
	sources := make(map[string]*models.PricingSource)
	errMsg := ""
	if az.rateCardPricingError != nil {
		errMsg = az.rateCardPricingError.Error()
	}
	rcps := &models.PricingSource{
		Name:    rateCardPricingSource,
		Enabled: az.pricingSource == rateCardPricingSource,
		Error:   errMsg,
	}
	if rcps.Error != "" {
		rcps.Available = false
	} else if len(az.Pricing) == 0 {
		rcps.Error = "No Pricing Data Available"
		rcps.Available = false
	} else {
		rcps.Available = true
	}

	errMsg = ""
	if az.priceSheetPricingError != nil {
		errMsg = az.priceSheetPricingError.Error()
	}
	psps := &models.PricingSource{
		Name:    priceSheetPricingSource,
		Enabled: az.pricingSource == priceSheetPricingSource,
		Error:   errMsg,
	}
	if psps.Error != "" {
		psps.Available = false
	} else if len(az.Pricing) == 0 {
		psps.Error = "No Pricing Data Available"
		psps.Available = false
	} else if env.GetAzureBillingAccount() == "" {
		psps.Error = "No Azure Billing Account ID"
		psps.Available = false
	} else {
		psps.Available = true
	}
	sources[rateCardPricingSource] = rcps
	sources[priceSheetPricingSource] = psps
	return sources
}

func (*Azure) ClusterManagementPricing() (string, float64, error) {
	return "", 0.0, nil
}

func (az *Azure) CombinedDiscountForNode(instanceType string, isPreemptible bool, defaultDiscount, negotiatedDiscount float64) float64 {
	return 1.0 - ((1.0 - defaultDiscount) * (1.0 - negotiatedDiscount))
}

func (az *Azure) Regions() []string {

	regionOverrides := env.GetRegionOverrideList()

	if len(regionOverrides) > 0 {
		log.Debugf("Overriding Azure regions with configured region list: %+v", regionOverrides)
		return regionOverrides
	}

	return azureRegions
}

func ParseAzureSubscriptionID(id string) string {
	match := azureSubRegex.FindStringSubmatch(id)
	if len(match) >= 2 {
		return match[1]
	}
	// Return empty string if an account could not be parsed from provided string
	return ""
}
