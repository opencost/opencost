package env

import (
	"os"
	"strings"
	"time"

	"github.com/opencost/opencost/core/pkg/env"
)

// FilePaths
const (
	ClusterInfoFile = "cluster-info.json"
	ClusterCacheFile
	GCPAuthSecretFile = "key.json"
	MetricConfigFile  = "metrics.json"
)

// Env Variables
const (
	// Open configs

	// We assume that Kubernetes is enabled if there is a KUBERNETES_PORT environment variable present
	KubernetesEnabledEnvVar = "KUBERNETES_PORT"

	// Cloud Provider
	AWSAccessKeyIDEnvVar     = "AWS_ACCESS_KEY_ID"
	AWSAccessKeySecretEnvVar = "AWS_SECRET_ACCESS_KEY"
	AWSClusterIDEnvVar       = "AWS_CLUSTER_ID"
	AWSPricingURL            = "AWS_PRICING_URL"
	AWSECSPricingURLOverride = "AWS_ECS_PRICING_URL"

	AlibabaAccessKeyIDEnvVar     = "ALIBABA_ACCESS_KEY_ID"
	AlibabaAccessKeySecretEnvVar = "ALIBABA_SECRET_ACCESS_KEY"

	AzureOfferIDEnvVar        = "AZURE_OFFER_ID"
	AzureBillingAccountEnvVar = "AZURE_BILLING_ACCOUNT"
	AzureLocaleEnvVar         = "AZURE_LOCALE"
	AzureCurrencyEnvVar       = "AZURE_CURRENCY"
	AzureRegionInfoEnvVar     = "AZURE_REGION_INFO"

	DigitalOceanAccessTokenEnvVar = "DIGITALOCEAN_ACCESS_TOKEN"

	// Azure rate card filter environment variables

	// Currently being used for OCI and DigitalOcean
	ProviderPricingURL = "PROVIDER_PRICING_URL"

	OVHSubsidiaryEnvVar    = "OVH_SUBSIDIARY"
	OVHMonthlyNodepoolsVar = "OVH_MONTHLY_NODEPOOLS"

	ClusterProfileEnvVar    = "CLUSTER_PROFILE"
	RemoteEnabledEnvVar     = "REMOTE_WRITE_ENABLED"
	RemotePWEnvVar          = "REMOTE_WRITE_PASSWORD"
	SQLAddressEnvVar        = "SQL_ADDRESS"
	UseCSVProviderEnvVar    = "USE_CSV_PROVIDER"
	UseCustomProviderEnvVar = "USE_CUSTOM_PROVIDER"
	CSVRegionEnvVar         = "CSV_REGION"
	CSVEndpointEnvVar       = "CSV_ENDPOINT"
	CSVPathEnvVar           = "CSV_PATH"

	CloudProviderAPIKeyEnvVar        = "CLOUD_PROVIDER_API_KEY"
	CollectorDataSourceEnabledEnvVar = "COLLECTOR_DATA_SOURCE_ENABLED"
	LocalCollectorDirectoryEnvVar    = "LOCAL_COLLECTOR_DIRECTORY"

	LogCollectionEnabledEnvVar    = "LOG_COLLECTION_ENABLED"
	ProductAnalyticsEnabledEnvVar = "PRODUCT_ANALYTICS_ENABLED"
	ErrorReportingEnabledEnvVar   = "ERROR_REPORTING_ENABLED"
	ValuesReportingEnabledEnvVar  = "VALUES_REPORTING_ENABLED"

	PricingConfigmapName = "PRICING_CONFIGMAP_NAME"
	MetricsConfigmapName = "METRICS_CONFIGMAP_NAME"

	ClusterInfoFileEnabledEnvVar = "CLUSTER_INFO_FILE_ENABLED"

	IngestPodUIDEnvVar = "INGEST_POD_UID"

	AllocationNodeLabelsEnabled = "ALLOCATION_NODE_LABELS_ENABLED"

	regionOverrideList = "REGION_OVERRIDE_LIST"

	ExportCSVFile       = "EXPORT_CSV_FILE"
	ExportCSVLabelsList = "EXPORT_CSV_LABELS_LIST"
	ExportCSVLabelsAll  = "EXPORT_CSV_LABELS_ALL"
	ExportCSVMaxDays    = "EXPORT_CSV_MAX_DAYS"

	CarbonEstimatesEnabledEnvVar = "CARBON_ESTIMATES_ENABLED"

	KubernetesResourceAccessEnvVar = "KUBERNETES_RESOURCE_ACCESS"
	UseCacheV1                     = "USE_CACHE_V1"

	// Cloud provider override
	CloudProviderVar = "CLOUD_PROVIDER"

	// MCP Server
	MCPServerEnabledEnvVar = "MCP_SERVER_ENABLED"
	MCPHTTPPortEnvVar      = "MCP_HTTP_PORT"

	// Admin write operations (e.g. serviceKey, cloud config)
	AdminTokenEnvVar = env.AdminTokenEnvVar

	// CORS: comma-separated list of exact origins allowed to call the API from a browser
	CORSAllowedOriginsEnvVar = "CORS_ALLOWED_ORIGINS"

	// Metrics Emitter
	MetricsEmitterQueryWindowEnvVar = "METRICS_EMITTER_QUERY_WINDOW"

	// Inference Cost
	InferenceCostEnabledEnvVar           = "INFERENCE_COST_ENABLED"
	InferenceModelLabelEnvVar            = "INFERENCE_MODEL_LABEL"
	InferenceSharedInfraLabelEnvVar      = "INFERENCE_SHARED_INFRA_LABEL"
	InferenceSharedInfraLabelValueEnvVar = "INFERENCE_SHARED_INFRA_LABEL_VALUE"
	InferenceCollectionIntervalEnvVar    = "INFERENCE_COLLECTION_INTERVAL"

	// Inference Attribution
	InferenceAttributionEnabledEnvVar                 = "INFERENCE_ATTRIBUTION_ENABLED"
	InferenceAttributionConfigPathEnvVar              = "INFERENCE_ATTRIBUTION_CONFIG_PATH"
	InferenceAttributionInputTokensSeriesEnvVar       = "INFERENCE_ATTRIBUTION_INPUT_TOKENS_SERIES"
	InferenceAttributionOutputTokensSeriesEnvVar      = "INFERENCE_ATTRIBUTION_OUTPUT_TOKENS_SERIES"
	InferenceAttributionInputTokensEstimatedSeriesEnv = "INFERENCE_ATTRIBUTION_INPUT_TOKENS_ESTIMATED_SERIES"
	InferenceAttributionOutputTokensEstimatedSeriesEn = "INFERENCE_ATTRIBUTION_OUTPUT_TOKENS_ESTIMATED_SERIES"
	InferenceAttributionTenantLabelEnvVar             = "INFERENCE_ATTRIBUTION_TENANT_LABEL"
	InferenceAttributionWorkloadLabelEnvVar           = "INFERENCE_ATTRIBUTION_WORKLOAD_LABEL"
	InferenceAttributionUserLabelEnvVar               = "INFERENCE_ATTRIBUTION_USER_LABEL"
	InferenceAttributionModelLabelEnvVar              = "INFERENCE_ATTRIBUTION_MODEL_LABEL"
	InferenceAttributionNamespaceLabelEnvVar          = "INFERENCE_ATTRIBUTION_NAMESPACE_LABEL"
	InferenceAttributionNamespaceMapEnvVar            = "INFERENCE_ATTRIBUTION_NAMESPACE_MAP"
	InferenceAttributionUserSentinelEnvVar            = "INFERENCE_ATTRIBUTION_USER_SENTINEL"
	InferenceAttributionIdentitySentinelEnvVar        = "INFERENCE_ATTRIBUTION_IDENTITY_SENTINEL"
	InferenceAttributionCoverageThresholdEnvVar       = "INFERENCE_ATTRIBUTION_COVERAGE_THRESHOLD"
	InferenceAttributionOverattributionToleranceEnv   = "INFERENCE_ATTRIBUTION_OVERATTRIBUTION_TOLERANCE"
	InferenceAttributionReferenceEngineEnvVar         = "INFERENCE_ATTRIBUTION_REFERENCE_ENGINE"
	InferenceAttributionUserAggregationEnabledEnvVar  = "INFERENCE_ATTRIBUTION_USER_AGGREGATION_ENABLED"
	InferenceCostMaxStepEnvVar                        = "INFERENCE_COST_MAX_STEP"
	PrometheusQueryResolutionSecondsEnvVar            = "PROMETHEUS_QUERY_RESOLUTION_SECONDS"
	InferenceAttributionIdleWorkloadIDEnvVar          = "INFERENCE_ATTRIBUTION_IDLE_WORKLOAD_ID"
)

func GetGCPAuthSecretFilePath() string {
	return env.GetPathFromConfig(GCPAuthSecretFile)
}

// GetCORSAllowedOrigins returns the origins allowed to make cross-origin requests, from the
// comma-separated CORS_ALLOWED_ORIGINS. When it is empty no CORS headers are sent.
func GetCORSAllowedOrigins() []string {
	return env.GetList(CORSAllowedOriginsEnvVar, ",")
}

func GetExportCSVFile() string {
	return env.Get(ExportCSVFile, "")
}

func GetExportCSVLabelsAll() bool {
	return env.GetBool(ExportCSVLabelsAll, false)
}

func GetExportCSVLabelsList() []string {
	return env.GetList(ExportCSVLabelsList, ",")
}

func GetExportCSVMaxDays() int {
	return env.GetInt(ExportCSVMaxDays, 90)
}

// IsClusterInfoFileEnabled returns true if the cluster info is read from a file or pulled from the local
// cloud provider and kubernetes.
func IsClusterInfoFileEnabled() bool {
	return env.GetBool(ClusterInfoFileEnabledEnvVar, false)
}

func GetClusterInfoFilePath() string {
	return env.GetPathFromConfig(ClusterInfoFile)
}

func GetClusterCacheFilePath() string {
	return env.GetPathFromConfig(ClusterCacheFile)
}

func GetPricingConfigmapName() string {
	return env.Get(PricingConfigmapName, "pricing-configs")
}

func GetMetricsConfigmapName() string {
	return env.Get(MetricsConfigmapName, "metrics-config")
}

// GetAWSAccessKeyID returns the environment variable value for AWSAccessKeyIDEnvVar which represents
// the AWS access key for authentication
func GetAWSAccessKeyID() string {
	return env.Get(AWSAccessKeyIDEnvVar, "")
}

// GetAWSAccessKeySecret returns the environment variable value for AWSAccessKeySecretEnvVar which represents
// the AWS access key secret for authentication
func GetAWSAccessKeySecret() string {
	return env.Get(AWSAccessKeySecretEnvVar, "")
}

// GetAWSClusterID returns the environment variable value for AWSClusterIDEnvVar which represents
// an AWS specific cluster identifier.
func GetAWSClusterID() string {
	return env.Get(AWSClusterIDEnvVar, "")
}

// GetAWSPricingURL returns an optional alternative URL to fetch AWS pricing data from; for use in airgapped environments
func GetAWSPricingURL() string {
	return env.Get(AWSPricingURL, "")
}

// GetAWSECSPricingURLOverride returns an optional alternative URL to fetch AmazonECS pricing data from; for use in airgapped environments
func GetAWSECSPricingURLOverride() string {
	return env.Get(AWSECSPricingURLOverride, "")
}

// GetAlibabaAccessKeyID returns the environment variable value for AlibabaAccessKeyIDEnvVar which represents
// the Alibaba access key for authentication
func GetAlibabaAccessKeyID() string {
	return env.Get(AlibabaAccessKeyIDEnvVar, "")
}

// GetAlibabaAccessKeySecret returns the environment variable value for AlibabaAccessKeySecretEnvVar which represents
// the Alibaba access key secret for authentication
func GetAlibabaAccessKeySecret() string {
	return env.Get(AlibabaAccessKeySecretEnvVar, "")
}

// GetAzureOfferID returns the environment variable value for AzureOfferIDEnvVar which represents
// the Azure offer ID for determining prices.
func GetAzureOfferID() string {
	return env.Get(AzureOfferIDEnvVar, "")
}

// GetAzureBillingAccount returns the environment variable value for
// AzureBillingAccountEnvVar which represents the Azure billing
// account for determining prices. If this is specified
// customer-specific prices will be downloaded from the consumption
// price sheet API.
func GetAzureBillingAccount() string {
	return env.Get(AzureBillingAccountEnvVar, "")
}

// GetAzureLocale returns the environment variable value for AzureLocaleEnvVar which represents
// the Azure rate card locale filter. Defaults to "en-US" if not specified.
func GetAzureLocale() string {
	return env.Get(AzureLocaleEnvVar, "en-US")
}

// GetAzureCurrency returns the environment variable value for AzureCurrencyEnvVar which represents
// the Azure rate card currency filter. This overrides the default currency from config if specified.
func GetAzureCurrency() string {
	return env.Get(AzureCurrencyEnvVar, "")
}

// GetAzureRegionInfo returns the environment variable value for AzureRegionInfoEnvVar which represents
// the Azure rate card region filter. This overrides the default region from config if specified.
func GetAzureRegionInfo() string {
	return env.Get(AzureRegionInfoEnvVar, "")
}

// IsAzureDownloadBillingDataToDisk returns the environment variable value for
// AzureDownloadBillingDataToDiskEnvVar which indicates whether the Azure
// Billing Data should be held in memory or written to disk.
func IsAzureDownloadBillingDataToDisk() bool {
	return env.GetBool(AzureDownloadBillingDataToDiskEnvVar, true)
}

// GetClusterProfile returns the environment variable value for ClusterProfileEnvVar which
// represents the cluster profile configured for
func GetClusterProfile() string {
	return env.Get(ClusterProfileEnvVar, "development")
}

// IsRemoteEnabled returns the environment variable value for RemoteEnabledEnvVar which represents whether
// or not remote write is enabled for prometheus for use with SQL backed persistent storage.
func IsRemoteEnabled() bool {
	return env.GetBool(RemoteEnabledEnvVar, false)
}

// GetRemotePW returns the environment variable value for RemotePWEnvVar which represents the remote
// persistent storage password.
func GetRemotePW() string {
	return env.Get(RemotePWEnvVar, "")
}

// GetSQLAddress returns the environment variable value for SQLAddressEnvVar which represents the SQL
// database address used with remote persistent storage.
func GetSQLAddress() string {
	return env.Get(SQLAddressEnvVar, "")
}

// IsUseCSVProvider returns the environment variable value for UseCSVProviderEnvVar which represents
// whether or not the use of a CSV cost provider is enabled.
func IsUseCSVProvider() bool {
	return env.GetBool(UseCSVProviderEnvVar, false)
}

// IsUseCustomProvider returns the environment variable value for UseCustomProviderEnvVar which represents
// whether or not the use of a custom cost provider is enabled.
func IsUseCustomProvider() bool {
	return env.GetBool(UseCustomProviderEnvVar, false)
}

// GetCSVRegion returns the environment variable value for CSVRegionEnvVar which represents the
// region configured for a CSV provider.
func GetCSVRegion() string {
	return env.Get(CSVRegionEnvVar, "")
}

// GetCSVEndpoint returns the environment variable value for CSVEndpointEnvVar which represents the
// endpoint configured for a S3 CSV provider another than AWS S3.
func GetCSVEndpoint() string {
	return env.Get(CSVEndpointEnvVar, "")
}

// GetCSVPath returns the environment variable value for CSVPathEnvVar which represents the key path
// configured for a CSV provider.
func GetCSVPath() string {
	return env.Get(CSVPathEnvVar, "")
}

// GetCloudProviderAPI returns the environment variable value for CloudProviderAPIEnvVar which represents
// the API key provided for the cloud provider.
func GetCloudProviderAPIKey() string {
	return env.Get(CloudProviderAPIKeyEnvVar, "")
}

// IsCollectorDataSourceEnabeled returns the environment variable which enables a source.OpencostDatasource which does not use uses Prometheus
func IsCollectorDataSourceEnabled() bool {
	return env.GetBool(CollectorDataSourceEnabledEnvVar, false)
}

// IsLogCollectionEnabled returns the environment variable value for LogCollectionEnabledEnvVar which represents
// whether or not log collection has been enabled for kubecost deployments.
func IsLogCollectionEnabled() bool {
	return env.GetBool(LogCollectionEnabledEnvVar, true)
}

// IsProductAnalyticsEnabled returns the environment variable value for ProductAnalyticsEnabledEnvVar.
// It defaults to false: OpenCost does not send product analytics, and /clusterInfo reports this
// value, so a true default advertised telemetry that is never sent.
func IsProductAnalyticsEnabled() bool {
	return env.GetBool(ProductAnalyticsEnabledEnvVar, false)
}

// IsErrorReportingEnabled returns the environment variable value for ErrorReportingEnabledEnvVar
func IsErrorReportingEnabled() bool {
	return env.GetBool(ErrorReportingEnabledEnvVar, true)
}

// IsValuesReportingEnabled returns the environment variable value for ValuesReportingEnabledEnvVar
func IsValuesReportingEnabled() bool {
	return env.GetBool(ValuesReportingEnabledEnvVar, true)
}

// IsIngestingPodUID returns the env variable from ingestPodUID, which alters the
// contents of podKeys in Allocation
func IsIngestingPodUID() bool {
	return env.GetBool(IngestPodUIDEnvVar, false)
}

func IsAllocationNodeLabelsEnabled() bool {
	return env.GetBool(AllocationNodeLabelsEnabled, true)
}

func IsAssetIncludeLocalDiskCost() bool {
	return env.IsAssetIncludeLocalDiskCost()
}

func GetRegionOverrideList() []string {
	regionList := env.GetList(regionOverrideList, ",")

	if regionList == nil {
		return []string{}
	}

	return regionList
}

func IsKubernetesEnabled() bool {
	return env.Get(KubernetesEnabledEnvVar, "") != ""
}

func GetOCIPricingURL() string {
	return env.Get(ProviderPricingURL, "https://apexapps.oracle.com/pls/apex/cetools/api/v1/products")
}

func IsCarbonEstimatesEnabled() bool {
	return env.GetBool(CarbonEstimatesEnabledEnvVar, false)
}

// HasKubernetesResourceAccess can be set to false if Opencost is run without access to the kubernetes resources
func HasKubernetesResourceAccess() bool { return env.GetBool(KubernetesResourceAccessEnvVar, true) }

// GetUseCacheV1 is a temporary flag to allow users to opt-in to using the old cache
// Mainly for comparison purposes
func GetUseCacheV1() bool {
	return env.GetBool(UseCacheV1, false)
}

// GetCloudProvider returns the explicitly set cloud provider from environment variable
func GetCloudProvider() string {
	return env.Get(CloudProviderVar, "")
}

func GetMetricConfigFile() string {
	return env.GetPathFromConfig(MetricConfigFile)
}

func GetDOKSPricingURL() string {
	return env.Get(ProviderPricingURL, "https://api.digitalocean.com/v2/sizes")
}

func GetDigitalOceanAccessToken() string {
	// Try DIGITALOCEAN_ACCESS_TOKEN first, then fall back to CLOUD_PROVIDER_API_KEY
	token := env.Get(DigitalOceanAccessTokenEnvVar, "")
	if token == "" {
		token = env.Get(CloudProviderAPIKeyEnvVar, "")
	}
	return token
}

func GetOVHSubsidiary() string {
	return strings.ToUpper(strings.TrimSpace(env.Get(OVHSubsidiaryEnvVar, "FR")))
}

func GetOVHMonthlyNodepools() []string {
	val := env.Get(OVHMonthlyNodepoolsVar, "")
	if val == "" {
		return nil
	}
	var pools []string
	for _, p := range strings.Split(val, ",") {
		p = strings.TrimSpace(p)
		if p != "" {
			pools = append(pools, p)
		}
	}
	return pools
}

// IsMCPServerEnabled returns the environment variable value for MCPServerEnabledEnvVar which represents
// whether or not the MCP server is enabled.
func IsMCPServerEnabled() bool {
	return env.GetBool(MCPServerEnabledEnvVar, false)
}

// GetMCPHTTPPort returns the environment variable value for MCPHTTPPortEnvVar which represents
// the HTTP port for the MCP server.
func GetMCPHTTPPort() int {
	return env.GetInt(MCPHTTPPortEnvVar, 8081)
}

// GetMetricsEmitterQueryWindow returns the time window for the metrics emitter
// to query historical data. This controls the time range used in ComputeCostData queries.
// Default is 2m.
func GetMetricsEmitterQueryWindow() time.Duration {
	return env.GetDuration(MetricsEmitterQueryWindowEnvVar, 2*time.Minute)
}

// IsInferenceCostEnabled returns whether the inference cost collector is enabled.
func IsInferenceCostEnabled() bool {
	return env.GetBool(InferenceCostEnabledEnvVar, false)
}

// GetInferenceModelLabel returns the Kubernetes pod label used to identify model name.
func GetInferenceModelLabel() string {
	return env.Get(InferenceModelLabelEnvVar, "llm-d.ai/model")
}

// GetInferenceSharedInfraLabel returns the label key identifying shared inference infra pods.
func GetInferenceSharedInfraLabel() string {
	return env.Get(InferenceSharedInfraLabelEnvVar, "llm-d.ai/inference-shared")
}

// GetInferenceSharedInfraLabelValue returns the label value identifying shared inference infra pods.
func GetInferenceSharedInfraLabelValue() string {
	return env.Get(InferenceSharedInfraLabelValueEnvVar, "true")
}

// GetInferenceCollectionInterval returns the time interval for inference cost collection.
// Default is 2 minutes to match the core metrics emitter query window.
func GetInferenceCollectionInterval() time.Duration {
	return env.GetDuration(InferenceCollectionIntervalEnvVar, 2*time.Minute)
}

// IsInferenceAttributionEnabled returns whether inference attribution is enabled.
func IsInferenceAttributionEnabled() bool {
	return env.GetBool(InferenceAttributionEnabledEnvVar, false)
}

// GetInferenceCostMaxStep returns the maximum sub-step duration used when
// attributing inference costs over long windows. Dimension attribution is only
// fair while the per-token rate is roughly constant, so windows are divided
// into sub-steps of at most this length. Default is 5 minutes.
func GetInferenceCostMaxStep() time.Duration {
	return env.GetDuration(InferenceCostMaxStepEnvVar, 5*time.Minute)
}

// GetPrometheusQueryResolution returns the resolution at which the data
// source samples and stores metrics. It reads the same environment variable
// the Prometheus data source reads (repeated here by name so the core
// inference package stays free of a data-source module dependency), so both
// stay in sync. Default is 300 seconds.
func GetPrometheusQueryResolution() time.Duration {
	// The value is integer seconds, parsed exactly as the data source parses
	// it (modules/prometheus-source/pkg/env): a duration-string parser would
	// reject the documented bare-integer form (e.g. "600") and silently fall
	// back to the default, disagreeing with the data source's resolution and
	// defeating the sub-step grid alignment that depends on it.
	return time.Duration(env.GetInt64(PrometheusQueryResolutionSecondsEnvVar, 300)) * time.Second
}

// GetInferenceAttributionIdleWorkloadID returns the workload identity that
// owns idle (non-token-driven) engine cost, e.g. a keep-alive workload that
// holds engine capacity between bursts of traffic. Empty means idle cost is
// reported under the "__idle__" sentinel tenant.
func GetInferenceAttributionIdleWorkloadID() string {
	return env.Get(InferenceAttributionIdleWorkloadIDEnvVar, "")
}

// GetInferenceAttributionConfigPath returns the config file path for multi-producer attribution.
func GetInferenceAttributionConfigPath() string {
	return env.Get(InferenceAttributionConfigPathEnvVar, "")
}

// GetInferenceAttributionInputTokensSeries returns the Prometheus input tokens series name.
func GetInferenceAttributionInputTokensSeries() string {
	return env.Get(InferenceAttributionInputTokensSeriesEnvVar, "")
}

// GetInferenceAttributionOutputTokensSeries returns the Prometheus output tokens series name.
func GetInferenceAttributionOutputTokensSeries() string {
	return env.Get(InferenceAttributionOutputTokensSeriesEnvVar, "")
}

// GetInferenceAttributionInputTokensEstimatedSeries returns the estimated input tokens series name.
func GetInferenceAttributionInputTokensEstimatedSeries() string {
	return env.Get(InferenceAttributionInputTokensEstimatedSeriesEnv, "")
}

// GetInferenceAttributionOutputTokensEstimatedSeries returns the estimated output tokens series name.
func GetInferenceAttributionOutputTokensEstimatedSeries() string {
	return env.Get(InferenceAttributionOutputTokensEstimatedSeriesEn, "")
}

// GetInferenceAttributionTenantLabel returns the label for tenant_id.
func GetInferenceAttributionTenantLabel() string {
	if val := env.Get(InferenceAttributionTenantLabelEnvVar, "tenant_id"); val != "" {
		return val
	}
	return "tenant_id"
}

// GetInferenceAttributionWorkloadLabel returns the label for workload_id.
func GetInferenceAttributionWorkloadLabel() string {
	if val, ok := os.LookupEnv(InferenceAttributionWorkloadLabelEnvVar); ok {
		return val
	}
	return "workload_id"
}

// GetInferenceAttributionUserLabel returns the label for user_id.
func GetInferenceAttributionUserLabel() string {
	if val, ok := os.LookupEnv(InferenceAttributionUserLabelEnvVar); ok {
		return val
	}
	return "user_id"
}

// GetInferenceAttributionModelLabel returns the label for serving_model.
func GetInferenceAttributionModelLabel() string {
	if val := env.Get(InferenceAttributionModelLabelEnvVar, "serving_model"); val != "" {
		return val
	}
	return "serving_model"
}

// GetInferenceAttributionNamespaceLabel returns the label for deployment_namespace.
func GetInferenceAttributionNamespaceLabel() string {
	if val := env.Get(InferenceAttributionNamespaceLabelEnvVar, "deployment_namespace"); val != "" {
		return val
	}
	return "deployment_namespace"
}

// GetInferenceAttributionNamespaceMap returns the serving_model=namespace map string.
func GetInferenceAttributionNamespaceMap() string {
	return env.Get(InferenceAttributionNamespaceMapEnvVar, "")
}

// GetInferenceAttributionUserSentinel returns the sentinel value for absent user.
func GetInferenceAttributionUserSentinel() string {
	return env.Get(InferenceAttributionUserSentinelEnvVar, "")
}

// GetInferenceAttributionIdentitySentinel returns the sentinel value for missing identity.
func GetInferenceAttributionIdentitySentinel() string {
	if val := env.Get(InferenceAttributionIdentitySentinelEnvVar, "unattributed"); val != "" {
		return val
	}
	return "unattributed"
}

// GetInferenceAttributionCoverageThreshold returns the threshold for low-coverage warning.
func GetInferenceAttributionCoverageThreshold() float64 {
	return env.GetFloat64(InferenceAttributionCoverageThresholdEnvVar, 0.9)
}

// GetInferenceAttributionOverattributionTolerance returns the tolerance for over-attribution warning.
func GetInferenceAttributionOverattributionTolerance() float64 {
	return env.GetFloat64(InferenceAttributionOverattributionToleranceEnv, 0.1)
}

// GetInferenceAttributionReferenceEngine returns the authoritative engine name for cross-engine disaggregation.
func GetInferenceAttributionReferenceEngine() string {
	return env.Get(InferenceAttributionReferenceEngineEnvVar, "")
}

// IsInferenceAttributionUserAggregationEnabled returns whether user_id aggregation/filter is enabled in API.
func IsInferenceAttributionUserAggregationEnabled() bool {
	return env.GetBool(InferenceAttributionUserAggregationEnabledEnvVar, false)
}
