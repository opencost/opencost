package env

import (
	"path"
	"time"
)

const DefaultConfigPath = "/var/configs"
const DefaultStorageFile = "federated-store.yaml"

const (
	APIPortEnvVar    = "API_PORT"
	ClusterIDEnvVar  = "CLUSTER_ID"
	AppNameEnvVar    = "APP_NAME"
	ConfigPathEnvVar = "CONFIG_PATH"

	PProfEnabledEnvVar = "PPROF_ENABLED"

	// AdminTokenEnvVar names the Bearer token that guards admin (state-changing) endpoints.
	AdminTokenEnvVar = "ADMIN_TOKEN"

	InstallNamespaceEnvVar = "INSTALL_NAMESPACE"

	Resolution1dRetentionEnvVar  = "RESOLUTION_1D_RETENTION"  // int: number of days
	Resolution1hRetentionEnvVar  = "RESOLUTION_1H_RETENTION"  // int: number of hours
	Resolution10mRetentionEnvVar = "RESOLUTION_10M_RETENTION" // int: number of 10m segments

	ExportLegacyDataModelEnvVar     = "EXPORT_LEGACY_DATA_MODEL"
	ExportKubeModelEnvVar           = "EXPORT_KUBEMODEL"
	ForceKubeModelV1EnvVar          = "FORCE_KUBEMODEL_V1"
	AssetIncludeLocalDiskCostEnvVar = "ASSET_INCLUDE_LOCAL_DISK_COST"

	MaxQueryWindowEnvVar = "MAX_QUERY_WINDOW" // duration: longest window an API query may span
	MaxQueryStepsEnvVar  = "MAX_QUERY_STEPS"  // int: most steps (window / step) an API query may produce

	MaxDecompressedBytesEnvVar = "MAX_DECOMPRESSED_BYTES" // int: most bytes one gzip input may decompress to
)

const (
	// DefaultMaxQueryWindow is the longest window an API query may span unless MAX_QUERY_WINDOW says otherwise.
	DefaultMaxQueryWindow = 366 * 24 * time.Hour
	// DefaultMaxQuerySteps is the most steps an API query may produce unless MAX_QUERY_STEPS says otherwise.
	// It admits one year of hourly steps (8784).
	DefaultMaxQuerySteps = 9000
	// DefaultMaxDecompressedBytes is the most bytes one gzip-compressed input (billing export, spot
	// data feed, exported data file) may decompress to unless MAX_DECOMPRESSED_BYTES says otherwise.
	DefaultMaxDecompressedBytes int64 = 8 << 30 // 8 GiB
)

// GetAPIPort returns the environment variable value for APIPortEnvVar which
// is the port number the API is available on.
func GetAPIPortWithDefault(def int) int {
	return GetInt(APIPortEnvVar, def)
}

// GetClusterID returns the environment variable value for ClusterIDEnvVar which represents the
// configurable identifier used for multi-cluster metric emission.
func GetClusterID() string {
	return Get(ClusterIDEnvVar, "")
}

// GetAppName returns the name of the application name running the values
func GetAppName() string {
	return Get(AppNameEnvVar, "Opencost")
}

// GetConfigPath returns the environment variable value for ConfigPathEnvVar which represents the cost
// model configuration path
func GetConfigPath() string {
	return Get(ConfigPathEnvVar, DefaultConfigPath)
}

func GetPathFromConfig(subPaths ...string) string {
	subPath := path.Join(subPaths...)
	return path.Join(GetConfigPath(), subPath)
}

func GetDefaultStorageConfigFilePath() string {
	return path.Join(GetConfigPath(), DefaultStorageFile)
}

func IsPProfEnabled() bool {
	return GetBool(PProfEnabledEnvVar, false)
}

func GetInstallNamespace(def string) string {
	return Get(InstallNamespaceEnvVar, def)
}

func IsLegacyDataModelExported() bool {
	return GetBool(ExportLegacyDataModelEnvVar, true)
}

func IsKubeModelExported() bool {
	return GetBool(ExportKubeModelEnvVar, false)
}

// IsKubeModelV1Forced returns true if the kubemodel pipeline should always
// export the legacy v1 (cluster, namespaces, resource quotas only) shape,
// regardless of whether the source reports a complete kubemodel.
func IsKubeModelV1Forced() bool {
	return GetBool(ForceKubeModelV1EnvVar, false)
}

// IsAssetIncludeLocalDiskCost returns true if node local disks, and PVs created by
// sig-storage-local-static-provisioner, should be included in asset costs.
func IsAssetIncludeLocalDiskCost() bool {
	return GetBool(AssetIncludeLocalDiskCostEnvVar, true)
}

// GetMaxQueryWindow returns the longest window an API query may span. A value that is unset,
// unparsable or not positive falls back to DefaultMaxQueryWindow, so the limit cannot be
// disabled by a typo.
func GetMaxQueryWindow() time.Duration {
	d := GetDuration(MaxQueryWindowEnvVar, DefaultMaxQueryWindow)
	if d <= 0 {
		return DefaultMaxQueryWindow
	}
	return d
}

// GetMaxQuerySteps returns the most steps (window / step) an API query may produce. A value that
// is unset or not positive falls back to DefaultMaxQuerySteps.
func GetMaxQuerySteps() int {
	n := GetInt(MaxQueryStepsEnvVar, DefaultMaxQuerySteps)
	if n <= 0 {
		return DefaultMaxQuerySteps
	}
	return n
}

// GetMaxDecompressedBytes returns the most bytes one gzip-compressed input may decompress to. A
// value that is unset or not positive falls back to DefaultMaxDecompressedBytes, so the limit
// cannot be disabled by a typo.
func GetMaxDecompressedBytes() int64 {
	n := GetInt64(MaxDecompressedBytesEnvVar, DefaultMaxDecompressedBytes)
	if n <= 0 {
		return DefaultMaxDecompressedBytes
	}
	return n
}
