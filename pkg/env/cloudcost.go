package env

import (
	"github.com/opencost/opencost/core/pkg/env"
)

const (
	CloudCostConfigControllerStateFile = "cloud-configurations.json"
	CloudIntegrationConfigFile         = "cloud-integration.json"
	AzureBillingDataDownloadPath       = "db/cloudcost"
)

const (
	CloudCostEnvVarPrefix           = "CLOUD_COST_"
	CloudCostEnabledEnvVar          = "CLOUD_COST_ENABLED"
	CloudCostMonthToDateIntervalVar = "CLOUD_COST_MONTH_TO_DATE_INTERVAL"
	CloudCostRefreshRateHoursEnvVar = "CLOUD_COST_REFRESH_RATE_HOURS"
	CloudCostQueryWindowDaysEnvVar  = "CLOUD_COST_QUERY_WINDOW_DAYS"
	CloudCostRunWindowDaysEnvVar    = "CLOUD_COST_RUN_WINDOW_DAYS"
	CloudCostPvRetentionEnvVar      = "CLOUD_COST_PV_RETENTION"

	CustomCostEnvVarPrefix           = "CUSTOM_COST_"
	CustomCostEnabledEnvVar          = "CUSTOM_COST_ENABLED"
	CustomCostQueryWindowDaysEnvVar  = "CUSTOM_COST_QUERY_WINDOW_DAYS"
	CustomCostQueryWindowHoursEnvVar = "CUSTOM_COST_QUERY_WINDOW_HOURS"

	PluginConfigDirEnvVar     = "PLUGIN_CONFIG_DIR"
	PluginExecutableDirEnvVar = "PLUGIN_EXECUTABLE_DIR"

	AzureDownloadBillingDataToDiskEnvVar = "AZURE_DOWNLOAD_BILLING_DATA_TO_DISK"
)

func IsCloudCostEnabled() bool {
	return env.GetBool(CloudCostEnabledEnvVar, false)
}

func IsCustomCostEnabled() bool {
	return env.GetBool(CustomCostEnabledEnvVar, false)
}

func GetCloudCostConfigPath() string {
	return env.GetPathFromConfig(CloudIntegrationConfigFile)
}

func GetCloudCostMonthToDateInterval() int {
	return env.GetInt(CloudCostMonthToDateIntervalVar, 6)
}

func GetCloudCostRefreshRateHours() int {
	return env.GetInt(CloudCostRefreshRateHoursEnvVar, 6)
}

func GetCloudCostQueryWindowDays() int {
	return env.GetInt(CloudCostQueryWindowDaysEnvVar, 7)
}

func GetCloudCostRunWindowDays() int {
	return env.GetInt(CloudCostRunWindowDaysEnvVar, 3)
}

func GetCloudCost1dRetention() int {
	return env.GetPrefixInt(CloudCostEnvVarPrefix, env.Resolution1dRetentionEnvVar, 30)
}

// GetCustomCostQueryWindowHours returns the number of hours each hourly custom cost query spans.
// A value that is unset or not positive falls back to 1, so the ingestion loop always advances.
func GetCustomCostQueryWindowHours() int {
	n := env.GetInt(CustomCostQueryWindowHoursEnvVar, 1)
	if n <= 0 {
		return 1
	}
	return n
}

// GetCustomCostQueryWindowDays returns the number of days each daily custom cost query spans.
// A value that is unset or not positive falls back to 7, so the ingestion loop always advances.
func GetCustomCostQueryWindowDays() int {
	n := env.GetInt(CustomCostQueryWindowDaysEnvVar, 7)
	if n <= 0 {
		return 7
	}
	return n
}

func GetCloudCostPvRetention() int {
	return env.GetInt(CloudCostPvRetentionEnvVar, 2)
}

func GetCustomCost1dRetention() int {
	return env.GetPrefixInt(CustomCostEnvVarPrefix, env.Resolution1dRetentionEnvVar, 30)
}

func GetCustomCost1hRetention() int {
	return env.GetPrefixInt(CustomCostEnvVarPrefix, env.Resolution1hRetentionEnvVar, 49)
}

func GetPluginConfigDir() string {
	return env.Get(PluginConfigDirEnvVar, "/opt/opencost/plugin/config")
}

func GetPluginExecutableDir() string {
	return env.Get(PluginExecutableDirEnvVar, "/opt/opencost/plugin/bin")
}

func GetAzureDownloadBillingDataPath() string {
	return env.GetPathFromConfig(AzureBillingDataDownloadPath)
}

func GetCloudCostConfigControllerStateFile() string {
	return env.GetPathFromConfig(CloudCostConfigControllerStateFile)
}
