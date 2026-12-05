package env

import (
	"strconv"
	"strings"

	"github.com/opencost/opencost/core/pkg/env"
	"github.com/opencost/opencost/core/pkg/log"
)

const (
	CollectorEnvVarPrefix   = "COLLECTOR_"
	CollectorScrapeInterval = "COLLECTOR_SCRAPE_INTERVAL"
	CollectorRestoreWorkers = "COLLECTOR_RESTORE_WORKERS"
	NetworkPortEnvVar       = "NETWORK_PORT"

	DCGMExporterPortEnvVar          = "DCGM_EXPORTER_PORT"
	DCGMExporterLabelSelectorEnvVar = "DCGM_EXPORTER_LABEL_SELECTOR"
)

func GetNetworkPort() int {
	return env.GetInt(NetworkPortEnvVar, 3001)
}

// DefaultDCGMExporterPort is the port dcgm-exporter serves metrics on by default.
const DefaultDCGMExporterPort = 9400

// GetDCGMExporterPort returns the port dcgm-exporter serves metrics on. When the
// variable is unset it returns DefaultDCGMExporterPort. When it is set to anything
// other than a port number from 1 to 65535, it logs a warning and returns
// DefaultDCGMExporterPort.
func GetDCGMExporterPort() int {
	raw := strings.TrimSpace(env.Get(DCGMExporterPortEnvVar, ""))
	if raw == "" {
		return DefaultDCGMExporterPort
	}

	port, err := strconv.Atoi(raw)
	if err != nil || port < 1 || port > 65535 {
		log.Warnf("invalid %s %q, using %d", DCGMExporterPortEnvVar, raw, DefaultDCGMExporterPort)
		return DefaultDCGMExporterPort
	}

	return port
}

// GetDCGMExporterLabelSelector returns a Kubernetes label selector for dcgm-exporter
// pods. When empty, pods are found by the default dcgm-exporter name match.
func GetDCGMExporterLabelSelector() string {
	return env.Get(DCGMExporterLabelSelectorEnvVar, "")
}

func GetCollectorResolution10mRetention() int {
	return env.GetPrefixInt(CollectorEnvVarPrefix, env.Resolution10mRetentionEnvVar, 36)
}

func GetCollectorResolution1hRetention() int {
	return env.GetPrefixInt(CollectorEnvVarPrefix, env.Resolution1hRetentionEnvVar, 49)
}

func GetCollectionResolution1dRetention() int {
	return env.GetPrefixInt(CollectorEnvVarPrefix, env.Resolution1dRetentionEnvVar, 15)
}

func GetCollectorScrapeIntervalSeconds() string {
	return env.Get(CollectorScrapeInterval, "30s")
}

// GetCollectorRestoreWorkers returns the number of workers that read and decode WAL files
// at startup. It returns 0 when the variable is unset, and the WAL then uses its default.
func GetCollectorRestoreWorkers() int {
	return env.GetInt(CollectorRestoreWorkers, 0)
}
