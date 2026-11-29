package env

import (
	"github.com/opencost/opencost/core/pkg/env"
)

const (
	CollectorEnvVarPrefix   = "COLLECTOR_"
	CollectorScrapeInterval = "COLLECTOR_SCRAPE_INTERVAL"
	CollectorRestoreWorkers = "COLLECTOR_RESTORE_WORKERS"
	NetworkPortEnvVar       = "NETWORK_PORT"
)

// DefaultCollectorRestoreWorkers is the default number of workers that read and decode
// WAL files at startup. Each worker can hold one decoded file in memory while it waits
// for the files before it to be applied, so a low count keeps the restore memory close
// to the steady state memory.
const DefaultCollectorRestoreWorkers = 2

func GetNetworkPort() int {
	return env.GetInt(NetworkPortEnvVar, 3001)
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
// at startup.
func GetCollectorRestoreWorkers() int {
	return env.GetInt(CollectorRestoreWorkers, DefaultCollectorRestoreWorkers)
}
