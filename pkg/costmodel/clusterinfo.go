package costmodel

import (
	"fmt"
	"sync"
	"time"

	"github.com/opencost/opencost/core/pkg/clusters"
	"github.com/opencost/opencost/core/pkg/log"
	"github.com/opencost/opencost/core/pkg/util/json"
	cloudProvider "github.com/opencost/opencost/pkg/cloud/models"
	"github.com/opencost/opencost/pkg/config"
	"github.com/opencost/opencost/pkg/env"

	"k8s.io/apimachinery/pkg/version"
	"k8s.io/client-go/kubernetes"
)

// serverVersionTTL is how long the Kubernetes server version is cached before
// it is fetched from the API server again. The version only changes on cluster
// upgrades, so there is no need to query /version on every GetClusterInfo call.
const serverVersionTTL = time.Hour

// serverVersionGetter is the subset of the Kubernetes discovery client used to
// look up the API server version.
type serverVersionGetter interface {
	ServerVersion() (*version.Info, error)
}

var (
	logCollectionEnabled    bool   = env.IsLogCollectionEnabled()
	productAnalyticsEnabled bool   = env.IsProductAnalyticsEnabled()
	errorReportingEnabled   bool   = env.IsErrorReportingEnabled()
	valuesReportingEnabled  bool   = env.IsValuesReportingEnabled()
	clusterProfile          string = env.GetClusterProfile()
)

// writeReportingFlags writes the reporting flags to the cluster info map
func writeReportingFlags(clusterInfo map[string]string) {
	clusterInfo[clusters.ClusterInfoLogCollectionKey] = fmt.Sprintf("%t", logCollectionEnabled)
	clusterInfo[clusters.ClusterInfoProductAnalyticsKey] = fmt.Sprintf("%t", productAnalyticsEnabled)
	clusterInfo[clusters.ClusterInfoErrorReportingKey] = fmt.Sprintf("%t", errorReportingEnabled)
	clusterInfo[clusters.ClusterInfoValuesReportingKey] = fmt.Sprintf("%t", valuesReportingEnabled)
}

// writeClusterProfile writes the data associated with the cluster profile
func writeClusterProfile(clusterInfo map[string]string) {
	clusterInfo[clusters.ClusterInfoProfileKey] = clusterProfile
}

// localClusterInfoProvider gets the local cluster info from the cloud provider and kubernetes
type localClusterInfoProvider struct {
	k8s      kubernetes.Interface
	provider cloudProvider.Provider

	versionLock   sync.Mutex
	versionGetter serverVersionGetter
	version       string
	versionAt     time.Time
}

// serverVersion returns the "<major>.<minor>" Kubernetes server version, calling
// the API server at most once per serverVersionTTL. Failed lookups are not cached.
func (dlcip *localClusterInfoProvider) serverVersion() (string, error) {
	dlcip.versionLock.Lock()
	defer dlcip.versionLock.Unlock()

	if dlcip.version != "" && time.Since(dlcip.versionAt) < serverVersionTTL {
		return dlcip.version, nil
	}

	v, err := dlcip.versionGetter.ServerVersion()
	if err != nil {
		return "", err
	}
	if v == nil {
		return "", fmt.Errorf("server version response was empty")
	}

	dlcip.version = v.Major + "." + v.Minor
	dlcip.versionAt = time.Now()
	return dlcip.version, nil
}

// GetClusterInfo returns a string map containing the local cluster info
func (dlcip *localClusterInfoProvider) GetClusterInfo() map[string]string {
	data, _ := dlcip.provider.ClusterInfo()

	// Ensure we create the info object if it doesn't exist
	if data == nil {
		data = make(map[string]string)
	}

	if dlcip.versionGetter == nil {
		log.Infof("Could not get k8s version info: kubernetes client does not support server version lookups")
	} else if v, err := dlcip.serverVersion(); err != nil {
		log.Infof("Could not get k8s version info: %s", err.Error())
	} else {
		data[clusters.ClusterInfoVersionKey] = v
	}

	writeClusterProfile(data)
	writeReportingFlags(data)

	return data
}

// NewLocalClusterInfoProvider creates a new clusters.LocalClusterInfoProvider implementation for providing local
// cluster information
func NewLocalClusterInfoProvider(k8s kubernetes.Interface, cloud cloudProvider.Provider) clusters.ClusterInfoProvider {
	p := &localClusterInfoProvider{
		k8s:      k8s,
		provider: cloud,
	}
	if kc, ok := k8s.(*kubernetes.Clientset); ok {
		p.versionGetter = kc
	}
	return p
}

// configuredClusterInfoProvider just provides the cluster info directly from the config file source.
type configuredClusterInfoProvider struct {
	config *config.ConfigFile
}

// GetClusterInfo returns a string map containing the local cluster info
func (ccip *configuredClusterInfoProvider) GetClusterInfo() map[string]string {
	clusterInfo := map[string]string{}

	data, err := ccip.config.Refresh()
	if err != nil {
		return clusterInfo
	}

	err = json.Unmarshal(data, &clusterInfo)
	if err != nil {
		log.Warnf("ClusterInfo failed to load from configuration: %s", err)
		return clusterInfo
	}

	return clusterInfo
}

// NewConfiguredClusterInfoProvider instantiates and returns a cluster info provider which loads cluster info from
// a config file.
func NewConfiguredClusterInfoProvider(config *config.ConfigFile) clusters.ClusterInfoProvider {
	return &configuredClusterInfoProvider{
		config: config,
	}
}

// clusterInfoWriteOnRequest writes the cluster info result to a config whenever it's requested
type clusterInfoWriteOnRequest struct {
	clusterInfo clusters.ClusterInfoProvider
	config      *config.ConfigFile
}

// GetClusterInfo returns a string map containing the local cluster info
func (ciw *clusterInfoWriteOnRequest) GetClusterInfo() map[string]string {
	cInfo := ciw.clusterInfo.GetClusterInfo()

	result, err := json.Marshal(cInfo)
	if err != nil {
		log.Warnf("Failed to write the cluster info: %s", err)
		return cInfo
	}

	err = ciw.config.Write(result)
	if err != nil {
		log.Warnf("Failed to write the cluster info to config: %s", err)
	}

	return cInfo
}

// NewClusterInfoWriteOnRequest instantiates and returns a cluster info provider which writes the cluster info to a configuration
// before each request.
func NewClusterInfoWriteOnRequest(clusterInfo clusters.ClusterInfoProvider, config *config.ConfigFile) clusters.ClusterInfoProvider {
	return &clusterInfoWriteOnRequest{
		clusterInfo: clusterInfo,
		config:      config,
	}
}
