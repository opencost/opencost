package scrape

import (
	"sync"
	"time"

	"github.com/kubecost/events"
	"github.com/opencost/opencost/core/pkg/clustercache"
	"github.com/opencost/opencost/core/pkg/log"
	"github.com/opencost/opencost/core/pkg/nodestats"
	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/modules/collector-source/pkg/event"
	"github.com/opencost/opencost/modules/collector-source/pkg/metric"
	stats "k8s.io/kubelet/pkg/apis/stats/v1alpha1"
)

type statTimestampKind uint8

const (
	statKindNodeCPU statTimestampKind = iota
	statKindNodeFS                    // Node root filesystem capacity
	statKindPodNet
	statKindPVC
	statKindContainerCPU
	statKindContainerMemory
)

type statTimestampKey struct {
	kind statTimestampKind
	a    string
	b    string
}

type statTimestampEntry struct {
	sampleTime time.Time // Measurement timestamp reported by kubelet (.Time)
	lastSeen   time.Time // Wall-clock time when OpenCost last observed this entry
}

// statTimestampCache deduplicates unchanged cached Kubelet stat samples across scrapes
// when the scrape interval is shorter than Kubelet's cAdvisor refresh cadence.
type statTimestampCache struct {
	lock    sync.Mutex
	entries map[statTimestampKey]statTimestampEntry
}

func newStatTimestampCache() *statTimestampCache {
	return &statTimestampCache{
		entries: make(map[statTimestampKey]statTimestampEntry),
	}
}

func (c *statTimestampCache) checkFreshLocked(key statTimestampKey, sampleTime, now time.Time) bool {
	prev, ok := c.entries[key]
	if ok && !sampleTime.After(prev.sampleTime) {
		prev.lastSeen = now
		c.entries[key] = prev
		return false
	}
	return true
}

func (c *statTimestampCache) isFresh(key statTimestampKey, sampleTime, now time.Time) bool {
	if sampleTime.IsZero() {
		return true
	}
	c.lock.Lock()
	defer c.lock.Unlock()
	return c.checkFreshLocked(key, sampleTime, now)
}

func (c *statTimestampCache) record(key statTimestampKey, sampleTime, now time.Time) {
	if sampleTime.IsZero() {
		return
	}
	c.lock.Lock()
	defer c.lock.Unlock()
	c.entries[key] = statTimestampEntry{
		sampleTime: sampleTime,
		lastSeen:   now,
	}
}

func (c *statTimestampCache) recordIfFresh(key statTimestampKey, sampleTime, now time.Time) bool {
	if sampleTime.IsZero() {
		return true // Keep metrics without an upstream timestamp rather than dropping them
	}
	c.lock.Lock()
	defer c.lock.Unlock()
	if !c.checkFreshLocked(key, sampleTime, now) {
		return false
	}
	c.entries[key] = statTimestampEntry{
		sampleTime: sampleTime,
		lastSeen:   now,
	}
	return true
}

func (c *statTimestampCache) prune(now time.Time) {
	c.lock.Lock()
	defer c.lock.Unlock()
	for k, entry := range c.entries {
		if now.Sub(entry.lastSeen) > persistedIndexTTL {
			delete(c.entries, k)
		}
	}
}

type StatSummaryScraper struct {
	client         nodestats.StatSummaryClient
	clusterCache   clustercache.ClusterCache
	nodeIndex      *persistedIndex[string]
	pvcIndex       *persistedIndex[pvcKey]
	timestampsOnce sync.Once
	timestamps     *statTimestampCache
}

func (s *StatSummaryScraper) timestampCache() *statTimestampCache {
	s.timestampsOnce.Do(func() {
		if s.timestamps == nil {
			s.timestamps = newStatTimestampCache()
		}
	})
	return s.timestamps
}

// NewStatSummaryScraper creates a Scraper that collects node, pod, container, and PVC metrics
// from kubelet /stats/summary while skipping duplicate unchanged measurement timestamps.
func NewStatSummaryScraper(client nodestats.StatSummaryClient, clusterCache clustercache.ClusterCache) Scraper {
	return &StatSummaryScraper{
		client:       client,
		clusterCache: clusterCache,
		nodeIndex:    newPersistedIndex[string]("node"),
		pvcIndex:     newPersistedIndex[pvcKey]("pvc"),
		timestamps:   newStatTimestampCache(),
	}
}

func (s *StatSummaryScraper) Scrape() []metric.Update {
	now := time.Now()
	tsCache := s.timestampCache()

	nodeNameToUID := s.nodeIndex.update(buildNodeIndex(s.clusterCache.GetAllNodes()))
	pvcNameToUID := s.pvcIndex.update(buildPVCIndex(s.clusterCache.GetAllPersistentVolumeClaims()))

	var scrapeResults []metric.Update
	nodeStats, err := s.client.GetNodeData()

	// record errors but process successfully retrieved nodes
	errs := make([]error, 0)
	if err != nil {
		if multiErr, ok := err.(interface{ Unwrap() []error }); ok {
			errs = multiErr.Unwrap()
		} else {
			errs = []error{err}
		}

		log.Errorf("error retrieving node stat data: %s", err.Error())
	}

	// track if a pvc has already been seen when updating KubeletVolumeStatsUsedBytes
	seenPVC := map[stats.PVCReference]struct{}{}

	for _, stat := range nodeStats {
		nodeName := stat.Node.NodeName
		nodeUID := string(nodeNameToUID[nodeName])
		var nodeSystemRAMBytes, nodeUserRAMBytes float64
		var hasSystemRAM, hasUserRAM bool

		if stat.Node.CPU != nil && stat.Node.CPU.UsageCoreNanoSeconds != nil {
			sampleTime := stat.Node.CPU.Time.Time
			if tsCache.recordIfFresh(statTimestampKey{kind: statKindNodeCPU, a: nodeName}, sampleTime, now) {
				scrapeResults = append(scrapeResults, metric.Update{
					Name: metric.NodeCPUSecondsTotal,
					Labels: map[string]string{
						source.KubernetesNodeLabel: nodeName,
						source.UIDLabel:            nodeUID,
						source.ModeLabel:           "", // TODO
					},
					Value:     float64(*stat.Node.CPU.UsageCoreNanoSeconds) * 1e-9,
					Timestamp: sampleTime,
				})
			}
		}

		if stat.Node.Fs != nil && stat.Node.Fs.CapacityBytes != nil {
			sampleTime := stat.Node.Fs.Time.Time
			if tsCache.recordIfFresh(statTimestampKey{kind: statKindNodeFS, a: nodeName}, sampleTime, now) {
				scrapeResults = append(scrapeResults, metric.Update{
					Name: metric.NodeFSCapacityBytes,
					Labels: map[string]string{
						source.InstanceLabel: nodeName,
						source.UIDLabel:      nodeUID,
						source.DeviceLabel:   "local", // This value has to be populated but isn't important here
					},
					Value:     float64(*stat.Node.Fs.CapacityBytes),
					Timestamp: sampleTime,
				})
			}
		}

		for _, pod := range stat.Pods {
			podName := pod.PodRef.Name
			namespace := pod.PodRef.Namespace
			podUID := pod.PodRef.UID

			if pod.Network != nil {
				netTime := pod.Network.Time.Time
				netKey := statTimestampKey{kind: statKindPodNet, a: podUID}
				// Check freshness once per pod before iterating interfaces so multi-NIC pods do not drop secondary interfaces.
				if tsCache.isFresh(netKey, netTime, now) {
					networkLabels := map[string]string{
						source.UIDLabel:       podUID,
						source.NodeUIDLabel:   nodeUID,
						source.PodLabel:       podName,
						source.NamespaceLabel: namespace,
					}
					before := len(scrapeResults)
					// The network may contain a list of stats or itself be a single stat, if the list is not present
					// scrape the object itself
					if pod.Network.Interfaces != nil {
						for _, networkStat := range pod.Network.Interfaces {
							scrapeNetworkStats(&scrapeResults, networkLabels, networkStat, netTime)
						}
					} else {
						scrapeNetworkStats(&scrapeResults, networkLabels, pod.Network.InterfaceStats, netTime)
					}
					// Only advance the cache if at least one non-cni0 interface emitted metrics.
					if len(scrapeResults) > before {
						tsCache.record(netKey, netTime, now)
					}
				}
			}

			for _, volumeStats := range pod.VolumeStats {
				if volumeStats.PVCRef == nil || volumeStats.UsedBytes == nil {
					continue
				}
				if _, ok := seenPVC[*volumeStats.PVCRef]; ok {
					continue
				}
				seenPVC[*volumeStats.PVCRef] = struct{}{}
				sampleTime := volumeStats.Time.Time
				pvcKeyTS := statTimestampKey{kind: statKindPVC, a: volumeStats.PVCRef.Namespace, b: volumeStats.PVCRef.Name}
				if tsCache.recordIfFresh(pvcKeyTS, sampleTime, now) {
					pvcUID := string(pvcNameToUID[pvcKey{name: volumeStats.PVCRef.Name, namespace: volumeStats.PVCRef.Namespace}])
					scrapeResults = append(scrapeResults, metric.Update{
						Name: metric.KubeletVolumeStatsUsedBytes,
						Labels: map[string]string{
							source.PVCLabel:       volumeStats.PVCRef.Name,
							source.NamespaceLabel: volumeStats.PVCRef.Namespace,
							source.UIDLabel:       podUID,
							source.NodeUIDLabel:   nodeUID,
							source.PVCUIDLabel:    pvcUID,
						},
						Value:     float64(*volumeStats.UsedBytes),
						Timestamp: sampleTime,
					})
				}
			}

			for _, container := range pod.Containers {
				if container.CPU != nil && container.CPU.UsageCoreNanoSeconds != nil {
					sampleTime := container.CPU.Time.Time
					if tsCache.recordIfFresh(statTimestampKey{kind: statKindContainerCPU, a: podUID, b: container.Name}, sampleTime, now) {
						scrapeResults = append(scrapeResults, metric.Update{
							Name: metric.ContainerCPUUsageSecondsTotal,
							Labels: map[string]string{
								source.ContainerLabel: container.Name,
								source.PodLabel:       podName,
								source.NamespaceLabel: namespace,
								source.NodeLabel:      nodeName,
								source.InstanceLabel:  nodeName,
								source.UIDLabel:       podUID,
								source.NodeUIDLabel:   nodeUID,
							},
							Value:     float64(*container.CPU.UsageCoreNanoSeconds) * 1e-9,
							Timestamp: sampleTime,
						})
					}
				}
				if container.Memory != nil && container.Memory.WorkingSetBytes != nil {
					workingSet := float64(*container.Memory.WorkingSetBytes)
					if container.Name != "" && container.Name != "POD" {
						if namespace == "kube-system" {
							nodeSystemRAMBytes += workingSet
							hasSystemRAM = true
						} else {
							nodeUserRAMBytes += workingSet
							hasUserRAM = true
						}
					}
					sampleTime := container.Memory.Time.Time
					if tsCache.recordIfFresh(statTimestampKey{kind: statKindContainerMemory, a: podUID, b: container.Name}, sampleTime, now) {
						scrapeResults = append(scrapeResults, metric.Update{
							Name: metric.ContainerMemoryWorkingSetBytes,
							Labels: map[string]string{
								source.ContainerLabel: container.Name,
								source.PodLabel:       podName,
								source.NamespaceLabel: namespace,
								source.NodeLabel:      nodeName,
								source.InstanceLabel:  nodeName,
								source.UIDLabel:       podUID,
								source.NodeUIDLabel:   nodeUID,
							},
							Value:     workingSet,
							Timestamp: sampleTime,
						})
					}
				}

				if container.Rootfs != nil && container.Rootfs.UsedBytes != nil {
					// Rootfs usage is summed across all containers per node under AverageOverTime,
					// so all containers must remain synchronized at the scrape batch timestamp.
					scrapeResults = append(scrapeResults, metric.Update{
						Name: metric.ContainerFSUsageBytes,
						Labels: map[string]string{
							source.InstanceLabel:  nodeName,
							source.DeviceLabel:    "local",
							source.UIDLabel:       podUID,
							source.NodeUIDLabel:   nodeUID,
							source.ContainerLabel: container.Name,
						},
						Value: float64(*container.Rootfs.UsedBytes),
					})
				}
			}
		}

		if hasSystemRAM {
			scrapeResults = append(scrapeResults, metric.Update{
				Name: metric.NodeRAMSystemWorkingSetBytes,
				Labels: map[string]string{
					source.InstanceLabel: nodeName,
					source.UIDLabel:      nodeUID,
				},
				Value: nodeSystemRAMBytes,
			})
		}
		if hasUserRAM {
			scrapeResults = append(scrapeResults, metric.Update{
				Name: metric.NodeRAMUserWorkingSetBytes,
				Labels: map[string]string{
					source.InstanceLabel: nodeName,
					source.UIDLabel:      nodeUID,
				},
				Value: nodeUserRAMBytes,
			})
		}
	}

	tsCache.prune(now)

	events.Dispatch(event.ScrapeEvent{
		ScraperName: event.NodeStatsScraperName,
		Targets:     len(nodeStats) + len(errs),
		Errors:      errs,
	})

	return scrapeResults
}

func scrapeNetworkStats(scrapeResults *[]metric.Update, labels map[string]string, networkStats stats.InterfaceStats, sampleTime time.Time) {
	// Skip stats for cni0 which tracks internal cluster traffic
	if networkStats.Name == "cni0" {
		return
	}
	if networkStats.RxBytes != nil {
		*scrapeResults = append(*scrapeResults, metric.Update{
			Name:      metric.ContainerNetworkReceiveBytesTotal,
			Labels:    labels,
			Value:     float64(*networkStats.RxBytes),
			Timestamp: sampleTime,
		})
	}

	if networkStats.TxBytes != nil {
		*scrapeResults = append(*scrapeResults, metric.Update{
			Name:      metric.ContainerNetworkTransmitBytesTotal,
			Labels:    labels,
			Value:     float64(*networkStats.TxBytes),
			Timestamp: sampleTime,
		})
	}
}
