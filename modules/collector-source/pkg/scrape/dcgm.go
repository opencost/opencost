package scrape

import (
	"net"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/opencost/opencost/core/pkg/clustercache"
	"github.com/opencost/opencost/core/pkg/log"
	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/modules/collector-source/pkg/event"
	"github.com/opencost/opencost/modules/collector-source/pkg/metric"
	"github.com/opencost/opencost/modules/collector-source/pkg/scrape/target"
	v1 "k8s.io/api/core/v1"
)

var dcgmRegex = regexp.MustCompile("(?i)(.*dcgm-exporter.*)")

func newDCGMScrapper(clusterCache clustercache.ClusterCache) Scraper {
	tp := newDCGMTargetProvider(clusterCache)
	return newDCGMTargetScraper(tp, podUIDEnricher(clusterCache))
}

func newDCGMTargetScraper(provider target.TargetProvider, enrich UpdateEnricher) *TargetScraper {
	return newTargetScrapper(
		event.DCGMScraperName,
		provider,
		[]string{
			metric.DCGMFIPROFGRENGINEACTIVE,
			metric.DCGMFIDEVDECUTIL,
			metric.DCGMFIPROFGRENGINEUTILRATIO,
			metric.DCGMFIDEVDECUTILRATIO,
		},
		true,
		func(updates []metric.Update) {
			// Enrich first, so the rename compares complete label sets.
			if enrich != nil {
				enrich(updates)
			}
			renameDCGMMetrics(updates)
		})
}

// dcgmMetricNames maps the names dcgm-exporter 4.9.0 and later export by default
// to the older names that the collector stores and queries. Both GR engine names
// are a ratio between 0 and 1. The decoder value changes from a percentage to a
// ratio, but only its labels and timestamps are used.
var dcgmMetricNames = map[string]string{
	metric.DCGMFIPROFGRENGINEUTILRATIO: metric.DCGMFIPROFGRENGINEACTIVE,
	metric.DCGMFIDEVDECUTILRATIO:       metric.DCGMFIDEVDECUTIL,
}

// renameDCGMMetrics stores updates read under a new dcgm-exporter metric name
// under the older name. One exporter exports each field under one name only. If a
// scrape still has the same series under both names, the old one is kept and the
// new one keeps its name, which no collector reads, so the series is not counted
// twice.
func renameDCGMMetrics(updates []metric.Update) {
	seen := make(map[string]struct{})
	for _, update := range updates {
		if _, isNewName := dcgmMetricNames[update.Name]; !isNewName {
			seen[seriesKey(update.Name, update.Labels)] = struct{}{}
		}
	}

	for i := range updates {
		name, ok := dcgmMetricNames[updates[i].Name]
		if !ok {
			continue
		}
		if _, duplicate := seen[seriesKey(name, updates[i].Labels)]; duplicate {
			continue
		}
		updates[i].Name = name
	}
}

// seriesKey identifies a series by its metric name and labels. Label names and
// values are quoted, so a value that contains a separator cannot make two
// different label sets produce the same key.
func seriesKey(name string, labels map[string]string) string {
	keys := make([]string, 0, len(labels))
	for key := range labels {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	var b strings.Builder
	b.WriteString(name)
	for _, key := range keys {
		b.WriteString(",")
		b.WriteString(strconv.Quote(key))
		b.WriteString("=")
		b.WriteString(strconv.Quote(labels[key]))
	}
	return b.String()
}

// podUIDEnricher backfills pod_uid on a DCGM update using its own namespace/pod name labels,
// resolved against a freshly built index of the cluster's current pods. Left unset if pod_uid
// is already present, or if namespace/pod can't be resolved to a known pod.
func podUIDEnricher(clusterCache clustercache.ClusterCache) UpdateEnricher {
	return func(updates []metric.Update) {
		index := buildPodIndex(clusterCache.GetAllPods())
		for _, update := range updates {
			if update.Labels[source.PodUIDLabel] != "" {
				continue
			}
			namespace, pod := update.Labels[source.NamespaceLabel], update.Labels[source.PodLabel]
			if namespace == "" || pod == "" {
				continue
			}

			if uid, ok := index[podKey{namespace: namespace, name: pod}]; ok {
				update.Labels[source.PodUIDLabel] = string(uid)
			}
		}
	}
}

type DCGMTargetProvider struct {
	clusterCache clustercache.ClusterCache
	port         int
}

func newDCGMTargetProvider(clusterCache clustercache.ClusterCache) *DCGMTargetProvider {
	return &DCGMTargetProvider{
		clusterCache: clusterCache,
		port:         9400,
	}
}

func (p *DCGMTargetProvider) GetTargets() []target.ScrapeTarget {
	// NOTE: The proper way to discover these targets is to first identify a Service that
	// NOTE: matches a specific selector. Then, locate the Endpoints kubernetes resource associated
	// NOTE: with that Service. This Endpoints resource has a list of all the targetted pods and their
	// NOTE: addresses. We do _not_ have the Endpoints resource on our cluster cache at the moment,
	// NOTE: so we'll perform this lookup ourselves.
	pods := p.clusterCache.GetAllPods()

	var targets []target.ScrapeTarget
	for _, pod := range pods {
		if pod.Status.Phase == v1.PodRunning && isDCGM(pod.Labels) {
			// JoinHostPort brackets IPv6 pod IPs, keeping the URL valid on IPv6 clusters.
			endpoint := "http://" + net.JoinHostPort(pod.Status.PodIP, strconv.Itoa(p.port)) + "/metrics"
			log.Debugf("DCGM: found target: %s", endpoint)

			t := target.NewUrlTarget(endpoint)
			targets = append(targets, t)
		}
	}

	return targets
}

func isDCGM(labels map[string]string) bool {
	keys := []string{
		"app",
		"app.kubernetes.io/name",
		"app.kubernetes.io/component",
	}

	for _, key := range keys {
		if value, ok := labels[key]; ok {
			if dcgmRegex.MatchString(value) {
				return true
			}
		}
	}

	return false
}
