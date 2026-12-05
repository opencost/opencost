package scrape

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/opencost/opencost/core/pkg/clustercache"
	"github.com/opencost/opencost/core/pkg/log"
	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/modules/collector-source/pkg/event"
	"github.com/opencost/opencost/modules/collector-source/pkg/metric"
	"github.com/opencost/opencost/modules/collector-source/pkg/scrape/target"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
)

var dcgmRegex = regexp.MustCompile("(?i)(.*dcgm-exporter.*)")

// DefaultDCGMPort is the port dcgm-exporter serves metrics on by default.
const DefaultDCGMPort = 9400

// DCGMConfig controls how the collector finds dcgm-exporter pods.
type DCGMConfig struct {
	// Port is the port dcgm-exporter serves metrics on. Values outside
	// 1-65535 use DefaultDCGMPort.
	Port int
	// LabelSelector is a Kubernetes label selector, such as "app=gpu-metrics".
	// When empty or invalid, pods are found by the default dcgm-exporter name
	// match on their app labels.
	LabelSelector string
}

func newDCGMScrapper(clusterCache clustercache.ClusterCache, config DCGMConfig) Scraper {
	tp := newDCGMTargetProvider(clusterCache, config)
	return newDCGMTargetScraper(tp, podUIDEnricher(clusterCache))
}

func newDCGMTargetScraper(provider target.TargetProvider, enrich UpdateEnricher) *TargetScraper {
	return newTargetScrapper(
		event.DCGMScraperName,
		provider,
		[]string{
			metric.DCGMFIPROFGRENGINEACTIVE,
			metric.DCGMFIDEVDECUTIL,
		},
		true,
		enrich)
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
	// selector selects dcgm-exporter pods. When nil, isDCGM is used.
	selector labels.Selector
}

func newDCGMTargetProvider(clusterCache clustercache.ClusterCache, config DCGMConfig) *DCGMTargetProvider {
	p := &DCGMTargetProvider{
		clusterCache: clusterCache,
		port:         config.Port,
	}

	if p.port < 1 || p.port > 65535 {
		if p.port != 0 {
			log.Warnf("DCGM: invalid dcgm-exporter port %d, using %d", p.port, DefaultDCGMPort)
		}
		p.port = DefaultDCGMPort
	}

	if s := strings.TrimSpace(config.LabelSelector); s != "" {
		selector, err := labels.Parse(s)
		if err != nil {
			log.Errorf("DCGM: invalid dcgm-exporter label selector %q, using the default name match: %v", s, err)
		} else {
			p.selector = selector
		}
	}

	return p
}

// matches reports whether a pod with these labels is a dcgm-exporter pod.
func (p *DCGMTargetProvider) matches(podLabels map[string]string) bool {
	if p.selector != nil {
		return p.selector.Matches(labels.Set(podLabels))
	}
	return isDCGM(podLabels)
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
		if pod.Status.Phase == v1.PodRunning && p.matches(pod.Labels) {
			log.Debugf("DCGM: found target: http://%s:%d/metrics", pod.Status.PodIP, p.port)

			t := target.NewUrlTarget(fmt.Sprintf("http://%s:%d/metrics", pod.Status.PodIP, p.port))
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
