package synthetic

import (
	"maps"
	"math"
	"time"

	"github.com/opencost/opencost/core/pkg/log"
	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/modules/collector-source/pkg/metric"
)

// ContainerMemoryAllocationMetric is the grouping unit for memory usage and request
type ContainerMemoryAllocationMetric struct {
	requestMetric *metric.Update
	usageMetric   *metric.Update
	hasFreshUsage bool
	lastSeen      time.Time
	lastUsageSeen time.Time
}

// IsActive returns true when the container received a request or fresh usage sample in this round.
func (cmam *ContainerMemoryAllocationMetric) IsActive() bool {
	return cmam.requestMetric != nil || cmam.hasFreshUsage
}

// IsValid returns true when at least one request or usage sample is available to synthesize from.
func (cmam *ContainerMemoryAllocationMetric) IsValid() bool {
	return cmam.requestMetric != nil || cmam.usageMetric != nil
}

// IsEmpty returns true when there is no request or usage sample remaining for the container.
func (cmam *ContainerMemoryAllocationMetric) IsEmpty() bool {
	return cmam.requestMetric == nil && cmam.usageMetric == nil
}

// Cycle clears per-round request and freshness state while retaining prior usage samples
// so request-only rounds on skipped stale usage scrapes do not drop below actual usage.
func (cmam *ContainerMemoryAllocationMetric) Cycle() {
	cmam.requestMetric = nil
	cmam.hasFreshUsage = false
}

// ClearUsage discards retained memory usage samples once usage stops refreshing independently of requests.
func (cmam *ContainerMemoryAllocationMetric) ClearUsage() {
	cmam.usageMetric = nil
	cmam.hasFreshUsage = false
	cmam.lastUsageSeen = time.Time{}
}

// LastSeen returns the latest sample timestamp recorded for this container.
func (cmam *ContainerMemoryAllocationMetric) LastSeen() time.Time {
	return cmam.lastSeen
}

// LastUsageSeen returns the latest usage measurement timestamp recorded for this container.
func (cmam *ContainerMemoryAllocationMetric) LastUsageSeen() time.Time {
	return cmam.lastUsageSeen
}

// Synthesize returns a new ContainerMemoryAllocationBytes metric update with the max(request, usage)
func (cmam *ContainerMemoryAllocationMetric) Synthesize() metric.Update {
	if cmam.requestMetric != nil && cmam.usageMetric != nil {
		req := cmam.requestMetric.Value
		if math.IsNaN(req) {
			log.Debugf("NaN value found during memory allocation synthesis for requests.")
			req = 0.0
		}

		used := cmam.usageMetric.Value
		if math.IsNaN(used) {
			log.Debugf("NaN value found during memory allocation synthesis for used.")
			used = 0.0
		}

		// TODO: validate and merge labels if they both have keys?
		labels := maps.Clone(cmam.usageMetric.Labels)

		return metric.Update{
			Name:   metric.ContainerMemoryAllocationBytes,
			Labels: labels,
			Value:  max(req, used),
		}
	} else if cmam.requestMetric != nil {
		req := cmam.requestMetric.Value
		if math.IsNaN(req) {
			log.Debugf("NaN value found during memory allocation synthesis for requests.")
			req = 0.0
		}

		// drop the "extra" labels
		labels := maps.Clone(cmam.requestMetric.Labels)
		delete(labels, source.ResourceLabel)
		delete(labels, source.UnitLabel)

		return metric.Update{
			Name:   metric.ContainerMemoryAllocationBytes,
			Labels: labels,
			Value:  req,
		}
	}

	// not possible for both request and usage to be nil, so we can assume only used is
	// valid here
	used := cmam.usageMetric.Value
	if math.IsNaN(used) {
		log.Debugf("NaN value found during memory allocation synthesis for used.")
		used = 0.0
	}

	labels := maps.Clone(cmam.usageMetric.Labels)

	return metric.Update{
		Name:   metric.ContainerMemoryAllocationBytes,
		Labels: labels,
		Value:  used,
	}
}

// ContainerMemoryAllocationSynthesizer is a MetricSynthesizer that leverages pod uid and container name grouping
// to match relevant request and usage metrics to build the memory allocation data.
type ContainerMemoryAllocationSynthesizer struct {
	byPod      map[string]map[string]*ContainerMemoryAllocationMetric
	latestTime time.Time
}

// NewContainerMemoryAllocationSynthesizer creates a new ContainerMemoryAllocationSynthesizer which synthesizes
// metric updates for ContainerMemoryAllocationBytes from ram requests and ram usage metrics.
func NewContainerMemoryAllocationSynthesizer() *ContainerMemoryAllocationSynthesizer {
	return &ContainerMemoryAllocationSynthesizer{
		byPod: make(map[string]map[string]*ContainerMemoryAllocationMetric),
	}
}

// Process accepts metric updates and only records updates relevant to memory allocation.
func (cmas *ContainerMemoryAllocationSynthesizer) Process(t time.Time, update *metric.Update) {
	advanceMaxTime(&cmas.latestTime, t)

	switch update.Name {
	case metric.KubePodContainerResourceRequests:
		cmas.addRequestsMetric(t, update)
	case metric.ContainerMemoryWorkingSetBytes:
		cmas.addUsageMetric(t, update)
	}
}

// Synthesize generates all new memory allocation metrics
func (cmas *ContainerMemoryAllocationSynthesizer) Synthesize() []metric.Update {
	return synthesizeRetained(cmas.byPod)
}

// Clear resets per-round request state and prunes containers without valid samples or recent activity.
func (cmas *ContainerMemoryAllocationSynthesizer) Clear() {
	clearRetained(cmas.byPod, cmas.latestTime)
}

func (cmas *ContainerMemoryAllocationSynthesizer) addRequestsMetric(t time.Time, update *metric.Update) {
	if !cmas.isValidRequests(update.Labels) {
		return
	}

	podUID := update.Labels[source.UIDLabel]
	container := update.Labels[source.ContainerLabel]
	allocMetric := getOrCreateContainer(cmas.byPod, podUID, container)
	allocMetric.requestMetric = update
	advanceMaxTime(&allocMetric.lastSeen, t)
}

func (cmas *ContainerMemoryAllocationSynthesizer) addUsageMetric(t time.Time, update *metric.Update) {
	if !cmas.isValidUsage(update.Labels) {
		return
	}

	podUID := update.Labels[source.UIDLabel]
	container := update.Labels[source.ContainerLabel]
	allocMetric := getOrCreateContainer(cmas.byPod, podUID, container)
	allocMetric.usageMetric = update
	allocMetric.hasFreshUsage = true
	advanceMaxTime(&allocMetric.lastSeen, t)
	advanceMaxTime(&allocMetric.lastUsageSeen, t)
}

func (cmas *ContainerMemoryAllocationSynthesizer) isValidRequests(labels map[string]string) bool {
	return labels[source.ResourceLabel] == "memory" &&
		labels[source.UnitLabel] == "byte" &&
		labels[source.ContainerLabel] != "POD" &&
		labels[source.ContainerLabel] != "" &&
		labels[source.NodeLabel] != "" &&
		labels[source.UIDLabel] != ""
}

func (cmas *ContainerMemoryAllocationSynthesizer) isValidUsage(labels map[string]string) bool {
	return labels[source.ContainerLabel] != "POD" &&
		labels[source.ContainerLabel] != "" &&
		labels[source.UIDLabel] != ""
}
