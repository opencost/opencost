package scrape

import (
	"fmt"

	"github.com/opencost/opencost/core/pkg/env"
	"github.com/opencost/opencost/modules/collector-source/pkg/event"
	"github.com/opencost/opencost/modules/collector-source/pkg/metric"
	"github.com/opencost/opencost/modules/collector-source/pkg/scrape/target"
)

// defaultOpenCostAPIPort matches DefaultAPIPort in pkg/env, which this module cannot import.
const defaultOpenCostAPIPort = 9003

func openCostMetricsURL() string {
	// localhost is used here because we are hitting an endpoint of this container
	return fmt.Sprintf("http://localhost:%d/metrics", env.GetAPIPortWithDefault(defaultOpenCostAPIPort))
}

func newOpenCostTargetProvider() target.TargetProvider {
	return target.NewDefaultTargetProvider(target.NewUrlTarget(openCostMetricsURL()))
}

func newOpenCostScraper() Scraper {
	return newOpencostTargetScraper(newOpenCostTargetProvider())
}

func newOpencostTargetScraper(provider target.TargetProvider) *TargetScraper {
	return newTargetScrapper(
		event.OpenCostScraperName,
		provider,
		[]string{
			metric.ClusterInfo,
			metric.KubecostClusterManagementCost,
			metric.KubecostNetworkZoneEgressCost,
			metric.KubecostNetworkRegionEgressCost,
			metric.KubecostNetworkInternetEgressCost,
			metric.KubecostNetworkNatGatewayEgressCost,
			metric.KubecostNetworkNatGatewayIngressCost,
			metric.PVHourlyCost,
			metric.KubecostLoadBalancerCost,
			metric.NodeTotalHourlyCost,
			metric.NodeCPUHourlyCost,
			metric.NodeRAMHourlyCost,
			metric.NodeGPUHourlyCost,
			metric.NodeGPUCount,
			metric.KubecostNodeIsSpot,
		},
		true,
		nil)
}
