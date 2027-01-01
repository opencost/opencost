package scrape

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strconv"
	"testing"

	coreenv "github.com/opencost/opencost/core/pkg/env"
	"github.com/opencost/opencost/modules/collector-source/pkg/metric"
)

const opencostPortScrape = `
# HELP kubecost_network_zone_egress_cost kubecost_network_zone_egress_cost Total cost per GB egress across zones
# TYPE kubecost_network_zone_egress_cost gauge
kubecost_network_zone_egress_cost 0.01
# HELP pv_hourly_cost pv_hourly_cost Cost per GB per hour on a persistent disk
# TYPE pv_hourly_cost gauge
pv_hourly_cost{persistentvolume="pvc-1"} 0.5
# HELP node_total_hourly_cost node_total_hourly_cost Total node cost per hour
# TYPE node_total_hourly_cost gauge
node_total_hourly_cost{node="node1"} 0.25
# HELP ignore_fake_metric fake metric that the scrapper should ignore
# TYPE ignore_fake_metric gauge
ignore_fake_metric{node="node1"} 0.02
`

func TestOpenCostScraper_ScrapesConfiguredAPIPort(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/metrics" {
			http.NotFound(w, r)
			return
		}
		_, _ = io.WriteString(w, opencostPortScrape)
	}))
	t.Cleanup(server.Close)

	port := server.Listener.Addr().(*net.TCPAddr).Port
	t.Setenv(coreenv.APIPortEnvVar, strconv.Itoa(port))

	expected := []metric.Update{
		{
			Name:  metric.KubecostNetworkZoneEgressCost,
			Value: 0.01,
		},
		{
			Name:   metric.PVHourlyCost,
			Labels: map[string]string{"persistentvolume": "pvc-1"},
			Value:  0.5,
		},
		{
			Name:   metric.NodeTotalHourlyCost,
			Labels: map[string]string{"node": "node1"},
			Value:  0.25,
		},
	}

	actual := newOpenCostScraper().Scrape()
	if !reflect.DeepEqual(actual, expected) {
		t.Errorf("Scrape() = %v, want %v", actual, expected)
	}
}

func TestOpenCostMetricsURL(t *testing.T) {
	const defaultURL = "http://localhost:9003/metrics"

	tests := []struct {
		name  string
		port  string
		unset bool
		want  string
	}{
		{name: "configured port", port: "1234", want: "http://localhost:1234/metrics"},
		{name: "unset port", unset: true, want: defaultURL},
		{name: "empty port", port: "", want: defaultURL},
		{name: "invalid port", port: "not-a-port", want: defaultURL},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Setenv first so that the original value is restored after an Unsetenv.
			t.Setenv(coreenv.APIPortEnvVar, tt.port)
			if tt.unset {
				if err := os.Unsetenv(coreenv.APIPortEnvVar); err != nil {
					t.Fatalf("unsetting %s: %v", coreenv.APIPortEnvVar, err)
				}
			}

			if got := openCostMetricsURL(); got != tt.want {
				t.Errorf("openCostMetricsURL() = %q, want %q", got, tt.want)
			}
		})
	}
}
