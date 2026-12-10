package scrape

import (
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/opencost/opencost/core/pkg/clustercache"
	"github.com/opencost/opencost/modules/collector-source/pkg/scrape/target"
	v1 "k8s.io/api/core/v1"
)

const testMetrics = "DCGM_FI_DEV_GPU_UTIL{gpu=\"0\"} 42\n"

// serveMetrics serves testMetrics on a loopback listener and returns its port.
func serveMetrics(t *testing.T, network, address string) int {
	t.Helper()

	l, err := net.Listen(network, address)
	if err != nil {
		t.Skipf("cannot listen on %s: %v", address, err)
	}

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, testMetrics)
	}))
	srv.Listener = l
	srv.Start()
	t.Cleanup(srv.Close)

	return l.Addr().(*net.TCPAddr).Port
}

func runningPod(podIP string, labels map[string]string) *clustercache.Pod {
	return &clustercache.Pod{
		Name:   "exporter",
		Labels: labels,
		Status: clustercache.PodStatus{Phase: v1.PodRunning, PodIP: podIP},
	}
}

// The DCGM and network-costs targets must be reachable on IPv6 pod IPs too (#4288).
func TestTargetProviders_ScrapePodIP(t *testing.T) {
	families := []struct {
		name, network, listen, podIP string
	}{
		{"ipv4", "tcp4", "127.0.0.1:0", "127.0.0.1"},
		{"ipv6", "tcp6", "[::1]:0", "::1"},
	}

	providers := []struct {
		name   string
		labels map[string]string
		new    func(cc clustercache.ClusterCache, port int) target.TargetProvider
	}{
		{
			name:   "dcgm",
			labels: map[string]string{"app": "nvidia-dcgm-exporter"},
			new: func(cc clustercache.ClusterCache, port int) target.TargetProvider {
				p := newDCGMTargetProvider(cc)
				p.port = port
				return p
			},
		},
		{
			name: "network-costs",
			labels: map[string]string{
				"app.kubernetes.io/name":     NetworkCostsNameLabel,
				"app.kubernetes.io/instance": NetworkCostsInstanceLabel,
			},
			new: func(cc clustercache.ClusterCache, port int) target.TargetProvider {
				return NewNetworkTargetProvider(port, cc)
			},
		},
	}

	// Always runs, even without IPv6: a bracketed ::1 URL parses, so Load fails
	// while dialing, never at URL parse as the unbracketed URL did.
	for _, prov := range providers {
		t.Run(prov.name+"/ipv6-url", func(t *testing.T) {
			cc := &clustercache.MockClusterCache{
				Pods: []*clustercache.Pod{runningPod("::1", prov.labels)},
			}

			_, err := prov.new(cc, 1).GetTargets()[0].Load()
			var opErr *net.OpError
			if !errors.As(err, &opErr) {
				t.Fatalf("Load() on ::1 must fail while dialing, got: %v", err)
			}
		})
	}

	// A pod with no IP yet must not become a target: "http://:port/metrics"
	// dials the collector's own host.
	for _, prov := range providers {
		t.Run(prov.name+"/no-pod-ip", func(t *testing.T) {
			cc := &clustercache.MockClusterCache{
				Pods: []*clustercache.Pod{runningPod("", prov.labels)},
			}

			if targets := prov.new(cc, 1).GetTargets(); len(targets) != 0 {
				t.Fatalf("expected no targets for a pod without an IP, got %d", len(targets))
			}
		})
	}

	for _, fam := range families {
		for _, prov := range providers {
			t.Run(prov.name+"/"+fam.name, func(t *testing.T) {
				port := serveMetrics(t, fam.network, fam.listen)
				cc := &clustercache.MockClusterCache{
					Pods: []*clustercache.Pod{runningPod(fam.podIP, prov.labels)},
				}

				targets := prov.new(cc, port).GetTargets()
				if len(targets) != 1 {
					t.Fatalf("expected 1 target, got %d", len(targets))
				}

				r, err := targets[0].Load()
				if err != nil {
					t.Fatalf("Load() for pod IP %s: %v", fam.podIP, err)
				}
				if c, ok := r.(io.Closer); ok {
					defer c.Close()
				}

				body, err := io.ReadAll(r)
				if err != nil {
					t.Fatalf("reading scrape body: %v", err)
				}
				if string(body) != testMetrics {
					t.Fatalf("scraped %q, want %q", body, testMetrics)
				}
			})
		}
	}
}
