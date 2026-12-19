package costmodel

import (
	"fmt"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/clusters"
	"github.com/opencost/opencost/core/pkg/util/json"
	"github.com/opencost/opencost/core/pkg/util/promutil"
	"k8s.io/apimachinery/pkg/version"
)

func TestClusterInfoLabels(t *testing.T) {
	expected := map[string]bool{"clusterprofile": true, "errorreporting": true, "id": true, "logcollection": true, "name": true, "productanalytics": true, "provider": true, "provisioner": true, "remotereadenabled": true, "thanosenabled": true, "valuesreporting": true, "version": true}
	clusterInfo := `{"clusterProfile":"production","errorReporting":"true","id":"cluster-one","logCollection":"true","name":"bolt-3","productAnalytics":"true","provider":"GCP","provisioner":"GKE","remoteReadEnabled":"false","thanosEnabled":"false","valuesReporting":"true","version":"1.14+"}`

	var m map[string]interface{}
	err := json.Unmarshal([]byte(clusterInfo), &m)
	if err != nil {
		t.Errorf("Error: %s", err)
		return
	}

	labels := promutil.MapToLabels(m)
	for k := range expected {
		if _, ok := labels[k]; !ok {
			t.Errorf("Failed to locate key: \"%s\" in labels.", k)
			return
		}
	}
}

func TestWriteReportingFlags(t *testing.T) {
	clusterInfo := make(map[string]string)
	writeReportingFlags(clusterInfo)

	expectedKeys := []string{
		clusters.ClusterInfoLogCollectionKey,
		clusters.ClusterInfoProductAnalyticsKey,
		clusters.ClusterInfoErrorReportingKey,
		clusters.ClusterInfoValuesReportingKey,
	}

	for _, key := range expectedKeys {
		if _, ok := clusterInfo[key]; !ok {
			t.Errorf("Missing key: %s", key)
		}
	}
}

func TestWriteClusterProfile(t *testing.T) {
	clusterInfo := make(map[string]string)
	writeClusterProfile(clusterInfo)

	if _, ok := clusterInfo[clusters.ClusterInfoProfileKey]; !ok {
		t.Errorf("Expected profile key %s to be present", clusters.ClusterInfoProfileKey)
	}
}

type fakeVersionGetter struct {
	calls int
	info  *version.Info
	err   error
}

func (f *fakeVersionGetter) ServerVersion() (*version.Info, error) {
	f.calls++
	return f.info, f.err
}

func TestServerVersionIsCached(t *testing.T) {
	g := &fakeVersionGetter{info: &version.Info{Major: "1", Minor: "29+"}}
	p := &localClusterInfoProvider{versionGetter: g}

	for i := 0; i < 5; i++ {
		v, err := p.serverVersion()
		if err != nil || v != "1.29+" {
			t.Fatalf("unexpected result %q, %v", v, err)
		}
	}
	if g.calls != 1 {
		t.Errorf("expected 1 API server call, got %d", g.calls)
	}

	// an expired entry is refreshed
	p.versionAt = time.Now().Add(-2 * serverVersionTTL)
	if _, err := p.serverVersion(); err != nil || g.calls != 2 {
		t.Errorf("expected refresh after TTL, calls=%d err=%v", g.calls, err)
	}
}

func TestServerVersionErrorNotCached(t *testing.T) {
	g := &fakeVersionGetter{err: fmt.Errorf("boom")}
	p := &localClusterInfoProvider{versionGetter: g}

	for i := 0; i < 2; i++ {
		if _, err := p.serverVersion(); err == nil {
			t.Fatal("expected error")
		}
	}
	if g.calls != 2 {
		t.Errorf("failed lookups must be retried, got %d calls", g.calls)
	}
}
