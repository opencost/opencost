package costmodel

import (
	"bytes"
	"strings"
	"sync"
	"testing"

	coreenv "github.com/opencost/opencost/core/pkg/env"
	"github.com/opencost/opencost/core/pkg/log"
	"github.com/opencost/opencost/pkg/env"
)

func TestNewNodeClientConfigFromEnvWarnsOnceWhenInsecure(t *testing.T) {
	var buf bytes.Buffer
	prev := *log.GetLogger()
	logger := prev.Output(&buf)
	log.SetLogger(&logger)
	t.Cleanup(func() { log.SetLogger(&prev) })

	t.Setenv(coreenv.ClusterIDEnvVar, "test-cluster")
	t.Setenv(env.NodeStatsInsecureEnvVar, "true")
	nodeStatsInsecureWarning = sync.Once{}

	for range 3 {
		conf, err := NewNodeClientConfigFromEnv()
		if err != nil {
			t.Fatalf("NewNodeClientConfigFromEnv: %v", err)
		}
		if !conf.Transport.TLSClientConfig.InsecureSkipVerify {
			t.Fatal("expected certificate verification to be off")
		}
	}

	if got := strings.Count(buf.String(), env.NodeStatsInsecureEnvVar); got != 1 {
		t.Errorf("expected one warning naming %s, got %d in log: %s", env.NodeStatsInsecureEnvVar, got, buf.String())
	}
}
