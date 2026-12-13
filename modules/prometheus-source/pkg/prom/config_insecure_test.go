package prom

import (
	"bytes"
	"strings"
	"sync"
	"testing"

	"github.com/opencost/opencost/core/pkg/log"
	"github.com/opencost/opencost/modules/prometheus-source/pkg/env"
)

func TestNewOpenCostPrometheusConfigFromEnvInsecureSkipVerifyWarning(t *testing.T) {
	var buf bytes.Buffer
	prev := *log.GetLogger()
	logger := prev.Output(&buf)
	log.SetLogger(&logger)
	t.Cleanup(func() { log.SetLogger(&prev) })

	countWarnings := func() int { return strings.Count(buf.String(), env.InsecureSkipVerifyEnvVar) }

	t.Setenv(env.PrometheusServerEndpointEnvVar, "https://prometheus.example:9090")
	insecureSkipVerifyWarning = sync.Once{}

	t.Setenv(env.InsecureSkipVerifyEnvVar, "false")
	config, err := NewOpenCostPrometheusConfigFromEnv()
	if err != nil {
		t.Fatalf("NewOpenCostPrometheusConfigFromEnv: %v", err)
	}
	if config.ClientConfig.TLSInsecureSkipVerify {
		t.Fatal("expected certificate verification to be on")
	}
	if got := countWarnings(); got != 0 {
		t.Fatalf("expected no warning while verification is on, got %d", got)
	}

	t.Setenv(env.InsecureSkipVerifyEnvVar, "true")
	for range 3 {
		config, err := NewOpenCostPrometheusConfigFromEnv()
		if err != nil {
			t.Fatalf("NewOpenCostPrometheusConfigFromEnv: %v", err)
		}
		if !config.ClientConfig.TLSInsecureSkipVerify {
			t.Fatal("expected certificate verification to be off")
		}
	}
	if got := countWarnings(); got != 1 {
		t.Errorf("expected one warning naming %s, got %d in log: %s", env.InsecureSkipVerifyEnvVar, got, buf.String())
	}
}
