package metrics

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func TestUpdateMetricsConfigStaysInConfigDir(t *testing.T) {
	orig := metricsFilePath
	t.Cleanup(func() { metricsFilePath = orig })

	dir := t.TempDir()
	metricsFilePath = filepath.Join(dir, "metrics.json")
	if _, err := UpdateMetricsConfig(&MetricsConfig{DisabledMetrics: []string{"a"}}); err != nil {
		t.Fatal(err)
	}
	mc, err := GetMetricsConfig()
	if err != nil {
		t.Fatal(err)
	}
	if len(mc.DisabledMetrics) != 1 || mc.DisabledMetrics[0] != "a" {
		t.Errorf("read back %+v", mc)
	}

	if runtime.GOOS == "windows" {
		return
	}
	// A metrics.json that is a link to a file outside the config directory is not written through.
	outside := filepath.Join(t.TempDir(), "target.json")
	if err := os.WriteFile(outside, []byte("unchanged"), 0o600); err != nil {
		t.Fatal(err)
	}
	linkDir := t.TempDir()
	metricsFilePath = filepath.Join(linkDir, "metrics.json")
	if err := os.Symlink(outside, metricsFilePath); err != nil {
		t.Fatal(err)
	}
	if _, err := UpdateMetricsConfig(&MetricsConfig{}); err == nil {
		t.Error("expected an error writing through a link that leaves the config directory")
	}
	if got, _ := os.ReadFile(outside); string(got) != "unchanged" {
		t.Errorf("the file outside the config directory was changed to %q", got)
	}
}
