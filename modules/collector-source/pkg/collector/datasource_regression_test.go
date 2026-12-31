package collector

import "testing"

func TestLiveScrapeEnabledForReplayFlag(t *testing.T) {
	original := regressionReplayOnly
	defer func() { regressionReplayOnly = original }()
	regressionReplayOnly = ""
	if !liveScrapeEnabled() {
		t.Fatal("empty replay flag must enable live scraping")
	}
	regressionReplayOnly = "true"
	if liveScrapeEnabled() {
		t.Fatal("true replay flag must disable live scraping")
	}
}
