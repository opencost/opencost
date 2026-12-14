package collector

import "testing"

func TestNativeReplayIsolationKeepsDefaultScraping(t *testing.T) {
	original := regressionReplayOnly
	defer func() { regressionReplayOnly = original }()
	regressionReplayOnly = ""
	if !liveScrapeEnabled() {
		t.Fatal("ordinary agent builds must retain live Collector scraping")
	}
	regressionReplayOnly = "true"
	if liveScrapeEnabled() {
		t.Fatal("the dedicated native replay agent must not mix live scrapes with replay")
	}
}
