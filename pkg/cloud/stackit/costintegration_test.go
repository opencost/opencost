package stackit

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/opencost/opencost/pkg/cloud"
	"github.com/stackitcloud/stackit-sdk-go/core/config"
	cost "github.com/stackitcloud/stackit-sdk-go/services/cost/v3api"
)

func TestParsePeriodDateOnly(t *testing.T) {
	defaultStart := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	defaultEnd := time.Date(2026, 1, 31, 0, 0, 0, 0, time.UTC)

	start, end := parsePeriod("2026-01-05", "2026-01-10", defaultStart, defaultEnd)

	expectedStart := time.Date(2026, 1, 5, 0, 0, 0, 0, time.UTC)
	expectedEnd := time.Date(2026, 1, 11, 0, 0, 0, 0, time.UTC) // inclusive end + 1 day

	if !start.Equal(expectedStart) {
		t.Errorf("start = %v, want %v", start, expectedStart)
	}
	if !end.Equal(expectedEnd) {
		t.Errorf("end = %v, want %v", end, expectedEnd)
	}
}

func TestParsePeriodRFC3339(t *testing.T) {
	defaultStart := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	defaultEnd := time.Date(2026, 1, 31, 0, 0, 0, 0, time.UTC)

	start, end := parsePeriod("2026-01-05T10:00:00Z", "2026-01-10T18:00:00Z", defaultStart, defaultEnd)

	expectedStart := time.Date(2026, 1, 5, 10, 0, 0, 0, time.UTC)
	expectedEnd := time.Date(2026, 1, 10, 18, 0, 0, 0, time.UTC) // RFC3339 used as-is

	if !start.Equal(expectedStart) {
		t.Errorf("start = %v, want %v", start, expectedStart)
	}
	if !end.Equal(expectedEnd) {
		t.Errorf("end = %v, want %v", end, expectedEnd)
	}
}

func TestParsePeriodEmpty(t *testing.T) {
	defaultStart := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	defaultEnd := time.Date(2026, 1, 31, 0, 0, 0, 0, time.UTC)

	start, end := parsePeriod("", "", defaultStart, defaultEnd)

	if !start.Equal(defaultStart) {
		t.Errorf("start = %v, want default %v", start, defaultStart)
	}
	if !end.Equal(defaultEnd) {
		t.Errorf("end = %v, want default %v", end, defaultEnd)
	}
}

func TestParsePeriodInvalidFallsBack(t *testing.T) {
	defaultStart := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	defaultEnd := time.Date(2026, 1, 31, 0, 0, 0, 0, time.UTC)

	start, end := parsePeriod("not-a-date", "also-not", defaultStart, defaultEnd)

	if !start.Equal(defaultStart) {
		t.Errorf("start = %v, want default %v", start, defaultStart)
	}
	if !end.Equal(defaultEnd) {
		t.Errorf("end = %v, want default %v", end, defaultEnd)
	}
}

func TestExtractRegionFromServiceName(t *testing.T) {
	tests := []struct {
		service string
		want    string
	}{
		{"Tiny Server-t1.2-EU01", "eu01"},
		{"Object Storage Premium-EU02", "eu02"},
		{"GPU Server-n2.14d.g1-EU01", "eu01"},
		{"DNS-100-EU01", "eu01"},
		{"Some Future Service-US01", "us01"},
		{"NoRegionSuffix", "eu01"},
	}
	for _, tt := range tests {
		got := extractRegionFromServiceName(tt.service)
		if got != tt.want {
			t.Errorf("extractRegionFromServiceName(%q) = %q, want %q", tt.service, got, tt.want)
		}
	}
}

func TestSelectSTACKITCategory(t *testing.T) {
	tests := []struct {
		service string
		want    string
	}{
		{"Compute Engine", "Compute"},
		{"SKE Cluster", "Compute"},
		{"Block Storage", "Storage"},
		{"Object Store", "Storage"},
		{"Load Balancer", "Network"},
		{"DNS Service", "Network"},
		{"Some Other Service", "Other"},
	}
	for _, tt := range tests {
		got := selectSTACKITCategory(tt.service)
		if got != tt.want {
			t.Errorf("selectSTACKITCategory(%q) = %q, want %q", tt.service, got, tt.want)
		}
	}
}

func TestFormatDateRange(t *testing.T) {
	plusTwo := time.FixedZone("UTC+2", 2*60*60)

	tests := []struct {
		name     string
		start    time.Time
		end      time.Time
		wantFrom string
		wantTo   string
	}{
		{
			name:     "multi-day midnight window",
			start:    time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
			end:      time.Date(2026, 1, 4, 0, 0, 0, 0, time.UTC),
			wantFrom: "2026-01-01",
			wantTo:   "2026-01-03",
		},
		{
			name:     "single-day midnight window",
			start:    time.Date(2026, 1, 5, 0, 0, 0, 0, time.UTC),
			end:      time.Date(2026, 1, 6, 0, 0, 0, 0, time.UTC),
			wantFrom: "2026-01-05",
			wantTo:   "2026-01-05",
		},
		{
			name:     "same-day partial window does not invert range",
			start:    time.Date(2026, 1, 5, 0, 0, 0, 0, time.UTC),
			end:      time.Date(2026, 1, 5, 12, 0, 0, 0, time.UTC),
			wantFrom: "2026-01-05",
			wantTo:   "2026-01-05",
		},
		{
			name:     "multi-day partial window includes end day",
			start:    time.Date(2026, 1, 5, 0, 0, 0, 0, time.UTC),
			end:      time.Date(2026, 1, 7, 15, 30, 0, 0, time.UTC),
			wantFrom: "2026-01-05",
			wantTo:   "2026-01-07",
		},
		{
			name:     "non-UTC timestamps normalized to UTC",
			start:    time.Date(2026, 1, 5, 1, 0, 0, 0, plusTwo), // 2026-01-04T23:00:00Z
			end:      time.Date(2026, 1, 6, 1, 0, 0, 0, plusTwo), // 2026-01-05T23:00:00Z
			wantFrom: "2026-01-04",
			wantTo:   "2026-01-05",
		},
		{
			name:     "zero-width window clamps to start day",
			start:    time.Date(2026, 1, 5, 0, 0, 0, 0, time.UTC),
			end:      time.Date(2026, 1, 5, 0, 0, 0, 0, time.UTC),
			wantFrom: "2026-01-05",
			wantTo:   "2026-01-05",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotFrom, gotTo := formatDateRange(tt.start, tt.end)
			if gotFrom != tt.wantFrom || gotTo != tt.wantTo {
				t.Errorf("formatDateRange(%v, %v) = (%q, %q), want (%q, %q)",
					tt.start, tt.end, gotFrom, gotTo, tt.wantFrom, tt.wantTo)
			}
		})
	}
}

func TestCostIntegrationStatusTransitions(t *testing.T) {
	ci := &CostIntegration{
		CostConfiguration: CostConfiguration{
			CustomerAccountID: "acct-1",
			ProjectID:         "proj-1",
		},
		clientFactory: func(opts ...config.ConfigurationOption) (*cost.APIClient, error) {
			return nil, errors.New("client init failed")
		},
	}

	if got := ci.GetStatus(); got != cloud.InitialStatus {
		t.Fatalf("initial GetStatus() = %q, want %q", got, cloud.InitialStatus)
	}
	if got := ci.RefreshStatus(); got != cloud.InitialStatus {
		t.Fatalf("initial RefreshStatus() = %q, want %q", got, cloud.InitialStatus)
	}

	start := time.Date(2026, 1, 5, 0, 0, 0, 0, time.UTC)
	end := time.Date(2026, 1, 6, 0, 0, 0, 0, time.UTC)
	if _, err := ci.GetCloudCost(start, end); err == nil {
		t.Fatal("expected error from GetCloudCost when clientFactory fails")
	}
	if got := ci.GetStatus(); got != cloud.FailedConnection {
		t.Fatalf("GetStatus() after error = %q, want %q", got, cloud.FailedConnection)
	}
	if got := ci.RefreshStatus(); got != cloud.FailedConnection {
		t.Fatalf("RefreshStatus() after error = %q, want %q", got, cloud.FailedConnection)
	}
}

func TestCostIntegrationConnectionStatusConcurrentAccess(t *testing.T) {
	ci := &CostIntegration{
		CostConfiguration: CostConfiguration{
			CustomerAccountID: "acct-1",
			ProjectID:         "proj-1",
		},
		clientFactory: func(opts ...config.ConfigurationOption) (*cost.APIClient, error) {
			return nil, errors.New("boom")
		},
	}

	start := time.Date(2026, 1, 5, 0, 0, 0, 0, time.UTC)
	end := time.Date(2026, 1, 6, 0, 0, 0, 0, time.UTC)

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(3)
		go func() {
			defer wg.Done()
			for j := 0; j < 25; j++ {
				_, _ = ci.GetCloudCost(start, end)
			}
		}()
		go func() {
			defer wg.Done()
			for j := 0; j < 25; j++ {
				s := ci.GetStatus()
				if s != cloud.InitialStatus && s != cloud.FailedConnection {
					t.Errorf("unexpected GetStatus() = %q", s)
				}
			}
		}()
		go func() {
			defer wg.Done()
			for j := 0; j < 25; j++ {
				_ = ci.RefreshStatus()
			}
		}()
	}
	wg.Wait()
}
