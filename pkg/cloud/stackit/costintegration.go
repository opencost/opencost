package stackit

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/opencost/opencost/core/pkg/log"
	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/pkg/cloud"
	"github.com/stackitcloud/stackit-sdk-go/core/config"
	cost "github.com/stackitcloud/stackit-sdk-go/services/cost/v3api"
)

type CostIntegration struct {
	CostConfiguration
	statusMu         sync.RWMutex
	ConnectionStatus cloud.ConnectionStatus
	clientFactory    func(opts ...config.ConfigurationOption) (*cost.APIClient, error)
}

func (ci *CostIntegration) newAPIClient(opts ...config.ConfigurationOption) (*cost.APIClient, error) {
	if ci.clientFactory != nil {
		return ci.clientFactory(opts...)
	}
	return cost.NewAPIClient(opts...)
}

func (ci *CostIntegration) setConnectionStatus(status cloud.ConnectionStatus) {
	ci.statusMu.Lock()
	defer ci.statusMu.Unlock()
	ci.ConnectionStatus = status
}

func (ci *CostIntegration) GetCloudCost(start time.Time, end time.Time) (*opencost.CloudCostSetRange, error) {
	var opts []config.ConfigurationOption
	if ci.ServiceAccountKeyPath != "" {
		opts = append(opts, config.WithServiceAccountKeyPath(ci.ServiceAccountKeyPath))
	}

	client, err := ci.newAPIClient(opts...)
	if err != nil {
		ci.setConnectionStatus(cloud.FailedConnection)
		return nil, fmt.Errorf("creating STACKIT cost API client: %w", err)
	}

	fromStr, toStr := formatDateRange(start, end)

	resp, err := client.DefaultAPI.
		GetCostsForProject(context.Background(), ci.CustomerAccountID, ci.ProjectID).
		From(fromStr).
		To(toStr).
		Depth("service").
		Granularity("daily").
		Execute()
	if err != nil {
		ci.setConnectionStatus(cloud.FailedConnection)
		return nil, fmt.Errorf("querying STACKIT costs: %w", err)
	}

	ccsr, err := opencost.NewCloudCostSetRange(start, end, opencost.AccumulateOptionDay, ci.Key())
	if err != nil {
		return nil, err
	}

	if resp == nil || resp.ProjectCostWithDetailedServices == nil {
		ci.statusMu.Lock()
		if ci.ConnectionStatus != cloud.SuccessfulConnection {
			ci.ConnectionStatus = cloud.MissingData
		}
		ci.statusMu.Unlock()
		return ccsr, nil
	}

	detailed := resp.ProjectCostWithDetailedServices

	for _, svc := range detailed.GetServices() {
		serviceName := svc.GetServiceName()
		category := selectSTACKITCategory(serviceName)
		sku := svc.GetSku()
		regionID := extractRegionFromServiceName(serviceName)

		reportData := svc.GetReportData()
		if len(reportData) == 0 {
			// No daily granularity data; use total charge
			totalChargeCents := svc.GetTotalCharge()
			totalDiscountCents := svc.GetTotalDiscount()
			totalCharge := totalChargeCents / 100.0
			totalDiscount := totalDiscountCents / 100.0
			netCost := totalCharge

			properties := &opencost.CloudCostProperties{
				Provider:        opencost.STACKITProvider,
				AccountID:       ci.CustomerAccountID,
				InvoiceEntityID: ci.CustomerAccountID,
				RegionID:        regionID,
				Service:         serviceName,
				Category:        category,
				ProviderID:      sku,
				Labels:          opencost.CloudCostLabels{},
			}

			listCost := totalCharge + totalDiscount

			cc := &opencost.CloudCost{
				Properties: properties,
				Window:     opencost.NewWindow(&start, &end),
				ListCost: opencost.CostMetric{
					Cost: listCost,
				},
				NetCost: opencost.CostMetric{
					Cost: netCost,
				},
				AmortizedNetCost: opencost.CostMetric{
					Cost: netCost,
				},
				AmortizedCost: opencost.CostMetric{
					Cost: listCost,
				},
				InvoicedCost: opencost.CostMetric{
					Cost: netCost,
				},
			}

			ccsr.LoadCloudCost(cc)
			continue
		}

		for _, rd := range reportData {
			chargeCents := rd.GetCharge()
			discountCents := rd.GetDiscount()
			charge := chargeCents / 100.0
			discount := discountCents / 100.0

			tp := rd.GetTimePeriod()
			periodStart, periodEnd := parsePeriod(tp.GetStart(), tp.GetEnd(), start, end)

			properties := &opencost.CloudCostProperties{
				Provider:        opencost.STACKITProvider,
				AccountID:       ci.CustomerAccountID,
				InvoiceEntityID: ci.CustomerAccountID,
				RegionID:        regionID,
				Service:         serviceName,
				Category:        category,
				ProviderID:      sku,
				Labels:          opencost.CloudCostLabels{},
			}

			listCost := charge + discount

			cc := &opencost.CloudCost{
				Properties: properties,
				Window:     opencost.NewWindow(&periodStart, &periodEnd),
				ListCost: opencost.CostMetric{
					Cost: listCost,
				},
				NetCost: opencost.CostMetric{
					Cost: charge,
				},
				AmortizedNetCost: opencost.CostMetric{
					Cost: charge,
				},
				AmortizedCost: opencost.CostMetric{
					Cost: listCost,
				},
				InvoicedCost: opencost.CostMetric{
					Cost: charge,
				},
			}

			ccsr.LoadCloudCost(cc)
		}
	}

	ci.setConnectionStatus(cloud.SuccessfulConnection)
	return ccsr, nil
}

// formatDateRange converts an OpenCost end-exclusive [start, end) window into
// UTC YYYY-MM-DD inclusive [from, to] dates for the STACKIT Cost API.
func formatDateRange(start, end time.Time) (string, string) {
	startUTC := start.UTC()
	endUTC := end.UTC()

	fromDate := time.Date(startUTC.Year(), startUTC.Month(), startUTC.Day(), 0, 0, 0, 0, time.UTC)
	toDate := time.Date(endUTC.Year(), endUTC.Month(), endUTC.Day(), 0, 0, 0, 0, time.UTC)

	// OpenCost windows are end-exclusive; when end falls at exact UTC midnight
	// after start, the previous calendar day is the last inclusive day.
	isMidnight := endUTC.Hour() == 0 && endUTC.Minute() == 0 && endUTC.Second() == 0 && endUTC.Nanosecond() == 0
	if endUTC.After(startUTC) && isMidnight {
		toDate = toDate.AddDate(0, 0, -1)
	}

	if toDate.Before(fromDate) {
		toDate = fromDate
	}

	return fromDate.Format("2006-01-02"), toDate.Format("2006-01-02")
}

// parsePeriod parses start/end date strings from the STACKIT API, falling back to the given defaults.
func parsePeriod(startStr, endStr string, defaultStart, defaultEnd time.Time) (time.Time, time.Time) {
	periodStart := defaultStart
	periodEnd := defaultEnd

	if startStr != "" {
		if t, err := time.Parse("2006-01-02", startStr); err == nil {
			periodStart = t
		} else if t, err := time.Parse(time.RFC3339, startStr); err == nil {
			periodStart = t
		}
	}

	if endStr != "" {
		if t, err := time.Parse("2006-01-02", endStr); err == nil {
			// End date is inclusive in the API, add one day for the window
			periodEnd = t.AddDate(0, 0, 1)
		} else if t, err := time.Parse(time.RFC3339, endStr); err == nil {
			periodEnd = t
		}
	}

	return periodStart, periodEnd
}

func (ci *CostIntegration) GetStatus() cloud.ConnectionStatus {
	ci.statusMu.RLock()
	status := ci.ConnectionStatus
	ci.statusMu.RUnlock()
	if status.String() == "" {
		return cloud.InitialStatus
	}
	return status
}

func (ci *CostIntegration) RefreshStatus() cloud.ConnectionStatus {
	log.Warn("status refresh is not supported for the STACKIT provider")
	return ci.GetStatus()
}

// extractRegionFromServiceName extracts the region suffix from a STACKIT Cost API
// service name (e.g. "Tiny Server-t1.2-EU01" -> "eu01").
func extractRegionFromServiceName(serviceName string) string {
	idx := strings.LastIndex(serviceName, "-")
	if idx >= 0 {
		suffix := strings.ToLower(serviceName[idx+1:])
		if strings.HasPrefix(suffix, "eu") || strings.HasPrefix(suffix, "us") {
			return suffix
		}
	}
	return "eu01"
}

func selectSTACKITCategory(serviceName string) string {
	lower := strings.ToLower(serviceName)
	switch {
	case strings.Contains(lower, "compute") || strings.Contains(lower, "server") || strings.Contains(lower, "ske"):
		return opencost.ComputeCategory
	case strings.Contains(lower, "storage") || strings.Contains(lower, "object store") || strings.Contains(lower, "backup"):
		return opencost.StorageCategory
	case strings.Contains(lower, "network") || strings.Contains(lower, "load balancer") || strings.Contains(lower, "dns"):
		return opencost.NetworkCategory
	default:
		return opencost.OtherCategory
	}
}
