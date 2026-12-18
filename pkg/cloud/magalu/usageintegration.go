package magalu

import (
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/pkg/cloud"
)

const consumptionURL = "https://api.magalu.cloud/consumption/usage"

type UsageIntegration struct {
	UsageConfiguration
	statusMu         sync.RWMutex
	connectionStatus cloud.ConnectionStatus
	client           *http.Client
	endpoint         string
}

func (ui *UsageIntegration) setStatus(status cloud.ConnectionStatus) {
	ui.statusMu.Lock()
	ui.connectionStatus = status
	ui.statusMu.Unlock()
}

type consumptionPage struct {
	Results []consumptionRow `json:"results"`
	Meta    struct {
		Page struct {
			Total int `json:"total"`
		} `json:"page"`
	} `json:"meta"`
}

type consumptionRow struct {
	BillingAccountID  string            `json:"BillingAccountId"`
	BillingCurrency   string            `json:"BillingCurrency"`
	ResourceID        string            `json:"ResourceId"`
	SKU               string            `json:"SkuId"`
	Service           string            `json:"ServiceName"`
	Category          string            `json:"ServiceCategory"`
	Region            string            `json:"RegionName"`
	Zone              string            `json:"AvailabilityZone"`
	InvoiceIssuerName string            `json:"InvoiceIssuerName"`
	ChargeStart       string            `json:"ChargePeriodStart"`
	ListCost          string            `json:"ListCost"`
	BilledCost        string            `json:"BilledCost"`
	EffectiveCost     string            `json:"EffectiveCost"`
	Tags              map[string]string `json:"Tags"`
}

func (ui *UsageIntegration) GetCloudCost(start, end time.Time) (*opencost.CloudCostSetRange, error) {
	if err := ui.Validate(); err != nil {
		ui.setStatus(cloud.InvalidConfiguration)
		return nil, err
	}
	ccsr, err := opencost.NewCloudCostSetRange(start, end, opencost.AccumulateOptionDay, ui.Key())
	if err != nil {
		return nil, err
	}
	if !start.Before(end) {
		return ccsr, nil
	}
	client := ui.client
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	endpoint := ui.endpoint
	if endpoint == "" {
		endpoint = consumptionURL
	}
	for offset := 0; ; {
		query := url.Values{
			"start_date": {start.UTC().Format(time.DateOnly)},
			"end_date":   {end.UTC().AddDate(0, 0, -1).Format(time.DateOnly)},
			"limit":      {"1000"},
			"offset":     {strconv.Itoa(offset)},
		}
		request, err := http.NewRequest(http.MethodGet, endpoint+"?"+query.Encode(), nil)
		if err != nil {
			ui.setStatus(cloud.FailedConnection)
			return nil, fmt.Errorf("create Magalu consumption request: %w", err)
		}
		request.Header.Set("x-api-key", ui.APIKey)
		response, err := client.Do(request)
		if err != nil {
			ui.setStatus(cloud.FailedConnection)
			return nil, fmt.Errorf("query Magalu consumption: %w", err)
		}
		if response.StatusCode != http.StatusOK {
			response.Body.Close()
			ui.setStatus(cloud.FailedConnection)
			return nil, fmt.Errorf("Magalu consumption returned HTTP %d", response.StatusCode)
		}
		var page consumptionPage
		err = json.NewDecoder(response.Body).Decode(&page)
		response.Body.Close()
		if err != nil {
			ui.setStatus(cloud.ParseError)
			return nil, fmt.Errorf("decode Magalu consumption page: %w", err)
		}
		if page.Meta.Page.Total < 0 || (len(page.Results) == 0 && offset < page.Meta.Page.Total) {
			ui.setStatus(cloud.ParseError)
			return nil, fmt.Errorf("Magalu consumption pagination stopped before all records were returned")
		}
		for _, row := range page.Results {
			cc, err := ui.cloudCostFromRow(row)
			if err != nil {
				ui.setStatus(cloud.ParseError)
				return nil, err
			}
			ccsr.LoadCloudCost(cc)
		}
		offset += len(page.Results)
		if offset >= page.Meta.Page.Total {
			break
		}
	}
	if ccsr.IsEmpty() && ui.GetStatus() != cloud.SuccessfulConnection {
		ui.setStatus(cloud.MissingData)
	} else {
		ui.setStatus(cloud.SuccessfulConnection)
	}
	return ccsr, nil
}

func (ui *UsageIntegration) cloudCostFromRow(row consumptionRow) (*opencost.CloudCost, error) {
	if row.BillingAccountID != ui.AccountID {
		return nil, fmt.Errorf("Magalu consumption account does not match configured account")
	}
	if row.BillingCurrency != "BRL" {
		return nil, fmt.Errorf("Magalu consumption currency %q is unsupported", row.BillingCurrency)
	}
	chargeStart, err := time.Parse(time.RFC3339, row.ChargeStart)
	if err != nil {
		return nil, fmt.Errorf("parse Magalu charge date: %w", err)
	}
	year, month, day := chargeStart.Date()
	start := time.Date(year, month, day, 0, 0, 0, 0, time.UTC)
	end := start.AddDate(0, 0, 1)
	parseCost := func(name, value string) (float64, error) {
		cost, err := strconv.ParseFloat(value, 64)
		if err != nil || math.IsNaN(cost) || math.IsInf(cost, 0) {
			return 0, fmt.Errorf("invalid Magalu %s %q", name, value)
		}
		return cost, nil
	}
	list, err := parseCost("ListCost", row.ListCost)
	if err != nil {
		return nil, err
	}
	billed, err := parseCost("BilledCost", row.BilledCost)
	if err != nil {
		return nil, err
	}
	effective, err := parseCost("EffectiveCost", row.EffectiveCost)
	if err != nil {
		return nil, err
	}
	labels := opencost.CloudCostLabels(row.Tags)
	if labels == nil {
		labels = opencost.CloudCostLabels{}
	}
	if row.SKU != "" {
		labels["sku_id"] = row.SKU
	}
	properties := &opencost.CloudCostProperties{
		Provider:          opencost.MagaluProvider,
		ProviderID:        row.ResourceID,
		AccountID:         row.BillingAccountID,
		InvoiceEntityID:   row.BillingAccountID,
		InvoiceEntityName: row.InvoiceIssuerName,
		RegionID:          row.Region,
		AvailabilityZone:  row.Zone,
		Service:           row.Service,
		Category:          row.Category,
		Labels:            labels,
	}
	return opencost.NewCloudCost(start, end, properties, 0, list, billed, effective, billed, list), nil
}

func (ui *UsageIntegration) GetStatus() cloud.ConnectionStatus {
	ui.statusMu.RLock()
	defer ui.statusMu.RUnlock()
	if ui.connectionStatus == "" {
		return cloud.InitialStatus
	}
	return ui.connectionStatus
}

func (ui *UsageIntegration) RefreshStatus() cloud.ConnectionStatus { return ui.GetStatus() }
