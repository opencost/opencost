package currency

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	apiBaseURL = "https://v6.exchangerate-api.com/v6"
	userAgent  = "opencost-plugins/1.0"
)

type httpClient interface {
	Do(req *http.Request) (*http.Response, error)
}

type exchangeRateClient struct {
	apiKey     string
	httpClient httpClient
	timeout    time.Duration
}

// NewExchangeRateAPIProvider returns a RateProvider backed by
// exchangerate-api.com. It is the provider NewConverter uses by default.
func NewExchangeRateAPIProvider(apiKey string, timeout time.Duration) RateProvider {
	return newExchangeRateClient(apiKey, timeout)
}

func newExchangeRateClient(apiKey string, timeout time.Duration) *exchangeRateClient {
	if timeout == 0 {
		timeout = 10 * time.Second
	}

	return &exchangeRateClient{
		apiKey: apiKey,
		httpClient: &http.Client{
			Timeout: timeout,
		},
		timeout: timeout,
	}
}

// FetchRates implements RateProvider.
func (c *exchangeRateClient) FetchRates(baseCurrency string) (map[string]float64, error) {
	response, err := c.fetchRates(baseCurrency)
	if err != nil {
		return nil, err
	}
	return response.ConversionRates, nil
}

func (c *exchangeRateClient) fetchRates(baseCurrency string) (*exchangeRateResponse, error) {
	if c.apiKey == "" {
		return nil, fmt.Errorf("API key is required")
	}

	if baseCurrency == "" {
		baseCurrency = "USD"
	}

	// The key and the currency are each one path segment, so a character such
	// as '/' or '%' in either cannot change the path or break the URL.
	requestURL := fmt.Sprintf("%s/%s/latest/%s", apiBaseURL, url.PathEscape(c.apiKey), url.PathEscape(baseCurrency))

	req, err := http.NewRequest("GET", requestURL, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", redactKey(err, c.apiKey))
	}

	req.Header.Set("User-Agent", userAgent)
	req.Header.Set("Accept", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch exchange rates: %w", redactKey(err, c.apiKey))
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("API request failed with status %d: %s", resp.StatusCode, string(body))
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read response body: %w", err)
	}

	var response exchangeRateResponse
	if err := json.Unmarshal(body, &response); err != nil {
		return nil, fmt.Errorf("failed to parse response: %w", err)
	}

	if response.Result != "success" {
		return nil, fmt.Errorf("API returned error result: %s", response.Result)
	}

	if len(response.ConversionRates) == 0 {
		return nil, fmt.Errorf("no conversion rates returned")
	}

	return &response, nil
}

// redactKey removes the API key from a request error. The key is part of the
// request path, and the error from http.Client names the whole URL, so
// without this it would reach the logs of anything that logs the error.
func redactKey(err error, key string) error {
	var urlErr *url.Error
	if key == "" || !errors.As(err, &urlErr) {
		return err
	}
	// The URL in the error holds the key in its escaped form, and which form
	// depends on how the URL was written, so replace every one.
	for _, form := range []string{url.PathEscape(key), url.QueryEscape(key), key} {
		urlErr.URL = strings.ReplaceAll(urlErr.URL, form, "REDACTED")
	}
	return err
}
