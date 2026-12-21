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
// request path, and the error from http.Client names the whole URL, and a
// redirect that cannot be followed repeats it in the text of the nested error.
// Without this the key would reach the logs of anything that logs the error.
//
// The message of the returned error is redacted as a whole, and its cause is
// kept, so errors.Is and errors.As still work.
func redactKey(err error, key string) error {
	if err == nil || key == "" {
		return err
	}
	forms := []string{url.PathEscape(key), url.QueryEscape(key), key}

	// A *url.Error also carries the URL as a field.
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		for _, form := range forms {
			urlErr.URL = strings.ReplaceAll(urlErr.URL, form, "REDACTED")
		}
	}

	message := err.Error()
	redacted := message
	for _, form := range forms {
		redacted = strings.ReplaceAll(redacted, form, "REDACTED")
	}
	if redacted == message {
		return err
	}
	return &redactedError{message: redacted, cause: err}
}

// redactedError shows a message with the API key removed and unwraps to the
// error it was made from.
type redactedError struct {
	message string
	cause   error
}

func (e *redactedError) Error() string { return e.message }

func (e *redactedError) Unwrap() error { return e.cause }
