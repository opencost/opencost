package currency

import (
	"fmt"
	"math"
	"strings"
	"sync"
	"time"
)

type currencyConverter struct {
	provider RateProvider
	cache    cache
	config   Config
	mu       sync.RWMutex
}

func NewConverter(config Config) (Converter, error) {
	if config.Provider == nil && config.APIKey == "" {
		return nil, fmt.Errorf("API key is required when no rate provider is set (Config.Provider is nil)")
	}

	if config.CacheTTL == 0 {
		config.CacheTTL = 24 * time.Hour
	}

	if config.APITimeout == 0 {
		config.APITimeout = 10 * time.Second
	}

	provider := config.Provider
	if provider == nil {
		var err error
		provider, err = newNamedProvider(config.ProviderName, config.APIKey, config.APITimeout)
		if err != nil {
			return nil, err
		}
	}
	cache := newMemoryCache(config.CacheTTL)

	return &currencyConverter{
		provider: provider,
		cache:    cache,
		config:   config,
	}, nil
}

// newNamedProvider returns the built-in provider selected by name.
func newNamedProvider(name, apiKey string, timeout time.Duration) (RateProvider, error) {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "", ProviderExchangeRateAPI:
		return newExchangeRateClient(apiKey, timeout), nil
	case ProviderAllRatesToday:
		return NewAllRatesTodayProvider(apiKey, timeout), nil
	default:
		return nil, fmt.Errorf("unknown rate provider %q (use %q or %q)", name, ProviderExchangeRateAPI, ProviderAllRatesToday)
	}
}

func (c *currencyConverter) Convert(amount float64, from, to string) (float64, error) {
	from = strings.ToUpper(strings.TrimSpace(from))
	to = strings.ToUpper(strings.TrimSpace(to))

	if from == to {
		return amount, nil
	}

	rate, err := c.GetRate(from, to)
	if err != nil {
		return 0, fmt.Errorf("failed to get exchange rate from %s to %s: %w", from, to, err)
	}

	return amount * rate, nil
}

func (c *currencyConverter) GetRate(from, to string) (float64, error) {
	from = strings.ToUpper(strings.TrimSpace(from))
	to = strings.ToUpper(strings.TrimSpace(to))

	if from == to {
		return 1.0, nil
	}

	cachedRates, found := c.cache.get(from)
	if found && cachedRates.rates != nil {
		if rate, exists := cachedRates.rates[to]; exists {
			return rate, nil
		}
	}

	rates, err := c.fetchAndCacheRates(from)
	if err != nil {
		return 0, err
	}

	rate, exists := rates[to]
	if !exists {
		return 0, fmt.Errorf("currency %s not supported or not found in exchange rates", to)
	}

	return rate, nil
}

func (c *currencyConverter) fetchAndCacheRates(baseCurrency string) (map[string]float64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if cachedRates, found := c.cache.get(baseCurrency); found {
		return cachedRates.rates, nil
	}

	rates, err := c.provider.FetchRates(baseCurrency)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch rates from API: %w", err)
	}

	rates = usableRates(rates)
	if len(rates) == 0 {
		return nil, fmt.Errorf("no conversion rates returned for %s", baseCurrency)
	}

	cachedRates := &cachedRates{
		rates:     rates,
		baseCode:  baseCurrency,
		fetchedAt: time.Now(),
	}
	c.cache.set(baseCurrency, cachedRates)

	return rates, nil
}

// usableRates returns a copy of rates without the entries that cannot be a
// conversion rate: a rate that is zero, negative or not a finite number would
// turn every amount converted with it into zero, a credit or a non-number,
// with no error. A currency left out is reported as not found instead.
func usableRates(rates map[string]float64) map[string]float64 {
	usable := make(map[string]float64, len(rates))
	for code, rate := range rates {
		if rate > 0 && !math.IsInf(rate, 0) && !math.IsNaN(rate) {
			usable[code] = rate
		}
	}
	return usable
}
