package currency

import (
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"
)

var errTransport = errors.New("connection refused")

type failingTransport struct{}

func (failingTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, errTransport
}

func TestExchangeRateClient_ErrorDoesNotContainAPIKey(t *testing.T) {
	for _, key := range []string{"secretkey123", "key with/special?chars"} {
		t.Run(key, func(t *testing.T) {
			client := newExchangeRateClient(key, time.Second)
			client.httpClient = &http.Client{Transport: failingTransport{}}

			_, err := client.FetchRates("USD")
			if err == nil {
				t.Fatal("expected an error")
			}
			if strings.Contains(err.Error(), key) {
				t.Errorf("error contains the API key: %v", err)
			}
			if !errors.Is(err, errTransport) {
				t.Errorf("error no longer wraps the transport error: %v", err)
			}
			if !strings.Contains(err.Error(), "v6.exchangerate-api.com") {
				t.Errorf("error lost the host, which helps diagnose the failure: %v", err)
			}
		})
	}
}

func TestRedactKey_LeavesOtherErrorsAlone(t *testing.T) {
	plain := errors.New("no url here")
	if got := redactKey(plain, "key"); got != plain {
		t.Errorf("a non-URL error was changed: %v", got)
	}
	if got := redactKey(plain, ""); got != plain {
		t.Errorf("an empty key changed the error: %v", got)
	}
}
