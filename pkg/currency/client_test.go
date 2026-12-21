package currency

import (
	"errors"
	"io"
	"net/http"
	"net/url"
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
			// Every way the key can be written in a URL, not only the raw one.
			for _, form := range []string{key, url.PathEscape(key), url.QueryEscape(key), strings.ReplaceAll(key, " ", "%20")} {
				if strings.Contains(err.Error(), form) {
					t.Errorf("error contains the API key as %q: %v", form, err)
				}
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

func TestExchangeRateClient_MalformedBaseCurrencyDoesNotExposeAPIKey(t *testing.T) {
	var seen *url.URL
	client := newExchangeRateClient("secretkey123", time.Second)
	client.httpClient = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		seen = req.URL
		return nil, errTransport
	})}

	_, err := client.FetchRates("US%D")
	if err == nil {
		t.Fatal("expected an error")
	}
	if strings.Contains(err.Error(), "secretkey123") {
		t.Errorf("error contains the API key: %v", err)
	}
	if seen == nil {
		t.Fatal("the request was not built: a malformed currency code must not stop it")
	}
}

func TestExchangeRateClient_KeyAndCurrencyAreSingleSegments(t *testing.T) {
	var seen *url.URL
	client := newExchangeRateClient("a/b?c", time.Second)
	client.httpClient = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		seen = req.URL
		return nil, errTransport
	})}

	_, _ = client.FetchRates("US/D")
	if seen == nil {
		t.Fatal("no request was made")
	}
	if got := strings.Count(seen.EscapedPath(), "/"); got != 4 {
		t.Errorf("path %q has %d separators, want 4 (v6, key, latest, base)", seen.EscapedPath(), got)
	}
	if seen.RawQuery != "" {
		t.Errorf("the key leaked into the query: %q", seen.RawQuery)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestExchangeRateClient_MalformedRedirectDoesNotExposeAPIKey(t *testing.T) {
	const key = "secretkey123"
	client := newExchangeRateClient(key, time.Second)
	client.httpClient = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		// A Location that cannot be parsed: the client repeats it, with the
		// credential-bearing URL, in the text of the nested error.
		return &http.Response{
			StatusCode: http.StatusFound,
			Header:     http.Header{"Location": []string{req.URL.String() + "%zz"}},
			Body:       io.NopCloser(strings.NewReader("")),
			Request:    req,
		}, nil
	})}

	_, err := client.FetchRates("USD")
	if err == nil {
		t.Fatal("expected an error")
	}
	if strings.Contains(err.Error(), key) {
		t.Errorf("error contains the API key: %v", err)
	}
	var urlErr *url.Error
	if !errors.As(err, &urlErr) {
		t.Errorf("the original *url.Error is no longer reachable: %v", err)
	} else if strings.Contains(urlErr.URL, key) {
		t.Errorf("the URL field of the wrapped error contains the API key: %q", urlErr.URL)
	}
}
