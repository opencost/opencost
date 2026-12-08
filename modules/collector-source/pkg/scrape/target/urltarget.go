package target

import (
	"fmt"
	"io"
	"net/http"
	"time"
)

// urlTargetTimeout bounds the whole request, including reading the response body.
const urlTargetTimeout = 30 * time.Second

type UrlTarget struct {
	url    string
	client *http.Client
}

func NewUrlTarget(url string) *UrlTarget {
	return &UrlTarget{
		url:    url,
		client: &http.Client{Timeout: urlTargetTimeout},
	}
}

func (t *UrlTarget) Load() (io.Reader, error) {
	resp, err := t.client.Get(t.url)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch URL: %w", err)
	}

	return resp.Body, nil
}
