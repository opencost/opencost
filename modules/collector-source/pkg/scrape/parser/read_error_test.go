package parser

import (
	"io"
	"strings"
	"testing"
)

type brokenReader struct {
	t     *testing.T
	data  *strings.Reader
	fails int
}

func (r *brokenReader) Read(p []byte) (int, error) {
	if r.data.Len() > 0 {
		return r.data.Read(p)
	}
	r.fails++
	if r.fails > 10 {
		r.t.Fatal("parser keeps reading after a read error")
	}
	return 0, io.ErrUnexpectedEOF
}

func TestParseReadError(t *testing.T) {
	tests := map[string]string{
		"between metrics": "a_metric 1\n",
		"in comment":      "a_metric 1\n# HELP b",
		"in name":         "a_met",
		"in label value":  `a_metric{label="val`,
		"in value":        "a_metric 1",
	}
	for name, data := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := Parse(&brokenReader{t: t, data: strings.NewReader(data)})
			if err == nil || !strings.Contains(err.Error(), io.ErrUnexpectedEOF.Error()) {
				t.Fatalf("expected the read error, got %v", err)
			}
		})
	}
}
