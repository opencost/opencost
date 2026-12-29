package provider

import (
	"encoding/csv"
	"errors"
	"io"
	"testing"

	"github.com/jszwec/csvutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type readResult struct {
	data string
	err  error
}

// scriptedReader returns one result on each call, then io.EOF.
type scriptedReader struct {
	results []readResult
	reads   int
}

func (s *scriptedReader) Read(p []byte) (int, error) {
	s.reads++
	if s.reads > len(s.results) {
		return 0, io.EOF
	}
	result := s.results[s.reads-1]
	return copy(p, result.data), result.err
}

const completeRow = "2019-04-17 23:34:22 UTC,node-a,,node,metadata.name,,0.10,\n"

func newTestPriceDecoder(t *testing.T, source io.Reader) *csvutil.Decoder {
	t.Helper()
	header, err := csvutil.Header(price{}, "csv")
	require.NoError(t, err)
	dec, err := newPriceDecoder(source, header)
	require.NoError(t, err)
	return dec
}

// decodeAll decodes until an error that is not a bad row, as
// DownloadPricingData does, and returns the instances read and that error.
func decodeAll(t *testing.T, dec *csvutil.Decoder) ([]string, error) {
	t.Helper()
	var instances []string
	for range 100 {
		p := price{}
		err := dec.Decode(&p)
		if _, ok := err.(*csv.ParseError); ok {
			continue
		}
		if err != nil {
			return instances, err
		}
		instances = append(instances, p.InstanceID)
	}
	require.FailNow(t, "decoding did not end")
	return nil, nil
}

func TestCSVDecoderEndsWithTheReadError(t *testing.T) {
	errRead := errors.New("input/output error")

	lastRows := map[string]string{
		"bare quote":      `2019-04-17 23:34:22 UTC,node-b,x"y`,
		"misplaced quote": `2019-04-17 23:34:22 UTC,"node-b"x`,
		"open quote":      `2019-04-17 23:34:22 UTC,"node-b`,
		"no quote":        `2019-04-17 23:34:22 UTC,node-b`,
	}
	afterFailure := map[string]string{
		"then EOF":       "",
		"then more data": "\n2019-04-17 23:34:22 UTC,node-c,,node,metadata.name,,0.30,\n",
	}
	// Each source gives the error on its last read before the failure is over.
	failures := map[string]func(data string) []readResult{
		"error alone": func(data string) []readResult {
			return []readResult{{data: data}, {err: errRead}}
		},
		"error with data": func(data string) []readResult {
			return []readResult{{data: data, err: errRead}}
		},
	}

	for rowName, lastRow := range lastRows {
		for afterName, after := range afterFailure {
			for failureName, failure := range failures {
				t.Run(rowName+", "+failureName+", "+afterName, func(t *testing.T) {
					results := failure(completeRow + lastRow)
					readsToFailure := len(results)
					if after != "" {
						results = append(results, readResult{data: after})
					}
					source := &scriptedReader{results: results}
					dec := newTestPriceDecoder(t, source)

					instances, err := decodeAll(t, dec)
					require.ErrorIs(t, err, errRead)
					assert.Equal(t, []string{"node-a"}, instances)

					assert.ErrorIs(t, dec.Decode(&price{}), errRead)
					assert.Equal(t, readsToFailure, source.reads, "the source was read after it failed")
				})
			}
		}
	}
}

func TestCSVDecoderReadsToTheEnd(t *testing.T) {
	const nextRow = "2019-04-17 23:34:22 UTC,node-b,,node,metadata.name,,0.20,\n"

	testCases := map[string]struct {
		results []readResult
		want    []string
	}{
		"rows over several reads": {
			results: []readResult{{data: completeRow}, {data: nextRow}},
			want:    []string{"node-a", "node-b"},
		},
		"EOF with the last data": {
			results: []readResult{{data: completeRow + nextRow, err: io.EOF}},
			want:    []string{"node-a", "node-b"},
		},
		"bad last row": {
			results: []readResult{{data: completeRow + `2019-04-17 23:34:22 UTC,node-b,x"y`}},
			want:    []string{"node-a"},
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			dec := newTestPriceDecoder(t, &scriptedReader{results: tc.results})

			instances, err := decodeAll(t, dec)
			require.ErrorIs(t, err, io.EOF)
			assert.Equal(t, tc.want, instances)
		})
	}
}
