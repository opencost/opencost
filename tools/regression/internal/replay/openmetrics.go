package replay

import (
	"bufio"
	"fmt"
	"io"
	"sort"
	"strings"
	"unicode/utf16"
)

// Labels is the label set of one series.
type Labels map[string]string

func merged(parts ...Labels) Labels {
	result := Labels{}
	for _, part := range parts {
		for key, value := range part {
			result[key] = value
		}
	}
	return result
}

// outSeries is one series with its sampling range; reading gives the value at a timestamp.
type outSeries struct {
	name    string
	labels  Labels
	kind    string
	first   int64
	stop    int64
	reading func(timestamp int64) Num
}

func (s outSeries) typeName() string {
	if s.kind == "counter" {
		return strings.TrimSuffix(s.name, "_total")
	}
	return s.name
}

// writeOpenMetrics writes every series at the given cadence, declaring each metric's type
// once, and terminates the file with # EOF.
func writeOpenMetrics(w io.Writer, series []outSeries, cadence int64) error {
	out := bufio.NewWriter(w)
	declared := map[string]bool{}
	for _, s := range series {
		if base := s.typeName(); !declared[base] {
			declared[base] = true
			fmt.Fprintf(out, "# TYPE %s %s\n", base, s.kind)
		}
		text := labelText(s.labels)
		for timestamp := s.first; timestamp < s.stop; timestamp += cadence {
			fmt.Fprintf(out, "%s{%s} %s %d\n", s.name, text, s.reading(timestamp), timestamp)
		}
	}
	out.WriteString("# EOF\n")
	return out.Flush()
}

func labelText(labels Labels) string {
	keys := make([]string, 0, len(labels))
	for key := range labels {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	parts := make([]string, len(keys))
	for i, key := range keys {
		parts[i] = key + "=" + quoteLabel(labels[key])
	}
	return strings.Join(parts, ",")
}

// quoteLabel escapes like an ASCII-only JSON string, the quoting the replay files use.
func quoteLabel(value string) string {
	var b strings.Builder
	b.WriteByte('"')
	for _, r := range value {
		switch {
		case r == '"':
			b.WriteString(`\"`)
		case r == '\\':
			b.WriteString(`\\`)
		case r == '\n':
			b.WriteString(`\n`)
		case r == '\r':
			b.WriteString(`\r`)
		case r == '\t':
			b.WriteString(`\t`)
		case r == '\b':
			b.WriteString(`\b`)
		case r == '\f':
			b.WriteString(`\f`)
		case r < 0x20 || (r >= 0x80 && r < 0x10000):
			fmt.Fprintf(&b, `\u%04x`, r)
		case r >= 0x10000:
			hi, lo := utf16.EncodeRune(r)
			fmt.Fprintf(&b, `\u%04x\u%04x`, hi, lo)
		default:
			b.WriteRune(r)
		}
	}
	b.WriteByte('"')
	return b.String()
}

func constant(n Num) func(int64) Num { return func(int64) Num { return n } }

func counter(origin int64, rate Num) func(int64) Num {
	return func(timestamp int64) Num { return Int(timestamp - origin).Mul(rate) }
}
