package validate

import (
	"bufio"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"os"
	"strconv"
	"strings"
)

// CSVHeader is the native export header before optional label columns.
var CSVHeader = []string{
	"Date", "Namespace", "Cluster", "ControllerKind", "ControllerName", "Pod", "Container",
	"CPUCoreUsageAverage", "CPUCoreRequestAverage", "RAMBytesUsageAverage", "RAMBytesRequestAverage",
	"NetworkReceiveBytes", "NetworkTransferBytes", "GPUs", "PVBytes", "CPUCost", "RAMCost",
	"NetworkCost", "PVCost", "GPUCost", "TotalCost",
}

// Defect records a narrowly matched known failure. A nil recorder, or one left unset,
// rejects the assertion instead of recording it.
type Defect func(issue, assertion string) error

func ReadJSON(path string) (any, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	dec := json.NewDecoder(f)
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return v, nil
}

func asMap(v any) map[string]any {
	m, _ := v.(map[string]any)
	return m
}

func asList(v any) []any {
	l, _ := v.([]any)
	return l
}

func asString(v any) string {
	s, _ := v.(string)
	return s
}

func hasKey(m map[string]any, key string) bool {
	_, ok := m[key]
	return ok
}

func floatOf(v any) (float64, bool) {
	switch n := v.(type) {
	case json.Number:
		f, err := n.Float64()
		return f, err == nil && !math.IsNaN(f) && !math.IsInf(f, 0)
	case float64:
		return n, !math.IsNaN(n) && !math.IsInf(n, 0)
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(n), 64)
		return f, err == nil && !math.IsNaN(f) && !math.IsInf(f, 0)
	default:
		return 0, false
	}
}

func intOf(v any) (int64, bool) {
	switch n := v.(type) {
	case json.Number:
		if i, err := n.Int64(); err == nil {
			return i, true
		}
		f, err := n.Float64()
		if err != nil {
			return 0, false
		}
		return int64(f), true
	case float64:
		return int64(n), true
	case int:
		return int64(n), true
	case int64:
		return n, true
	default:
		return 0, false
	}
}

func ratOf(v any) (*big.Rat, bool) {
	switch n := v.(type) {
	case json.Number:
		r, err := parseRat(n.String())
		return r, err == nil
	case float64:
		r, err := parseRat(strconv.FormatFloat(n, 'g', -1, 64))
		return r, err == nil && !math.IsNaN(n) && !math.IsInf(n, 0)
	case int:
		return big.NewRat(int64(n), 1), true
	case int64:
		return big.NewRat(n, 1), true
	case string:
		r, err := parseRat(strings.TrimSpace(n))
		return r, err == nil
	case *big.Rat:
		return new(big.Rat).Set(n), true
	default:
		return nil, false
	}
}

func parseRat(s string) (*big.Rat, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil, fmt.Errorf("empty number")
	}
	exp := 0
	if i := strings.IndexAny(s, "eE"); i >= 0 {
		e, err := strconv.Atoi(s[i+1:])
		if err != nil {
			return nil, err
		}
		exp = e
		s = s[:i]
	}
	r := new(big.Rat)
	if _, ok := r.SetString(s); !ok {
		return nil, fmt.Errorf("not a number: %s", s)
	}
	if exp == 0 {
		return r, nil
	}
	pow := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(abs(exp))), nil)
	scale := new(big.Rat).SetInt(pow)
	if exp > 0 {
		r.Mul(r, scale)
	} else {
		r.Quo(r, scale)
	}
	return r, nil
}

func abs(n int) int {
	if n < 0 {
		return -n
	}
	return n
}

func quantize(r *big.Rat, places int) *big.Rat {
	scale := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(places)), nil)
	num := new(big.Int).Mul(r.Num(), scale)
	den := r.Denom()
	neg := num.Sign() < 0
	num.Abs(num)
	q, rem := new(big.Int).QuoRem(num, den, new(big.Int))
	twice := new(big.Int).Lsh(rem, 1)
	if twice.Cmp(den) >= 0 {
		q.Add(q, big.NewInt(1))
	}
	if neg {
		q.Neg(q)
	}
	return new(big.Rat).SetFrac(q, scale)
}

func round5(v any) (*big.Rat, bool) {
	r, ok := ratOf(v)
	if !ok {
		return nil, false
	}
	return quantize(r, 5), true
}

func round5Float(v float64) float64 {
	r, ok := round5(v)
	if !ok {
		return math.NaN()
	}
	f, _ := r.Float64()
	return f
}

func formatPlaces(r *big.Rat, places int) string {
	scale := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(places)), nil)
	num := new(big.Int).Quo(new(big.Int).Mul(r.Num(), scale), r.Denom())
	neg := num.Sign() < 0
	num.Abs(num)
	s := num.String()
	for len(s) <= places {
		s = "0" + s
	}
	whole, frac := s[:len(s)-places], s[len(s)-places:]
	if whole == "" {
		whole = "0"
	}
	out := whole + "." + frac
	if neg {
		return "-" + out
	}
	return out
}

// pyFloat matches Python str(float), which the harness searches for in rejection text.
func pyFloat(f float64) string {
	switch {
	case math.IsNaN(f):
		return "nan"
	case math.IsInf(f, 1):
		return "inf"
	case math.IsInf(f, -1):
		return "-inf"
	}
	s := strconv.FormatFloat(f, 'g', -1, 64)
	if i := strings.IndexAny(s, "eE"); i >= 0 {
		exp := s[i+1:]
		sign := ""
		if strings.HasPrefix(exp, "+") || strings.HasPrefix(exp, "-") {
			sign = exp[:1]
			exp = exp[1:]
		}
		for len(exp) < 2 {
			exp = "0" + exp
		}
		return s[:i] + "e" + sign + exp
	}
	if !strings.Contains(s, ".") {
		s += ".0"
	}
	return s
}

func pyTol(tolerance float64) string {
	if tolerance == 0 {
		return "0"
	}
	return pyFloat(tolerance)
}

type expect struct {
	text string
	f    float64
}

func expectFloat(v any) (expect, bool) {
	f, ok := floatOf(v)
	if !ok {
		return expect{}, false
	}
	text := pyFloat(f)
	switch n := v.(type) {
	case json.Number:
		if _, err := n.Int64(); err == nil && !strings.ContainsAny(n.String(), ".eE") {
			text = n.String()
		}
	case int:
		text = strconv.Itoa(n)
	case int64:
		text = strconv.FormatInt(n, 10)
	}
	return expect{text: text, f: f}, true
}

func expectRounded(v any) (expect, bool) {
	r, ok := round5(v)
	if !ok {
		return expect{}, false
	}
	f, _ := r.Float64()
	return expect{text: formatPlaces(r, 5), f: f}, true
}

func mismatch(label, text string, got float64, tolerance float64) error {
	msg := fmt.Sprintf("expected %s within %s, got %s", text, pyTol(tolerance), pyFloat(got))
	if label != "" {
		msg = label + ": " + msg
	}
	return fmt.Errorf("%s", msg)
}

func closeTo(actual any, want expect, tolerance float64, label string) error {
	got, ok := floatOf(actual)
	if !ok || math.IsNaN(got) || math.IsInf(got, 0) || math.Abs(got-want.f) > tolerance {
		shown := got
		if !ok {
			shown = math.NaN()
		}
		return mismatch(label, want.text, shown, tolerance)
	}
	return nil
}

func closeRaw(actual, expected any, tolerance float64, label string) error {
	want, ok := expectFloat(expected)
	if !ok {
		return fmt.Errorf("%sexpected a number, got %v", prefix(label), expected)
	}
	return closeTo(actual, want, tolerance, label)
}

func closeRounded(actual, expected any, tolerance float64, label string) error {
	want, ok := expectRounded(expected)
	if !ok {
		return fmt.Errorf("%sexpected a number, got %v", prefix(label), expected)
	}
	return closeTo(actual, want, tolerance, label)
}

func prefix(label string) string {
	if label == "" {
		return ""
	}
	return label + ": "
}

func sameRounded(actual, expected any) bool {
	got, ok := ratOf(actual)
	if !ok {
		return false
	}
	want, ok := round5(expected)
	if !ok {
		return false
	}
	return got.Cmp(want) == 0
}

func codeOK(v any) bool {
	m := asMap(v)
	n, ok := floatOf(m["code"])
	return ok && n == 200
}

func stringsEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func mapEqual(a, b map[string]any) bool {
	if len(a) != len(b) {
		return false
	}
	for k, av := range a {
		if !valueEqual(av, b[k]) {
			return false
		}
	}
	return true
}

func valueEqual(a, b any) bool {
	switch av := a.(type) {
	case string:
		bv, ok := b.(string)
		return ok && av == bv
	case bool:
		bv, ok := b.(bool)
		return ok && av == bv
	case nil:
		return b == nil
	case json.Number:
		br, ok := ratOf(b)
		ar, aok := ratOf(av)
		return ok && aok && ar.Cmp(br) == 0
	case float64:
		br, ok := ratOf(b)
		ar, aok := ratOf(av)
		return ok && aok && ar.Cmp(br) == 0
	case map[string]any:
		bm, ok := b.(map[string]any)
		return ok && mapEqual(av, bm)
	default:
		return fmt.Sprint(a) == fmt.Sprint(b)
	}
}

func stringMap(v any) (map[string]string, bool) {
	m, ok := v.(map[string]any)
	if !ok {
		return nil, false
	}
	out := make(map[string]string, len(m))
	for k, val := range m {
		s, ok := val.(string)
		if !ok {
			return nil, false
		}
		out[k] = s
	}
	return out, true
}

func sameStringMap(actual any, want map[string]string) bool {
	got, ok := stringMap(actual)
	if !ok || len(got) != len(want) {
		return false
	}
	for k, v := range want {
		if got[k] != v {
			return false
		}
	}
	return true
}

func setEqual(keys []string, want ...string) bool {
	if len(keys) != len(want) {
		return false
	}
	seen := map[string]bool{}
	for _, k := range keys {
		seen[k] = true
	}
	if len(seen) != len(want) {
		return false
	}
	for _, k := range want {
		if !seen[k] {
			return false
		}
	}
	return true
}

func keysOf(m map[string]any) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

func sortedCopy(in []string) []string {
	out := append([]string(nil), in...)
	sortStrings(out)
	return out
}

func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		j := i
		for j > 0 && s[j] < s[j-1] {
			s[j], s[j-1] = s[j-1], s[j]
			j--
		}
	}
}

func readLines(path string) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var lines []string
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for sc.Scan() {
		lines = append(lines, sc.Text())
	}
	return lines, sc.Err()
}
