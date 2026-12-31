package bingen

import (
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"reflect"
	"sort"
	"strconv"
	"strings"
)

// Object is a decoded JSON object.
type Object = map[string]any

// failure is raised with panic inside the validators so that a nested expectation
// reads as a flat list of checks. guard turns it back into an error at each
// exported entry point, and any other panic keeps propagating.
type failure struct{ err error }

func fail(format string, args ...any) {
	panic(failure{fmt.Errorf(format, args...)})
}

func guard(err *error) {
	switch r := recover().(type) {
	case nil:
	case failure:
		*err = r.err
	default:
		panic(r)
	}
}

func normalize(v any) any {
	switch n := v.(type) {
	case int:
		return float64(n)
	case int64:
		return float64(n)
	case []string:
		out := make([]any, len(n))
		for i, s := range n {
			out[i] = s
		}
		return out
	case map[string]string:
		out := make(Object, len(n))
		for k, s := range n {
			out[k] = s
		}
		return out
	}
	return v
}

func equal(label string, actual, expected any) {
	if !reflect.DeepEqual(normalize(actual), normalize(expected)) {
		fail("%s: expected %s, got %s", label, show(expected), show(actual))
	}
}

func show(v any) string {
	if encoded, err := json.Marshal(v); err == nil {
		return string(encoded)
	}
	return fmt.Sprintf("%v", v)
}

func number(label string, actual any, expected, tolerance float64) {
	got, ok := normalize(actual).(float64)
	if !ok || math.IsNaN(got) || math.IsInf(got, 0) || math.Abs(got-expected) > tolerance {
		fail("%s: expected %v within %v, got %s", label, expected, tolerance, show(actual))
	}
}

// at walks a strict path: every step must exist, as a KeyError would require.
func at(v any, path ...string) any {
	for _, key := range path {
		o, ok := v.(Object)
		if !ok {
			fail("expected an object holding %q, got %s", key, show(v))
		}
		next, ok := o[key]
		if !ok {
			fail("missing key %q", key)
		}
		v = next
	}
	return v
}

// look is a lenient lookup that yields nil for an absent key.
func look(v any, key string) any {
	o, ok := v.(Object)
	if !ok {
		fail("expected an object holding %q, got %s", key, show(v))
	}
	return o[key]
}

func object(label string, v any) Object {
	o, ok := v.(Object)
	if !ok {
		fail("%s: expected an object, got %s", label, show(v))
	}
	return o
}

func float(label string, v any) float64 {
	f, ok := v.(float64)
	if !ok {
		fail("%s: expected a number, got %s", label, show(v))
	}
	return f
}

func keys(o Object) []string {
	out := make([]string, 0, len(o))
	for k := range o {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func truthy(v any) bool {
	switch t := v.(type) {
	case nil:
		return false
	case bool:
		return t
	case float64:
		return t != 0
	case string:
		return t != ""
	case []any:
		return len(t) > 0
	case Object:
		return len(t) > 0
	}
	return true
}

func orEmpty(v any) Object {
	if o, ok := v.(Object); ok {
		return o
	}
	return Object{}
}

// apiRounded rounds a decimal half away from zero at five places, as the API does.
func apiRounded(value float64) float64 {
	exact, ok := new(big.Rat).SetString(strconv.FormatFloat(value, 'f', -1, 64))
	if !ok {
		return value
	}
	scale := big.NewRat(100000, 1)
	exact.Mul(exact, scale)
	negative := exact.Sign() < 0
	exact.Abs(exact)
	exact.Add(exact, big.NewRat(1, 2))
	whole := new(big.Int).Quo(exact.Num(), exact.Denom())
	rounded := new(big.Rat).SetInt(whole)
	rounded.Quo(rounded, scale)
	f, _ := rounded.Float64()
	if negative {
		f = -f
	}
	return f
}

func deepCopy(v Object) Object {
	encoded, err := json.Marshal(v)
	if err != nil {
		fail("copy: %v", err)
	}
	var out Object
	if err := json.Unmarshal(encoded, &out); err != nil {
		fail("copy: %v", err)
	}
	return out
}

func parseFloat(text string) (float64, error) {
	return strconv.ParseFloat(strings.TrimSpace(text), 64)
}

func sortedCopy(in []string) []string {
	out := append([]string{}, in...)
	sort.Strings(out)
	return out
}

func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
