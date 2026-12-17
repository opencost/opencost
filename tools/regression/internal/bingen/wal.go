package bingen

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"time"
)

func instant(v any) time.Time {
	text, ok := v.(string)
	if !ok {
		fail("WAL timestamp is not a string: %s", show(v))
	}
	parsed, err := time.Parse(time.RFC3339Nano, text)
	if err != nil {
		fail("invalid WAL timestamp: %q", text)
	}
	if _, offset := parsed.Zone(); offset != 0 {
		fail("WAL timestamp is not UTC: %q", text)
	}
	return parsed
}

// updateKey identifies an update by name and its sorted labels.
func updateKey(update any) string {
	o, ok := update.(Object)
	name, isString := o["name"].(string)
	if !ok || !isString {
		fail("invalid WAL update identity: %s", show(update))
	}
	var pairs []string
	switch labels := o["labels"].(type) {
	case nil:
	case Object:
		for k, v := range labels {
			s, ok := v.(string)
			if !ok {
				fail("invalid WAL labels for %s", name)
			}
			pairs = append(pairs, k+"="+s)
		}
	default:
		fail("invalid WAL labels for %s", name)
	}
	sort.Strings(pairs)
	return fmt.Sprintf("%s{%s}", name, strings.Join(pairs, ","))
}

// ValidateUpdateSet compares every update of a Collector UpdateSet to independent
// Kubernetes objects and scrape inputs, and returns the identities it validated.
// With allowPartial, expected updates the record lacks are not an error.
func ValidateUpdateSet(record Object, expectedUpdates []Object, earliest, latest string, allowPartial bool) (found map[string]bool, err error) {
	defer guard(&err)
	timestamp := instant(record["timestamp"])
	if timestamp.Before(instant(earliest)) || timestamp.After(instant(latest)) {
		fail("WAL timestamp: expected [%s, %s], got %s", earliest, latest, show(record["timestamp"]))
	}
	updates, ok := record["updates"].([]any)
	if !ok || len(updates) == 0 {
		fail("WAL updates: expected a nonempty list")
	}
	expected, actual := map[string]Object{}, map[string]Object{}
	index := func(label string, target map[string]Object, update any) {
		key := updateKey(update)
		if _, dup := target[key]; dup {
			fail("duplicate %s WAL update %s", label, key)
		}
		o := update.(Object)
		if value, ok := o["value"].(float64); !ok || math.IsNaN(value) || math.IsInf(value, 0) {
			fail("invalid %s WAL value for %s: %s", label, key, show(o["value"]))
		}
		target[key] = o
	}
	for _, update := range expectedUpdates {
		index("expected", expected, update)
	}
	for _, update := range updates {
		index("actual", actual, update)
	}
	if len(expected) == 0 {
		fail("WAL validation requires independent expected updates")
	}
	var missing, unexpected []string
	for key := range expected {
		if actual[key] == nil {
			missing = append(missing, key)
		}
	}
	for key := range actual {
		if expected[key] == nil {
			unexpected = append(unexpected, key)
		}
	}
	sort.Strings(missing)
	sort.Strings(unexpected)
	if len(unexpected) > 0 || len(missing) > 0 && !allowPartial {
		fail("WAL update identities: missing %v; unexpected or unvalidated %v", missing, unexpected)
	}
	found = map[string]bool{}
	for _, key := range keys(stringsToObject(actual)) {
		observed, wanted := actual[key], expected[key]
		equal(fmt.Sprintf("WAL %s labels", key), observed["labels"], wanted["labels"])
		if math.Abs(observed["value"].(float64)-wanted["value"].(float64)) > 1e-12 {
			fail("WAL %s value: expected %v, got %v", key, wanted["value"], observed["value"])
		}
		equal(fmt.Sprintf("WAL %s additionalInfo", key), observed["additionalInfo"], wanted["additionalInfo"])
		found[key] = true
	}
	return found, nil
}

func stringsToObject(m map[string]Object) Object {
	out := Object{}
	for k := range m {
		out[k] = nil
	}
	return out
}
