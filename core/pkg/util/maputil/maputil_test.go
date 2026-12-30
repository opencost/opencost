package maputil

import (
	"testing"
)

type set[T comparable] struct {
	m map[T]struct{}
}

func newSet[T comparable](values ...T) *set[T] {
	s := &set[T]{
		m: make(map[T]struct{}, len(values)),
	}

	for _, v := range values {
		s.m[v] = struct{}{}
	}

	return s
}

func (s *set[T]) contains(value T) bool {
	_, ok := s.m[value]
	return ok
}

func (s *set[T]) remove(value T) {
	delete(s.m, value)
}

func TestFlatten(t *testing.T) {
	m := map[string]map[string]int{
		"A": {
			"b": 1,
			"c": 2,
			"d": 3,
		},
		"B": {
			"e": 4,
			"f": 5,
		},
		"C": {
			"g": 6,
			"h": 7,
			"i": 8,
			"j": 9,
		},
	}

	expected := newSet(1, 2, 3, 4, 5, 6, 7, 8, 9)

	flattened := Flatten(m)
	for value := range flattened {
		if !expected.contains(value) {
			t.Errorf("expected values did not contain the value: %d", value)
		}

		expected.remove(value)
	}
}

func TestAliasedMapFlatten(t *testing.T) {
	type IntMap map[string]int
	type StringIntMap map[string]IntMap

	m := StringIntMap(map[string]IntMap{
		"A": IntMap(map[string]int{
			"b": 1,
			"c": 2,
			"d": 3,
		}),
		"B": IntMap(map[string]int{
			"e": 4,
			"f": 5,
		}),
		"C": IntMap(map[string]int{
			"g": 6,
			"h": 7,
			"i": 8,
			"j": 9,
		}),
	})

	expected := newSet(1, 2, 3, 4, 5, 6, 7, 8, 9)

	flattened := Flatten(m)
	for value := range flattened {
		if !expected.contains(value) {
			t.Errorf("expected values did not contain the value: %d", value)
		}

		expected.remove(value)
	}
}

func TestFlatMap(t *testing.T) {
	m := map[string]map[string]int{
		"A": {
			"b": 1,
			"c": 2,
			"d": 3,
		},
		"B": {
			"e": 4,
			"f": 5,
		},
		"C": {
			"g": 6,
			"h": 7,
			"i": 8,
			"j": 9,
		},
	}

	expected := newSet(2, 4, 6, 8, 10, 12, 14, 16, 18)

	flatMap := FlatMap(m, func(value int) int {
		return value * 2
	})

	for value := range flatMap {
		if !expected.contains(value) {
			t.Errorf("expected values did not contain the value: %d", value)
		}

		expected.remove(value)
	}
}

func TestMap(t *testing.T) {
	input := map[string]int{"a": 1, "b": 2}

	got := Map(input, func(v int) bool { return v > 1 })

	want := map[string]bool{"a": false, "b": true}
	if len(got) != len(want) {
		t.Fatalf("expected %v, got %v", want, got)
	}
	for k, v := range want {
		if actual, ok := got[k]; !ok || actual != v {
			t.Errorf("key %q: expected %v, got %v", k, v, actual)
		}
	}
}

func TestFlattenStopsEarly(t *testing.T) {
	m := map[string]map[string]int{"A": {"b": 1, "c": 2}, "B": {"d": 3}}

	count := 0
	for range Flatten(m) {
		count++
		break
	}

	if count != 1 {
		t.Errorf("expected 1 iteration, got %d", count)
	}
}

func TestFlatMapStopsEarly(t *testing.T) {
	m := map[string]map[string]int{"A": {"b": 1, "c": 2}, "B": {"d": 3}}

	calls := 0
	for range FlatMap(m, func(v int) int { calls++; return v }) {
		break
	}

	if calls != 1 {
		t.Errorf("expected transform to run once, ran %d times", calls)
	}
}
