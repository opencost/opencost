package replay

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
)

// Num is a JSON number that remembers whether it was written as an integer, so replayed
// samples keep the exact text the fixture implies: 2 stays "2" and 0.25*3 becomes "0.75".
type Num struct {
	f     float64
	i     int64
	float bool
}

func Int(i int64) Num { return Num{i: i} }

func Float(f float64) Num { return Num{f: f, float: true} }

func (n *Num) UnmarshalJSON(b []byte) error {
	text := string(bytes.TrimSpace(b))
	if text == "null" {
		return nil
	}
	if i, err := strconv.ParseInt(text, 10, 64); err == nil {
		*n = Int(i)
		return nil
	}
	f, err := strconv.ParseFloat(text, 64)
	if err != nil {
		return fmt.Errorf("not a number: %s", text)
	}
	*n = Float(f)
	return nil
}

func (n Num) MarshalJSON() ([]byte, error) { return []byte(n.String()), nil }

func (n Num) Float() float64 {
	if n.float {
		return n.f
	}
	return float64(n.i)
}

func (n Num) Int64() int64 {
	if n.float {
		return int64(n.f)
	}
	return n.i
}

func (n Num) Mul(o Num) Num {
	if !n.float && !o.float {
		return Int(n.i * o.i)
	}
	return Float(n.Float() * o.Float())
}

func (n Num) Sub(o Num) Num {
	if !n.float && !o.float {
		return Int(n.i - o.i)
	}
	return Float(n.Float() - o.Float())
}

// String formats like Python's repr, which the replay files are compared against: integers
// print bare, floats always show a fraction or exponent.
func (n Num) String() string {
	if !n.float {
		return strconv.FormatInt(n.i, 10)
	}
	return pyFloat(n.f)
}

func pyFloat(f float64) string {
	switch {
	case math.IsNaN(f):
		return "nan"
	case math.IsInf(f, 1):
		return "inf"
	case math.IsInf(f, -1):
		return "-inf"
	}
	scientific := strconv.FormatFloat(f, 'e', -1, 64)
	exponent, _ := strconv.Atoi(scientific[bytes.IndexByte([]byte(scientific), 'e')+1:])
	if exponent < -4 || exponent >= 16 {
		return scientific
	}
	fixed := strconv.FormatFloat(f, 'f', -1, 64)
	if !bytes.ContainsRune([]byte(fixed), '.') {
		fixed += ".0"
	}
	return fixed
}

// orderedNums is a JSON object of numbers that keeps the fixture's key order, which sets
// the order of the series written from it.
type orderedNums struct {
	Keys   []string
	Values map[string]Num
}

func (o *orderedNums) UnmarshalJSON(b []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(b))
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	if token == nil {
		return nil
	}
	if delim, ok := token.(json.Delim); !ok || delim != '{' {
		return fmt.Errorf("expected an object of numbers")
	}
	o.Keys, o.Values = nil, map[string]Num{}
	for decoder.More() {
		keyToken, err := decoder.Token()
		if err != nil {
			return err
		}
		key := keyToken.(string)
		var value Num
		if err := decoder.Decode(&value); err != nil {
			return fmt.Errorf("%s: %w", key, err)
		}
		o.Keys = append(o.Keys, key)
		o.Values[key] = value
	}
	return nil
}
