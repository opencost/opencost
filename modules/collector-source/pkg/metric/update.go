package metric

import (
	"time"
)

type UpdateSet struct {
	Timestamp time.Time `json:"timestamp"`
	Updates   []Update  `json:"updates"`
}

type Update struct {
	Name           string            `json:"name"`
	Labels         map[string]string `json:"labels"`
	Value          float64           `json:"value"`
	AdditionalInfo map[string]string `json:"additionalInfo"`
	// Timestamp preserves an upstream measurement time in memory; WAL serialization uses UpdateSet.Timestamp.
	Timestamp time.Time `json:"-"` // @bingen:field[ignore]
}

// EffectiveTimestamp returns u.Timestamp when set, otherwise falling back to setTimestamp.
func (u Update) EffectiveTimestamp(setTimestamp time.Time) time.Time {
	if !u.Timestamp.IsZero() {
		return u.Timestamp
	}
	return setTimestamp
}

type Updater interface {
	Update(*UpdateSet)
}
