package diskperf

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/opencost/opencost/core/pkg/log"
)

// Snapshot caches the provisioned performance of the disks backing a cluster's
// persistent volumes.
//
// Pricing runs on a one minute loop and inside allocation queries, so Lookup
// never calls a cloud API: it answers from the last snapshot and asks for a new
// one in the background. A refresh is triggered by a lookup for a disk the last
// fetch did not cover, which is what a newly provisioned volume looks like, or
// by the snapshot ageing past ttl, which catches a disk retuned in place.
type Snapshot[T any] struct {
	name   string
	wanted func() []string
	// Returning an error keeps the previous snapshot rather than blanking it.
	fetch   func(ctx context.Context, ids []string) (map[string]T, error)
	ttl     time.Duration
	timeout time.Duration

	mu          sync.RWMutex
	byID        map[string]T
	covered     map[string]struct{}
	lastRefresh time.Time
	lastFailure time.Time
	failures    int
	failedIDs   map[string]struct{}

	// Held for the whole of a read so a background one cannot overlap, and
	// finish after, a Refresh called directly.
	refreshing sync.Mutex
}

const (
	retryAfter = time.Minute
	maxRetries = 5
)

func NewSnapshot[T any](
	name string,
	wanted func() []string,
	fetch func(ctx context.Context, ids []string) (map[string]T, error),
	ttl time.Duration,
	timeout time.Duration,
) *Snapshot[T] {
	return &Snapshot[T]{name: name, wanted: wanted, fetch: fetch, ttl: ttl, timeout: timeout}
}

// Lookup returns the disk's provisioned performance, whether the snapshot
// knows it, and whether the last successful read asked for it, which separates
// a disk the listing did not return from one not read yet. All three come from
// the same state. It never blocks on a cloud API.
func (s *Snapshot[T]) Lookup(id string) (value T, known, covered bool) {
	// The read is decided and scheduled under the same lock as the state it is
	// based on, so a refresh publishing in between cannot provoke a redundant
	// read, nor one inside a freshly recorded backoff. Scheduling only tries
	// the refresh lock, so holding mu here cannot deadlock with a refresh.
	s.mu.RLock()
	defer s.mu.RUnlock()

	value, known = s.byID[id]
	_, covered = s.covered[id]
	if reason, args := s.refreshReasonLocked(id, covered); reason != "" {
		s.refreshInBackground(reason, args...)
	}

	return value, known, covered
}

// refreshReasonLocked returns the log line for why a read is due, or "" when
// none is. Callers must hold mu.
func (s *Snapshot[T]) refreshReasonLocked(id string, covered bool) (string, []any) {
	if !s.lastFailure.IsZero() {
		sinceFailure := time.Since(s.lastFailure)
		if sinceFailure < retryAfter {
			return "", nil
		}
		_, failedBefore := s.failedIDs[id]
		// After giving up, only a new volume, the refresh interval or a direct Refresh tries again.
		if s.failures >= maxRetries && (covered || failedBefore) && (s.ttl <= 0 || sinceFailure <= s.ttl) {
			return "", nil
		}
	}

	switch {
	case !covered:
		// Callers only look up IDs that wanted returns, so this is a new volume.
		return "%s: %s is not in the last read of provisioned performance, refreshing", []any{s.name, id}
	case !s.lastFailure.IsZero():
		return "%s: retrying the failed read of provisioned performance", []any{s.name}
	// A zero ttl disables age-based reads; a volume the cluster has not seen
	// is still read, so this degrades freshness rather than breaking pricing.
	case s.ttl > 0 && time.Since(s.lastRefresh) > s.ttl:
		return "%s: provisioned performance last read %s ago, refreshing", []any{s.name, time.Since(s.lastRefresh).Round(time.Second)}
	}
	return "", nil
}

func (s *Snapshot[T]) refreshInBackground(reason string, args ...any) {
	if !s.refreshing.TryLock() {
		return
	}

	log.Infof(reason, args...)

	go func() {
		defer s.refreshing.Unlock()
		s.refresh(context.Background())
	}()
}

// Refresh replaces the snapshot, waiting for any read already running so the
// older of two results cannot land last. Exported so a provider can prime it
// while it is already downloading pricing data.
func (s *Snapshot[T]) Refresh(ctx context.Context) {
	s.refreshing.Lock()
	defer s.refreshing.Unlock()
	s.refresh(ctx)
}

func (s *Snapshot[T]) refresh(ctx context.Context) {
	ids := s.wanted()
	if len(ids) == 0 {
		s.mu.Lock()
		s.byID, s.covered, s.lastRefresh, s.lastFailure, s.failures, s.failedIDs = nil, nil, time.Now(), time.Time{}, 0, nil
		s.mu.Unlock()
		log.Infof("%s: no persistent volumes to read provisioned performance for", s.name)
		return
	}

	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	started := time.Now()
	performance, err := s.fetch(ctx, ids)
	if err != nil {
		s.mu.Lock()
		s.lastFailure = time.Now()
		if s.hasNewIDLocked(ids) {
			s.failures = 1
		} else {
			s.failures++
		}
		s.failedIDs = idSet(ids)
		failures := s.failures
		s.mu.Unlock()

		elapsed := time.Since(started).Round(time.Millisecond)
		if failures >= maxRetries {
			retry := "a new volume or the next pricing download"
			if s.ttl > 0 {
				retry = fmt.Sprintf("a new volume, the %s refresh interval or the next pricing download", s.ttl)
			}
			log.Errorf("%s: giving up after %d failed reads of provisioned performance; keeping the previous values for %d disks until %s: %s",
				s.name, failures, len(ids), retry, err)
			return
		}
		log.Warnf("%s: keeping the previous provisioned performance of %d disks because read %d of %d failed after %s, retrying in %s: %s",
			s.name, len(ids), failures, maxRetries, elapsed, retryAfter, err)
		return
	}

	s.mu.Lock()
	previous := len(s.byID)
	s.byID, s.covered, s.lastRefresh, s.lastFailure, s.failures, s.failedIDs = performance, idSet(ids), time.Now(), time.Time{}, 0, nil
	s.mu.Unlock()

	log.Infof("%s: read provisioned performance for %d of %d disks in %s (was %d)",
		s.name, len(performance), len(ids), time.Since(started).Round(time.Millisecond), previous)
}

func (s *Snapshot[T]) hasNewIDLocked(ids []string) bool {
	for _, id := range ids {
		if _, ok := s.failedIDs[id]; !ok {
			return true
		}
	}
	return false
}

func idSet(ids []string) map[string]struct{} {
	set := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		set[id] = struct{}{}
	}
	return set
}
