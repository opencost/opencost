package diskperf

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeSource struct {
	mu      sync.Mutex
	ids     []string
	byID    map[string]Performance
	err     error
	fetches atomic.Int64
	// When set, fetch blocks until it is closed, so a test can assert on the
	// state before any read completes.
	gate chan struct{}
}

func (f *fakeSource) wanted() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.ids...)
}

func (f *fakeSource) fetch(context.Context, []string) (map[string]Performance, error) {
	if f.gate != nil {
		<-f.gate
	}
	f.fetches.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	out := map[string]Performance{}
	for k, v := range f.byID {
		out[k] = v
	}
	return out, nil
}

func newTestSnapshot(src *fakeSource, ttl time.Duration) *Snapshot[Performance] {
	return NewSnapshot("test", src.wanted, src.fetch, ttl, time.Second)
}

func TestSnapshot_LookupNeverBlocks(t *testing.T) {
	gate := make(chan struct{})
	src := &fakeSource{ids: []string{"disk-a"}, byID: map[string]Performance{"disk-a": {IOPS: 4000}}, gate: gate}
	s := newTestSnapshot(src, time.Hour)

	// The read is held open, so this can only answer from the empty snapshot.
	// It must do so rather than wait.
	_, known, covered := s.Lookup("disk-a")
	assert.False(t, known)
	assert.False(t, covered)

	close(gate)

	assert.Eventually(t, func() bool {
		performance, known, _ := s.Lookup("disk-a")
		return known && performance.IOPS == 4000
	}, 2*time.Second, 10*time.Millisecond)
}

func TestSnapshot_NewVolumeTriggersRefresh(t *testing.T) {
	src := &fakeSource{ids: []string{"disk-a"}, byID: map[string]Performance{"disk-a": {IOPS: 1000}}}
	s := newTestSnapshot(src, time.Hour)

	s.Refresh(context.Background())
	after := src.fetches.Load()

	// A disk the last read covered does not provoke another one, even though
	// Lookup runs once per volume on every pricing cycle.
	for range 50 {
		s.Lookup("disk-a")
	}
	assert.Equal(t, after, src.fetches.Load())

	// A volume provisioned since that read does.
	src.mu.Lock()
	src.ids = append(src.ids, "disk-b")
	src.byID["disk-b"] = Performance{IOPS: 9000}
	src.mu.Unlock()

	s.Lookup("disk-b")
	assert.Eventually(t, func() bool {
		performance, known, _ := s.Lookup("disk-b")
		return known && performance.IOPS == 9000
	}, 2*time.Second, 10*time.Millisecond)
}

func TestSnapshot_FailedReadKeepsPreviousValues(t *testing.T) {
	src := &fakeSource{ids: []string{"disk-a"}, byID: map[string]Performance{"disk-a": {IOPS: 1000}}}
	s := newTestSnapshot(src, time.Hour)
	s.Refresh(context.Background())

	src.mu.Lock()
	src.err = fmt.Errorf("listing unavailable")
	src.mu.Unlock()
	s.Refresh(context.Background())

	performance, known, _ := s.Lookup("disk-a")
	assert.True(t, known, "a failed read must not blank the snapshot")
	assert.Equal(t, 1000.0, performance.IOPS)
}

func TestSnapshot_ConcurrentLookupsCoalesceIntoOneRead(t *testing.T) {
	src := &fakeSource{ids: []string{"disk-a"}, byID: map[string]Performance{"disk-a": {IOPS: 1000}}}
	s := newTestSnapshot(src, time.Hour)

	var wg sync.WaitGroup
	for range 100 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.Lookup("disk-a")
		}()
	}
	wg.Wait()
	require.Eventually(t, func() bool { return isCovered(s, "disk-a") }, 2*time.Second, 10*time.Millisecond)

	assert.LessOrEqual(t, src.fetches.Load(), int64(2),
		"an unresolved disk looked up by every volume at once must not fan out into a read each")
}

// A failing read must not turn every lookup into another attempt: pricing
// calls Lookup once per volume per cycle, so an outage would become a flood.
func TestSnapshot_FailedReadBacksOff(t *testing.T) {
	src := &fakeSource{ids: []string{"disk-a"}, err: fmt.Errorf("permission denied")}
	s := newTestSnapshot(src, time.Hour)

	s.Refresh(context.Background())
	after := src.fetches.Load()
	require.Positive(t, after)

	for range 100 {
		s.Lookup("disk-a")
	}
	waitQuiet(s)

	assert.Equal(t, after, src.fetches.Load(), "a failed read must back off, not retry per lookup")
}

// A successful read must not back off, or a volume provisioned moments later
// would wait out the retry window instead of being read at once.
func TestSnapshot_SuccessDoesNotBackOff(t *testing.T) {
	src := &fakeSource{ids: []string{"disk-a"}, byID: map[string]Performance{"disk-a": {IOPS: 1}}}
	s := newTestSnapshot(src, time.Hour)
	s.Refresh(context.Background())

	src.mu.Lock()
	src.ids = append(src.ids, "disk-b")
	src.byID["disk-b"] = Performance{IOPS: 2}
	src.mu.Unlock()

	s.Lookup("disk-b")
	assert.Eventually(t, func() bool {
		p, ok, _ := s.Lookup("disk-b")
		return ok && p.IOPS == 2
	}, 2*time.Second, 10*time.Millisecond)
}

// isCovered reads coverage without the read a Lookup could schedule.
func isCovered(s *Snapshot[Performance], id string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.covered[id]
	return ok
}

func waitQuiet(s *Snapshot[Performance]) {
	s.refreshing.Lock()
	s.refreshing.Unlock()
}

// A disk retuned in place stays covered, so only ageing past the interval
// picks up its new numbers. Lookup must still answer from the cache rather
// than wait for that read.
func TestSnapshot_AgedSnapshotRefreshesInBackground(t *testing.T) {
	src := &fakeSource{ids: []string{"disk-a"}, byID: map[string]Performance{"disk-a": {IOPS: 3000}}}
	s := newTestSnapshot(src, time.Hour)
	s.Refresh(context.Background())

	// Retuned outside Kubernetes, which the snapshot cannot know about.
	src.mu.Lock()
	src.byID["disk-a"] = Performance{IOPS: 6000}
	src.mu.Unlock()

	// Inside the interval, the cached value stands and nothing is read.
	before := src.fetches.Load()
	p, known, _ := s.Lookup("disk-a")
	require.True(t, known)
	assert.Equal(t, 3000.0, p.IOPS)
	waitQuiet(s)
	assert.Equal(t, before, src.fetches.Load(), "a fresh snapshot must not be re-read")

	s.mu.Lock()
	s.lastRefresh = s.lastRefresh.Add(-2 * time.Hour)
	s.mu.Unlock()

	// Aged out: the stale value is returned at once, not waited on.
	p, known, _ = s.Lookup("disk-a")
	require.True(t, known)
	assert.Equal(t, 3000.0, p.IOPS, "Lookup must not block on the refresh it schedules")

	assert.Eventually(t, func() bool {
		p, _, _ := s.Lookup("disk-a")
		return p.IOPS == 6000
	}, 2*time.Second, 10*time.Millisecond)
}

// A zero or negative interval disables age-based reads, but a volume the
// cluster has not seen must still be read.
func TestSnapshot_DisabledIntervalStillReadsNewVolumes(t *testing.T) {
	src := &fakeSource{ids: []string{"disk-a"}, byID: map[string]Performance{"disk-a": {IOPS: 1000}}}
	s := NewSnapshot("test", src.wanted, src.fetch, 0, time.Second)
	s.Refresh(context.Background())

	src.mu.Lock()
	src.byID["disk-a"] = Performance{IOPS: 9999}
	src.mu.Unlock()

	before := src.fetches.Load()
	s.mu.Lock()
	s.lastRefresh = s.lastRefresh.Add(-100 * time.Hour)
	s.mu.Unlock()

	s.Lookup("disk-a")
	waitQuiet(s)
	assert.Equal(t, before, src.fetches.Load(), "age must not trigger a read when the interval is disabled")

	src.mu.Lock()
	src.ids = append(src.ids, "disk-b")
	src.byID["disk-b"] = Performance{IOPS: 2000}
	src.mu.Unlock()

	s.Lookup("disk-b")
	assert.Eventually(t, func() bool {
		p, ok, _ := s.Lookup("disk-b")
		return ok && p.IOPS == 2000
	}, 2*time.Second, 10*time.Millisecond)
}

func TestSnapshot_StopsRetryingAfterMaxRetries(t *testing.T) {
	src := &fakeSource{ids: []string{"disk-a"}, err: fmt.Errorf("permission denied")}
	s := newTestSnapshot(src, time.Hour)

	backdate := func() {
		s.mu.Lock()
		s.lastFailure = s.lastFailure.Add(-2 * retryAfter)
		s.mu.Unlock()
	}

	s.Refresh(context.Background())
	for range maxRetries - 1 {
		backdate()
		s.Lookup("disk-a")
		waitQuiet(s)
	}
	require.Equal(t, int64(maxRetries), src.fetches.Load())

	backdate()
	s.Lookup("disk-a")
	waitQuiet(s)
	assert.Equal(t, int64(maxRetries), src.fetches.Load(), "no background retry once the limit is reached")

	s.mu.Lock()
	s.lastFailure = s.lastFailure.Add(-2 * time.Hour)
	s.mu.Unlock()
	s.Lookup("disk-a")
	waitQuiet(s)
	assert.Equal(t, int64(maxRetries+1), src.fetches.Load(), "the refresh interval tries again")

	src.mu.Lock()
	src.err = nil
	src.byID = map[string]Performance{"disk-a": {IOPS: 1}}
	src.mu.Unlock()
	s.Refresh(context.Background())

	s.mu.RLock()
	defer s.mu.RUnlock()
	assert.Zero(t, s.failures, "a successful read resets the count")
}

func TestSnapshot_NewVolumeResetsBackoff(t *testing.T) {
	src := &fakeSource{ids: []string{"disk-a"}, err: fmt.Errorf("permission denied")}
	s := newTestSnapshot(src, 0)

	backdate := func() {
		s.mu.Lock()
		s.lastFailure = s.lastFailure.Add(-2 * retryAfter)
		s.mu.Unlock()
	}

	s.Refresh(context.Background())
	for range maxRetries - 1 {
		backdate()
		s.Lookup("disk-a")
		waitQuiet(s)
	}
	require.Equal(t, int64(maxRetries), src.fetches.Load())

	backdate()
	s.Lookup("disk-a")
	waitQuiet(s)
	require.Equal(t, int64(maxRetries), src.fetches.Load(), "a volume already tried must not retry once the limit is reached")

	src.mu.Lock()
	src.ids = append(src.ids, "disk-b")
	src.mu.Unlock()

	s.Lookup("disk-b")
	waitQuiet(s)
	assert.Equal(t, int64(maxRetries+1), src.fetches.Load(), "a new volume reads again")

	s.mu.RLock()
	defer s.mu.RUnlock()
	assert.Equal(t, 1, s.failures, "a new volume restarts the count")
}

func TestSnapshot_CoveredSeparatesMissingFromUnread(t *testing.T) {
	src := &fakeSource{ids: []string{"disk-a"}, byID: map[string]Performance{}}
	s := newTestSnapshot(src, time.Hour)
	s.Refresh(context.Background())

	_, known, covered := s.Lookup("disk-a")
	assert.False(t, known)
	assert.True(t, covered, "read and not returned")
	assert.False(t, isCovered(s, "disk-b"), "not read yet")
}

// The warning promises a retry, so a failed read retries even when every
// volume is covered and the snapshot has not aged out.
func TestSnapshot_FailedReadRetriesCoveredDisks(t *testing.T) {
	src := &fakeSource{ids: []string{"disk-a"}, byID: map[string]Performance{"disk-a": {IOPS: 1}}}
	s := newTestSnapshot(src, 0)
	s.Refresh(context.Background())

	src.mu.Lock()
	src.err = fmt.Errorf("throttled")
	src.mu.Unlock()
	s.Refresh(context.Background())
	before := src.fetches.Load()

	s.mu.Lock()
	s.lastFailure = s.lastFailure.Add(-2 * retryAfter)
	s.mu.Unlock()
	s.Lookup("disk-a")
	waitQuiet(s)

	assert.Equal(t, before+1, src.fetches.Load())
}

func TestSnapshot_EmptyReadClearsTheRetryCap(t *testing.T) {
	src := &fakeSource{ids: []string{"disk-a"}, err: fmt.Errorf("permission denied")}
	s := newTestSnapshot(src, 0)
	for range maxRetries {
		s.Refresh(context.Background())
	}

	src.mu.Lock()
	src.ids = nil
	src.mu.Unlock()
	s.Refresh(context.Background())

	src.mu.Lock()
	src.ids = []string{"disk-a"}
	src.mu.Unlock()
	before := src.fetches.Load()
	s.Lookup("disk-a")
	waitQuiet(s)

	assert.Equal(t, before+1, src.fetches.Load(), "a volume reattached after the cluster had none must be read")
}
