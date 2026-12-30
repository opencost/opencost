package cache

import (
	"sync"
	"testing"
	"time"
)

type Obj struct {
	Value int
}

func TestGroupCacheSingleFlighting(t *testing.T) {
	g := NewCacheGroup[*Obj](3)

	factory := func() (*Obj, error) {
		time.Sleep(2 * time.Second)
		return &Obj{10}, nil
	}

	next := make(chan struct{})
	done := make(chan struct{})

	go func() {
		now := time.Now()
		o, _ := g.Do("a", func() (*Obj, error) {
			next <- struct{}{}
			return factory()
		})
		t.Logf("Took: %d ms, Obj Value: %d\n", time.Now().Sub(now).Milliseconds(), o.Value)
	}()

	go func() {
		<-next

		time.Sleep(1 * time.Second)

		now := time.Now()
		o, _ := g.Do("a", factory)
		delta := time.Now().Sub(now)
		t.Logf("Other Go Routine Took: %d ms, Obj Value: %d\n", delta.Milliseconds(), o.Value)

		if delta > (time.Duration(1250 * time.Millisecond)) {
			t.Errorf("Delta Time > 1250ms. Delta: %d, Expected 1000ms\n", delta)
		}
		done <- struct{}{}
	}()

	<-done
}

func TestGroupCacheAfterSingleFlighting(t *testing.T) {
	g := NewCacheGroup[*Obj](3)

	factory := func() (*Obj, error) {
		time.Sleep(2 * time.Second)
		return &Obj{10}, nil
	}

	next := make(chan struct{})
	done := make(chan struct{})

	go func() {
		now := time.Now()
		o, _ := g.Do("a", func() (*Obj, error) {
			next <- struct{}{}
			return factory()
		})
		t.Logf("Took: %d ms, Obj Value: %d\n", time.Now().Sub(now).Milliseconds(), o.Value)
	}()

	go func() {
		<-next
		// wait the full 2 seconds and then some, which will ensure we are no longer
		// single flighting, and should reach into the cache
		time.Sleep(2500 * time.Millisecond)

		now := time.Now()
		o, _ := g.Do("a", factory)
		delta := time.Now().Sub(now)
		t.Logf("Other Go Routine Took: %d ms, Obj Value: %d\n", delta.Milliseconds(), o.Value)

		if delta > (time.Duration(1250 * time.Millisecond)) {
			t.Errorf("Delta Time > 1250ms. Delta: %d, Expected 1000ms\n", delta)
		}

		done <- struct{}{}
	}()

	<-done
}

func TestGroupCacheMany(t *testing.T) {
	// Apologies this test can be difficult to follow. (Concurrent tests are hard)
	// The idea here is that we test a "request" that takes 1 second to return an
	// Obj{10} result (factory).
	// * To test the single flight behavior, we make a series of requests that will
	//   happen while the initial request is in flight.
	// * The second half of requests will be made after the original request returns
	//   to ensure that we pull from cache.
	// * The failure case is if all of these actions takes too long to execute, which
	//   _should_ indicate a deadlock or problem with the API.
	g := NewCacheGroup[*Obj](3).WithExpiration(10*time.Second, 5*time.Second)

	factory := func() (*Obj, error) {
		time.Sleep(1 * time.Second)
		return &Obj{10}, nil
	}

	next := make(chan struct{})

	go func() {
		now := time.Now()
		o, _ := g.Do("a", func() (*Obj, error) {
			next <- struct{}{}
			return factory()
		})
		t.Logf("Took: %d ms, Obj Value: %d\n", time.Now().Sub(now).Milliseconds(), o.Value)
	}()

	<-next
	var wg sync.WaitGroup
	wg.Add(10)
	for i := 0; i < 10; i++ {
		go func(ii int) {
			t.Logf("Created Go Routine: %d\n", ii)
			now := time.Now()
			o, _ := g.Do("a", factory)
			delta := time.Now().Sub(now)
			t.Logf("Go Routine[%d] Took: %d ms, Obj Value: %d\n", ii, delta.Milliseconds(), o.Value)
			wg.Done()
		}(i)
		time.Sleep(250 * time.Millisecond)
	}

	select {
	case <-waitChannelFor(&wg):
		t.Logf("Successfully returned values for all requests.")
	case <-time.After(time.Second * 8):
		t.Logf("Failed to complete after 8 second timeout")
	}
}

func TestCacheGroupExpirationPolicy(t *testing.T) {
	g := NewCacheGroup[*Obj](3).WithExpiration(2*time.Second, time.Second)
	defer g.DisableExpiration()
	g.Do("a", func() (*Obj, error) {
		return &Obj{10}, nil
	})

	time.Sleep(2100 * time.Millisecond)
	g.lock.Lock()
	cacheLen := len(g.cache)
	g.lock.Unlock()
	if cacheLen > 0 {
		t.Errorf("Expected cache to be empty (expired). Cache length was: %d\n", cacheLen)
	}
}

func TestCacheGroupMaxRollOff(t *testing.T) {
	g := NewCacheGroup[*Obj](3)

	g.Do("a", func() (*Obj, error) {
		return &Obj{1}, nil
	})

	g.Do("b", func() (*Obj, error) {
		return &Obj{1}, nil
	})

	g.Do("c", func() (*Obj, error) {
		return &Obj{1}, nil
	})

	g.Do("d", func() (*Obj, error) {
		return &Obj{1}, nil
	})

	if _, ok := g.cache["a"]; ok {
		t.Errorf("Expected 'a' group cache to be evicted")
	}
}

func TestCacheGroupDisableExpiration(t *testing.T) {
	t.Run("disable without enabling does not panic", func(t *testing.T) {
		g := NewCacheGroup[*Obj](3)
		g.DisableExpiration()
		if g.expirationRunner != nil {
			t.Fatalf("expected expirationRunner to remain nil")
		}
	})

	t.Run("disable after enabling stops runner and clears it", func(t *testing.T) {
		g := NewCacheGroup[*Obj](3).WithExpiration(30*time.Millisecond, 10*time.Millisecond)
		if g.expirationRunner == nil {
			t.Fatalf("expected expirationRunner to be initialized")
		}

		g.DisableExpiration()
		if g.expirationRunner != nil {
			t.Fatalf("expected expirationRunner to be nil after DisableExpiration")
		}

		// Calling DisableExpiration a second time must also be safe.
		g.DisableExpiration()

		// Wait briefly for the stopped goroutine to exit, then confirm entries are not evicted.
		time.Sleep(30 * time.Millisecond)
		if _, err := g.Do("a", func() (*Obj, error) { return &Obj{Value: 42}, nil }); err != nil {
			t.Fatalf("unexpected error from Do: %v", err)
		}
		time.Sleep(60 * time.Millisecond)

		g.lock.Lock()
		_, ok := g.cache["a"]
		g.lock.Unlock()
		if !ok {
			t.Errorf("expected cached entry to remain after DisableExpiration")
		}
	})

	t.Run("restart expiration while eviction is in flight", func(t *testing.T) {
		g := NewCacheGroup[*Obj](3).WithExpiration(10*time.Millisecond, 5*time.Millisecond)
		defer g.DisableExpiration()

		if _, err := g.Do("a", func() (*Obj, error) { return &Obj{Value: 1}, nil }); err != nil {
			t.Fatalf("unexpected error from Do: %v", err)
		}

		// Hold g.lock across multiple ticks so an eviction callback is blocked waiting
		// on g.lock and entry "a" exceeds the initial 10ms expiry.
		g.lock.Lock()
		time.Sleep(30 * time.Millisecond)
		g.DisableExpiration()
		g.lock.Unlock()

		// Immediately re-enable expiration with a much longer expiry.
		g.WithExpiration(time.Hour, 5*time.Millisecond)

		// Allow any in-flight callback from the stopped runner and new ticks to run.
		time.Sleep(30 * time.Millisecond)

		g.lock.Lock()
		_, ok := g.cache["a"]
		g.lock.Unlock()
		if !ok {
			t.Errorf("expected cached entry to survive stale eviction callback after restart")
		}

		// Restarting again with a short expiry should actively evict the entry.
		g.DisableExpiration()
		g.WithExpiration(15*time.Millisecond, 5*time.Millisecond)
		time.Sleep(40 * time.Millisecond)

		g.lock.Lock()
		_, ok = g.cache["a"]
		g.lock.Unlock()
		if ok {
			t.Errorf("expected cached entry to be evicted after restarting with a shorter expiry")
		}
	})
}

func waitChannelFor(wg *sync.WaitGroup) <-chan struct{} {
	ch := make(chan struct{})
	go func() {
		wg.Wait()
		ch <- struct{}{}
	}()
	return ch
}
