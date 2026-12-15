package cloudcost

import (
	"testing"
	"time"
)

// A rebuild holds the manager's operation lock while it waits for ingestors to stop, which can take minutes.
// Reading the ingestors, which the status endpoint does, must not wait for it.
func TestIngestionManager_GetIngestorsDoesNotWaitForOperations(t *testing.T) {
	im := &IngestionManager{ingestors: map[string]*ingestor{"a": {}, "b": {}}}

	im.lock.Lock() // an operation in progress, for example Rebuild waiting on Stop
	defer im.lock.Unlock()

	done := make(chan map[string]*ingestor, 1)
	go func() { done <- im.GetIngestors() }()

	select {
	case got := <-done:
		if len(got) != 2 {
			t.Errorf("GetIngestors() returned %d ingestors, want 2", len(got))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("GetIngestors() blocked while an operation held the manager's lock")
	}
}

func TestIngestionManager_GetIngestorsReturnsACopy(t *testing.T) {
	im := &IngestionManager{ingestors: map[string]*ingestor{"a": {}}}

	got := im.GetIngestors()
	delete(got, "a")
	got["b"] = &ingestor{}

	if _, ok := im.ingestors["a"]; !ok || len(im.ingestors) != 1 {
		t.Errorf("changing the returned map changed the manager's ingestors: %v", im.ingestors)
	}
}
