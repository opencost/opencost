package clustercache

import (
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

func makePodList(prefix string, count int) []any {
	items := make([]any, count)
	for i := 0; i < count; i++ {
		items[i] = &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				UID:  types.UID(fmt.Sprintf("%s-%d", prefix, i)),
				Name: fmt.Sprintf("%s-pod-%d", prefix, i),
			},
		}
	}
	return items
}

func TestGenericStore_ReplaceIsAtomic(t *testing.T) {
	const count = 200
	store := NewGenericStore[*corev1.Pod, *corev1.Pod](func(p *corev1.Pod) *corev1.Pod { return p })

	setA := makePodList("a", count)
	setB := makePodList("b", count)

	var initCalls atomic.Int32
	store.onInit = func() {
		initCalls.Add(1)
	}

	if err := store.Replace(setA, "1"); err != nil {
		t.Fatalf("initial Replace failed: %v", err)
	}
	if got := initCalls.Load(); got != 1 {
		t.Fatalf("expected onInit to be called once on initial Replace, got %d", got)
	}

	var (
		wg          sync.WaitGroup
		emptySeen   atomic.Int64
		partialSeen atomic.Int64
		mixedSeen   atomic.Int64
	)
	done := make(chan struct{})

	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-done:
					return
				default:
					snap := store.GetAll()
					if len(snap) == 0 {
						emptySeen.Add(1)
						continue
					}
					if len(snap) != count {
						partialSeen.Add(1)
						continue
					}
					var sawA, sawB bool
					for _, p := range snap {
						if strings.HasPrefix(p.Name, "a-") {
							sawA = true
						} else if strings.HasPrefix(p.Name, "b-") {
							sawB = true
						}
					}
					if sawA && sawB {
						mixedSeen.Add(1)
					}
				}
			}
		}()
	}

	for i := 0; i < 200; i++ {
		if i%2 == 0 {
			if err := store.Replace(setB, fmt.Sprintf("%d", i+2)); err != nil {
				t.Fatalf("Replace(setB) failed: %v", err)
			}
		} else {
			if err := store.Replace(setA, fmt.Sprintf("%d", i+2)); err != nil {
				t.Fatalf("Replace(setA) failed: %v", err)
			}
		}
	}

	close(done)
	wg.Wait()

	if got := initCalls.Load(); got != 1 {
		t.Fatalf("expected onInit to be called only once across all Replaces, got %d", got)
	}
	if emptySeen.Load() > 0 || partialSeen.Load() > 0 || mixedSeen.Load() > 0 {
		t.Fatalf("concurrent GetAll observed non-atomic Replace state: empty=%d partial=%d mixed=%d",
			emptySeen.Load(), partialSeen.Load(), mixedSeen.Load())
	}
}
