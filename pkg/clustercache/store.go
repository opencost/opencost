package clustercache

import (
	"context"
	"sync"

	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
)

// GenericStore is a generic store implementation. It converts objects to a different type using a transform function.
// The main purpose is to reduce a memory footprint by storing only the necessary data.
type GenericStore[Input UIDGetter, Output any] struct {
	mutex         sync.RWMutex
	items         map[types.UID]Output
	transformFunc func(input Input) Output

	// storing this cyclic reflector allows us to defer watching
	reflector *cache.Reflector
	onInit    func()

	resource string

	// Guarded by mutex. err is the outcome of the reflector's latest finished request,
	// denials counts the latest finished requests in a row that were denied, and inFlight
	// is true while a request is waiting for its response.
	err      error
	denials  int
	inFlight bool
}

// deniedRequests is how many requests in a row must be denied before access counts as
// denied, so that a single failure isn't taken for a missing permission.
const deniedRequests = 3

// NewGenericStore creates a new instance of GenericStore.
func NewGenericStore[Input UIDGetter, Output any](transformFunc func(input Input) Output) *GenericStore[Input, Output] {
	return &GenericStore[Input, Output]{
		items:         make(map[types.UID]Output),
		transformFunc: transformFunc,
	}
}

type UIDGetter interface {
	GetUID() types.UID
}

func CreateStore[Input UIDGetter, Output any](
	restClient rest.Interface,
	resource string,
	transformFunc func(input Input) Output,
) *GenericStore[Input, Output] {
	lw := cache.NewListWatchFromClient(restClient, resource, v1.NamespaceAll, fields.Everything())
	store := NewGenericStore(transformFunc)
	store.resource = resource
	var zeroValue Input
	store.reflector = cache.NewReflector(recordOutcomes(lw, store.requestStarted, store.requestFinished), zeroValue, store, 0)

	return store
}

func (s *GenericStore[Input, Output]) Watch(stopCh <-chan struct{}, onInit func()) {
	s.onInit = onInit

	// reflector.Run() will eventually call Replace() on the store with the initial contents
	// of the resource list. we'll call onInit after that happens the _first_ time
	go s.reflector.Run(stopCh)
}

// recordOutcomes wraps lw so that each list and watch request is reported when it starts
// and when it finishes.
func recordOutcomes(lw *cache.ListWatch, started func(), finished func(err error, record bool)) *cache.ListWatch {
	return &cache.ListWatch{
		ListWithContextFunc: func(ctx context.Context, options metav1.ListOptions) (runtime.Object, error) {
			started()
			list, err := lw.ListWithContext(ctx, options)
			finished(err, true)
			return list, err
		},
		WatchFuncWithContext: func(ctx context.Context, options metav1.ListOptions) (watch.Interface, error) {
			started()
			w, err := lw.WatchWithContext(ctx, options)
			// The reflector first tries to stream the initial list through a watch. If the
			// server turns that down it lists instead, and only the list's result shows
			// whether the resource can be loaded.
			streamRejected := options.SendInitialEvents != nil &&
				(isAccessDenied(err) || apierrors.IsInvalid(err))
			finished(err, !streamRejected)
			return w, err
		},
	}
}

func isAccessDenied(err error) bool {
	return apierrors.IsForbidden(err) || apierrors.IsUnauthorized(err)
}

func (s *GenericStore[Input, Output]) requestStarted() {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.inFlight = true
}

// requestFinished ends the request in flight. Its outcome is kept only if record is true.
func (s *GenericStore[Input, Output]) requestFinished(err error, record bool) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.inFlight = false
	if !record {
		return
	}
	s.err = err
	if isAccessDenied(err) {
		s.denials++
	} else {
		s.denials = 0
	}
}

// accessDenied reports whether the latest requests were all denied and none is waiting
// for a response.
func (s *GenericStore[Input, Output]) accessDenied() bool {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	return !s.inFlight && s.denials >= deniedRequests
}

func (s *GenericStore[Input, Output]) lastError() error {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	return s.err
}

func (s *GenericStore[Input, Output]) resourceName() string {
	return s.resource
}

// Add inserts an object into the store.
func (s *GenericStore[Input, Output]) Add(obj any) error {
	return s.Update(obj)
}

// Update updates the existing entry in the store.
func (s *GenericStore[Input, Output]) Update(obj any) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	item := obj.(Input)
	s.items[item.GetUID()] = s.transformFunc(item)

	return nil
}

// Delete removes an object from the store.
func (s *GenericStore[Input, Output]) Delete(obj any) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	item := obj.(Input)
	delete(s.items, item.GetUID())

	return nil
}

// GetAll returns all stored objects.
func (s *GenericStore[Input, Output]) GetAll() []Output {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	allItems := make([]Output, 0, len(s.items))
	for _, item := range s.items {
		allItems = append(allItems, item)
	}
	return allItems
}

// Replace replaces the current list of items in the store.
func (s *GenericStore[Input, Output]) Replace(list []any, _ string) error {
	newItems := make(map[types.UID]Output, len(list))
	for _, o := range list {
		item := o.(Input)
		newItems[item.GetUID()] = s.transformFunc(item)
	}

	s.mutex.Lock()
	s.items = newItems
	s.mutex.Unlock()

	// call onInit after the initial list has been processed
	if s.onInit != nil {
		s.onInit()
		s.onInit = nil
	}

	return nil
}

// Stubs to satisfy the cache.Store interface
func (s *GenericStore[Input, Output]) List() []interface{} {
	return nil
}
func (s *GenericStore[Input, Output]) ListKeys() []string {
	return nil
}
func (s *GenericStore[Input, Output]) Get(_ interface{}) (item interface{}, exists bool, err error) {
	return nil, false, nil
}
func (s *GenericStore[Input, Output]) GetByKey(_ string) (item interface{}, exists bool, err error) {
	return nil, false, nil
}
func (s *GenericStore[Input, Output]) Resync() error {
	return nil
}
