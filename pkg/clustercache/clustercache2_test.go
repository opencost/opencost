package clustercache

import (
	"net/http"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/opencost/opencost/pkg/env"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testWarnInterval  = time.Second
	testDeniedTimeout = 5 * time.Second
)

// block holds a request until the client gives up on it or wait passes.
func block(r *http.Request, wait time.Duration) {
	select {
	case <-time.After(wait):
	case <-r.Context().Done():
	}
}

// loadWithin is load with a time limit, so that a load that should return but doesn't
// fails the test at once.
func loadWithin(t *testing.T, kcc *KubernetesClusterCacheV2, warnInterval, deniedTimeout, limit time.Duration) error {
	t.Helper()
	loaded := make(chan error, 1)
	go func() { loaded <- kcc.load(warnInterval, deniedTimeout) }()

	select {
	case err := <-loaded:
		return err
	case <-time.After(limit):
		t.Fatalf("load had not returned after %s", limit)
		return nil
	}
}

func TestLoadReturnsErrorNamingDeniedResources(t *testing.T) {
	const (
		forbiddenHint    = "OpenCost's service account needs list and watch on each forbidden resource"
		unauthorizedHint = "the API server rejected OpenCost's credentials"
	)
	both := func(status int) map[string]int {
		return map[string]int{"resourcequotas": status, "poddisruptionbudgets": status}
	}
	cases := map[string]struct {
		denied    map[string]int // status answered for each denied resource
		streaming bool
		denyAfter time.Duration // other errors are answered until then
		hints     []string
	}{
		"forbidden, streamed": {denied: both(http.StatusForbidden), streaming: true, hints: []string{forbiddenHint}},
		"forbidden, listed":   {denied: both(http.StatusForbidden), hints: []string{forbiddenHint}},
		"unauthorized":        {denied: both(http.StatusUnauthorized), streaming: true, hints: []string{unauthorizedHint}},
		"forbidden and unauthorized": {
			denied:    map[string]int{"resourcequotas": http.StatusForbidden, "poddisruptionbudgets": http.StatusUnauthorized},
			streaming: true,
			hints:     []string{forbiddenHint, unauthorizedHint},
		},
		"denied after the limit": {
			denied:    map[string]int{"resourcequotas": http.StatusForbidden},
			streaming: true,
			denyAfter: time.Minute,
			hints:     []string{forbiddenHint},
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			quietErrorHandlers(t)
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				kcc := newTestCache(t, fakeAPI{streaming: tc.streaming, answer: func(resource string, r *http.Request) int {
					status, denied := tc.denied[resource]
					switch {
					case denied:
						if time.Since(start) < tc.denyAfter {
							return http.StatusInternalServerError
						}
						return status
					case resource == "nodes": // still loading, not denied
						block(r, time.Hour)
					}
					return http.StatusOK
				}})
				defer kcc.Stop()

				err := loadWithin(t, kcc, testWarnInterval, testDeniedTimeout, 10*time.Minute)

				require.Error(t, err)
				for resource := range tc.denied {
					assert.Contains(t, err.Error(), resource+" (last error: ")
				}
				assert.NotContains(t, err.Error(), "nodes")
				assert.NotContains(t, err.Error(), "pods")
				for _, hint := range []string{forbiddenHint, unauthorizedHint} {
					if slices.Contains(tc.hints, hint) {
						assert.Contains(t, err.Error(), hint)
					} else {
						assert.NotContains(t, err.Error(), hint)
					}
				}
				earliest := max(testDeniedTimeout, tc.denyAfter)
				assert.GreaterOrEqual(t, time.Since(start), earliest)
				// allow for three denials in a row at the reflector's longest retry backoff
				assert.Less(t, time.Since(start), earliest+4*time.Minute)
			})
		})
	}
}

// A resource is given up on only while access to it stays denied. Each of these is denied
// at some point, but not persistently, so it must be waited for.
func TestLoadWaitsUnlessAccessStaysDenied(t *testing.T) {
	// shorter than the reflector's shortest retry backoff, so every answer is seen
	const often = 500 * time.Millisecond

	cases := map[string]struct {
		streaming     bool
		warnInterval  time.Duration
		deniedTimeout time.Duration
		loadsAfter    time.Duration
		// api returns the answers for resourcequotas, given the time since the start
		api func(since func() time.Duration) (answer, stream func(r *http.Request) int)
	}{
		"server errors, then one denial": {
			warnInterval:  often,
			deniedTimeout: testDeniedTimeout,
			loadsAfter:    time.Minute,
			api: func(since func() time.Duration) (func(*http.Request) int, func(*http.Request) int) {
				denied := false
				return func(r *http.Request) int {
					switch {
					case since() < time.Minute:
						return http.StatusInternalServerError
					case r.URL.Query().Get("watch") != "true" && !denied:
						denied = true
						return http.StatusForbidden
					}
					return http.StatusOK
				}, nil
			},
		},
		"denials interrupted by another error": {
			warnInterval:  often,
			deniedTimeout: testDeniedTimeout,
			loadsAfter:    time.Minute,
			api: func(func() time.Duration) (func(*http.Request) int, func(*http.Request) int) {
				lists := 0
				return func(r *http.Request) int {
					if r.URL.Query().Get("watch") == "true" {
						return http.StatusOK
					}
					lists++
					switch {
					case lists > 8:
						return http.StatusOK
					case lists%3 == 0:
						return http.StatusInternalServerError
					}
					return http.StatusForbidden
				}, nil
			},
		},
		"denied, then granted with a slow list": {
			warnInterval:  cacheSyncWarnInterval,
			deniedTimeout: cacheSyncDeniedTimeout,
			loadsAfter:    45*time.Second + 90*time.Second,
			api: func(since func() time.Duration) (func(*http.Request) int, func(*http.Request) int) {
				return func(r *http.Request) int {
					if since() < 45*time.Second {
						return http.StatusForbidden
					}
					if r.URL.Query().Get("watch") != "true" {
						block(r, 90*time.Second)
					}
					return http.StatusOK
				}, nil
			},
		},
		"denied, then a permitted stream slow to send its headers": {
			streaming:     true,
			warnInterval:  cacheSyncWarnInterval,
			deniedTimeout: cacheSyncDeniedTimeout,
			loadsAfter:    45*time.Second + 90*time.Second,
			api: func(since func() time.Duration) (func(*http.Request) int, func(*http.Request) int) {
				return func(r *http.Request) int {
					if since() < 45*time.Second {
						return http.StatusForbidden
					}
					if r.URL.Query().Get("watch") == "true" {
						block(r, 90*time.Second)
					}
					return http.StatusOK
				}, nil
			},
		},
		"denied, then a slow permitted stream": {
			streaming:     true,
			warnInterval:  cacheSyncWarnInterval,
			deniedTimeout: cacheSyncDeniedTimeout,
			loadsAfter:    45*time.Second + 90*time.Second,
			api: func(since func() time.Duration) (func(*http.Request) int, func(*http.Request) int) {
				return func(*http.Request) int {
						if since() < 45*time.Second {
							return http.StatusForbidden
						}
						return http.StatusOK
					}, func(r *http.Request) int {
						block(r, 90*time.Second)
						return http.StatusOK
					}
			},
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			quietErrorHandlers(t)
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				answer, stream := tc.api(func() time.Duration { return time.Since(start) })
				api := fakeAPI{streaming: tc.streaming, answer: func(resource string, r *http.Request) int {
					if resource != "resourcequotas" {
						return http.StatusOK
					}
					return answer(r)
				}}
				if stream != nil {
					api.stream = func(resource string, r *http.Request) {
						if resource == "resourcequotas" {
							stream(r)
						}
					}
				}
				kcc := newTestCache(t, api)
				defer kcc.Stop()

				require.NoError(t, loadWithin(t, kcc, tc.warnInterval, tc.deniedTimeout, 10*time.Minute))
				assert.GreaterOrEqual(t, time.Since(start), tc.loadsAfter)
				requireFilled(t, kcc)
			})
		})
	}
}

// A refused connection is reported as the reason for waiting, and ends an earlier run of
// denials.
func TestLoadWaitsOutARefusedConnection(t *testing.T) {
	quietErrorHandlers(t)
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		refused := func() bool {
			since := time.Since(start)
			return since >= 45*time.Second && since < 4*time.Minute
		}
		kcc := newTestCache(t, fakeAPI{
			streaming: true,
			refuse: func(resource string) bool {
				return resource == "resourcequotas" && refused()
			},
			answer: func(resource string, _ *http.Request) int {
				if resource == "resourcequotas" && time.Since(start) < 45*time.Second {
					return http.StatusForbidden
				}
				return http.StatusOK
			},
		})
		defer kcc.Stop()

		loaded := make(chan error, 1)
		go func() { loaded <- kcc.load(cacheSyncWarnInterval, cacheSyncDeniedTimeout) }()

		time.Sleep(3 * time.Minute)
		synctest.Wait()
		assert.ErrorContains(t, kcc.resourceQuotasStore.lastError(), "connection refused")

		select {
		case err := <-loaded:
			require.NoError(t, err)
		case <-time.After(10 * time.Minute):
			t.Fatal("load had not returned")
		}
		assert.GreaterOrEqual(t, time.Since(start), 4*time.Minute)
		requireFilled(t, kcc)
	})
}

// A rejected request to stream the initial list is followed by an ordinary list. While
// that list is slow, the rejection must not count as the reason for waiting.
func TestLoadWaitsForListAfterStreamIsRejected(t *testing.T) {
	cases := map[string]struct {
		streaming bool // false: the server answers the stream request with 422
		watch     int  // status for watch requests
	}{
		"role grants list but not watch": {streaming: true, watch: http.StatusForbidden},
		"server cannot stream lists":     {streaming: false, watch: http.StatusOK},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			quietErrorHandlers(t)
			synctest.Test(t, func(t *testing.T) {
				kcc := newTestCache(t, fakeAPI{streaming: tc.streaming, answer: func(resource string, r *http.Request) int {
					if resource != "resourcequotas" {
						return http.StatusOK
					}
					if r.URL.Query().Get("watch") == "true" {
						return tc.watch
					}
					block(r, time.Minute)
					return http.StatusOK
				}})
				defer kcc.Stop()

				loaded := make(chan error, 1)
				go func() { loaded <- kcc.load(testWarnInterval, testDeniedTimeout) }()

				time.Sleep(30 * time.Second)
				synctest.Wait()
				assert.NoError(t, kcc.resourceQuotasStore.lastError())

				require.NoError(t, <-loaded)
				requireFilled(t, kcc)
			})
		})
	}
}

// The bubble fails the test if anything started here is still running after Stop.
func TestLoadReturnsWhenStopped(t *testing.T) {
	quietErrorHandlers(t)
	synctest.Test(t, func(t *testing.T) {
		kcc := newTestCache(t, fakeAPI{streaming: true, answer: func(resource string, _ *http.Request) int {
			if resource == "resourcequotas" {
				return http.StatusForbidden
			}
			return http.StatusOK
		}})

		loaded := make(chan error, 1)
		go func() { loaded <- kcc.load(testWarnInterval, time.Hour) }()

		time.Sleep(10 * time.Second)
		synctest.Wait()
		kcc.Stop()

		require.NoError(t, <-loaded)
	})
}

func TestLoadWithoutKubernetesAccess(t *testing.T) {
	t.Setenv(env.KubernetesResourceAccessEnvVar, "false")
	synctest.Test(t, func(t *testing.T) {
		kcc := newTestCache(t, fakeAPI{answer: func(resource string, _ *http.Request) int {
			t.Errorf("unexpected request for %s", resource)
			return http.StatusForbidden
		}})
		defer kcc.Stop()

		require.NoError(t, kcc.load(testWarnInterval, testDeniedTimeout))
		synctest.Wait()
	})
}
