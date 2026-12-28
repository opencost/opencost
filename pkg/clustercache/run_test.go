package clustercache

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/opencost/opencost/core/pkg/log"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

// apiKinds maps every resource the cluster cache lists to its apiVersion and kind.
var apiKinds = map[string][2]string{
	"namespaces":             {"v1", "Namespace"},
	"nodes":                  {"v1", "Node"},
	"persistentvolumeclaims": {"v1", "PersistentVolumeClaim"},
	"persistentvolumes":      {"v1", "PersistentVolume"},
	"pods":                   {"v1", "Pod"},
	"replicationcontrollers": {"v1", "ReplicationController"},
	"services":               {"v1", "Service"},
	"resourcequotas":         {"v1", "ResourceQuota"},
	"daemonsets":             {"apps/v1", "DaemonSet"},
	"deployments":            {"apps/v1", "Deployment"},
	"replicasets":            {"apps/v1", "ReplicaSet"},
	"statefulsets":           {"apps/v1", "StatefulSet"},
	"storageclasses":         {"storage.k8s.io/v1", "StorageClass"},
	"jobs":                   {"batch/v1", "Job"},
	"cronjobs":               {"batch/v1", "CronJob"},
	"poddisruptionbudgets":   {"policy/v1", "PodDisruptionBudget"},
}

// fakeAPI is an API server holding one object of each resource.
type fakeAPI struct {
	// streaming serves the initial list through a watch. Otherwise the server rejects
	// that request, as one without the WatchList feature does.
	streaming bool
	// answer, if set, returns the HTTP status for a request. It may block first.
	answer func(resource string, r *http.Request) int
	// stream, if set, is called once the response to a streaming request has started and
	// before the objects are sent. It may block.
	stream func(resource string, r *http.Request)
	// refuse, if set and true, refuses the connection for a request.
	refuse func(resource string) bool
}

type refusingTransport struct {
	next   http.RoundTripper
	refuse func(resource string) bool
}

func (t refusingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if t.refuse(path.Base(r.URL.Path)) {
		return nil, &net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)}
	}
	return t.next.RoundTrip(r)
}

func (f fakeAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	resource := path.Base(r.URL.Path)
	kind, ok := apiKinds[resource]
	if !ok {
		http.NotFound(w, r)
		return
	}

	status := http.StatusOK
	if f.answer != nil {
		status = f.answer(resource, r)
	}
	if status != http.StatusOK {
		group, _, grouped := strings.Cut(kind[0], "/")
		if !grouped {
			group = ""
		}
		writeStatus(w, status, fmt.Sprintf(
			"%s is forbidden: User \"system:serviceaccount:opencost:opencost\" cannot list resource %q in API group %q at the cluster scope",
			resource, resource, group))
		return
	}

	object := map[string]any{
		"apiVersion": kind[0],
		"kind":       kind[1],
		"metadata":   map[string]any{"name": resource, "uid": resource, "resourceVersion": "1"},
		"spec":       map[string]any{"selector": map[string]any{}},
	}

	query := r.URL.Query()
	if query.Get("watch") != "true" {
		writeJSON(w, map[string]any{
			"apiVersion": kind[0],
			"kind":       kind[1] + "List",
			"metadata":   map[string]any{"resourceVersion": "1"},
			"items":      []any{object},
		})
		return
	}

	initialEvents := query.Get("sendInitialEvents") == "true"
	if initialEvents && !f.streaming {
		writeStatus(w, http.StatusUnprocessableEntity, "sendInitialEvents is not supported")
		return
	}

	w.Header().Set("Content-Type", "application/json")
	if initialEvents {
		if f.stream != nil {
			w.(http.Flusher).Flush()
			f.stream(resource, r)
		}
		writeJSON(w, map[string]any{"type": "ADDED", "object": object})
		writeJSON(w, map[string]any{"type": "BOOKMARK", "object": map[string]any{
			"apiVersion": kind[0],
			"kind":       kind[1],
			"metadata": map[string]any{
				"resourceVersion": "1",
				"annotations":     map[string]any{metav1.InitialEventsAnnotationKey: "true"},
			},
		}})
	}
	w.(http.Flusher).Flush()
	<-r.Context().Done()
}

func writeJSON(w http.ResponseWriter, body any) {
	if w.Header().Get("Content-Type") == "" {
		w.Header().Set("Content-Type", "application/json")
	}
	_ = json.NewEncoder(w).Encode(body)
}

func writeStatus(w http.ResponseWriter, code int, message string) {
	reasons := map[int]metav1.StatusReason{
		http.StatusUnauthorized:        metav1.StatusReasonUnauthorized,
		http.StatusForbidden:           metav1.StatusReasonForbidden,
		http.StatusUnprocessableEntity: metav1.StatusReasonInvalid,
		http.StatusInternalServerError: metav1.StatusReasonInternalError,
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	writeJSON(w, metav1.Status{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Status"},
		Status:   metav1.StatusFailure,
		Reason:   reasons[code],
		Code:     int32(code),
		Message:  message,
	})
}

// quietErrorHandlers drops client-go's global error rate limiter, which remembers a
// time from outside the synctest bubble and so would sleep for years inside one.
func quietErrorHandlers(t *testing.T) {
	t.Helper()
	handlers := utilruntime.ErrorHandlers
	utilruntime.ErrorHandlers = handlers[:1]
	t.Cleanup(func() { utilruntime.ErrorHandlers = handlers })
}

// newTestCache returns a cluster cache backed by api over an in-memory network. It must
// be called inside a synctest bubble.
func newTestCache(t *testing.T, api fakeAPI) *KubernetesClusterCacheV2 {
	t.Helper()
	server := httptest.NewTestServer(t, api)
	// HTTP/2 as with a real API server. Closing a watch over HTTP/1 makes the client
	// drain the body, which stalls the bubble's clock.
	server.EnableHTTP2 = true
	transport := server.Client().Transport
	if api.refuse != nil {
		transport = refusingTransport{next: transport, refuse: api.refuse}
	}
	clientset, err := kubernetes.NewForConfig(&rest.Config{Host: "https://example.com", Transport: transport})
	require.NoError(t, err)
	return NewKubernetesClusterCacheV2(clientset)
}

// runWithin reports how long Run took, failing the test if it outlasts limit.
func runWithin(t *testing.T, kcc *KubernetesClusterCacheV2, limit time.Duration) time.Duration {
	t.Helper()
	start := time.Now()
	returned := make(chan struct{})
	go func() {
		kcc.Run()
		close(returned)
	}()

	select {
	case <-returned:
	case <-time.After(limit):
		t.Errorf("Run had not returned after %s", limit)
	}
	return time.Since(start)
}

func requireFilled(t *testing.T, kcc *KubernetesClusterCacheV2) {
	t.Helper()
	for resource, count := range map[string]int{
		"namespaces":             len(kcc.GetAllNamespaces()),
		"nodes":                  len(kcc.GetAllNodes()),
		"persistentvolumeclaims": len(kcc.GetAllPersistentVolumeClaims()),
		"persistentvolumes":      len(kcc.GetAllPersistentVolumes()),
		"pods":                   len(kcc.GetAllPods()),
		"replicationcontrollers": len(kcc.GetAllReplicationControllers()),
		"services":               len(kcc.GetAllServices()),
		"resourcequotas":         len(kcc.GetAllResourceQuotas()),
		"daemonsets":             len(kcc.GetAllDaemonSets()),
		"deployments":            len(kcc.GetAllDeployments()),
		"replicasets":            len(kcc.GetAllReplicaSets()),
		"statefulsets":           len(kcc.GetAllStatefulSets()),
		"storageclasses":         len(kcc.GetAllStorageClasses()),
		"jobs":                   len(kcc.GetAllJobs()),
		"cronjobs":               len(kcc.GetAllCronJobs()),
		"poddisruptionbudgets":   len(kcc.GetAllPodDisruptionBudgets()),
	} {
		assert.Equal(t, 1, count, resource)
	}
}

func TestRunLoadsEveryResource(t *testing.T) {
	for name, streaming := range map[string]bool{"streamed": true, "listed": false} {
		t.Run(name, func(t *testing.T) {
			quietErrorHandlers(t)
			synctest.Test(t, func(t *testing.T) {
				kcc := newTestCache(t, fakeAPI{streaming: streaming})
				defer kcc.Stop()

				runWithin(t, kcc, time.Minute)
				requireFilled(t, kcc)
			})
		})
	}
}

// Delays that clear up, including a denial that ends before the two minute limit and
// other failures that outlast it, must not stop startup.
func TestRunWaitsOutADelayedResource(t *testing.T) {
	cases := map[string]struct {
		delay  time.Duration
		status int // answered until delay has passed; 200 blocks instead
	}{
		"denied, then granted":     {delay: 45 * time.Second, status: http.StatusForbidden},
		"server error past limit":  {delay: 5 * time.Minute, status: http.StatusInternalServerError},
		"slow to list, past limit": {delay: 5 * time.Minute, status: http.StatusOK},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			quietErrorHandlers(t)
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				kcc := newTestCache(t, fakeAPI{answer: func(resource string, r *http.Request) int {
					remaining := tc.delay - time.Since(start)
					if resource != "resourcequotas" || remaining <= 0 {
						return http.StatusOK
					}
					if tc.status == http.StatusOK {
						select {
						case <-time.After(remaining):
						case <-r.Context().Done():
						}
					}
					return tc.status
				}})
				defer kcc.Stop()

				elapsed := runWithin(t, kcc, 10*time.Minute)
				assert.GreaterOrEqual(t, elapsed, tc.delay)
				requireFilled(t, kcc)
			})
		})
	}
}

const deniedRunEnv = "CLUSTERCACHE_TEST_DENIED_RUN"

// Run ends the process when it gives up, so it runs in a copy of the test binary. The
// copy uses a fake clock, so the two minute wait takes no real time.
func TestRunExitsWhenAResourceIsDenied(t *testing.T) {
	if os.Getenv(deniedRunEnv) != "" {
		runWithDeniedResource(t)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^"+t.Name()+"$")
	cmd.Env = append(os.Environ(), deniedRunEnv+"=1")
	output, err := cmd.CombinedOutput()
	t.Logf("output of the process calling Run:\n%s", output)

	require.NoError(t, ctx.Err())
	var exitErr *exec.ExitError
	require.ErrorAs(t, err, &exitErr)
	assert.Equal(t, 1, exitErr.ExitCode())

	for _, waited := range []string{"30s", "1m0s", "1m30s"} {
		assert.Contains(t, string(output), "WRN Still waiting after "+waited+
			" for the Kubernetes cluster cache to load resourcequotas (last error: resourcequotas is forbidden")
	}
	assert.Equal(t, 3, strings.Count(string(output), "Still waiting after"))

	lines := strings.Split(strings.TrimSpace(string(output)), "\n")
	last := lines[len(lines)-1]
	assert.Contains(t, last, "FTL Failed to load the Kubernetes cluster cache")
	assert.Contains(t, last, "after 2m0s, access denied to resourcequotas (last error: ")
	for resource := range apiKinds {
		if resource != "resourcequotas" {
			assert.NotContains(t, last, resource)
		}
	}
}

func runWithDeniedResource(t *testing.T) {
	log.SetLogger(new(zerolog.New(zerolog.ConsoleWriter{Out: os.Stdout, NoColor: true, TimeFormat: time.RFC3339}).
		With().Timestamp().Logger()))
	quietErrorHandlers(t)

	synctest.Test(t, func(t *testing.T) {
		kcc := newTestCache(t, fakeAPI{streaming: true, answer: func(resource string, _ *http.Request) int {
			if resource == "resourcequotas" {
				return http.StatusForbidden
			}
			return http.StatusOK
		}})

		elapsed := runWithin(t, kcc, 10*time.Minute)
		// Stop can't unblock a Run that is stuck waiting, so exit without cleaning up.
		fmt.Printf("Run did not end the process; gave up watching it after %s\n", elapsed)
		os.Exit(3)
	})
}
