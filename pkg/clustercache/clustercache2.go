package clustercache

import (
	"fmt"
	"strings"
	"time"

	cc "github.com/opencost/opencost/core/pkg/clustercache"
	"github.com/opencost/opencost/core/pkg/log"
	"github.com/opencost/opencost/pkg/env"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	v1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	stv1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/kubernetes"
)

type KubernetesClusterCacheV2 struct {
	namespaceStore             *GenericStore[*v1.Namespace, *cc.Namespace]
	nodeStore                  *GenericStore[*v1.Node, *cc.Node]
	podStore                   *GenericStore[*v1.Pod, *cc.Pod]
	serviceStore               *GenericStore[*v1.Service, *cc.Service]
	daemonSetStore             *GenericStore[*appsv1.DaemonSet, *cc.DaemonSet]
	deploymentStore            *GenericStore[*appsv1.Deployment, *cc.Deployment]
	statefulSetStore           *GenericStore[*appsv1.StatefulSet, *cc.StatefulSet]
	persistentVolumeStore      *GenericStore[*v1.PersistentVolume, *cc.PersistentVolume]
	persistentVolumeClaimStore *GenericStore[*v1.PersistentVolumeClaim, *cc.PersistentVolumeClaim]
	storageClassStore          *GenericStore[*stv1.StorageClass, *cc.StorageClass]
	jobStore                   *GenericStore[*batchv1.Job, *cc.Job]
	cronJobStore               *GenericStore[*batchv1.CronJob, *cc.CronJob]
	replicationControllerStore *GenericStore[*v1.ReplicationController, *cc.ReplicationController]
	replicaSetStore            *GenericStore[*appsv1.ReplicaSet, *cc.ReplicaSet]
	pdbStore                   *GenericStore[*policyv1.PodDisruptionBudget, *cc.PodDisruptionBudget]
	resourceQuotasStore        *GenericStore[*v1.ResourceQuota, *cc.ResourceQuota]
	stopCh                     chan struct{}
}

func NewKubernetesClusterCacheV2(clientset kubernetes.Interface) *KubernetesClusterCacheV2 {
	return &KubernetesClusterCacheV2{
		namespaceStore:             CreateStore(clientset.CoreV1().RESTClient(), "namespaces", cc.TransformNamespace),
		nodeStore:                  CreateStore(clientset.CoreV1().RESTClient(), "nodes", cc.TransformNode),
		persistentVolumeClaimStore: CreateStore(clientset.CoreV1().RESTClient(), "persistentvolumeclaims", cc.TransformPersistentVolumeClaim),
		persistentVolumeStore:      CreateStore(clientset.CoreV1().RESTClient(), "persistentvolumes", cc.TransformPersistentVolume),
		podStore:                   CreateStore(clientset.CoreV1().RESTClient(), "pods", cc.TransformPod),
		replicationControllerStore: CreateStore(clientset.CoreV1().RESTClient(), "replicationcontrollers", cc.TransformReplicationController),
		serviceStore:               CreateStore(clientset.CoreV1().RESTClient(), "services", cc.TransformService),
		daemonSetStore:             CreateStore(clientset.AppsV1().RESTClient(), "daemonsets", cc.TransformDaemonSet),
		deploymentStore:            CreateStore(clientset.AppsV1().RESTClient(), "deployments", cc.TransformDeployment),
		replicaSetStore:            CreateStore(clientset.AppsV1().RESTClient(), "replicasets", cc.TransformReplicaSet),
		statefulSetStore:           CreateStore(clientset.AppsV1().RESTClient(), "statefulsets", cc.TransformStatefulSet),
		storageClassStore:          CreateStore(clientset.StorageV1().RESTClient(), "storageclasses", cc.TransformStorageClass),
		jobStore:                   CreateStore(clientset.BatchV1().RESTClient(), "jobs", cc.TransformJob),
		cronJobStore:               CreateStore(clientset.BatchV1().RESTClient(), "cronjobs", cc.TransformCronJob),
		pdbStore:                   CreateStore(clientset.PolicyV1().RESTClient(), "poddisruptionbudgets", cc.TransformPodDisruptionBudget),
		resourceQuotasStore:        CreateStore(clientset.CoreV1().RESTClient(), "resourcequotas", cc.TransformResourceQuota),
		stopCh:                     make(chan struct{}),
	}
}

const (
	// how often the resources that haven't loaded yet are logged
	cacheSyncWarnInterval = 30 * time.Second
	// how long to wait before giving up on a denied resource. It leaves time for a role
	// applied just after the pod starts, and ends before the Helm chart's startup probe
	// restarts the pod.
	cacheSyncDeniedTimeout = 2 * time.Minute
)

// Run starts watching the cluster and blocks until every resource has loaded or Stop is
// called. Once it has waited two minutes, it exits the process if access to a resource it
// is still waiting for is denied: the latest three finished requests for it were all
// refused with 403 or 401, and no other request for it is in flight. It checks every 30
// seconds. Other delays are waited out.
func (kcc *KubernetesClusterCacheV2) Run() {
	if err := kcc.load(cacheSyncWarnInterval, cacheSyncDeniedTimeout); err != nil {
		log.Fatalf("Failed to load the Kubernetes cluster cache: %s", err)
	}
}

func (kcc *KubernetesClusterCacheV2) load(warnInterval, deniedTimeout time.Duration) error {
	if !env.HasKubernetesResourceAccess() {
		return nil
	}

	return watchAndWait(kcc.stopCh, []watchedStore{
		kcc.namespaceStore,
		kcc.nodeStore,
		kcc.persistentVolumeClaimStore,
		kcc.persistentVolumeStore,
		kcc.podStore,
		kcc.replicationControllerStore,
		kcc.serviceStore,
		kcc.daemonSetStore,
		kcc.deploymentStore,
		kcc.replicaSetStore,
		kcc.statefulSetStore,
		kcc.storageClassStore,
		kcc.jobStore,
		kcc.cronJobStore,
		kcc.pdbStore,
		kcc.resourceQuotasStore,
	}, warnInterval, deniedTimeout)
}

type watchedStore interface {
	Watch(stopCh <-chan struct{}, onInit func())
	resourceName() string
	lastError() error
	accessDenied() bool
}

// watchAndWait starts every store and blocks until each has its first list, logging the
// ones still missing every warnInterval. Once deniedTimeout has passed it returns an
// error if access to any of them is denied, as accessDenied reports. Other delays, such
// as a slow or unreachable API server, are waited out. It returns nil if stopCh closes
// first.
func watchAndWait(stopCh <-chan struct{}, stores []watchedStore, warnInterval, deniedTimeout time.Duration) error {
	loaded := make([]chan struct{}, len(stores))
	for i, store := range stores {
		done := make(chan struct{})
		loaded[i] = done
		store.Watch(stopCh, func() { close(done) })
	}

	start := time.Now()
	ticker := time.NewTicker(warnInterval)
	defer ticker.Stop()

	for i := 0; i < len(stores); {
		select {
		case <-loaded[i]:
			i++
		case <-stopCh:
			return nil
		case <-ticker.C:
			pending, denied, hints := describePending(stores[i:], loaded[i:])
			waited := time.Since(start).Round(time.Second)
			if len(denied) > 0 && time.Since(start) >= deniedTimeout {
				return fmt.Errorf("gave up after %s, access denied to %s; %s",
					waited, strings.Join(denied, ", "), strings.Join(hints, "; "))
			}
			if len(pending) > 0 {
				log.Warnf("Still waiting after %s for the Kubernetes cluster cache to load %s", waited, strings.Join(pending, ", "))
			}
		}
	}
	return nil
}

// describePending names the stores that haven't loaded, with their last error. It also
// returns those that access is denied to, and what to do about them.
func describePending(stores []watchedStore, loaded []chan struct{}) (pending, denied, hints []string) {
	var forbidden, unauthorized bool
	for i, store := range stores {
		select {
		case <-loaded[i]:
			continue
		default:
		}

		description := store.resourceName()
		err := store.lastError()
		if err != nil {
			description += fmt.Sprintf(" (last error: %s)", err)
		}
		pending = append(pending, description)
		if store.accessDenied() {
			denied = append(denied, description)
			forbidden = forbidden || apierrors.IsForbidden(err)
			unauthorized = unauthorized || apierrors.IsUnauthorized(err)
		}
	}

	if forbidden {
		hints = append(hints, "OpenCost's service account needs list and watch on each forbidden resource")
	}
	if unauthorized {
		hints = append(hints, "the API server rejected OpenCost's credentials, check the service account token or kubeconfig it uses")
	}
	return pending, denied, hints
}

func (kcc *KubernetesClusterCacheV2) Stop() {
	if kcc.stopCh != nil {
		close(kcc.stopCh)

		kcc.stopCh = nil
	}
}

func (kcc *KubernetesClusterCacheV2) GetAllNamespaces() []*cc.Namespace {
	return kcc.namespaceStore.GetAll()
}

func (kcc *KubernetesClusterCacheV2) GetAllNodes() []*cc.Node {
	return kcc.nodeStore.GetAll()
}

func (kcc *KubernetesClusterCacheV2) GetAllPods() []*cc.Pod {
	return kcc.podStore.GetAll()
}

func (kcc *KubernetesClusterCacheV2) GetAllServices() []*cc.Service {
	return kcc.serviceStore.GetAll()
}

func (kcc *KubernetesClusterCacheV2) GetAllDaemonSets() []*cc.DaemonSet {
	return kcc.daemonSetStore.GetAll()
}

func (kcc *KubernetesClusterCacheV2) GetAllDeployments() []*cc.Deployment {
	return kcc.deploymentStore.GetAll()
}

func (kcc *KubernetesClusterCacheV2) GetAllStatefulSets() []*cc.StatefulSet {
	return kcc.statefulSetStore.GetAll()
}

func (kcc *KubernetesClusterCacheV2) GetAllPersistentVolumes() []*cc.PersistentVolume {
	return kcc.persistentVolumeStore.GetAll()
}

func (kcc *KubernetesClusterCacheV2) GetAllPersistentVolumeClaims() []*cc.PersistentVolumeClaim {
	return kcc.persistentVolumeClaimStore.GetAll()
}

func (kcc *KubernetesClusterCacheV2) GetAllStorageClasses() []*cc.StorageClass {
	return kcc.storageClassStore.GetAll()
}

func (kcc *KubernetesClusterCacheV2) GetAllJobs() []*cc.Job {
	return kcc.jobStore.GetAll()
}

func (kcc *KubernetesClusterCacheV2) GetAllCronJobs() []*cc.CronJob {
	return kcc.cronJobStore.GetAll()
}

func (kcc *KubernetesClusterCacheV2) GetAllReplicationControllers() []*cc.ReplicationController {
	return kcc.replicationControllerStore.GetAll()
}

func (kcc *KubernetesClusterCacheV2) GetAllReplicaSets() []*cc.ReplicaSet {
	return kcc.replicaSetStore.GetAll()
}

func (kcc *KubernetesClusterCacheV2) GetAllPodDisruptionBudgets() []*cc.PodDisruptionBudget {
	return kcc.pdbStore.GetAll()
}

func (kcc *KubernetesClusterCacheV2) GetAllResourceQuotas() []*cc.ResourceQuota {
	return kcc.resourceQuotasStore.GetAll()
}
