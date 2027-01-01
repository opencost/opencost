package metrics

import (
	"slices"
	"testing"

	"github.com/opencost/opencost/core/pkg/clustercache"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
)

func TestDefaultKubeMetricsOpts_DaemonSetDetailsOff(t *testing.T) {
	opts := DefaultKubeMetricsOpts()
	if opts.EmitDaemonSetAnnotations || opts.EmitDaemonSetArguments {
		t.Errorf("daemonset annotations and arguments must be off by default: %+v", opts)
	}
}

func TestDisableSensitiveDaemonSetMetrics(t *testing.T) {
	tests := []struct {
		name         string
		opts         KubeMetricsOpts
		wantDisabled []string
	}{
		{"defaults disable both", KubeMetricsOpts{}, []string{"daemonset_annotations", "daemonset_arguments"}},
		{"annotations enabled", KubeMetricsOpts{EmitDaemonSetAnnotations: true}, []string{"daemonset_arguments"}},
		{"arguments enabled", KubeMetricsOpts{EmitDaemonSetArguments: true}, []string{"daemonset_annotations"}},
		{"both enabled", KubeMetricsOpts{EmitDaemonSetAnnotations: true, EmitDaemonSetArguments: true}, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := &MetricsConfig{DisabledMetrics: []string{"already_disabled"}}
			disableSensitiveDaemonSetMetrics(&tt.opts, cfg)

			want := append([]string{"already_disabled"}, tt.wantDisabled...)
			if !slices.Equal(cfg.DisabledMetrics, want) {
				t.Errorf("DisabledMetrics = %v, want %v", cfg.DisabledMetrics, want)
			}
		})
	}
}

func TestKubeModelCollector_ScrapeDaemonSets_SensitiveMetricsDisabled(t *testing.T) {
	sets := []*clustercache.DaemonSet{{
		UID:         types.UID("ds-uid"),
		Name:        "agent",
		Namespace:   "kube-system",
		Labels:      map[string]string{"app": "agent"},
		Annotations: map[string]string{"note": "has-a-secret"},
		SpecContainers: []v1.Container{{
			Args: []string{"--api-token=hunter2"},
		}},
	}}
	nsIndex := map[string]types.UID{"kube-system": "ns-uid"}

	names := func(disabled ...string) map[string]int {
		dm := map[string]struct{}{}
		for _, d := range disabled {
			dm[d] = struct{}{}
		}
		out := map[string]int{}
		for _, m := range (KubeModelCollector{}).scrapeDaemonSets(sets, nsIndex, dm) {
			out[m.name]++
		}
		return out
	}

	got := names("daemonset_annotations", "daemonset_arguments")
	if got["daemonset_annotations"] != 0 || got["daemonset_arguments"] != 0 {
		t.Errorf("sensitive metrics emitted although disabled: %v", got)
	}
	if got["daemonset_info"] != 1 || got["daemonset_labels"] != 1 {
		t.Errorf("non-sensitive daemonset metrics must still be emitted: %v", got)
	}

	got = names()
	if got["daemonset_annotations"] != 1 || got["daemonset_arguments"] != 1 {
		t.Errorf("sensitive metrics must be emitted when not disabled: %v", got)
	}
}

var workloadAnnotationMetrics = []string{
	"deployment_annotations",
	"statefulset_annotations",
	"job_annotations",
	"cronjob_annotations",
	"replicaset_annotations",
}

func TestDefaultKubeMetricsOpts_WorkloadAnnotationsOff(t *testing.T) {
	opts := DefaultKubeMetricsOpts()
	if opts.EmitDeploymentAnnotations || opts.EmitStatefulSetAnnotations || opts.EmitJobAnnotations ||
		opts.EmitCronJobAnnotations || opts.EmitReplicaSetAnnotations {
		t.Errorf("workload annotation metrics must be off by default: %+v", opts)
	}
}

func TestDisableWorkloadAnnotationMetrics(t *testing.T) {
	tests := []struct {
		name         string
		opts         KubeMetricsOpts
		wantDisabled []string
	}{
		{"defaults disable all", KubeMetricsOpts{}, workloadAnnotationMetrics},
		{"deployment enabled", KubeMetricsOpts{EmitDeploymentAnnotations: true}, workloadAnnotationMetrics[1:]},
		{"statefulset enabled", KubeMetricsOpts{EmitStatefulSetAnnotations: true},
			[]string{"deployment_annotations", "job_annotations", "cronjob_annotations", "replicaset_annotations"}},
		{"job enabled", KubeMetricsOpts{EmitJobAnnotations: true},
			[]string{"deployment_annotations", "statefulset_annotations", "cronjob_annotations", "replicaset_annotations"}},
		{"cronjob enabled", KubeMetricsOpts{EmitCronJobAnnotations: true},
			[]string{"deployment_annotations", "statefulset_annotations", "job_annotations", "replicaset_annotations"}},
		{"replicaset enabled", KubeMetricsOpts{EmitReplicaSetAnnotations: true}, workloadAnnotationMetrics[:4]},
		{"all enabled", KubeMetricsOpts{
			EmitDeploymentAnnotations:  true,
			EmitStatefulSetAnnotations: true,
			EmitJobAnnotations:         true,
			EmitCronJobAnnotations:     true,
			EmitReplicaSetAnnotations:  true,
		}, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := &MetricsConfig{DisabledMetrics: []string{"already_disabled"}}
			disableWorkloadAnnotationMetrics(&tt.opts, cfg)

			want := append([]string{"already_disabled"}, tt.wantDisabled...)
			if !slices.Equal(cfg.DisabledMetrics, want) {
				t.Errorf("DisabledMetrics = %v, want %v", cfg.DisabledMetrics, want)
			}
		})
	}
}

func TestKubeModelCollector_ScrapeDeployments_AnnotationsDefaultOff(t *testing.T) {
	deployments := []*clustercache.Deployment{{
		UID:         types.UID("deploy-uid"),
		Name:        "web",
		Namespace:   "default",
		Labels:      map[string]string{"app": "web"},
		Annotations: map[string]string{"team": "payments"},
	}}
	nsIndex := map[string]types.UID{"default": "ns-uid"}

	names := func(opts KubeMetricsOpts) map[string]int {
		cfg := &MetricsConfig{}
		disableWorkloadAnnotationMetrics(&opts, cfg)
		out := map[string]int{}
		for _, m := range (KubeModelCollector{}).scrapeDeployments(deployments, nsIndex, cfg.GetDisabledMetricsMap()) {
			out[m.name]++
		}
		return out
	}

	got := names(*DefaultKubeMetricsOpts())
	if got["deployment_annotations"] != 0 {
		t.Errorf("deployment_annotations emitted with default options: %v", got)
	}
	if got["deployment_info"] != 1 || got["deployment_labels"] != 1 {
		t.Errorf("deployment_info and deployment_labels must still be emitted: %v", got)
	}

	got = names(KubeMetricsOpts{EmitDeploymentAnnotations: true})
	if got["deployment_annotations"] != 1 {
		t.Errorf("deployment_annotations must be emitted when enabled: %v", got)
	}
}
