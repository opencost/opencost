package clustercache

import (
	"reflect"
	"testing"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestTransformNodeOmitsImages(t *testing.T) {
	for _, images := range []struct {
		name string
		list []v1.ContainerImage
	}{
		{name: "nil"},
		{name: "empty", list: []v1.ContainerImage{}},
		{name: "populated", list: []v1.ContainerImage{
			{Names: []string{"registry.example/app:latest", "registry.example/app@sha256:digest"}, SizeBytes: 1024},
		}},
	} {
		t.Run(images.name, func(t *testing.T) {
			input := &v1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "node-1", UID: "node-uid"},
				Status: v1.NodeStatus{
					Capacity:        v1.ResourceList{v1.ResourceCPU: resource.MustParse("4")},
					Allocatable:     v1.ResourceList{v1.ResourceCPU: resource.MustParse("3")},
					Addresses:       []v1.NodeAddress{{Type: v1.NodeExternalIP, Address: "192.0.2.1"}},
					Conditions:      []v1.NodeCondition{{Type: v1.NodeReady, Status: v1.ConditionTrue}},
					DaemonEndpoints: v1.NodeDaemonEndpoints{KubeletEndpoint: v1.DaemonEndpoint{Port: 10250}},
					NodeInfo:        v1.NodeSystemInfo{KubeletVersion: "v1.36.0"},
					VolumesInUse:    []v1.UniqueVolumeName{"volume-1"},
					Images:          images.list,
				},
			}
			original := input.DeepCopy()

			got := TransformNode(input)

			if got.Status.Images != nil {
				t.Errorf("cached node retains image inventory: %v", got.Status.Images)
			}
			wantStatus := original.Status.DeepCopy()
			wantStatus.Images = nil
			if !reflect.DeepEqual(got.Status, *wantStatus) {
				t.Errorf("node status changed beyond image inventory: got %+v, want %+v", got.Status, *wantStatus)
			}
			if !reflect.DeepEqual(input, original) {
				t.Error("TransformNode modified the input node")
			}
		})
	}
}
