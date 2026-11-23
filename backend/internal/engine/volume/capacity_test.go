package volume

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func nodeIndex(o client.Object) []string { return []string{o.(*corev1.Pod).Spec.NodeName} }

func podOn(name, node, cpu, memory string, phase corev1.PodPhase) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name},
		Spec: corev1.PodSpec{NodeName: node, Containers: []corev1.Container{{Name: "c", Resources: corev1.ResourceRequirements{
			Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu), corev1.ResourceMemory: resource.MustParse(memory)},
		}}}},
		Status: corev1.PodStatus{Phase: phase},
	}
}

func TestNodeCapacity(t *testing.T) {
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n1"}, Status: corev1.NodeStatus{Allocatable: corev1.ResourceList{
		corev1.ResourceCPU: resource.MustParse("8"), corev1.ResourceMemory: resource.MustParse("32Gi"),
	}}}
	c := fake.NewClientBuilder().WithScheme(newScheme(t)).WithIndex(&corev1.Pod{}, "spec.nodeName", nodeIndex).WithObjects(node,
		podOn("db-0", "n1", "2", "8Gi", corev1.PodRunning),
		podOn("other", "n1", "3", "4Gi", corev1.PodRunning),
		podOn("done", "n1", "4", "16Gi", corev1.PodSucceeded),
		podOn("elsewhere", "n2", "4", "16Gi", corev1.PodRunning),
	).Build()
	k := &Kit{Reader: c, Writer: c}

	capacity, err := k.NodeCapacity(context.Background(), "n1", func(p *corev1.Pod) bool { return p.Name == "db-0" })
	if err != nil {
		t.Fatal(err)
	}
	if lack := capacity.Lacks(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("5"), corev1.ResourceMemory: resource.MustParse("28Gi")}); lack != "" {
		t.Errorf("5 CPU, 28Gi should fit on 8 CPU, 32Gi less 3 CPU, 4Gi: %s", lack)
	}
	if lack := capacity.Lacks(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("6"), corev1.ResourceMemory: resource.MustParse("1Gi")}); lack != "cpu 6 (5 free)" {
		t.Errorf("lacks %q", lack)
	}
}

func TestLocalNode(t *testing.T) {
	local := &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "pv-local"}, Spec: corev1.PersistentVolumeSpec{
		NodeAffinity: &corev1.VolumeNodeAffinity{Required: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{
			MatchExpressions: []corev1.NodeSelectorRequirement{{Key: "openebs.io/nodeid", Operator: corev1.NodeSelectorOpIn, Values: []string{"n2"}}},
		}}}},
	}}
	network := &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "pv-network"}}
	claim := func(name, pv string) *corev1.PersistentVolumeClaim {
		// The scheduler's pick, which a clone of a snapshot ignores.
		return &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, Annotations: map[string]string{selectedNodeAnnotation: "n1"}}, Spec: corev1.PersistentVolumeClaimSpec{VolumeName: pv}}
	}
	nodes := []client.Object{
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n1", Labels: map[string]string{"openebs.io/nodeid": "n1"}}},
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n2", Labels: map[string]string{"openebs.io/nodeid": "n2"}}},
	}
	c := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(append(nodes, local, network, claim("local", "pv-local"), claim("network", "pv-network"))...).Build()
	k := &Kit{Reader: c, Writer: c}

	for pvc, want := range map[string]string{"local": "n2", "network": "", "missing": ""} {
		got, err := k.LocalNode(context.Background(), ns, pvc)
		if err != nil || got != want {
			t.Errorf("%s: node %q, %v; want %q", pvc, got, err, want)
		}
	}
}

// An empty volume swapped in is made on the old one's node, for a Galera
// node rebuilt by SST to keep its place instead of joining another node.
func TestEmptySwapVolumeKeepsItsNode(t *testing.T) {
	ctx := context.Background()
	c := fake.NewClientBuilder().WithScheme(newScheme(t)).Build()
	k := &Kit{Reader: c, Writer: c}

	if err := k.createPVC(ctx, ns, "storage-gal-1", "", `{"labels":{"app":"gal"},"selectedNode":"n3"}`); err != nil {
		t.Fatal(err)
	}
	var pvc corev1.PersistentVolumeClaim
	if err := c.Get(ctx, client.ObjectKey{Namespace: ns, Name: "storage-gal-1"}, &pvc); err != nil {
		t.Fatal(err)
	}
	if pvc.Annotations[selectedNodeAnnotation] != "n3" || pvc.Spec.DataSource != nil || pvc.Labels["app"] != "gal" {
		t.Errorf("PVC %v %v %v", pvc.Annotations, pvc.Spec.DataSource, pvc.Labels)
	}

	// Without a node the operator makes the volume from its template.
	if err := k.createPVC(ctx, ns, "storage-gal-2", "", `{}`); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, client.ObjectKey{Namespace: ns, Name: "storage-gal-2"}, &pvc); err == nil {
		t.Error("made a PVC without a node to put it on")
	}
}
