package mariadb

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/solanicaio/plugin-branching/backend/internal/engine"
	"github.com/solanicaio/plugin-branching/backend/internal/engine/volume"
)

func requests(cpu, memory string) corev1.ResourceList {
	return corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu), corev1.ResourceMemory: resource.MustParse(memory)}
}

func node(name, cpu, memory string) *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"openebs.io/nodeid": name}}, Status: corev1.NodeStatus{Allocatable: requests(cpu, memory)}}
}

// localPV is a ZFS LocalPV volume of a pod's PVC, on a node.
func localPV(podName, nodeName string) *corev1.PersistentVolume {
	return &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "pv-" + podName}, Spec: corev1.PersistentVolumeSpec{
		NodeAffinity: &corev1.VolumeNodeAffinity{Required: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{
			MatchExpressions: []corev1.NodeSelectorRequirement{{Key: "openebs.io/nodeid", Operator: corev1.NodeSelectorOpIn, Values: []string{nodeName}}},
		}}}},
	}}
}

func onNode(objs []client.Object, podName, nodeName, cpu, memory string) []client.Object {
	for _, o := range objs {
		switch v := o.(type) {
		case *corev1.Pod:
			if v.Name == podName {
				v.Spec.NodeName = nodeName
				v.Spec.Containers = []corev1.Container{{Name: "mariadb", Resources: corev1.ResourceRequirements{Requests: requests(cpu, memory)}}}
			}
		case *corev1.PersistentVolumeClaim:
			if v.Name == pvcName(podName) {
				// The scheduler's pick, which ZFS LocalPV ignores for a clone.
				v.Annotations = map[string]string{"volume.kubernetes.io/selected-node": "n9"}
			}
		}
	}
	return append(objs, localPV(podName, nodeName))
}

func busy(name, nodeName, cpu, memory string) *corev1.Pod {
	p := pod(name, "other", "10.9.9.9")
	p.Spec.NodeName = nodeName
	p.Spec.Containers = []corev1.Container{{Name: "c", Resources: corev1.ResourceRequirements{Requests: requests(cpu, memory)}}}
	return p
}

// The branch runs on the node of the volume it's copied from: the plugin
// snapshots a node with room for it, the primary if no replica has room,
// and waits, without changing anything, if none has.
func TestCreatePicksANodeWithRoom(t *testing.T) {
	objs := replicationSource()
	objs = onNode(objs, "shop-0", "n1", "2", "8Gi")
	objs = onNode(objs, "shop-1", "n2", "2", "8Gi")
	objs = append(objs, node("n1", "8", "32Gi"), node("n2", "8", "32Gi"), busy("hog", "n2", "5", "1Gi"))
	h := newHarness(t, objs...)
	b := newBranch()
	b.Spec.Resources = &corev1.ResourceRequirements{Requests: requests("2", "4Gi"), Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("4Gi")}}
	target := engine.Target{Namespace: ns, Instance: source}

	h.run("shop-feature-x", nil, func() error {
		_, err := h.e.Create(context.Background(), target, b, hooks(b))
		if p, ok := engine.IsPending(err); ok && strings.Contains(p.Message, "starting the branch instance") {
			return nil
		}
		return err
	})
	if b.Status.SnapshotSource != "shop-0" {
		t.Errorf("snapshotted %s, whose node has no room", b.Status.SnapshotSource)
	}
	inst := h.get(engine.InstanceGVK, "shop-feature-x")
	if cpu, _, _ := unstructured.NestedString(inst.Object, "spec", "components", "engine", "resources", "requests", "cpu"); cpu != "2" {
		t.Errorf("branch resources %v", inst.Object["spec"])
	}
	if conf, _, _ := unstructured.NestedString(inst.Object, "spec", "components", "engine", "parameters", "configuration"); !strings.Contains(conf, "innodb_buffer_pool_size=2048M") {
		t.Errorf("buffer pool not sized to the branch's memory: %q", conf)
	}

	full := newHarness(t, append(objs, busy("hog-1", "n1", "5", "1Gi"))...)
	b = newBranch()
	b.Spec.Resources = &corev1.ResourceRequirements{Requests: requests("2", "4Gi")}
	b.Spec.InstanceName = "shop-feature-y"
	_, err := full.e.Create(context.Background(), target, b, hooks(b))
	if p, ok := engine.IsPending(err); !ok || p.Reason != engine.ReasonInsufficientCapacity || !strings.Contains(p.Message, "shop-1's node n2 lacks cpu 2 (1 free)") {
		t.Fatalf("want pending on capacity, got %v", err)
	}
	if b.Status.SnapshotSource != "" || full.get(volume.SnapshotGVK, engine.SnapshotName(b)) != nil {
		t.Errorf("changed something: %+v", b.Status)
	}
}

// Promoting puts every node of the source on the branch's node: refused,
// before anything changes, when they wouldn't fit there.
func TestCanPromoteChecksTheBranchNode(t *testing.T) {
	objs := replicationSource()
	objs = onNode(objs, "shop-0", "n1", "2", "8Gi")
	objs = onNode(objs, "shop-1", "n2", "2", "8Gi")
	objs = append(objs, pod("shop-feature-x-0", "shop-feature-x", "10.0.1.10"), pvc("shop-feature-x-0", "shop-feature-x"))
	objs = onNode(objs, "shop-feature-x-0", "n2", "2", "8Gi")
	hog := busy("hog", "n2", "3", "2Gi")
	objs = append(objs, node("n1", "8", "32Gi"), node("n2", "8", "32Gi"), hog)
	h := newHarness(t, objs...)
	b := newBranch()
	b.Status.Instance = "shop-feature-x"
	target := engine.Target{Namespace: ns, Instance: source}

	// n2: 8 CPU less the branch's 2 and hog's 3; shop-1 leaves, shop-0 and
	// shop-1 come back with 2 each.
	err := h.e.CanPromote(context.Background(), target, b)
	if f, ok := engine.IsFailed(err); !ok || f.Reason != engine.ReasonInsufficientCapacity || !strings.Contains(f.Message, "shop-0, shop-1 on n2") || !strings.Contains(f.Message, "cpu 4 (3 free)") {
		t.Fatalf("want a refusal, got %v", err)
	}
	if err := h.client.Delete(context.Background(), hog); err != nil {
		t.Fatal(err)
	}
	if err := h.e.CanPromote(context.Background(), target, b); err != nil {
		t.Errorf("refused with room: %v", err)
	}
}

// A Galera promotion bootstraps from the node already on the branch's
// node: the others get empty volumes on their own nodes, so the cluster
// stays spread over three nodes.
func TestGaleraPromoteBootstrapsOnTheBranchNode(t *testing.T) {
	objs := []client.Object{pod("gal-0", "gal", "10.0.2.10"), pod("gal-1", "gal", "10.0.2.11"), pod("gal-2", "gal", "10.0.2.12"),
		pvc("gal-0", "gal"), pvc("gal-1", "gal"), pvc("gal-2", "gal"),
		node("n1", "8", "32Gi"), node("n2", "8", "32Gi"), node("n3", "8", "32Gi")}
	objs = onNode(objs, "gal-0", "n1", "1", "1Gi")
	objs = onNode(objs, "gal-1", "n2", "1", "1Gi")
	objs = onNode(objs, "gal-2", "n3", "1", "1Gi")
	h := newHarness(t, objs...)
	c := cluster{namespace: ns, name: "gal", replicas: 3, galera: true, primary: "gal-0"}

	for branchNode, want := range map[string]string{"n2": "gal-1", "n3": "gal-2", "n9": "gal-0", "": "gal-0"} {
		got, err := h.e.promoteBootstrap(context.Background(), c, branchNode)
		if err != nil || got != want {
			t.Errorf("branch on %q: bootstrap %s, %v; want %s", branchNode, got, err, want)
		}
	}
}
