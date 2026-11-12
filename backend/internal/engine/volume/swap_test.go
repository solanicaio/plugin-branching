package volume

import (
	"context"
	"errors"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/solanicaio/plugin-branching/backend/api/v1alpha1"
	"github.com/solanicaio/plugin-branching/backend/internal/engine"
)

const ns = "team-a"

func newScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := v1alpha1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	for _, gvk := range []struct{ kind, list string }{{"VolumeSnapshot", "VolumeSnapshotList"}, {"VolumeSnapshotContent", "VolumeSnapshotContentList"}} {
		s.AddKnownTypeWithName(SnapshotGVK.GroupVersion().WithKind(gvk.kind), &unstructured.Unstructured{})
		s.AddKnownTypeWithName(SnapshotGVK.GroupVersion().WithKind(gvk.list), &unstructured.UnstructuredList{})
	}
	return s
}

func operationSnapshot(name, opUID string) *unstructured.Unstructured {
	s := &unstructured.Unstructured{}
	s.SetGroupVersionKind(SnapshotGVK)
	s.SetNamespace(ns)
	s.SetName(name)
	s.SetLabels(map[string]string{engine.ManagedByLabel: engine.ManagedBy, engine.OperationUIDLabel: opUID})
	return s
}

func operation(name, uid, phase string) *v1alpha1.Operation {
	return &v1alpha1.Operation{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, UID: types.UID(uid)},
		Spec:       v1alpha1.OperationSpec{InstanceRef: v1alpha1.InstanceReference{Name: "shop"}, Type: v1alpha1.OperationPromote},
		Status:     v1alpha1.OperationStatus{Phase: phase},
	}
}

func restoredPVC(name, snapshot string) *corev1.PersistentVolumeClaim {
	return &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Namespace:   ns,
		Name:        name,
		Annotations: map[string]string{RestoredFromAnnotation: snapshot},
	}}
}

func TestCollectLeftoversDeletesUnusedOperationSnapshots(t *testing.T) {
	c := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(
		operation("promote-a", "op-a", v1alpha1.OperationSucceeded),
		operation("promote-b", "op-b", v1alpha1.OperationSucceeded),
		operation("promote-c", "op-c", v1alpha1.OperationRunning),
		// The promotion was undone: no volume made from its snapshot is left.
		operationSnapshot("shop-pr-1-promote-a", "op-a"),
		// The promoted data is still the instance's volume.
		operationSnapshot("shop-pr-2-promote-b", "op-b"),
		restoredPVC("storage-shop-0", "shop-pr-2-promote-b"),
		// Taken by a promotion still swapping it in.
		operationSnapshot("shop-pr-3-promote-c", "op-c"),
		// Its operation was deleted with its instance.
		operationSnapshot("gone-pr-4-promote-d", "op-d"),
	).Build()
	k := &Kit{Reader: c, Writer: c}

	if err := k.CollectLeftovers(context.Background()); err != nil {
		t.Fatal(err)
	}

	for name, kept := range map[string]bool{
		"shop-pr-1-promote-a": false,
		"shop-pr-2-promote-b": true,
		"shop-pr-3-promote-c": true,
		"gone-pr-4-promote-d": false,
	} {
		snap := &unstructured.Unstructured{}
		snap.SetGroupVersionKind(SnapshotGVK)
		err := c.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: name}, snap)
		if exists := err == nil; exists != kept {
			t.Errorf("snapshot %s: exists = %v, want %v (err %v)", name, exists, kept, err)
		}
		if err != nil && !apierrors.IsNotFound(err) {
			t.Fatal(err)
		}
	}
}

func content(name, snapshot, handle string) *unstructured.Unstructured {
	c := &unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{
		"source":            map[string]any{"volumeHandle": handle},
		"volumeSnapshotRef": map[string]any{"namespace": ns, "name": snapshot},
	}}}
	c.SetGroupVersionKind(SnapshotContentGVK)
	c.SetName(name)
	return c
}

func retainedPV(name, handle string) *corev1.PersistentVolume {
	return &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{RetainedLabel: "orders"}},
		Spec: corev1.PersistentVolumeSpec{
			PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimRetain,
			PersistentVolumeSource:        corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{VolumeHandle: handle}},
		},
		Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeReleased},
	}
}

// A branch's snapshot keeps the source volume a rollback replaced: once the
// branch is deleted and the storage deleted its snapshot, the volume goes.
func TestCollectAfterDeletingABranchSnapshot(t *testing.T) {
	ctx := context.Background()
	branchContent := content("snapcontent-branch", "orders-pr-2-1a2b", "old-orders-1")
	c := fake.NewClientBuilder().WithScheme(newScheme(t)).
		WithObjects(branchContent, retainedPV("pv-old", "old-orders-1")).
		WithStatusSubresource(&corev1.PersistentVolume{}).Build()
	k := &Kit{Reader: c, Writer: c}

	err := k.CollectAfterDeleting(ctx, ns, "orders-pr-2-1a2b")
	var pending *engine.PendingError
	if !errors.As(err, &pending) {
		t.Fatalf("want pending while the storage deletes the snapshot, got %v", err)
	}
	if err := c.Delete(ctx, branchContent); err != nil {
		t.Fatal(err)
	}
	if err := k.CollectAfterDeleting(ctx, ns, "orders-pr-2-1a2b"); err != nil {
		t.Fatal(err)
	}
	var pv corev1.PersistentVolume
	if err := c.Get(ctx, client.ObjectKey{Name: "pv-old"}, &pv); err != nil {
		t.Fatal(err)
	}
	if pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete {
		t.Errorf("retained volume not released: %s", pv.Spec.PersistentVolumeReclaimPolicy)
	}
}
