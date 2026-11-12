// Package volume has what engines that branch whole instances share:
// VolumeSnapshots of their volumes, and swapping a volume for one made from
// a snapshot while the database is stopped.
package volume

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/solanicaio/plugin-branching/backend/internal/engine"
)

var (
	SnapshotGVK        = schema.GroupVersionKind{Group: "snapshot.storage.k8s.io", Version: "v1", Kind: "VolumeSnapshot"}
	SnapshotClassGVK   = schema.GroupVersionKind{Group: "snapshot.storage.k8s.io", Version: "v1", Kind: "VolumeSnapshotClass"}
	SnapshotContentGVK = schema.GroupVersionKind{Group: "snapshot.storage.k8s.io", Version: "v1", Kind: "VolumeSnapshotContent"}
)

const defaultSnapshotClassAnnotation = "snapshot.storage.kubernetes.io/is-default-class"

// CopyOnWriteDrivers clone a snapshot into a volume without copying it.
var CopyOnWriteDrivers = map[string]bool{"zfs.csi.openebs.io": true}

// QuotaCountsClonesDrivers charge a file's cloned blocks against the volume's
// size in full, although the pool stores them once: on ZFS, a database
// branch takes no pool space but fills the volume as a copy would.
var QuotaCountsClonesDrivers = map[string]bool{"zfs.csi.openebs.io": true}

// Kit reads and changes snapshots and volumes.
type Kit struct {
	Reader client.Reader
	Writer client.Writer
	Now    func() time.Time
}

// IsNoMatch reports an API that isn't installed, e.g. VolumeSnapshots
// without the snapshot CRDs.
func IsNoMatch(err error) bool {
	return meta.IsNoMatchError(err)
}

// Object returns the object, or nil if it doesn't exist.
func (k *Kit) Object(ctx context.Context, gvk schema.GroupVersionKind, namespace, name string) (*unstructured.Unstructured, error) {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(gvk)
	err := k.Reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, obj)
	if apierrors.IsNotFound(err) || IsNoMatch(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get %s %q: %w", gvk.Kind, name, err)
	}
	return obj, nil
}

// CreateSnapshot creates a VolumeSnapshot of a PVC.
func (k *Kit) CreateSnapshot(ctx context.Context, namespace, name, pvc, class string, labels, annotations map[string]string) error {
	snap := &unstructured.Unstructured{Object: map[string]any{
		"spec": map[string]any{
			"volumeSnapshotClassName": class,
			"source":                  map[string]any{"persistentVolumeClaimName": pvc},
		},
	}}
	snap.SetGroupVersionKind(SnapshotGVK)
	snap.SetNamespace(namespace)
	snap.SetName(name)
	snap.SetLabels(labels)
	snap.SetAnnotations(annotations)
	if err := k.Writer.Create(ctx, snap); err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("create volume snapshot %q: %w", name, err)
	}
	return nil
}

// SnapshotReady returns the snapshot's creation time once it's ready to use,
// or a pending error.
func (k *Kit) SnapshotReady(ctx context.Context, namespace, name string) (time.Time, error) {
	snap := &unstructured.Unstructured{}
	snap.SetGroupVersionKind(SnapshotGVK)
	if err := k.Reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, snap); err != nil {
		if apierrors.IsNotFound(err) {
			return time.Time{}, engine.Failed(engine.ReasonUnsupportedSource, "volume snapshot %q is gone", name)
		}
		return time.Time{}, fmt.Errorf("get volume snapshot %q: %w", name, err)
	}
	if ready, _, _ := unstructured.NestedBool(snap.Object, "status", "readyToUse"); !ready {
		if message, _, _ := unstructured.NestedString(snap.Object, "status", "error", "message"); message != "" {
			return time.Time{}, engine.Pending(engine.ReasonInProgress, "snapshot %s: %s", name, message)
		}
		return time.Time{}, engine.Pending(engine.ReasonInProgress, "taking snapshot %s", name)
	}
	at, _, _ := unstructured.NestedString(snap.Object, "status", "creationTime")
	t, err := time.Parse(time.RFC3339, at)
	if err != nil {
		t = k.Now()
	}
	return t, nil
}

// DeleteSnapshot deletes a VolumeSnapshot the plugin made, as told by label.
func (k *Kit) DeleteSnapshot(ctx context.Context, namespace, name, label, value string) error {
	snap := &unstructured.Unstructured{}
	snap.SetGroupVersionKind(SnapshotGVK)
	err := k.Reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, snap)
	if err != nil {
		return client.IgnoreNotFound(err)
	}
	if snap.GetLabels()[label] != value || snap.GetDeletionTimestamp() != nil {
		return nil
	}
	if err := k.Writer.Delete(ctx, snap); client.IgnoreNotFound(err) != nil {
		return fmt.Errorf("delete volume snapshot %q: %w", name, err)
	}
	return nil
}

// DeleteSnapshots deletes the VolumeSnapshots with the label.
func (k *Kit) DeleteSnapshots(ctx context.Context, namespace, label, value string) error {
	snaps, err := k.snapshots(ctx, namespace, label, value)
	if err != nil {
		return err
	}
	for i := range snaps {
		if snaps[i].GetDeletionTimestamp() != nil {
			continue
		}
		if err := k.Writer.Delete(ctx, &snaps[i]); client.IgnoreNotFound(err) != nil {
			return fmt.Errorf("delete volume snapshot %q: %w", snaps[i].GetName(), err)
		}
	}
	return nil
}

// CountSnapshots counts the VolumeSnapshots with the label.
func (k *Kit) CountSnapshots(ctx context.Context, namespace, label, value string) (int, error) {
	snaps, err := k.snapshots(ctx, namespace, label, value)
	return len(snaps), err
}

func (k *Kit) snapshots(ctx context.Context, namespace, label, value string) ([]unstructured.Unstructured, error) {
	snaps := &unstructured.UnstructuredList{}
	snaps.SetGroupVersionKind(SnapshotGVK.GroupVersion().WithKind("VolumeSnapshotList"))
	if err := k.Reader.List(ctx, snaps, client.InNamespace(namespace), client.MatchingLabels{label: value}); err != nil {
		if IsNoMatch(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("list volume snapshots: %w", err)
	}
	return snaps.Items, nil
}

// CountContents counts the VolumeSnapshotContents of the named snapshots.
func (k *Kit) CountContents(ctx context.Context, namespace string, names map[string]bool) (int, error) {
	contents := &unstructured.UnstructuredList{}
	contents.SetGroupVersionKind(SnapshotContentGVK.GroupVersion().WithKind("VolumeSnapshotContentList"))
	if err := k.Reader.List(ctx, contents); err != nil {
		if IsNoMatch(err) {
			return 0, nil
		}
		return 0, fmt.Errorf("list volume snapshot contents: %w", err)
	}
	n := 0
	for _, c := range contents.Items {
		ns, _, _ := unstructured.NestedString(c.Object, "spec", "volumeSnapshotRef", "namespace")
		name, _, _ := unstructured.NestedString(c.Object, "spec", "volumeSnapshotRef", "name")
		if ns == namespace && names[name] {
			n++
		}
	}
	return n, nil
}

// SnapshotClass returns the VolumeSnapshotClass for the PVC's storage.
func (k *Kit) SnapshotClass(ctx context.Context, namespace, pvc string) (string, error) {
	driver, class, err := k.SnapshotDriver(ctx, namespace, pvc)
	if err != nil {
		return "", err
	}
	if class == "" {
		return "", engine.Failed(engine.ReasonUnsupportedSource, "the instance's storage (%s) can't take volume snapshots: it has no VolumeSnapshotClass", driver)
	}
	return class, nil
}

// SnapshotDriver returns the CSI driver of the PVC's storage class and the
// VolumeSnapshotClass of that driver, the default one if several.
func (k *Kit) SnapshotDriver(ctx context.Context, namespace, pvcName string) (string, string, error) {
	var pvc corev1.PersistentVolumeClaim
	if err := k.Reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: pvcName}, &pvc); err != nil {
		return "", "", fmt.Errorf("get PVC %q: %w", pvcName, err)
	}
	if pvc.Spec.StorageClassName == nil || *pvc.Spec.StorageClassName == "" {
		return "", "", fmt.Errorf("PVC %q has no storage class", pvcName)
	}
	var sc storagev1.StorageClass
	if err := k.Reader.Get(ctx, client.ObjectKey{Name: *pvc.Spec.StorageClassName}, &sc); err != nil {
		return "", "", fmt.Errorf("get storage class %q: %w", *pvc.Spec.StorageClassName, err)
	}
	classes := &unstructured.UnstructuredList{}
	classes.SetGroupVersionKind(SnapshotClassGVK.GroupVersion().WithKind("VolumeSnapshotClassList"))
	if err := k.Reader.List(ctx, classes); err != nil {
		if apierrors.IsNotFound(err) || IsNoMatch(err) {
			return sc.Provisioner, "", nil
		}
		return "", "", fmt.Errorf("list volume snapshot classes: %w", err)
	}
	class := ""
	for _, item := range classes.Items {
		if driver, _, _ := unstructured.NestedString(item.Object, "driver"); driver != sc.Provisioner {
			continue
		}
		if class == "" || item.GetAnnotations()[defaultSnapshotClassAnnotation] == "true" {
			class = item.GetName()
		}
	}
	return sc.Provisioner, class, nil
}
