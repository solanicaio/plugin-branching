package volume

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/solanicaio/plugin-branching/backend/api/v1alpha1"
	"github.com/solanicaio/plugin-branching/backend/internal/engine"
)

const (
	// RestoredFromAnnotation marks a PVC the plugin made from a snapshot.
	RestoredFromAnnotation = "plugin-branching.plugins.openeverest.io/restored-from"
	// RetainedLabel marks a volume the plugin kept when it replaced it,
	// because snapshots of it were still in use. It names the workload.
	RetainedLabel = "plugin-branching.plugins.openeverest.io/retained-from"
)

// Workload is a database whose volumes are swapped: what the operator
// running it does differently.
type Workload interface {
	// Name names the workload, for the volumes retained from it.
	Name() string
	Namespace() string
	// Stop asks the operator to stop every instance and keep the PVCs.
	Stop(ctx context.Context) error
	// Pods lists the instance pods that still exist.
	Pods(ctx context.Context) ([]string, error)
	// Start asks the operator to start the instances again.
	Start(ctx context.Context) error
	// Ready tells whether the database serves again.
	Ready(ctx context.Context) (bool, error)
	// KeepAnnotation tells whether a new PVC keeps the old one's annotation:
	// the operator's own.
	KeepAnnotation(key string) bool
}

// Swap replaces a PVC.
type Swap struct {
	PVC string
	// Snapshot to make the new volume from; empty gives the instance an
	// empty volume, for the operator to rebuild it, on the old volume's node
	// when the storage chose one: the instance keeps its place, so a cluster
	// stays spread over its nodes.
	Snapshot string
	// OperatorMakesEmpty leaves an empty volume to the operator, for one that
	// only initializes the volumes it made.
	OperatorMakesEmpty bool
}

// pvcTemplate is what a replaced PVC keeps of the old one.
type pvcTemplate struct {
	Labels          map[string]string                   `json:"labels"`
	Annotations     map[string]string                   `json:"annotations"`
	OwnerReferences []metav1.OwnerReference             `json:"ownerReferences"`
	StorageClass    *string                             `json:"storageClass"`
	AccessModes     []corev1.PersistentVolumeAccessMode `json:"accessModes"`
	Resources       corev1.VolumeResourceRequirements   `json:"resources"`
	// SelectedNode is the node of the old volume, on node-local storage.
	SelectedNode string `json:"selectedNode,omitempty"`
}

// SwapVolumes stops the workload, replaces the volumes and starts it again,
// recording each step under step in p. The workload keeps its name,
// services and Secrets. An old volume that snapshots were taken of is
// retained: deleting it would delete the snapshots too.
func (k *Kit) SwapVolumes(ctx context.Context, w Workload, swaps []Swap, p *engine.Progress, step string) error {
	if p.Done(step) {
		return nil
	}
	if !p.Done(step + ".stopped") {
		if err := w.Stop(ctx); err != nil {
			return err
		}
		running, err := w.Pods(ctx)
		if err != nil {
			return err
		}
		if len(running) > 0 {
			return engine.Pending(engine.ReasonInProgress, "stopping %s", strings.Join(running, ", "))
		}
		for _, sw := range swaps {
			key := step + ".pvc." + sw.PVC
			if p.Get(key) != "" {
				continue
			}
			tmpl, err := k.pvcTemplate(ctx, w, sw.PVC)
			if err != nil {
				return err
			}
			if err := p.Set(ctx, key, tmpl); err != nil {
				return err
			}
		}
		if err := p.Finish(ctx, step+".stopped"); err != nil {
			return err
		}
	}

	for _, sw := range swaps {
		key := step + ".swap." + sw.PVC
		if p.Done(key) {
			continue
		}
		var pvc corev1.PersistentVolumeClaim
		err := k.Reader.Get(ctx, client.ObjectKey{Namespace: w.Namespace(), Name: sw.PVC}, &pvc)
		if err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("get PVC %q: %w", sw.PVC, err)
		}
		if err == nil {
			// The PVC to replace is recorded before deleting it: another one
			// is this swap's, made before an interruption.
			oldKey := step + ".old." + sw.PVC
			old := p.Get(oldKey)
			if old != "" && old != "uid:"+string(pvc.UID) {
				if err := p.Finish(ctx, key); err != nil {
					return err
				}
				continue
			}
			if old == "" {
				if err := p.Set(ctx, oldKey, "uid:"+string(pvc.UID)); err != nil {
					return err
				}
			}
			if pvc.DeletionTimestamp == nil {
				if err := k.retainIfSnapshotted(ctx, w.Name(), pvc.Spec.VolumeName); err != nil {
					return err
				}
				if err := k.Writer.Delete(ctx, &pvc); client.IgnoreNotFound(err) != nil {
					return fmt.Errorf("delete PVC %q: %w", sw.PVC, err)
				}
			}
			return engine.Pending(engine.ReasonInProgress, "replacing the volume of %s", sw.PVC)
		}
		if sw.Snapshot != "" || !sw.OperatorMakesEmpty {
			if err := k.createPVC(ctx, w.Namespace(), sw.PVC, sw.Snapshot, p.Get(step+".pvc."+sw.PVC)); err != nil {
				return err
			}
		}
		if err := p.Finish(ctx, key); err != nil {
			return err
		}
	}

	if !p.Done(step + ".started") {
		if err := w.Start(ctx); err != nil {
			return err
		}
		if err := p.Finish(ctx, step+".started"); err != nil {
			return err
		}
	}
	// Done once the database serves again; rebuilt replicas catch up after.
	ready, err := w.Ready(ctx)
	if err != nil {
		return err
	}
	if !ready {
		return engine.Pending(engine.ReasonInProgress, "starting %s", w.Name())
	}
	return p.Finish(ctx, step)
}

func (k *Kit) pvcTemplate(ctx context.Context, w Workload, name string) (string, error) {
	var pvc corev1.PersistentVolumeClaim
	if err := k.Reader.Get(ctx, client.ObjectKey{Namespace: w.Namespace(), Name: name}, &pvc); err != nil {
		if apierrors.IsNotFound(err) {
			return "", engine.Failed(engine.ReasonUnsupportedSource, "volume %s not found", name)
		}
		return "", fmt.Errorf("get PVC %q: %w", name, err)
	}
	node, err := k.LocalNode(ctx, w.Namespace(), name)
	if err != nil {
		return "", err
	}
	annotations := map[string]string{}
	for key, v := range pvc.Annotations {
		if w.KeepAnnotation(key) {
			annotations[key] = v
		}
	}
	tmpl, err := json.Marshal(pvcTemplate{
		Labels:          pvc.Labels,
		Annotations:     annotations,
		OwnerReferences: pvc.OwnerReferences,
		StorageClass:    pvc.Spec.StorageClassName,
		AccessModes:     pvc.Spec.AccessModes,
		Resources:       pvc.Spec.Resources,
		SelectedNode:    node,
	})
	return string(tmpl), err
}

// createPVC makes the new PVC of a swap: from the snapshot, or empty on the
// old volume's node. An empty volume without a node is left to the
// operator, which makes it from its template.
func (k *Kit) createPVC(ctx context.Context, namespace, name, snapshot, rawTemplate string) error {
	var tmpl pvcTemplate
	if err := json.Unmarshal([]byte(rawTemplate), &tmpl); err != nil {
		return fmt.Errorf("PVC template of %s: %w", name, err)
	}
	if snapshot == "" && tmpl.SelectedNode == "" {
		return nil
	}
	if tmpl.Annotations == nil {
		tmpl.Annotations = map[string]string{}
	}
	var dataSource *corev1.TypedLocalObjectReference
	if snapshot != "" {
		tmpl.Annotations[RestoredFromAnnotation] = snapshot
		dataSource = &corev1.TypedLocalObjectReference{
			APIGroup: &SnapshotGVK.Group,
			Kind:     SnapshotGVK.Kind,
			Name:     snapshot,
		}
	} else {
		// The storage provisions a volume with a selected node there, as
		// if the scheduler had picked it.
		tmpl.Annotations[selectedNodeAnnotation] = tmpl.SelectedNode
	}
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       namespace,
			Name:            name,
			Labels:          tmpl.Labels,
			Annotations:     tmpl.Annotations,
			OwnerReferences: tmpl.OwnerReferences,
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: tmpl.StorageClass,
			AccessModes:      tmpl.AccessModes,
			Resources:        tmpl.Resources,
			DataSource:       dataSource,
		},
	}
	if err := k.Writer.Create(ctx, pvc); err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("create PVC %q: %w", name, err)
	}
	return nil
}

// retainIfSnapshotted keeps a volume that snapshots were taken of when its
// PVC is deleted: deleting the volume deletes them with it on storage such
// as ZFS LocalPV.
func (k *Kit) retainIfSnapshotted(ctx context.Context, owner, pvName string) error {
	if pvName == "" {
		return nil
	}
	var pv corev1.PersistentVolume
	if err := k.Reader.Get(ctx, client.ObjectKey{Name: pvName}, &pv); err != nil {
		return client.IgnoreNotFound(err)
	}
	snapshotted, err := k.hasSnapshots(ctx, &pv)
	if err != nil || !snapshotted || pv.Spec.PersistentVolumeReclaimPolicy == corev1.PersistentVolumeReclaimRetain {
		return err
	}
	patch := client.MergeFrom(pv.DeepCopy())
	pv.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimRetain
	if pv.Labels == nil {
		pv.Labels = map[string]string{}
	}
	pv.Labels[RetainedLabel] = owner
	if err := k.Writer.Patch(ctx, &pv, patch); err != nil {
		return fmt.Errorf("retain volume %s: %w", pvName, err)
	}
	return nil
}

// hasSnapshots reports whether snapshots of the volume exist.
func (k *Kit) hasSnapshots(ctx context.Context, pv *corev1.PersistentVolume) (bool, error) {
	if pv.Spec.CSI == nil {
		return false, nil
	}
	contents := &unstructured.UnstructuredList{}
	contents.SetGroupVersionKind(SnapshotContentGVK.GroupVersion().WithKind("VolumeSnapshotContentList"))
	if err := k.Reader.List(ctx, contents); err != nil {
		if IsNoMatch(err) {
			return false, nil
		}
		return false, fmt.Errorf("list volume snapshot contents: %w", err)
	}
	for _, item := range contents.Items {
		if handle, _, _ := unstructured.NestedString(item.Object, "spec", "source", "volumeHandle"); handle == pv.Spec.CSI.VolumeHandle {
			return true, nil
		}
	}
	return false, nil
}

// CollectAfterDeleting collects leftovers once the storage deleted a
// snapshot that was deleted, such as a branch's: it may have kept volumes
// that swaps replaced.
func (k *Kit) CollectAfterDeleting(ctx context.Context, namespace, snapshot string) error {
	if snapshot != "" {
		n, err := k.CountContents(ctx, namespace, map[string]bool{snapshot: true})
		if err != nil {
			return err
		}
		if n > 0 {
			return engine.Pending(engine.ReasonInProgress, "deleting the contents of snapshot %s", snapshot)
		}
	}
	return k.CollectLeftovers(ctx)
}

// CollectLeftovers deletes what swaps leave behind once nothing needs it:
// the snapshots operations took, then the volumes the plugin retained.
func (k *Kit) CollectLeftovers(ctx context.Context) error {
	if err := k.collectOperationSnapshots(ctx); err != nil {
		return err
	}
	return k.CollectRetainedVolumes(ctx)
}

// collectOperationSnapshots deletes the snapshots that finished operations
// took, such as a promoted branch's, once no PVC made from them is left: a
// later rollback or promote replaced it. Storage whose volumes made from a
// snapshot depend on it, such as ZFS, deletes the snapshot once those
// volumes are gone too.
func (k *Kit) collectOperationSnapshots(ctx context.Context) error {
	snaps := &unstructured.UnstructuredList{}
	snaps.SetGroupVersionKind(SnapshotGVK.GroupVersion().WithKind("VolumeSnapshotList"))
	if err := k.Reader.List(ctx, snaps, client.HasLabels{engine.OperationUIDLabel}); err != nil {
		if IsNoMatch(err) {
			return nil
		}
		return fmt.Errorf("list operation snapshots: %w", err)
	}
	if len(snaps.Items) == 0 {
		return nil
	}
	var ops v1alpha1.OperationList
	if err := k.Reader.List(ctx, &ops); err != nil {
		return fmt.Errorf("list operations: %w", err)
	}
	running := map[string]bool{}
	for _, op := range ops.Items {
		if op.Status.Phase != v1alpha1.OperationSucceeded && op.Status.Phase != v1alpha1.OperationFailed {
			running[string(op.UID)] = true
		}
	}
	var pvcs corev1.PersistentVolumeClaimList
	if err := k.Reader.List(ctx, &pvcs); err != nil {
		return fmt.Errorf("list PVCs: %w", err)
	}
	inUse := map[client.ObjectKey]bool{}
	for _, pvc := range pvcs.Items {
		if from := pvc.Annotations[RestoredFromAnnotation]; from != "" {
			inUse[client.ObjectKey{Namespace: pvc.Namespace, Name: from}] = true
		}
	}
	for i := range snaps.Items {
		snap := &snaps.Items[i]
		if snap.GetDeletionTimestamp() != nil || running[snap.GetLabels()[engine.OperationUIDLabel]] ||
			inUse[client.ObjectKey{Namespace: snap.GetNamespace(), Name: snap.GetName()}] {
			continue
		}
		if err := k.Writer.Delete(ctx, snap); client.IgnoreNotFound(err) != nil {
			return fmt.Errorf("delete volume snapshot %q: %w", snap.GetName(), err)
		}
	}
	return nil
}

// CollectRetainedVolumes lets the storage delete the volumes the plugin
// retained once no snapshot of them is left. On storage whose volumes made
// from a snapshot depend on it, such as ZFS, the storage deletes them once
// those volumes are gone too.
func (k *Kit) CollectRetainedVolumes(ctx context.Context) error {
	var pvs corev1.PersistentVolumeList
	if err := k.Reader.List(ctx, &pvs, client.HasLabels{RetainedLabel}); err != nil {
		return fmt.Errorf("list retained volumes: %w", err)
	}
	for i := range pvs.Items {
		pv := &pvs.Items[i]
		if pv.Status.Phase != corev1.VolumeReleased || pv.Spec.PersistentVolumeReclaimPolicy == corev1.PersistentVolumeReclaimDelete {
			continue
		}
		snapshotted, err := k.hasSnapshots(ctx, pv)
		if err != nil || snapshotted {
			continue
		}
		patch := client.MergeFrom(pv.DeepCopy())
		pv.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimDelete
		if err := k.Writer.Patch(ctx, pv, patch); err != nil {
			return fmt.Errorf("release volume %s: %w", pv.Name, err)
		}
	}
	return nil
}
