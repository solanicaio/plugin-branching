package cnpg

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/solanicaio/plugin-branching/backend/internal/engine"
)

var VolumeSnapshotContentGVK = schema.GroupVersionKind{Group: "snapshot.storage.k8s.io", Version: "v1", Kind: "VolumeSnapshotContent"}

const (
	hibernationAnnotation = "cnpg.io/hibernation"
	// RestoredFromAnnotation marks a PVC the plugin made from a snapshot.
	RestoredFromAnnotation = "plugin-branching.plugins.openeverest.io/restored-from"
	// RetainedLabel marks a volume the plugin kept when it replaced it,
	// because snapshots of it were still in use. It names the cluster.
	RetainedLabel = "plugin-branching.plugins.openeverest.io/retained-from"
)

// volumeSwap replaces an instance's volume.
type volumeSwap struct {
	// instance is the PostgreSQL instance, and its PVC's name.
	instance string
	// snapshot to make the new volume from; empty deletes the volume and
	// CloudNativePG rebuilds the instance from the primary.
	snapshot string
}

// pvcTemplate is what a replaced PVC keeps of the old one.
type pvcTemplate struct {
	Labels          map[string]string                   `json:"labels"`
	Annotations     map[string]string                   `json:"annotations"`
	OwnerReferences []metav1.OwnerReference             `json:"ownerReferences"`
	StorageClass    *string                             `json:"storageClass"`
	AccessModes     []corev1.PersistentVolumeAccessMode `json:"accessModes"`
	Resources       corev1.VolumeResourceRequirements   `json:"resources"`
}

// swapVolumes stops the cluster, replaces the volumes and starts it again,
// recording each step under step in p. The cluster keeps its name, services
// and Secrets, and CloudNativePG sets the application owner's password from
// its Secret when the instances start. An old volume that snapshots were
// taken of is retained: deleting it would delete the snapshots too.
func (e *Engine) swapVolumes(ctx context.Context, c cluster, swaps []volumeSwap, p *engine.Progress, step string) error {
	if p.Done(step) {
		return nil
	}
	if !p.Done(step + ".stopped") {
		if err := e.setHibernation(ctx, c, true); err != nil {
			return err
		}
		running, err := e.instancePods(ctx, c)
		if err != nil {
			return err
		}
		if len(running) > 0 {
			return engine.Pending(engine.ReasonInProgress, "stopping %s", strings.Join(running, ", "))
		}
		for _, sw := range swaps {
			key := step + ".pvc." + sw.instance
			if p.Get(key) != "" {
				continue
			}
			tmpl, err := e.pvcTemplate(ctx, c.namespace, sw.instance)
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
		key := step + ".swap." + sw.instance
		if p.Done(key) {
			continue
		}
		var pvc corev1.PersistentVolumeClaim
		err := e.reader.Get(ctx, client.ObjectKey{Namespace: c.namespace, Name: sw.instance}, &pvc)
		if err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("get PVC %q: %w", sw.instance, err)
		}
		if err == nil {
			// The PVC to replace is recorded before deleting it: another one
			// is this swap's, made before an interruption.
			oldKey := step + ".old." + sw.instance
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
				if err := e.retainIfSnapshotted(ctx, c, pvc.Spec.VolumeName); err != nil {
					return err
				}
				if err := e.writer.Delete(ctx, &pvc); client.IgnoreNotFound(err) != nil {
					return fmt.Errorf("delete PVC %q: %w", sw.instance, err)
				}
			}
			return engine.Pending(engine.ReasonInProgress, "replacing the volume of %s", sw.instance)
		}
		if sw.snapshot != "" {
			if err := e.createPVCFromSnapshot(ctx, c.namespace, sw.instance, sw.snapshot, p.Get(step+".pvc."+sw.instance)); err != nil {
				return err
			}
		}
		if err := p.Finish(ctx, key); err != nil {
			return err
		}
	}

	if !p.Done(step + ".started") {
		if err := e.setHibernation(ctx, c, false); err != nil {
			return err
		}
		if err := p.Finish(ctx, step+".started"); err != nil {
			return err
		}
	}
	// Done once the primary serves again; rebuilt standbys catch up after.
	ready, err := e.primaryReady(ctx, c)
	if err != nil {
		return err
	}
	if !ready {
		return engine.Pending(engine.ReasonInProgress, "starting %s", c.name)
	}
	return p.Finish(ctx, step)
}

func (e *Engine) setHibernation(ctx context.Context, c cluster, on bool) error {
	value := "off"
	if on {
		value = "on"
	}
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(ClusterGVK)
	obj.SetNamespace(c.namespace)
	obj.SetName(c.name)
	patch := fmt.Sprintf(`{"metadata":{"annotations":{%q:%q}}}`, hibernationAnnotation, value)
	if err := e.writer.Patch(ctx, obj, client.RawPatch("application/merge-patch+json", []byte(patch))); err != nil {
		return fmt.Errorf("set hibernation of %s: %w", c.name, err)
	}
	return nil
}

// instancePods returns the cluster's instance pods that still exist.
func (e *Engine) instancePods(ctx context.Context, c cluster) ([]string, error) {
	var pods corev1.PodList
	if err := e.reader.List(ctx, &pods, client.InNamespace(c.namespace),
		client.MatchingLabels{"cnpg.io/cluster": c.name, "cnpg.io/podRole": "instance"}); err != nil {
		return nil, fmt.Errorf("list pods: %w", err)
	}
	names := make([]string, 0, len(pods.Items))
	for _, pod := range pods.Items {
		names = append(names, pod.Name)
	}
	return names, nil
}

// primaryReady reports whether the cluster's primary pod is ready.
func (e *Engine) primaryReady(ctx context.Context, c cluster) (bool, error) {
	fresh, err := e.cluster(ctx, engine.Target{Namespace: c.namespace, Instance: c.name})
	if err != nil {
		return false, err
	}
	var pod corev1.Pod
	err = e.reader.Get(ctx, client.ObjectKey{Namespace: c.namespace, Name: fresh.primary}, &pod)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("get pod %q: %w", fresh.primary, err)
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodReady {
			return cond.Status == corev1.ConditionTrue, nil
		}
	}
	return false, nil
}

func (e *Engine) pvcTemplate(ctx context.Context, namespace, name string) (string, error) {
	var pvc corev1.PersistentVolumeClaim
	if err := e.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &pvc); err != nil {
		if apierrors.IsNotFound(err) {
			return "", engine.Failed(engine.ReasonUnsupportedSource, "instance %s has no volume %s", name, name)
		}
		return "", fmt.Errorf("get PVC %q: %w", name, err)
	}
	annotations := map[string]string{}
	for k, v := range pvc.Annotations {
		if strings.HasPrefix(k, "cnpg.io/") {
			annotations[k] = v
		}
	}
	tmpl, err := json.Marshal(pvcTemplate{
		Labels:          pvc.Labels,
		Annotations:     annotations,
		OwnerReferences: pvc.OwnerReferences,
		StorageClass:    pvc.Spec.StorageClassName,
		AccessModes:     pvc.Spec.AccessModes,
		Resources:       pvc.Spec.Resources,
	})
	return string(tmpl), err
}

func (e *Engine) createPVCFromSnapshot(ctx context.Context, namespace, name, snapshot, rawTemplate string) error {
	var tmpl pvcTemplate
	if err := json.Unmarshal([]byte(rawTemplate), &tmpl); err != nil {
		return fmt.Errorf("PVC template of %s: %w", name, err)
	}
	if tmpl.Annotations == nil {
		tmpl.Annotations = map[string]string{}
	}
	tmpl.Annotations[RestoredFromAnnotation] = snapshot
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
			DataSource: &corev1.TypedLocalObjectReference{
				APIGroup: &VolumeSnapshotGVK.Group,
				Kind:     VolumeSnapshotGVK.Kind,
				Name:     snapshot,
			},
		},
	}
	if err := e.writer.Create(ctx, pvc); err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("create PVC %q from snapshot %q: %w", name, snapshot, err)
	}
	return nil
}

// retainIfSnapshotted keeps a volume that snapshots were taken of when its
// PVC is deleted: deleting the volume deletes them with it on storage such
// as ZFS LocalPV.
func (e *Engine) retainIfSnapshotted(ctx context.Context, c cluster, pvName string) error {
	if pvName == "" {
		return nil
	}
	var pv corev1.PersistentVolume
	if err := e.reader.Get(ctx, client.ObjectKey{Name: pvName}, &pv); err != nil {
		return client.IgnoreNotFound(err)
	}
	snapshotted, err := e.hasSnapshots(ctx, &pv)
	if err != nil || !snapshotted || pv.Spec.PersistentVolumeReclaimPolicy == corev1.PersistentVolumeReclaimRetain {
		return err
	}
	patch := client.MergeFrom(pv.DeepCopy())
	pv.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimRetain
	if pv.Labels == nil {
		pv.Labels = map[string]string{}
	}
	pv.Labels[RetainedLabel] = c.name
	if err := e.writer.Patch(ctx, &pv, patch); err != nil {
		return fmt.Errorf("retain volume %s: %w", pvName, err)
	}
	return nil
}

// hasSnapshots reports whether snapshots of the volume exist.
func (e *Engine) hasSnapshots(ctx context.Context, pv *corev1.PersistentVolume) (bool, error) {
	if pv.Spec.CSI == nil {
		return false, nil
	}
	contents := &unstructured.UnstructuredList{}
	contents.SetGroupVersionKind(VolumeSnapshotContentGVK.GroupVersion().WithKind("VolumeSnapshotContentList"))
	if err := e.reader.List(ctx, contents); err != nil {
		if isNoMatch(err) {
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

// collectRetainedVolumes lets the storage delete the volumes the plugin
// retained once no snapshot of them is left. On storage whose volumes made
// from a snapshot depend on it, such as ZFS, the storage deletes them once
// those volumes are gone too.
func (e *Engine) collectRetainedVolumes(ctx context.Context) error {
	var pvs corev1.PersistentVolumeList
	if err := e.reader.List(ctx, &pvs, client.HasLabels{RetainedLabel}); err != nil {
		return fmt.Errorf("list retained volumes: %w", err)
	}
	for i := range pvs.Items {
		pv := &pvs.Items[i]
		if pv.Status.Phase != corev1.VolumeReleased || pv.Spec.PersistentVolumeReclaimPolicy == corev1.PersistentVolumeReclaimDelete {
			continue
		}
		snapshotted, err := e.hasSnapshots(ctx, pv)
		if err != nil || snapshotted {
			continue
		}
		patch := client.MergeFrom(pv.DeepCopy())
		pv.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimDelete
		if err := e.writer.Patch(ctx, pv, patch); err != nil {
			return fmt.Errorf("release volume %s: %w", pv.Name, err)
		}
	}
	return nil
}
