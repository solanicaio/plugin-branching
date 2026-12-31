package cnpg

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/solanicaio/plugin-branching/backend/internal/engine"
	"github.com/solanicaio/plugin-branching/backend/internal/engine/volume"
)

var VolumeSnapshotContentGVK = volume.SnapshotContentGVK

const (
	hibernationAnnotation  = "cnpg.io/hibernation"
	RestoredFromAnnotation = volume.RestoredFromAnnotation
	RetainedLabel          = volume.RetainedLabel
)

// volumeSwap replaces an instance's volume.
type volumeSwap struct {
	// instance is the PostgreSQL instance, and its PVC's name.
	instance string
	// snapshot to make the new volume from; empty deletes the volume and
	// CloudNativePG rebuilds the instance from the primary.
	snapshot string
}

func (e *Engine) kit() *volume.Kit {
	return &volume.Kit{Reader: e.reader, Writer: e.writer, Now: e.now}
}

// swapVolumes hibernates the cluster, replaces the volumes and wakes it up.
// Rebuilt instances' volumes are left to CloudNativePG: it takes a PVC with the
// old one's annotations for an initialized one, and never joins the standby.
// CloudNativePG sets the application owner's password from its Secret when
// the instances start.
func (e *Engine) swapVolumes(ctx context.Context, c cluster, swaps []volumeSwap, p *engine.Progress, step string) error {
	out := make([]volume.Swap, 0, len(swaps))
	for _, sw := range swaps {
		out = append(out, volume.Swap{PVC: sw.instance, Snapshot: sw.snapshot, OperatorMakesEmpty: true})
	}
	return e.kit().SwapVolumes(ctx, &hibernated{e: e, c: c}, out, p, step)
}

func (e *Engine) collectRetainedVolumes(ctx context.Context) error {
	return e.kit().CollectLeftovers(ctx)
}

// hibernated stops a cluster with CloudNativePG's declarative hibernation,
// which keeps the cluster, its PVCs, Services and Secrets.
type hibernated struct {
	e *Engine
	c cluster
}

func (h *hibernated) Name() string      { return h.c.name }
func (h *hibernated) Namespace() string { return h.c.namespace }

// smartShutdownAnnotation keeps a cluster's smartShutdownTimeout while a swap
// stops it ("" when it was unset).
const smartShutdownAnnotation = "plugin-branching.plugins.openeverest.io/smart-shutdown-timeout"

// Stop hibernates the cluster with a fast shutdown. A smart shutdown waits up
// to smartShutdownTimeout (180 s by default) for clients to disconnect, and
// pooled clients don't: they'd keep writing to data the swap discards. The
// timeout is set to 0 first, and the hibernation requested once the instance
// managers have seen it.
func (h *hibernated) Stop(ctx context.Context) error {
	lowered, err := h.e.lowerSmartShutdown(ctx, h.c)
	if err != nil {
		return err
	}
	if lowered {
		return engine.Pending(engine.ReasonInProgress, "preparing a fast shutdown of %s", h.c.name)
	}
	return h.e.setHibernation(ctx, h.c, true)
}

func (h *hibernated) Start(ctx context.Context) error {
	if err := h.e.setHibernation(ctx, h.c, false); err != nil {
		return err
	}
	return h.e.restoreSmartShutdown(ctx, h.c)
}

func (h *hibernated) Pods(ctx context.Context) ([]string, error) { return h.e.instancePods(ctx, h.c) }

// Ready is when the primary serves again; rebuilt standbys catch up after.
func (h *hibernated) Ready(ctx context.Context) (bool, error) { return h.e.primaryReady(ctx, h.c) }

func (h *hibernated) KeepAnnotation(key string) bool { return strings.HasPrefix(key, "cnpg.io/") }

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

// lowerSmartShutdown sets the cluster's smartShutdownTimeout to 0, keeping its
// value in an annotation. It reports whether it changed it now.
func (e *Engine) lowerSmartShutdown(ctx context.Context, c cluster) (bool, error) {
	obj, err := e.kit().Object(ctx, ClusterGVK, c.namespace, c.name)
	if err != nil || obj == nil {
		return false, err
	}
	if _, kept := obj.GetAnnotations()[smartShutdownAnnotation]; kept {
		return false, nil
	}
	current := ""
	if v, found, _ := unstructured.NestedFieldNoCopy(obj.Object, "spec", "smartShutdownTimeout"); found && v != nil {
		current = fmt.Sprint(v)
	}
	if current == "0" {
		return false, nil
	}
	patch := fmt.Sprintf(`{"metadata":{"annotations":{%q:%q}},"spec":{"smartShutdownTimeout":0}}`, smartShutdownAnnotation, current)
	if err := e.patchCluster(ctx, c, patch); err != nil {
		return false, fmt.Errorf("lower the smart shutdown timeout of %s: %w", c.name, err)
	}
	return true, nil
}

// restoreSmartShutdown puts back the smartShutdownTimeout a swap lowered.
func (e *Engine) restoreSmartShutdown(ctx context.Context, c cluster) error {
	obj, err := e.kit().Object(ctx, ClusterGVK, c.namespace, c.name)
	if err != nil || obj == nil {
		return err
	}
	kept, found := obj.GetAnnotations()[smartShutdownAnnotation]
	if !found {
		return nil
	}
	value := "null"
	if _, err := strconv.Atoi(kept); err == nil {
		value = kept
	}
	patch := fmt.Sprintf(`{"metadata":{"annotations":{%q:null}},"spec":{"smartShutdownTimeout":%s}}`, smartShutdownAnnotation, value)
	if err := e.patchCluster(ctx, c, patch); err != nil {
		return fmt.Errorf("restore the smart shutdown timeout of %s: %w", c.name, err)
	}
	return nil
}

func (e *Engine) patchCluster(ctx context.Context, c cluster, patch string) error {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(ClusterGVK)
	obj.SetNamespace(c.namespace)
	obj.SetName(c.name)
	return e.writer.Patch(ctx, obj, client.RawPatch("application/merge-patch+json", []byte(patch)))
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
