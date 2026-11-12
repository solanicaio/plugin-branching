package mssql

import (
	"context"
	"fmt"
	"strconv"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/solanicaio/plugin-branching/backend/api/v1alpha1"
	"github.com/solanicaio/plugin-branching/backend/internal/engine"
	"github.com/solanicaio/plugin-branching/backend/internal/engine/volume"
)

// paused stops an instance with the mssql-operator's spec.paused, which
// checkpoints the databases, stops the pods and keeps the PVCs, Services and
// Secrets. provider-mssql doesn't set the field, so the plugin owns it.
type paused struct {
	e *Engine
	s server
	// sa is the SA password the swapped-in data holds.
	sa string
}

func (w *paused) Name() string      { return w.s.name }
func (w *paused) Namespace() string { return w.s.namespace }

func (w *paused) Stop(ctx context.Context) error {
	return w.e.patch(ctx, w.s.gvk, w.s.namespace, w.s.name, `{"spec":{"paused":true}}`)
}

func (w *paused) Pods(ctx context.Context) ([]string, error) {
	pods, err := w.e.instancePods(ctx, w.s.namespace, w.s.name)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(pods))
	for _, pod := range pods {
		names = append(names, pod.Name)
	}
	return names, nil
}

// Start tells the operator the SA password the swapped-in data holds, which
// it logs in with and switches to the instance's own, then resumes it. Only
// while paused: once resumed, the operator may have switched it already,
// and a retry mustn't put the old one back.
func (w *paused) Start(ctx context.Context) error {
	cr, err := w.e.kit().Object(ctx, w.s.gvk, w.s.namespace, w.s.name)
	if err != nil {
		return err
	}
	if cr == nil {
		return engine.Failed(engine.ReasonNotReady, "%s %s not found", w.s.gvk.Kind, w.s.name)
	}
	if isPaused, _, _ := unstructured.NestedBool(cr.Object, "spec", "paused"); isPaused && w.sa != "" {
		if err := w.e.setAppliedSA(ctx, w.s.namespace, w.s.name, w.sa); err != nil {
			return err
		}
	}
	return w.e.patch(ctx, w.s.gvk, w.s.namespace, w.s.name, `{"spec":{"paused":false}}`)
}

// Ready is when the operator reports the instance ready, resumed, and done
// cleaning up a copy it was given.
func (w *paused) Ready(ctx context.Context) (bool, error) {
	cr, err := w.e.kit().Object(ctx, w.s.gvk, w.s.namespace, w.s.name)
	if err != nil || cr == nil {
		return false, err
	}
	state, _, _ := unstructured.NestedString(cr.Object, "status", "state")
	_, pausing, _ := unstructured.NestedMap(cr.Object, "status", "pause")
	_, cleaning, _ := unstructured.NestedMap(cr.Object, "status", "sanitize")
	return state == "Ready" && !pausing && !cleaning, nil
}

// KeepAnnotation keeps none of the old PVC's annotations: the operator sets
// none, and the binding ones belong to the old volume.
func (w *paused) KeepAnnotation(string) bool { return false }

func (e *Engine) patch(ctx context.Context, gvk schema.GroupVersionKind, namespace, name, patch string) error {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(gvk)
	obj.SetNamespace(namespace)
	obj.SetName(name)
	if err := e.writer.Patch(ctx, obj, client.RawPatch("application/merge-patch+json", []byte(patch))); err != nil {
		return fmt.Errorf("patch %s %s: %w", gvk.Kind, name, err)
	}
	return nil
}

// setAppliedSA records, in the operator's Secret, the SA password SQL Server
// will accept once the swapped-in data starts.
func (e *Engine) setAppliedSA(ctx context.Context, namespace, inst, password string) error {
	var secret corev1.Secret
	if err := e.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: appliedSecretName(inst)}, &secret); err != nil {
		if apierrors.IsNotFound(err) {
			return engine.Failed(engine.ReasonNotReady, "Secret %s not found", appliedSecretName(inst))
		}
		return fmt.Errorf("get Secret %q: %w", appliedSecretName(inst), err)
	}
	if string(secret.Data[saPasswordKey]) == password {
		return nil
	}
	patch := client.MergeFrom(secret.DeepCopy())
	if secret.Data == nil {
		secret.Data = map[string][]byte{}
	}
	secret.Data[saPasswordKey] = []byte(password)
	if err := e.writer.Patch(ctx, &secret, patch); err != nil {
		return fmt.Errorf("set the SA password in Secret %q: %w", secret.Name, err)
	}
	return nil
}

// standalone returns the standalone instance whose volume is swapped. It
// needn't be ready: rolling back is often what fixes it. Availability Groups
// aren't swapped yet: their replicas would have to be rebuilt or reseeded.
func (e *Engine) standalone(ctx context.Context, target engine.Target) (server, error) {
	s, err := e.server(ctx, target)
	if err == errServerNotFound {
		return s, engine.Failed(engine.ReasonNotReady, "SQL Server %s not found", target.Instance)
	}
	if err != nil {
		return s, err
	}
	if s.ag {
		return s, engine.Failed(engine.ReasonUnsupported, "restore points and rollbacks of Availability Groups aren't supported yet: branch the group instead")
	}
	if why := s.unsupported(); why != "" {
		return s, engine.Failed(engine.ReasonUnsupportedSource, "%s", why)
	}
	return s, nil
}

// Reset takes a new snapshot of the source and swaps it in as the branch
// instance's volume: the branch keeps its Instance, endpoint and SA
// password. The operator cleans the new copy up before it serves again.
func (e *Engine) Reset(ctx context.Context, target engine.Target, branch *v1alpha1.Branch, p *engine.Progress) (engine.Result, error) {
	name := branch.Status.Instance
	if name == "" {
		return engine.Result{}, engine.Failed(engine.ReasonInstanceMissing, "branch %s has no instance yet", branch.Name)
	}
	if p.Get("reset") == "" {
		if err := p.Set(ctx, "reset", strconv.Itoa(int(branch.Status.Resets)+1)); err != nil {
			return engine.Result{}, err
		}
	}
	snapName := engine.SnapshotName(branch) + "-r" + p.Get("reset")
	k := e.kit()

	if !p.Done("snapshot") {
		snap, err := k.Object(ctx, volume.SnapshotGVK, branch.Namespace, snapName)
		if err != nil {
			return engine.Result{}, err
		}
		if snap == nil {
			plan := snapshotPlan{
				name:   snapName,
				labels: engine.BranchLabels(branch.Name, string(branch.UID)),
				lsns:   p.Get("lsns"),
				source: p.Get("source"),
				record: func(ctx context.Context, lsns, source string) error {
					return p.Set(ctx, "lsns", lsns, "source", source)
				},
			}
			if err := e.snapshot(ctx, target, &plan); err != nil {
				return engine.Result{}, err
			}
		}
		if err := e.ownSnapshotSA(ctx, branch.Namespace, snapName); err != nil {
			return engine.Result{}, err
		}
		at, err := k.SnapshotReady(ctx, branch.Namespace, snapName)
		if err != nil {
			return engine.Result{}, err
		}
		if err := p.Set(ctx, "snapshotAt", at.Format(time.RFC3339)); err != nil {
			return engine.Result{}, err
		}
		if err := p.Finish(ctx, "snapshot"); err != nil {
			return engine.Result{}, err
		}
	}

	sa, err := e.snapshotSA(ctx, branch.Namespace, snapName)
	if err != nil {
		return engine.Result{}, err
	}
	bs, err := e.standalone(ctx, engine.Target{Namespace: branch.Namespace, Instance: name})
	if err != nil {
		return engine.Result{}, err
	}
	w := &paused{e: e, s: bs, sa: sa}
	if err := k.SwapVolumes(ctx, w, []volume.Swap{{PVC: pvcName(podName(name, 0)), Snapshot: snapName}}, p, "swap"); err != nil {
		return engine.Result{}, err
	}

	// The branch's old volume is gone: its snapshot can go too.
	if old := branch.Status.VolumeSnapshot; old != "" && old != snapName {
		if err := k.DeleteSnapshot(ctx, branch.Namespace, old, engine.BranchUIDLabel, string(branch.UID)); err != nil {
			return engine.Result{}, err
		}
	}
	if err := k.CollectLeftovers(ctx); err != nil {
		return engine.Result{}, err
	}
	at, _ := time.Parse(time.RFC3339, p.Get("snapshotAt"))
	return engine.Result{
		Instance:       name,
		VolumeSnapshot: snapName,
		SnapshotSource: p.Get("source"),
		CreatedAt:      at,
	}, nil
}

var errPromoteUnsupported = engine.Failed(engine.ReasonUnsupported,
	"promoting SQL Server branches isn't supported yet: the branch's data was cleaned up as a copy (server name, Agent jobs, backup credentials), which the source must not inherit")

var _ engine.PromoteChecker = (*Engine)(nil)

// CanPromote refuses every promotion, before the controller takes the
// restore point that would come first.
func (e *Engine) CanPromote(context.Context, engine.Target, *v1alpha1.Branch) error {
	return errPromoteUnsupported
}

// Promote isn't supported yet: the branch's data was cleaned up as a copy
// (server renamed, Agent jobs disabled, backup credentials dropped), which
// the source must not inherit.
func (e *Engine) Promote(context.Context, engine.Target, *v1alpha1.Branch, *engine.Progress) error {
	return errPromoteUnsupported
}

// CreateRestorePoint snapshots a standalone instance after a checkpoint,
// with the SA password its data holds.
func (e *Engine) CreateRestorePoint(ctx context.Context, target engine.Target, rp *v1alpha1.RestorePoint, p *engine.Progress) (engine.RestorePointResult, error) {
	if _, err := e.standalone(ctx, target); err != nil {
		return engine.RestorePointResult{}, err
	}
	pod := podName(target.Instance, 0)
	snapName := engine.RestorePointSnapshotName(rp, pod)
	k := e.kit()
	if !p.Done("snapshot") {
		snap, err := k.Object(ctx, volume.SnapshotGVK, target.Namespace, snapName)
		if err != nil {
			return engine.RestorePointResult{}, err
		}
		if snap == nil {
			labels := map[string]string{engine.ManagedByLabel: engine.ManagedBy, engine.RestorePointUIDLabel: string(rp.UID)}
			if err := e.snapshot(ctx, target, &snapshotPlan{name: snapName, labels: labels}); err != nil {
				return engine.RestorePointResult{}, err
			}
		}
		if err := e.ownSnapshotSA(ctx, target.Namespace, snapName); err != nil {
			return engine.RestorePointResult{}, err
		}
		if err := p.Finish(ctx, "snapshot"); err != nil {
			return engine.RestorePointResult{}, err
		}
	}
	at, err := k.SnapshotReady(ctx, target.Namespace, snapName)
	if err != nil {
		return engine.RestorePointResult{}, err
	}
	return engine.RestorePointResult{
		CreatedAt: at,
		Snapshots: []v1alpha1.RestorePointSnapshot{{Instance: pod, VolumeSnapshot: snapName, Primary: true}},
	}, nil
}

// DeleteRestorePoint deletes the restore point's snapshots, and lets the
// storage delete the volumes they kept retained.
func (e *Engine) DeleteRestorePoint(ctx context.Context, _ engine.Target, rp *v1alpha1.RestorePoint) error {
	k := e.kit()
	if err := k.DeleteSnapshots(ctx, rp.Namespace, engine.RestorePointUIDLabel, string(rp.UID)); err != nil {
		return err
	}
	if n, err := k.CountSnapshots(ctx, rp.Namespace, engine.RestorePointUIDLabel, string(rp.UID)); err != nil || n > 0 {
		if err != nil {
			return err
		}
		return engine.Pending(engine.ReasonInProgress, "deleting %d volume snapshots", n)
	}
	names := map[string]bool{}
	for _, snap := range rp.Status.Snapshots {
		names[snap.VolumeSnapshot] = true
	}
	if n, err := k.CountContents(ctx, rp.Namespace, names); err != nil || n > 0 {
		if err != nil {
			return err
		}
		return engine.Pending(engine.ReasonInProgress, "deleting %d volume snapshot contents", n)
	}
	return k.CollectLeftovers(ctx)
}

// Rollback swaps the restore point's snapshot in as the instance's volume,
// with the SA password it holds.
func (e *Engine) Rollback(ctx context.Context, target engine.Target, rp *v1alpha1.RestorePoint, p *engine.Progress) error {
	s, err := e.standalone(ctx, target)
	if err != nil {
		return err
	}
	pod := podName(target.Instance, 0)
	var snapName string
	for _, snap := range rp.Status.Snapshots {
		if snap.Instance == pod {
			snapName = snap.VolumeSnapshot
		}
	}
	if snapName == "" {
		return engine.Failed(engine.ReasonUnsupportedSource, "restore point %s has no snapshot of %s", rp.Name, pod)
	}
	sa, err := e.snapshotSA(ctx, target.Namespace, snapName)
	if err != nil {
		return err
	}
	w := &paused{e: e, s: s, sa: sa}
	if err := e.kit().SwapVolumes(ctx, w, []volume.Swap{{PVC: pvcName(pod), Snapshot: snapName}}, p, "swap"); err != nil {
		return err
	}
	return e.kit().CollectLeftovers(ctx)
}
