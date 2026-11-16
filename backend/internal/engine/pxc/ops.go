package pxc

import (
	"bytes"
	"context"
	"fmt"
	"strconv"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/solanicaio/plugin-branching/backend/api/v1alpha1"
	"github.com/solanicaio/plugin-branching/backend/internal/engine"
	"github.com/solanicaio/plugin-branching/backend/internal/engine/volume"
)

// paused stops a cluster with the operator's spec.pause, which stops the
// pods gracefully and keeps the PVCs, Services and Secrets.
// provider-percona-xtradb-cluster never sets the field, so the plugin owns it.
type paused struct {
	e *Engine
	c cluster
	// users are the system users' passwords the swapped-in data holds.
	users map[string][]byte
}

func (w *paused) Name() string      { return w.c.name }
func (w *paused) Namespace() string { return w.c.namespace }

func (w *paused) Stop(ctx context.Context) error {
	return w.e.patch(ctx, w.c.namespace, w.c.name, `{"spec":{"pause":true}}`)
}

func (w *paused) Pods(ctx context.Context) ([]string, error) {
	pods, err := w.e.instancePods(ctx, w.c.namespace, w.c.name)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(pods))
	for _, pod := range pods {
		names = append(names, pod.Name)
	}
	return names, nil
}

// Start, while the cluster is paused, gives the operator the passwords the
// swapped-in data holds, which it logs in with and changes to the
// instance's own, and forgets its last full-crash recovery: the new data's
// Galera position is unrelated to it, and the operator refuses to recover a
// cluster whose position went back. Then it resumes the cluster. Once
// resumed, the operator may have changed the passwords already, and a
// retry mustn't put the old ones back.
func (w *paused) Start(ctx context.Context) error {
	cr, err := w.e.pxc(ctx, w.c.namespace, w.c.name)
	if err != nil {
		return err
	}
	if cr == nil {
		return engine.Failed(engine.ReasonNotReady, "PerconaXtraDBCluster %s not found", w.c.name)
	}
	if isPaused, _, _ := unstructured.NestedBool(cr.Object, "spec", "pause"); isPaused {
		if err := w.e.setInternalUsers(ctx, w.c.namespace, w.c.name, w.users); err != nil {
			return err
		}
		// The operator writes its whole status back after each reconcile:
		// cleared, then read back on the next attempt, it stays cleared.
		if _, found, _ := unstructured.NestedFieldNoCopy(cr.Object, "status", "recovery"); found {
			if err := w.e.clearRecovery(ctx, cr); err != nil {
				return err
			}
			return engine.Pending(engine.ReasonInProgress, "clearing the last recovery of %s", w.c.name)
		}
	}
	return w.e.patch(ctx, w.c.namespace, w.c.name, `{"spec":{"pause":false}}`)
}

// Ready is when the operator reports the cluster ready with every node, and
// has changed the passwords the data came with.
func (w *paused) Ready(ctx context.Context) (bool, error) {
	cr, err := w.e.pxc(ctx, w.c.namespace, w.c.name)
	if err != nil || cr == nil {
		return false, err
	}
	isPaused, _, _ := unstructured.NestedBool(cr.Object, "spec", "pause")
	state, _, _ := unstructured.NestedString(cr.Object, "status", "state")
	observed, _, _ := unstructured.NestedInt64(cr.Object, "status", "observedGeneration")
	ready, _, _ := unstructured.NestedInt64(cr.Object, "status", "pxc", "ready")
	if !isPaused && state != stateReady && w.c.size > 1 {
		if err := w.e.bootstrap(ctx, w.c); err != nil {
			return false, err
		}
	}
	if isPaused || state != stateReady || observed < cr.GetGeneration() || int(ready) < w.c.size {
		return false, nil
	}
	if err := w.e.rotated(ctx, w.c.namespace, w.c.name); err != nil {
		if _, pending := engine.IsPending(err); pending {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// KeepAnnotation keeps none of the old PVC's annotations: the operator sets
// none, and the binding ones belong to the old volume.
func (w *paused) KeepAnnotation(string) bool { return false }

// recoverySignal has a node waiting for a full-crash recovery start the
// cluster from its data, as the operator's recovery does
// (kubectl exec <pod> -c pxc -- kill -s USR1 1); a node that isn't waiting
// is left alone.
const recoverySignal = `if [ -f /tmp/recovery-case ]; then kill -s USR1 1 && echo signalled; fi`

// bootstrap starts a cluster of several nodes whose pxc-0 alone has data
// from it. pxc-0 waits for a full-crash recovery, and the operator only
// recovers once every node waits for one, which nodes with empty volumes
// never do: they wait for pxc-0 to start, to copy its data (SST).
func (e *Engine) bootstrap(ctx context.Context, c cluster) error {
	name := podName(c.name, 0)
	var pod corev1.Pod
	if err := e.reader.Get(ctx, client.ObjectKey{Namespace: c.namespace, Name: name}, &pod); err != nil {
		return client.IgnoreNotFound(err)
	}
	if pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodRunning {
		return nil
	}
	if e.exec == nil {
		return engine.Failed(engine.ReasonUnsupported, "can't start %s: running commands in pods isn't set up", c.name)
	}
	if _, err := e.exec(ctx, c.namespace, name, []string{"/bin/sh", "-c", recoverySignal}); err != nil {
		return engine.Pending(engine.ReasonInProgress, "start %s from %s: %v", c.name, name, err)
	}
	return nil
}

func (e *Engine) patch(ctx context.Context, namespace, name, patch string) error {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(PXCGVK)
	obj.SetNamespace(namespace)
	obj.SetName(name)
	if err := e.writer.Patch(ctx, obj, client.RawPatch("application/merge-patch+json", []byte(patch))); err != nil {
		return fmt.Errorf("patch PerconaXtraDBCluster %s: %w", name, err)
	}
	return nil
}

// clearRecovery removes the operator's record of its last full-crash
// recovery.
func (e *Engine) clearRecovery(ctx context.Context, cr *unstructured.Unstructured) error {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(PXCGVK)
	obj.SetNamespace(cr.GetNamespace())
	obj.SetName(cr.GetName())
	if err := e.status.Patch(ctx, obj, client.RawPatch("application/merge-patch+json", []byte(`{"status":{"recovery":null}}`))); err != nil {
		return fmt.Errorf("clear the last recovery of PerconaXtraDBCluster %s: %w", cr.GetName(), err)
	}
	return nil
}

// setInternalUsers sets the system users' passwords the operator logs in
// with to the ones the data holds.
func (e *Engine) setInternalUsers(ctx context.Context, namespace, inst string, users map[string][]byte) error {
	name := internalSecretName(inst)
	var secret corev1.Secret
	err := e.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &secret)
	if apierrors.IsNotFound(err) {
		// The operator would make it from the instance's own passwords,
		// which the data doesn't hold.
		secret = corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name}, Data: users}
		if err := e.writer.Create(ctx, &secret); err != nil && !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("create Secret %q: %w", name, err)
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("get Secret %q: %w", name, err)
	}
	patch := client.MergeFrom(secret.DeepCopy())
	if secret.Data == nil {
		secret.Data = map[string][]byte{}
	}
	changed := false
	for user, password := range users {
		if !bytes.Equal(secret.Data[user], password) {
			secret.Data[user] = password
			changed = true
		}
	}
	if !changed {
		return nil
	}
	if err := e.writer.Patch(ctx, &secret, patch); err != nil {
		return fmt.Errorf("set the system users' passwords in Secret %q: %w", name, err)
	}
	return nil
}

// branchCluster returns the branch's cluster whose volume is swapped. It
// needn't be ready. Only one node: the operator recovers a cluster only once
// every node waits for it, and nodes given empty volumes wouldn't.
func (e *Engine) branchCluster(ctx context.Context, namespace, name string) (cluster, error) {
	c, err := e.cluster(ctx, engine.Target{Namespace: namespace, Instance: name})
	if err == errClusterNotFound {
		return c, engine.Failed(engine.ReasonInstanceMissing, "PerconaXtraDBCluster %s not found", name)
	}
	if err != nil {
		return c, err
	}
	if c.size != 1 {
		return c, engine.Failed(engine.ReasonUnsupported, "resetting a branch of %d nodes isn't supported yet: scale %s to 1 node first", c.size, name)
	}
	return c, nil
}

// Reset takes a new snapshot of the source and swaps it in as the branch
// cluster's volume: the branch keeps its Instance, endpoint and passwords.
// The Instance isn't changed: its bootstrap parameter is immutable.
func (e *Engine) Reset(ctx context.Context, target engine.Target, branch *v1alpha1.Branch, p *engine.Progress) (engine.Result, error) {
	name := branch.Status.Instance
	if name == "" {
		return engine.Result{}, engine.Failed(engine.ReasonInstanceMissing, "branch %s has no instance yet", branch.Name)
	}
	bc, err := e.branchCluster(ctx, branch.Namespace, name)
	if err != nil {
		return engine.Result{}, err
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
				source: p.Get("source"),
				record: func(ctx context.Context, source string) error {
					return p.Set(ctx, "source", source)
				},
			}
			if err := e.snapshot(ctx, target, &plan); err != nil {
				return engine.Result{}, err
			}
		}
		if err := e.ownSnapshotUsers(ctx, branch.Namespace, snapName); err != nil {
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

	users, err := e.snapshotUsers(ctx, branch.Namespace, snapName)
	if err != nil {
		return engine.Result{}, err
	}
	w := &paused{e: e, c: bc, users: users}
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
	"promoting branches is not supported yet for %s", ProviderName)

var _ engine.PromoteChecker = (*Engine)(nil)

// CanPromote refuses every promotion, before the controller takes the
// restore point that would come first.
func (e *Engine) CanPromote(context.Context, engine.Target, *v1alpha1.Branch) error {
	return errPromoteUnsupported
}

// Promote isn't supported yet.
func (e *Engine) Promote(context.Context, engine.Target, *v1alpha1.Branch, *engine.Progress) error {
	return errPromoteUnsupported
}

// CreateRestorePoint takes a crash-consistent snapshot of pxc-0 once it has
// applied what the cluster committed before, with the system users'
// passwords its data holds. One node's data is the restore point: a
// rollback starts the cluster from it, and the other nodes copy it.
func (e *Engine) CreateRestorePoint(ctx context.Context, target engine.Target, rp *v1alpha1.RestorePoint, p *engine.Progress) (engine.RestorePointResult, error) {
	pod := podName(target.Instance, 0)
	snapName := engine.RestorePointSnapshotName(rp, pod)
	k := e.kit()
	if !p.Done("snapshot") {
		snap, err := k.Object(ctx, volume.SnapshotGVK, target.Namespace, snapName)
		if err != nil {
			return engine.RestorePointResult{}, err
		}
		if snap == nil {
			plan := snapshotPlan{
				name:   snapName,
				node:   pod,
				labels: map[string]string{engine.ManagedByLabel: engine.ManagedBy, engine.RestorePointUIDLabel: string(rp.UID)},
			}
			if err := e.snapshot(ctx, target, &plan); err != nil {
				return engine.RestorePointResult{}, err
			}
		}
		if err := e.ownSnapshotUsers(ctx, target.Namespace, snapName); err != nil {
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

// Rollback swaps the restore point's snapshot in as pxc-0's volume, with
// the system users' passwords it holds, which the operator then changes to
// the instance's own; the other nodes get empty volumes and copy pxc-0's
// data (SST) when they join. pxc-0 has to be the one with the data: the
// operator starts the nodes in order, and a pxc-0 with an empty volume
// would start a new, empty cluster. The cluster needn't be ready: rolling
// back is often what fixes it.
func (e *Engine) Rollback(ctx context.Context, target engine.Target, rp *v1alpha1.RestorePoint, p *engine.Progress) error {
	first := podName(target.Instance, 0)
	var snapName string
	for _, snap := range rp.Status.Snapshots {
		if snap.Instance == first {
			snapName = snap.VolumeSnapshot
		}
	}
	if snapName == "" {
		return engine.Failed(engine.ReasonUnsupportedSource, "restore point %s has no snapshot of %s", rp.Name, first)
	}
	c, err := e.cluster(ctx, target)
	if err == errClusterNotFound {
		return engine.Failed(engine.ReasonNotReady, "PerconaXtraDBCluster %s not found", target.Instance)
	}
	if err != nil {
		return err
	}
	if !p.Done("checked") {
		// The operator makes the nodes' new volumes from the instance's own
		// snapshot, a branch's: they wouldn't be empty, or would never be
		// made once a reset deleted it.
		cr, err := e.pxc(ctx, target.Namespace, target.Instance)
		if err != nil {
			return err
		}
		if _, fromSnapshot, _ := unstructured.NestedMap(cr.Object, "spec", "pxc", "volumeSpec", "persistentVolumeClaim", "dataSource"); fromSnapshot && c.size > 1 {
			return engine.Failed(engine.ReasonUnsupported, "rolling back a branch of %d nodes isn't supported yet: scale %s to 1 node first", c.size, target.Instance)
		}
		if err := p.Finish(ctx, "checked"); err != nil {
			return err
		}
	}
	users, err := e.snapshotUsers(ctx, target.Namespace, snapName)
	if err != nil {
		return err
	}
	swaps := make([]volume.Swap, 0, c.size)
	for _, pod := range c.pods() {
		sw := volume.Swap{PVC: pvcName(pod)}
		if pod == first {
			sw.Snapshot = snapName
		}
		swaps = append(swaps, sw)
	}
	k := e.kit()
	if err := k.SwapVolumes(ctx, &paused{e: e, c: c, users: users}, swaps, p, "swap"); err != nil {
		return err
	}
	return k.CollectLeftovers(ctx)
}

// DeleteRestorePoint deletes the restore point's snapshot, and lets the
// storage delete the volumes it kept retained.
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
