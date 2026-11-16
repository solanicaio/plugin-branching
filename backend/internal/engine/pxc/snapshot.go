package pxc

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/solanicaio/plugin-branching/backend/api/v1alpha1"
	"github.com/solanicaio/plugin-branching/backend/internal/engine"
	"github.com/solanicaio/plugin-branching/backend/internal/engine/volume"
)

const (
	instancePhaseReady  = "Ready"
	instancePhaseFailed = "Failed"
)

// BranchInstance is the Instance a branch named name makes, for the API to
// check the caller may create it.
func (e *Engine) BranchInstance(source *unstructured.Unstructured, name string) (*unstructured.Unstructured, error) {
	return BranchInstance(source, name, name)
}

// BranchInstance returns the Instance a Snapshot branch of source makes: a
// one-node cluster with one proxy, the source's provider, version, topology,
// engine configuration and storage (a clone can't be resized), started from
// the snapshot. Backups, monitoring, the data source and the TLS
// certificates are left out; the TLS mode is kept.
func BranchInstance(source *unstructured.Unstructured, name, snapshot string) (*unstructured.Unstructured, error) {
	spec, _, _ := unstructured.NestedMap(source.Object, "spec")
	eng, ok, _ := unstructured.NestedMap(spec, "components", engineComponent)
	if !ok {
		return nil, fmt.Errorf("instance %q has no %s component", source.GetName(), engineComponent)
	}
	eng = runtime.DeepCopyJSON(eng)
	eng["replicas"] = int64(1)
	params, _, _ := unstructured.NestedMap(eng, "parameters")
	if params == nil {
		params = map[string]any{}
	}
	if err := unstructured.SetNestedField(params, snapshot, "bootstrap", "volumeSnapshot", "name"); err != nil {
		return nil, err
	}
	eng["parameters"] = params
	components := map[string]any{engineComponent: eng}
	if proxy, ok, _ := unstructured.NestedMap(spec, "components", proxyComponent); ok {
		proxy = runtime.DeepCopyJSON(proxy)
		proxy["replicas"] = int64(1)
		components[proxyComponent] = proxy
	}

	branchSpec := map[string]any{
		"components": components,
		"topology":   map[string]any{"type": "cluster"},
	}
	for _, field := range []string{"providerRef", "version", "topology"} {
		if v, ok := spec[field]; ok {
			branchSpec[field] = runtime.DeepCopyJSONValue(v)
		}
	}
	if _, ok := branchSpec["version"]; !ok {
		if v, ok, _ := unstructured.NestedString(source.Object, "status", "version"); ok && v != "" {
			branchSpec["version"] = v
		}
	}
	if mode, ok, _ := unstructured.NestedString(spec, "parameters", "tls", "mode"); ok && mode != "" {
		branchSpec["parameters"] = map[string]any{"tls": map[string]any{"mode": mode}}
	}
	out := &unstructured.Unstructured{Object: map[string]any{"spec": branchSpec}}
	out.SetGroupVersionKind(engine.InstanceGVK)
	out.SetNamespace(source.GetNamespace())
	out.SetName(name)
	out.SetAnnotations(map[string]string{engine.SourceInstanceAnnotation: source.GetName()})
	return out, nil
}

func (e *Engine) Create(ctx context.Context, target engine.Target, branch *v1alpha1.Branch, hooks engine.Hooks) (engine.Result, error) {
	name := branch.Spec.InstanceName
	uid := string(branch.UID)
	k := e.kit()
	inst, err := k.Object(ctx, engine.InstanceGVK, branch.Namespace, name)
	if err != nil {
		return engine.Result{}, err
	}
	if inst != nil {
		if !engine.MadeFor(inst, uid) {
			return engine.Result{}, engine.Failed(engine.ReasonInstanceExists, "instance %q already exists", name)
		}
		return e.waitForInstance(ctx, branch, inst)
	}

	source, err := k.Object(ctx, engine.InstanceGVK, branch.Namespace, target.Instance)
	if err != nil {
		return engine.Result{}, err
	}
	if source == nil {
		return engine.Result{}, engine.Pending(engine.ReasonNotReady, "instance %q not found", target.Instance)
	}
	snapName := engine.SnapshotName(branch)
	snap, err := k.Object(ctx, volume.SnapshotGVK, branch.Namespace, snapName)
	if err != nil {
		return engine.Result{}, err
	}
	if snap != nil && !engine.MadeFor(snap, uid) {
		return engine.Result{}, engine.Failed(engine.ReasonInstanceExists, "volume snapshot %q already exists", snapName)
	}
	if snap == nil {
		plan := snapshotPlan{
			name:        snapName,
			labels:      engine.BranchLabels(branch.Name, uid),
			annotations: map[string]string{BootstrapInstanceAnnotation: name},
			source:      branch.Status.SnapshotSource,
			beforeChange: func(ctx context.Context) error {
				return hooks.BeforeCreate(ctx)
			},
			record: func(ctx context.Context, source string) error {
				return hooks.Update(ctx, func(s *v1alpha1.BranchStatus) { s.SnapshotSource = source })
			},
		}
		if err := e.snapshot(ctx, target, &plan); err != nil {
			return engine.Result{}, err
		}
		if err := hooks.Update(ctx, func(s *v1alpha1.BranchStatus) { s.VolumeSnapshot = snapName }); err != nil {
			return engine.Result{}, err
		}
		return engine.Result{}, engine.Pending(engine.ReasonInProgress, "taking the snapshot")
	}
	if err := e.ownSnapshotUsers(ctx, branch.Namespace, snapName); err != nil {
		return engine.Result{}, err
	}
	if _, err := k.SnapshotReady(ctx, branch.Namespace, snapName); err != nil {
		return engine.Result{}, err
	}
	// The branch starts with the passwords its data holds, which the
	// operator then changes to new ones; provider-percona-xtradb-cluster
	// would otherwise copy the source's current ones, which may have changed
	// since the snapshot.
	if err := e.branchUsers(ctx, branch, snapName); err != nil {
		return engine.Result{}, err
	}

	inst, err = BranchInstance(source, name, snapName)
	if err != nil {
		return engine.Result{}, engine.Failed(engine.ReasonUnsupportedSource, "%v", err)
	}
	// No owner reference: the finalizer deletes the Instance, then the
	// snapshot, and not at all with deletionPolicy Retain.
	inst.SetLabels(engine.BranchLabels(branch.Name, uid))
	if err := e.writer.Create(ctx, inst); err != nil && !apierrors.IsAlreadyExists(err) {
		if apierrors.IsInvalid(err) || apierrors.IsForbidden(err) {
			return engine.Result{}, engine.Failed(engine.ReasonUnsupportedSource, "create the branch instance: %v", err)
		}
		return engine.Result{}, fmt.Errorf("create the branch instance: %w", err)
	}
	if err := hooks.Update(ctx, func(s *v1alpha1.BranchStatus) { s.Instance = name }); err != nil {
		return engine.Result{}, err
	}
	return engine.Result{}, engine.Pending(engine.ReasonInProgress, "starting the branch instance")
}

// snapshotPlan is a snapshot of an instance to take.
type snapshotPlan struct {
	name        string
	labels      map[string]string
	annotations map[string]string
	// source was recorded by an earlier attempt.
	source string
	// node, if set, is the only node to snapshot.
	node string
	// beforeChange runs before anything changes.
	beforeChange func(ctx context.Context) error
	// record persists the pod chosen to snapshot.
	record func(ctx context.Context, source string) error
}

// snapshot takes a crash-consistent snapshot of a Synced node once it has
// applied what the cluster committed before: a read with wsrep_sync_wait
// waits for it. InnoDB recovers the snapshot as after a crash, and the
// operator's full-crash recovery bootstraps the one-node cluster from it.
// The snapshot is created, not necessarily ready; the system users'
// passwords it holds are recorded with it.
func (e *Engine) snapshot(ctx context.Context, target engine.Target, plan *snapshotPlan) error {
	c, err := e.readyCluster(ctx, target)
	if err != nil {
		return err
	}
	candidates := c.candidates()
	switch {
	case plan.node != "":
		if !slices.Contains(candidates, plan.node) {
			return engine.Pending(engine.ReasonNotReady, "node %s isn't ready", plan.node)
		}
		candidates = []string{plan.node}
	case slices.Contains(candidates, plan.source):
		candidates = append([]string{plan.source}, slices.DeleteFunc(candidates, func(p string) bool { return p == plan.source })...)
	}
	source, node, err := e.syncedNode(ctx, c, candidates)
	if err != nil {
		return err
	}
	defer node.close()
	class, err := e.kit().SnapshotClass(ctx, c.namespace, pvcName(source))
	if err != nil {
		return err
	}
	if plan.beforeChange != nil {
		if err := plan.beforeChange(ctx); err != nil {
			return err
		}
	}
	if source != plan.source {
		if plan.record != nil {
			if err := plan.record(ctx, source); err != nil {
				return err
			}
		}
		plan.source = source
	}
	if err := node.exec(ctx, "SET SESSION wsrep_sync_wait = 1"); err != nil {
		return fmt.Errorf("sync Galera node %s: %w", source, err)
	}
	if _, err := node.value(ctx, "SELECT 1"); err != nil {
		return fmt.Errorf("sync Galera node %s: %w", source, err)
	}
	return e.takeSnapshot(ctx, c, source, class, plan.name, plan.labels, plan.annotations)
}

// syncedNode returns the first candidate that is Synced, connected.
func (e *Engine) syncedNode(ctx context.Context, c cluster, candidates []string) (string, session, error) {
	var why []string
	for _, pod := range candidates {
		s, err := e.dialPod(ctx, c.namespace, c.name, pod)
		if err != nil {
			if _, failed := engine.IsFailed(err); failed {
				return "", nil, err
			}
			why = append(why, err.Error())
			continue
		}
		state, err := nodeState(ctx, s)
		if err == nil && state == synced {
			return pod, s, nil
		}
		s.close()
		if err != nil {
			why = append(why, fmt.Sprintf("%s: %v", pod, err))
		} else {
			why = append(why, fmt.Sprintf("%s is %s", pod, state))
		}
	}
	if len(candidates) == 0 {
		return "", nil, engine.Pending(engine.ReasonNotReady, "no ready node to snapshot")
	}
	return "", nil, engine.Pending(engine.ReasonNotReady, "no Synced node to snapshot: %s", strings.Join(why, "; "))
}

// takeSnapshot snapshots a pod's volume and records the system users'
// passwords the data holds, in a Secret the snapshot owns. They're written
// before the snapshot is created, while the snapshot doesn't exist, so
// they're the ones the snapshot's data holds, and a retry finds them.
func (e *Engine) takeSnapshot(ctx context.Context, c cluster, pod, class, name string, labels, annotations map[string]string) error {
	snap, err := e.kit().Object(ctx, volume.SnapshotGVK, c.namespace, name)
	if err != nil {
		return err
	}
	if snap == nil {
		users, err := e.secretData(ctx, c.namespace, internalSecretName(c.name))
		if err != nil {
			return err
		}
		if err := e.writeSnapshotUsers(ctx, c.namespace, name, users, labels); err != nil {
			return err
		}
		if err := e.kit().CreateSnapshot(ctx, c.namespace, name, pvcName(pod), class, labels, annotations); err != nil {
			return err
		}
	}
	return e.ownSnapshotUsers(ctx, c.namespace, name)
}

// writeSnapshotUsers writes the passwords of a snapshot about to be taken,
// with the snapshot's labels.
func (e *Engine) writeSnapshotUsers(ctx context.Context, namespace, snapshot string, users map[string][]byte, labels map[string]string) error {
	name := snapshotUsersSecretName(snapshot)
	secretLabels := map[string]string{engine.ManagedByLabel: engine.ManagedBy}
	maps.Copy(secretLabels, labels)
	var secret corev1.Secret
	err := e.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &secret)
	switch {
	case apierrors.IsNotFound(err):
		secret = corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name, Labels: secretLabels},
			Data:       maps.Clone(users),
		}
		if err := e.writer.Create(ctx, &secret); err != nil && !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("record the passwords of snapshot %s: %w", snapshot, err)
		}
		return nil
	case err != nil:
		return fmt.Errorf("get Secret %q: %w", name, err)
	case maps.EqualFunc(secret.Data, users, bytes.Equal):
		return nil
	}
	secret.Data = maps.Clone(users)
	if err := e.writer.Update(ctx, &secret); err != nil {
		return fmt.Errorf("record the passwords of snapshot %s: %w", snapshot, err)
	}
	return nil
}

// ownSnapshotUsers makes the snapshot own its passwords' Secret, so they're
// deleted together.
func (e *Engine) ownSnapshotUsers(ctx context.Context, namespace, snapshot string) error {
	snap, err := e.kit().Object(ctx, volume.SnapshotGVK, namespace, snapshot)
	if err != nil {
		return err
	}
	if snap == nil {
		return engine.Pending(engine.ReasonInProgress, "creating snapshot %s", snapshot)
	}
	name := snapshotUsersSecretName(snapshot)
	var secret corev1.Secret
	if err := e.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &secret); err != nil {
		if apierrors.IsNotFound(err) {
			return engine.Failed(engine.ReasonUnsupportedSource, "the passwords of snapshot %s weren't recorded", snapshot)
		}
		return fmt.Errorf("get Secret %q: %w", name, err)
	}
	for _, ref := range secret.OwnerReferences {
		if ref.UID == snap.GetUID() {
			return nil
		}
	}
	patch := client.MergeFrom(secret.DeepCopy())
	secret.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: volume.SnapshotGVK.GroupVersion().String(),
		Kind:       volume.SnapshotGVK.Kind,
		Name:       snap.GetName(),
		UID:        snap.GetUID(),
	}}
	if err := e.writer.Patch(ctx, &secret, patch); err != nil {
		return fmt.Errorf("attach Secret %q to its snapshot: %w", secret.Name, err)
	}
	return nil
}

// snapshotUsers are the system users' passwords a snapshot's data holds.
func (e *Engine) snapshotUsers(ctx context.Context, namespace, snapshot string) (map[string][]byte, error) {
	users, err := e.secretData(ctx, namespace, snapshotUsersSecretName(snapshot))
	if _, pending := engine.IsPending(err); pending {
		return nil, engine.Failed(engine.ReasonUnsupportedSource, "the passwords of snapshot %s weren't recorded", snapshot)
	}
	return users, err
}

// branchUsers creates the operator's internal Secret of the branch with the
// passwords the snapshot's data holds, unless it exists: the operator logs
// in with them, and changes them to the ones it generates for the branch.
func (e *Engine) branchUsers(ctx context.Context, branch *v1alpha1.Branch, snapshot string) error {
	name := internalSecretName(branch.Spec.InstanceName)
	var existing corev1.Secret
	err := e.reader.Get(ctx, client.ObjectKey{Namespace: branch.Namespace, Name: name}, &existing)
	if err == nil {
		return nil
	}
	if !apierrors.IsNotFound(err) {
		return fmt.Errorf("get Secret %q: %w", name, err)
	}
	users, err := e.snapshotUsers(ctx, branch.Namespace, snapshot)
	if err != nil {
		return err
	}
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: branch.Namespace,
			Name:      name,
			Labels:    engine.BranchLabels(branch.Name, string(branch.UID)),
		},
		Data: maps.Clone(users),
	}
	if err := e.writer.Create(ctx, secret); err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("create Secret %q: %w", name, err)
	}
	return nil
}

// rotated tells whether the operator has changed an instance's system
// users' passwords to the instance's own. The operator changes proxyadmin
// only on clusters with ProxySQL.
func (e *Engine) rotated(ctx context.Context, namespace, inst string) error {
	want, err := e.secretData(ctx, namespace, usersSecretName(inst))
	if err != nil {
		return err
	}
	have, err := e.secretData(ctx, namespace, internalSecretName(inst))
	if err != nil {
		return err
	}
	cr, err := e.pxc(ctx, namespace, inst)
	if err != nil {
		return err
	}
	proxySQL := false
	if cr != nil {
		proxySQL, _, _ = unstructured.NestedBool(cr.Object, "spec", "proxysql", "enabled")
	}
	for _, user := range systemUsers {
		if user == proxyAdminUser && !proxySQL {
			continue
		}
		if v, ok := want[user]; ok && !bytes.Equal(have[user], v) {
			return engine.Pending(engine.ReasonInProgress, "changing the system users' passwords of %s", inst)
		}
	}
	return nil
}

// waitForInstance waits for the branch Instance, with its own passwords.
func (e *Engine) waitForInstance(ctx context.Context, branch *v1alpha1.Branch, inst *unstructured.Unstructured) (engine.Result, error) {
	if err := instanceReady(inst); err != nil {
		return engine.Result{}, err
	}
	if err := e.rotated(ctx, branch.Namespace, inst.GetName()); err != nil {
		return engine.Result{}, err
	}
	result := engine.Result{
		Instance:       inst.GetName(),
		VolumeSnapshot: engine.SnapshotName(branch),
		SnapshotSource: branch.Status.SnapshotSource,
		CreatedAt:      e.now(),
	}
	if at, err := e.kit().SnapshotReady(ctx, branch.Namespace, engine.SnapshotName(branch)); err == nil {
		result.CreatedAt = at
	}
	if start := branch.Status.CreateStartedAt; start != nil {
		result.Duration = e.now().Sub(start.Time)
	}
	return result, nil
}

func instanceReady(inst *unstructured.Unstructured) error {
	phase, _, _ := unstructured.NestedString(inst.Object, "status", "phase")
	switch phase {
	case instancePhaseReady:
		return nil
	case instancePhaseFailed:
		message, _, _ := unstructured.NestedString(inst.Object, "status", "message")
		return engine.Failed(engine.ReasonNotReady, "instance %s failed: %s", inst.GetName(), message)
	default:
		if phase == "" {
			phase = "pending"
		}
		return engine.Pending(engine.ReasonInProgress, "instance %s is %s", inst.GetName(), strings.ToLower(phase))
	}
}

func (e *Engine) Observe(ctx context.Context, _ engine.Target, branch *v1alpha1.Branch) error {
	inst, err := e.kit().Object(ctx, engine.InstanceGVK, branch.Namespace, branch.Spec.InstanceName)
	if err != nil {
		return err
	}
	if inst == nil || !engine.MadeFor(inst, string(branch.UID)) {
		return engine.Failed(engine.ReasonInstanceMissing, "branch instance %q no longer exists", branch.Spec.InstanceName)
	}
	return nil
}

// Delete deletes the branch Instance, its volume, then its snapshots:
// storage that clones snapshots can't drop a snapshot that a volume was
// cloned from.
func (e *Engine) Delete(ctx context.Context, _ engine.Target, branch *v1alpha1.Branch) error {
	k := e.kit()
	name := branch.Spec.InstanceName
	inst, err := k.Object(ctx, engine.InstanceGVK, branch.Namespace, name)
	if err != nil {
		return err
	}
	if inst != nil && engine.MadeFor(inst, string(branch.UID)) {
		if inst.GetDeletionTimestamp() == nil {
			if err := e.writer.Delete(ctx, inst); client.IgnoreNotFound(err) != nil {
				return fmt.Errorf("delete the branch instance: %w", err)
			}
		}
		return engine.Pending(engine.ReasonInProgress, "deleting the branch instance")
	}
	// The operator deletes the volumes with the cluster
	// (percona.com/delete-pxc-pvc); whatever is left of a deleted branch
	// goes. An Instance of that name that isn't the branch's owns them.
	if inst == nil {
		if left, err := e.deleteVolumes(ctx, branch.Namespace, name); err != nil || left > 0 {
			if err != nil {
				return err
			}
			return engine.Pending(engine.ReasonInProgress, "deleting the branch volume")
		}
		if err := e.deleteBranchUsers(ctx, branch); err != nil {
			return err
		}
	}
	left, err := k.CountSnapshots(ctx, branch.Namespace, engine.BranchUIDLabel, string(branch.UID))
	if err != nil {
		return err
	}
	if left > 0 {
		if err := k.DeleteSnapshots(ctx, branch.Namespace, engine.BranchUIDLabel, string(branch.UID)); err != nil {
			return err
		}
		return engine.Pending(engine.ReasonInProgress, "deleting the snapshots")
	}
	return k.CollectAfterDeleting(ctx, branch.Namespace, branch.Status.VolumeSnapshot)
}

// deleteBranchUsers deletes the internal Secret made for the branch, if the
// operator left it.
func (e *Engine) deleteBranchUsers(ctx context.Context, branch *v1alpha1.Branch) error {
	var secret corev1.Secret
	err := e.reader.Get(ctx, client.ObjectKey{Namespace: branch.Namespace, Name: internalSecretName(branch.Spec.InstanceName)}, &secret)
	if err != nil || !engine.MadeFor(&secret, string(branch.UID)) {
		return client.IgnoreNotFound(err)
	}
	if err := e.writer.Delete(ctx, &secret); client.IgnoreNotFound(err) != nil {
		return fmt.Errorf("delete Secret %q: %w", secret.Name, err)
	}
	return nil
}

// deleteVolumes deletes the data PVCs of a deleted branch Instance.
func (e *Engine) deleteVolumes(ctx context.Context, namespace, inst string) (int, error) {
	var pvcs corev1.PersistentVolumeClaimList
	if err := e.reader.List(ctx, &pvcs, client.InNamespace(namespace), pxcLabels(inst)); err != nil {
		return 0, fmt.Errorf("list PVCs: %w", err)
	}
	for i := range pvcs.Items {
		if pvcs.Items[i].DeletionTimestamp == nil {
			if err := e.writer.Delete(ctx, &pvcs.Items[i]); client.IgnoreNotFound(err) != nil {
				return 0, fmt.Errorf("delete PVC %s: %w", pvcs.Items[i].Name, err)
			}
		}
	}
	return len(pvcs.Items), nil
}

func (e *Engine) Info(ctx context.Context, target engine.Target) (engine.InstanceInfo, error) {
	return engine.InstanceInfo{Methods: []engine.MethodInfo{e.availability(ctx, target)}}, nil
}

// availability tells which node a branch would likely snapshot; whether
// it's Synced is checked when branching.
func (e *Engine) availability(ctx context.Context, target engine.Target) engine.MethodInfo {
	info := engine.MethodInfo{Method: v1alpha1.MethodSnapshot}
	c, err := e.cluster(ctx, target)
	if err != nil {
		info.Reason = err.Error()
		return info
	}
	candidates := c.candidates()
	if len(candidates) == 0 {
		info.Reason = "no ready node to snapshot"
		return info
	}
	source := candidates[0]
	driver, class, err := e.kit().SnapshotDriver(ctx, c.namespace, pvcName(source))
	if err != nil {
		info.Reason = err.Error()
		return info
	}
	if class == "" {
		info.Reason = fmt.Sprintf("the instance's storage (%s) can't take volume snapshots", driver)
		return info
	}
	info.Supported = true
	info.Details = map[string]string{
		"snapshotSource": source,
		"standby":        "false",
		"galera":         "true",
		"driver":         driver,
		"copyOnWrite":    fmt.Sprint(volume.CopyOnWriteDrivers[driver]),
	}
	return info
}
