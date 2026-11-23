package mariadb

import (
	"context"
	"fmt"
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

// BranchInstance is the Instance a branch named name makes, for the API to
// check the caller may create it.
func (e *Engine) BranchInstance(source *unstructured.Unstructured, name string) (*unstructured.Unstructured, error) {
	return BranchInstance(source, name, name)
}

// BranchInstance returns the Instance a Snapshot branch of source makes: a
// standalone node with the source's provider, version, engine configuration
// and storage (a clone can't be resized), started from the snapshot. Other
// components, backups and the data source are left out.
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
	// Galera only.
	unstructured.RemoveNestedField(params, "tls", "galeraSSTEnabled")
	if err := unstructured.SetNestedField(params, snapshot, "bootstrap", "volumeSnapshot", "name"); err != nil {
		return nil, err
	}
	eng["parameters"] = params

	branchSpec := map[string]any{
		"components": map[string]any{engineComponent: eng},
		"topology":   map[string]any{"type": "standalone"},
	}
	for _, field := range []string{"providerRef", "version"} {
		if v, ok := spec[field]; ok {
			branchSpec[field] = runtime.DeepCopyJSONValue(v)
		}
	}
	if _, ok := branchSpec["version"]; !ok {
		if v, ok, _ := unstructured.NestedString(source.Object, "status", "version"); ok && v != "" {
			branchSpec["version"] = v
		}
	}
	out := &unstructured.Unstructured{Object: map[string]any{"spec": branchSpec}}
	out.SetGroupVersionKind(engine.InstanceGVK)
	out.SetNamespace(source.GetNamespace())
	out.SetName(name)
	out.SetAnnotations(map[string]string{engine.SourceInstanceAnnotation: source.GetName()})
	return out, nil
}

// branchInstance is the Instance a branch makes, with the Branch's
// resources. A branch given less memory than its source gets an InnoDB
// buffer pool of half of it: the source's configuration may size the pool
// past the new limit.
func (e *Engine) branchInstance(source *unstructured.Unstructured, branch *v1alpha1.Branch, name, snapshot string) (*unstructured.Unstructured, error) {
	inst, err := BranchInstance(source, name, snapshot)
	if err != nil {
		return nil, err
	}
	res := branch.Spec.Resources
	if err := engine.SetResources(inst, res); err != nil {
		return nil, err
	}
	if res == nil {
		return inst, nil
	}
	memory, ok := res.Limits[corev1.ResourceMemory]
	if !ok {
		memory, ok = res.Requests[corev1.ResourceMemory]
	}
	if !ok || memory.IsZero() {
		return inst, nil
	}
	pool := max(memory.Value()/2/(1<<20), 128)
	configuration, _, _ := unstructured.NestedString(inst.Object, "spec", "components", engineComponent, "parameters", "configuration")
	configuration = strings.TrimRight(configuration, "\n") + fmt.Sprintf("\n[mariadb]\ninnodb_buffer_pool_size=%dM\n", pool)
	if err := unstructured.SetNestedField(inst.Object, strings.TrimLeft(configuration, "\n"), "spec", "components", engineComponent, "parameters", "configuration"); err != nil {
		return nil, err
	}
	return inst, nil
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
	inst, err = e.branchInstance(source, branch, name, snapName)
	if err != nil {
		return engine.Result{}, engine.Failed(engine.ReasonUnsupportedSource, "%v", err)
	}
	if snap == nil {
		plan := snapshotPlan{
			name:        snapName,
			labels:      engine.BranchLabels(branch.Name, uid),
			annotations: map[string]string{BootstrapInstanceAnnotation: name},
			placement:   branchPlacement(branch.Name, name, engine.EngineRequests(inst)),
			gtid:        branch.Status.TargetLSN,
			source:      branch.Status.SnapshotSource,
			beforeChange: func(ctx context.Context) error {
				return hooks.BeforeCreate(ctx)
			},
			record: func(ctx context.Context, gtid, source string) error {
				return hooks.Update(ctx, func(s *v1alpha1.BranchStatus) {
					s.TargetLSN = gtid
					s.SnapshotSource = source
				})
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
	if err := e.ownSnapshotRoot(ctx, branch.Namespace, snapName); err != nil {
		return engine.Result{}, err
	}
	if _, err := k.SnapshotReady(ctx, branch.Namespace, snapName); err != nil {
		return engine.Result{}, err
	}
	// The branch starts with the root password its data holds, which
	// provider-mariadb then replaces; it would otherwise copy the source's
	// current one, which may have changed since the snapshot.
	if err := e.branchRoot(ctx, branch, snapName); err != nil {
		return engine.Result{}, err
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
	// gtid and source were recorded by an earlier attempt.
	gtid   string
	source string
	// beforeChange runs before anything changes.
	beforeChange func(ctx context.Context) error
	// record persists the primary's GTID position at the first attempt and
	// the pod chosen to snapshot.
	record func(ctx context.Context, gtid, source string) error
	// placement, if any, is the pod a volume made from the snapshot will
	// run: the pod to snapshot is picked on a node with room for it.
	placement *placement
}

// snapshot takes a crash-consistent snapshot of the instance with every
// transaction the primary had committed at the first attempt: a replica's
// once it has applied them, a Galera node's once it has applied what the
// cluster committed, or the only node's. InnoDB recovers the snapshot as
// after a crash. The snapshot is created, not necessarily ready; the root
// password it holds is recorded with it.
func (e *Engine) snapshot(ctx context.Context, target engine.Target, plan *snapshotPlan) error {
	c, err := e.readyCluster(ctx, target)
	if err != nil {
		return err
	}
	source := plan.source
	if !slices.Contains(c.readyPods, source) {
		if source, err = e.pickSource(ctx, c, c.snapshotCandidates(), plan.placement); err != nil {
			return err
		}
	}
	if source == "" {
		return engine.Pending(engine.ReasonNotReady, "no ready node to snapshot")
	}
	class, err := e.kit().SnapshotClass(ctx, c.namespace, pvcName(source))
	if err != nil {
		return err
	}
	if plan.beforeChange != nil {
		if err := plan.beforeChange(ctx); err != nil {
			return err
		}
	}

	gtid := plan.gtid
	switch {
	case c.replication && source != c.primary:
		if gtid == "" {
			primary, err := e.dialPod(ctx, c.namespace, c.name, c.primary)
			if err != nil {
				return err
			}
			gtid, err = primary.value(ctx, "SELECT @@GLOBAL.gtid_binlog_pos")
			primary.close()
			if err != nil {
				return fmt.Errorf("read the primary's GTID position: %w", err)
			}
		}
		if err := e.recordPlan(ctx, plan, gtid, source); err != nil {
			return err
		}
		replica, err := e.dialPod(ctx, c.namespace, c.name, source)
		if err != nil {
			return err
		}
		defer replica.close()
		if gtid != "" {
			got, err := replica.value(ctx, "SELECT MASTER_GTID_WAIT(?, ?)", gtid, gtidWaitSeconds)
			if err != nil {
				return fmt.Errorf("wait for replica %s: %w", source, err)
			}
			if got != "0" {
				return engine.Pending(engine.ReasonInProgress, "waiting for replica %s to apply the primary's transactions up to %s", source, gtid)
			}
		}
	case c.galera:
		if err := e.recordPlan(ctx, plan, "", source); err != nil {
			return err
		}
		node, err := e.dialPod(ctx, c.namespace, c.name, source)
		if err != nil {
			return err
		}
		defer node.close()
		// A read with wsrep_sync_wait waits for the node to apply what the
		// cluster committed before it.
		if err := node.exec(ctx, "SET SESSION wsrep_sync_wait = 1"); err != nil {
			return fmt.Errorf("sync Galera node %s: %w", source, err)
		}
		if _, err := node.value(ctx, "SELECT 1"); err != nil {
			return fmt.Errorf("sync Galera node %s: %w", source, err)
		}
	default:
		if err := e.recordPlan(ctx, plan, "", source); err != nil {
			return err
		}
	}
	return e.takeSnapshot(ctx, c, source, class, plan.name, plan.labels, plan.annotations)
}

func (e *Engine) recordPlan(ctx context.Context, plan *snapshotPlan, gtid, source string) error {
	if gtid == plan.gtid && source == plan.source {
		return nil
	}
	if plan.record != nil {
		if err := plan.record(ctx, gtid, source); err != nil {
			return err
		}
	}
	plan.gtid, plan.source = gtid, source
	return nil
}

// takeSnapshot snapshots a pod's volume and records the root password the
// data holds, in a Secret the snapshot owns. The password is written
// before the snapshot is created, while the snapshot doesn't exist, so it's
// the one the snapshot's data holds, and a retry finds it.
func (e *Engine) takeSnapshot(ctx context.Context, c cluster, pod, class, name string, labels, annotations map[string]string) error {
	snap, err := e.kit().Object(ctx, volume.SnapshotGVK, c.namespace, name)
	if err != nil {
		return err
	}
	if snap == nil {
		password, err := e.secretValue(ctx, c.namespace, rootSecretName(c.name), rootPasswordKey)
		if err != nil {
			return err
		}
		if err := e.writeSnapshotRoot(ctx, c.namespace, name, password, labels); err != nil {
			return err
		}
		if err := e.kit().CreateSnapshot(ctx, c.namespace, name, pvcName(pod), class, labels, annotations); err != nil {
			return err
		}
	}
	return e.ownSnapshotRoot(ctx, c.namespace, name)
}

// writeSnapshotRoot writes the root password of a snapshot about to be
// taken, with the snapshot's labels.
func (e *Engine) writeSnapshotRoot(ctx context.Context, namespace, snapshot, password string, labels map[string]string) error {
	secretLabels := map[string]string{engine.ManagedByLabel: engine.ManagedBy}
	for k, v := range labels {
		secretLabels[k] = v
	}
	var secret corev1.Secret
	err := e.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: snapshotRootSecretName(snapshot)}, &secret)
	switch {
	case apierrors.IsNotFound(err):
		secret = corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: namespace,
				Name:      snapshotRootSecretName(snapshot),
				Labels:    secretLabels,
			},
			Data: map[string][]byte{rootPasswordKey: []byte(password)},
		}
		if err := e.writer.Create(ctx, &secret); err != nil && !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("record the root password of snapshot %s: %w", snapshot, err)
		}
		return nil
	case err != nil:
		return fmt.Errorf("get Secret %q: %w", snapshotRootSecretName(snapshot), err)
	case string(secret.Data[rootPasswordKey]) == password:
		return nil
	}
	secret.Data = map[string][]byte{rootPasswordKey: []byte(password)}
	if err := e.writer.Update(ctx, &secret); err != nil {
		return fmt.Errorf("record the root password of snapshot %s: %w", snapshot, err)
	}
	return nil
}

// ownSnapshotRoot makes the snapshot own its root password's Secret, so
// they're deleted together.
func (e *Engine) ownSnapshotRoot(ctx context.Context, namespace, snapshot string) error {
	snap, err := e.kit().Object(ctx, volume.SnapshotGVK, namespace, snapshot)
	if err != nil {
		return err
	}
	if snap == nil {
		return engine.Pending(engine.ReasonInProgress, "creating snapshot %s", snapshot)
	}
	var secret corev1.Secret
	if err := e.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: snapshotRootSecretName(snapshot)}, &secret); err != nil {
		if apierrors.IsNotFound(err) {
			return engine.Failed(engine.ReasonUnsupportedSource, "the root password of snapshot %s wasn't recorded", snapshot)
		}
		return fmt.Errorf("get Secret %q: %w", snapshotRootSecretName(snapshot), err)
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

// branchRoot creates the branch Instance's root password Secret with the
// snapshot's password, for provider-mariadb to replace.
func (e *Engine) branchRoot(ctx context.Context, branch *v1alpha1.Branch, snapshot string) error {
	name := rootSecretName(branch.Spec.InstanceName)
	var existing corev1.Secret
	err := e.reader.Get(ctx, client.ObjectKey{Namespace: branch.Namespace, Name: name}, &existing)
	if err == nil {
		if !engine.MadeFor(&existing, string(branch.UID)) {
			return engine.Failed(engine.ReasonInstanceExists, "Secret %s already exists", name)
		}
		return nil
	}
	if !apierrors.IsNotFound(err) {
		return fmt.Errorf("get Secret %q: %w", name, err)
	}
	password, err := e.snapshotRoot(ctx, branch.Namespace, snapshot)
	if err != nil {
		return err
	}
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:   branch.Namespace,
			Name:        name,
			Labels:      engine.BranchLabels(branch.Name, string(branch.UID)),
			Annotations: map[string]string{rotateRootAnnotation: "true"},
		},
		Data: map[string][]byte{rootPasswordKey: []byte(password)},
	}
	if err := e.writer.Create(ctx, secret); err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("create Secret %q: %w", name, err)
	}
	return nil
}

// snapshotRoot is the root password a snapshot's data holds.
func (e *Engine) snapshotRoot(ctx context.Context, namespace, snapshot string) (string, error) {
	password, err := e.secretValue(ctx, namespace, snapshotRootSecretName(snapshot), rootPasswordKey)
	if _, pending := engine.IsPending(err); pending {
		return "", engine.Failed(engine.ReasonUnsupportedSource, "the root password of snapshot %s wasn't recorded", snapshot)
	}
	return password, err
}

// waitForInstance waits for the branch Instance, then clears the
// replication settings a replica's snapshot carries: the branch mustn't
// replicate from the source.
func (e *Engine) waitForInstance(ctx context.Context, branch *v1alpha1.Branch, inst *unstructured.Unstructured) (engine.Result, error) {
	if err := engine.InstanceReady(inst); err != nil {
		return engine.Result{}, err
	}
	if err := e.detach(ctx, branch.Namespace, inst.GetName()); err != nil {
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

// detach clears a standalone instance's replication settings.
func (e *Engine) detach(ctx context.Context, namespace, inst string) error {
	s, err := e.dialPod(ctx, namespace, inst, podName(inst, 0))
	if err != nil {
		return err
	}
	defer s.close()
	if err := s.exec(ctx, "RESET SLAVE ALL"); err != nil {
		return engine.Pending(engine.ReasonNotReady, "clear the replication settings of %s: %v", inst, err)
	}
	return nil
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
	// Providers that keep an Instance's volumes keep the snapshot too. An
	// Instance of that name that isn't the branch's owns them.
	if inst == nil {
		if left, err := e.deleteVolumes(ctx, branch.Namespace, name); err != nil || left > 0 {
			if err != nil {
				return err
			}
			return engine.Pending(engine.ReasonInProgress, "deleting the branch volume")
		}
		if err := e.deleteBranchRoot(ctx, branch); err != nil {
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

// deleteBranchRoot deletes the root password Secret made for the branch.
func (e *Engine) deleteBranchRoot(ctx context.Context, branch *v1alpha1.Branch) error {
	var secret corev1.Secret
	err := e.reader.Get(ctx, client.ObjectKey{Namespace: branch.Namespace, Name: rootSecretName(branch.Spec.InstanceName)}, &secret)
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
	if err := e.reader.List(ctx, &pvcs, client.InNamespace(namespace),
		client.MatchingLabels{"app.kubernetes.io/instance": inst, "app.kubernetes.io/name": "mariadb"}); err != nil {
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

func (e *Engine) availability(ctx context.Context, target engine.Target) engine.MethodInfo {
	info := engine.MethodInfo{Method: v1alpha1.MethodSnapshot}
	c, err := e.cluster(ctx, target)
	if err != nil {
		info.Reason = err.Error()
		return info
	}
	source := c.snapshotSource()
	if source == "" {
		info.Reason = "no ready node to snapshot"
		return info
	}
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
		"standby":        fmt.Sprint(c.replication && source != c.primary),
		"galera":         fmt.Sprint(c.galera),
		"driver":         driver,
		"copyOnWrite":    fmt.Sprint(volume.CopyOnWriteDrivers[driver]),
	}
	return info
}
