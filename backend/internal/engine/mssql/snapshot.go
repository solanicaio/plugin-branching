package mssql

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

const (
	instancePhaseReady  = "Ready"
	instancePhaseFailed = "Failed"
	// branchEdition is free for development and testing, whatever the
	// source's edition: it has every Enterprise feature.
	branchEdition = "Developer"
)

// BranchInstance is the Instance a branch named name makes, for the API to
// check the caller may create it.
func (e *Engine) BranchInstance(source *unstructured.Unstructured, name string) (*unstructured.Unstructured, error) {
	return BranchInstance(source, name, name)
}

// BranchInstance returns the Instance a Snapshot branch of source makes: a
// standalone SQL Server with the source's provider, version, image, engine
// configuration and storage (a clone can't be resized), in the Developer
// edition, started from the snapshot. Availability Group settings, backups
// and the data source are left out.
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
	if _, separate := params["volumes"]; separate {
		return nil, fmt.Errorf("instance %q keeps data and log on separate volumes, which can't be branched", source.GetName())
	}
	// A branch of a branch starts from its own snapshot.
	delete(params, "bootstrap")
	params["edition"] = branchEdition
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
			lsns:        branch.Status.TargetLSN,
			source:      branch.Status.SnapshotSource,
			beforeChange: func(ctx context.Context) error {
				return hooks.BeforeCreate(ctx)
			},
			record: func(ctx context.Context, lsns, source string) error {
				return hooks.Update(ctx, func(s *v1alpha1.BranchStatus) {
					s.TargetLSN = lsns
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
	if err := e.ownSnapshotSA(ctx, branch.Namespace, snapName); err != nil {
		return engine.Result{}, err
	}
	if _, err := k.SnapshotReady(ctx, branch.Namespace, snapName); err != nil {
		return engine.Result{}, err
	}
	// The branch starts with the SA password its data holds, which the
	// operator then replaces; provider-mssql would otherwise copy the
	// source's current one, which may have changed since the snapshot.
	if err := e.branchSA(ctx, branch, snapName); err != nil {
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
	// lsns and source were recorded by an earlier attempt.
	lsns   string
	source string
	// beforeChange runs before anything changes.
	beforeChange func(ctx context.Context) error
	// record persists the primary's hardened LSNs at the first attempt and
	// the pod chosen to snapshot.
	record func(ctx context.Context, lsns, source string) error
}

// agLSNsQuery returns the local replica's last hardened LSN of each database
// of the Availability Group.
const agLSNsQuery = `
	SELECT DB_NAME(drs.database_id), CONVERT(varchar(30), drs.last_hardened_lsn)
	FROM sys.dm_hadr_database_replica_states drs
	JOIN sys.availability_groups ag ON ag.group_id = drs.group_id
	WHERE drs.is_local = 1 AND ag.name = @p1`

// checkpointQuery checkpoints every online, writable database, so that a
// copy of the volume has little log to redo when it starts.
const checkpointQuery = `
	DECLARE @name sysname, @sql nvarchar(max);
	DECLARE dbs CURSOR LOCAL FAST_FORWARD FOR
		SELECT name FROM sys.databases
		WHERE state_desc = 'ONLINE' AND is_read_only = 0 AND database_id <> 2
		  AND DATABASEPROPERTYEX(name, 'Updateability') = 'READ_WRITE';
	OPEN dbs;
	FETCH NEXT FROM dbs INTO @name;
	WHILE @@FETCH_STATUS = 0
	BEGIN
		SET @sql = N'USE ' + QUOTENAME(@name) + N'; CHECKPOINT;';
		EXEC sys.sp_executesql @sql;
		FETCH NEXT FROM dbs INTO @name;
	END
	CLOSE dbs;
	DEALLOCATE dbs;`

// snapshot takes a crash-consistent snapshot of the instance with every
// transaction committed when it was first asked: an Availability Group
// secondary's once it has hardened the log the primary had then, otherwise
// the instance's, after a checkpoint. SQL Server recovers the snapshot as
// after a crash. The snapshot is created, not necessarily ready; the SA
// password it holds is recorded with it.
func (e *Engine) snapshot(ctx context.Context, target engine.Target, plan *snapshotPlan) error {
	s, err := e.readyServer(ctx, target)
	if err != nil {
		return err
	}
	if why := s.unsupported(); why != "" {
		return engine.Failed(engine.ReasonUnsupportedSource, "%s", why)
	}
	source := plan.source
	if source == "" || !slices.Contains(s.readyPods, source) {
		source = s.snapshotSource()
	}
	if source == "" {
		return engine.Pending(engine.ReasonNotReady, "no ready SQL Server to snapshot")
	}
	class, err := e.kit().SnapshotClass(ctx, s.namespace, pvcName(source))
	if err != nil {
		return err
	}
	if plan.beforeChange != nil {
		if err := plan.beforeChange(ctx); err != nil {
			return err
		}
	}

	if s.ag && source != s.primary {
		if err := e.catchUp(ctx, s, source, plan); err != nil {
			return err
		}
	} else {
		if err := e.recordPlan(ctx, plan, "", source); err != nil {
			return err
		}
		conn, err := e.dialPod(ctx, s, source)
		if err != nil {
			return err
		}
		err = conn.exec(ctx, checkpointQuery)
		conn.close()
		if err != nil {
			return engine.Pending(engine.ReasonNotReady, "checkpoint %s: %v", source, err)
		}
	}
	return e.takeSnapshot(ctx, s, source, class, plan.name, plan.labels, plan.annotations)
}

// catchUp waits for an Availability Group secondary to harden the log the
// primary had hardened at the first attempt, recorded in the plan. A
// secondary's redo may lag; SQL Server redoes the hardened log when the copy
// starts.
func (e *Engine) catchUp(ctx context.Context, s server, secondary string, plan *snapshotPlan) error {
	lsns := plan.lsns
	if lsns == "" {
		primary, err := e.dialPod(ctx, s, s.primary)
		if err != nil {
			return err
		}
		got, err := primary.pairs(ctx, agLSNsQuery, s.agName)
		primary.close()
		if err != nil {
			return engine.Pending(engine.ReasonNotReady, "read the primary's hardened LSNs: %v", err)
		}
		lsns = encodeLSNs(got)
	}
	if err := e.recordPlan(ctx, plan, lsns, secondary); err != nil {
		return err
	}
	conn, err := e.dialPod(ctx, s, secondary)
	if err != nil {
		return err
	}
	defer conn.close()
	have, err := conn.pairs(ctx, agLSNsQuery, s.agName)
	if err != nil {
		return engine.Pending(engine.ReasonNotReady, "read the hardened LSNs of %s: %v", secondary, err)
	}
	if ok, db := lsnsCover(have, decodeLSNs(lsns)); !ok {
		return engine.Pending(engine.ReasonInProgress, "waiting for secondary %s to harden the primary's log of %s", secondary, db)
	}
	return nil
}

func (e *Engine) recordPlan(ctx context.Context, plan *snapshotPlan, lsns, source string) error {
	if lsns == plan.lsns && source == plan.source {
		return nil
	}
	if plan.record != nil {
		if err := plan.record(ctx, lsns, source); err != nil {
			return err
		}
	}
	plan.lsns, plan.source = lsns, source
	return nil
}

// takeSnapshot snapshots a pod's volume and records the SA password the
// data holds, in a Secret the snapshot owns. The password is written before
// the snapshot is created, while the snapshot doesn't exist, so it's the one
// the snapshot's data holds, and a retry finds it.
func (e *Engine) takeSnapshot(ctx context.Context, s server, pod, class, name string, labels, annotations map[string]string) error {
	snap, err := e.kit().Object(ctx, volume.SnapshotGVK, s.namespace, name)
	if err != nil {
		return err
	}
	if snap == nil {
		password, err := e.saPassword(ctx, s.namespace, s.name)
		if err != nil {
			return err
		}
		if err := e.writeSnapshotSA(ctx, s.namespace, name, password, labels); err != nil {
			return err
		}
		if err := e.kit().CreateSnapshot(ctx, s.namespace, name, pvcName(pod), class, labels, annotations); err != nil {
			return err
		}
	}
	return e.ownSnapshotSA(ctx, s.namespace, name)
}

// writeSnapshotSA writes the SA password of a snapshot about to be taken,
// with the snapshot's labels.
func (e *Engine) writeSnapshotSA(ctx context.Context, namespace, snapshot, password string, labels map[string]string) error {
	secretLabels := map[string]string{engine.ManagedByLabel: engine.ManagedBy}
	for k, v := range labels {
		secretLabels[k] = v
	}
	var secret corev1.Secret
	err := e.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: snapshotSASecretName(snapshot)}, &secret)
	switch {
	case apierrors.IsNotFound(err):
		secret = corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: namespace,
				Name:      snapshotSASecretName(snapshot),
				Labels:    secretLabels,
			},
			Data: map[string][]byte{saPasswordKey: []byte(password)},
		}
		if err := e.writer.Create(ctx, &secret); err != nil && !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("record the SA password of snapshot %s: %w", snapshot, err)
		}
		return nil
	case err != nil:
		return fmt.Errorf("get Secret %q: %w", snapshotSASecretName(snapshot), err)
	case string(secret.Data[saPasswordKey]) == password:
		return nil
	}
	secret.Data = map[string][]byte{saPasswordKey: []byte(password)}
	if err := e.writer.Update(ctx, &secret); err != nil {
		return fmt.Errorf("record the SA password of snapshot %s: %w", snapshot, err)
	}
	return nil
}

// ownSnapshotSA makes the snapshot own its SA password's Secret, so they're
// deleted together.
func (e *Engine) ownSnapshotSA(ctx context.Context, namespace, snapshot string) error {
	snap, err := e.kit().Object(ctx, volume.SnapshotGVK, namespace, snapshot)
	if err != nil {
		return err
	}
	if snap == nil {
		return engine.Pending(engine.ReasonInProgress, "creating snapshot %s", snapshot)
	}
	var secret corev1.Secret
	if err := e.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: snapshotSASecretName(snapshot)}, &secret); err != nil {
		if apierrors.IsNotFound(err) {
			return engine.Failed(engine.ReasonUnsupportedSource, "the SA password of snapshot %s wasn't recorded", snapshot)
		}
		return fmt.Errorf("get Secret %q: %w", snapshotSASecretName(snapshot), err)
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

// snapshotSA is the SA password a snapshot's data holds.
func (e *Engine) snapshotSA(ctx context.Context, namespace, snapshot string) (string, error) {
	password, err := e.secretValue(ctx, namespace, snapshotSASecretName(snapshot), saPasswordKey)
	if _, pending := engine.IsPending(err); pending {
		return "", engine.Failed(engine.ReasonUnsupportedSource, "the SA password of snapshot %s wasn't recorded", snapshot)
	}
	return password, err
}

// branchSA creates the Secret provider-mssql starts the branch with: the SA
// password its snapshot holds.
func (e *Engine) branchSA(ctx context.Context, branch *v1alpha1.Branch, snapshot string) error {
	name := bootstrapSecretName(branch.Spec.InstanceName)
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
	password, err := e.snapshotSA(ctx, branch.Namespace, snapshot)
	if err != nil {
		return err
	}
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: branch.Namespace,
			Name:      name,
			Labels:    engine.BranchLabels(branch.Name, string(branch.UID)),
		},
		Data: map[string][]byte{saPasswordKey: []byte(password)},
	}
	if err := e.writer.Create(ctx, secret); err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("create Secret %q: %w", name, err)
	}
	return nil
}

// waitForInstance waits for the branch Instance: it's Ready once the
// operator has cleaned up the copy and SQL Server runs with the branch's
// own SA password.
func (e *Engine) waitForInstance(ctx context.Context, branch *v1alpha1.Branch, inst *unstructured.Unstructured) (engine.Result, error) {
	if err := instanceReady(inst); err != nil {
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
		message, _, _ := unstructured.NestedString(inst.Object, "status", "message")
		if phase == "" {
			phase = "pending"
		}
		if message != "" {
			return engine.Pending(engine.ReasonInProgress, "instance %s is %s: %s", inst.GetName(), strings.ToLower(phase), message)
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
	// The operator keeps an instance's volumes, which keep the snapshot. An
	// Instance of that name that isn't the branch's owns them.
	if inst == nil {
		if left, err := e.deleteVolumes(ctx, branch.Namespace, name); err != nil || left > 0 {
			if err != nil {
				return err
			}
			return engine.Pending(engine.ReasonInProgress, "deleting the branch volume")
		}
		if err := e.deleteBranchSA(ctx, branch); err != nil {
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

// deleteBranchSA deletes the bootstrap SA password Secret made for the branch,
// if the Instance didn't take it along.
func (e *Engine) deleteBranchSA(ctx context.Context, branch *v1alpha1.Branch) error {
	var secret corev1.Secret
	err := e.reader.Get(ctx, client.ObjectKey{Namespace: branch.Namespace, Name: bootstrapSecretName(branch.Spec.InstanceName)}, &secret)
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
		client.MatchingLabels{"app.kubernetes.io/instance": inst, "app.kubernetes.io/name": appName}); err != nil {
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
	s, err := e.server(ctx, target)
	if err != nil {
		info.Reason = err.Error()
		return info
	}
	if why := s.unsupported(); why != "" {
		info.Reason = why
		return info
	}
	source := s.snapshotSource()
	if source == "" {
		info.Reason = "no ready SQL Server to snapshot"
		return info
	}
	driver, class, err := e.kit().SnapshotDriver(ctx, s.namespace, pvcName(source))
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
		"snapshotSource":    source,
		"standby":           fmt.Sprint(s.ag && source != s.primary),
		"availabilityGroup": fmt.Sprint(s.ag),
		"driver":            driver,
		"copyOnWrite":       fmt.Sprint(volume.CopyOnWriteDrivers[driver]),
	}
	return info
}
