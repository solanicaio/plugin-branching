package cnpg

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/solanicaio/plugin-branching/backend/api/v1alpha1"
	"github.com/solanicaio/plugin-branching/backend/internal/engine"
)

var (
	VolumeSnapshotGVK      = schema.GroupVersionKind{Group: "snapshot.storage.k8s.io", Version: "v1", Kind: "VolumeSnapshot"}
	VolumeSnapshotClassGVK = schema.GroupVersionKind{Group: "snapshot.storage.k8s.io", Version: "v1", Kind: "VolumeSnapshotClass"}
)

const (
	defaultSnapshotClassAnnotation = "snapshot.storage.kubernetes.io/is-default-class"
	instancePhaseReady             = "Ready"
	instancePhaseFailed            = "Failed"
)

// BootstrapInstanceAnnotation is provider-cloudnative-pg's authorization for
// a VolumeSnapshot to start the Instance it names: Everest users can't set it.
const BootstrapInstanceAnnotation = "provider-cloudnative-pg.openeverest.io/bootstrap-instance"

// SnapshotName names a branch's VolumeSnapshot after its Instance and a hash
// of the Branch's UID, which users of the Everest API can't see: they can't
// guess it to start an Instance of their own from it.
func SnapshotName(branch *v1alpha1.Branch) string {
	sum := sha256.Sum256([]byte(branch.UID))
	return branch.Spec.InstanceName + "-" + hex.EncodeToString(sum[:])[:8]
}

// copyOnWriteDrivers clone a snapshot into a volume without copying it.
var copyOnWriteDrivers = map[string]bool{"zfs.csi.openebs.io": true}

// SnapshotEngine makes Snapshot branches: a single-node Instance started
// from a VolumeSnapshot of the source's volume, a standby's when there is
// one, taken after a checkpoint.
type SnapshotEngine struct {
	*Engine
}

var _ engine.Engine = (*SnapshotEngine)(nil)

// NewSnapshot returns the engine.
func NewSnapshot(reader client.Reader, writer client.Writer) *SnapshotEngine {
	return &SnapshotEngine{Engine: New(reader, writer)}
}

// BranchInstance is the Instance a branch named name makes, for the API to
// check the caller may create it. The snapshot's name isn't known before the
// Branch exists; the Instance's name stands in for it.
func (e *SnapshotEngine) BranchInstance(source *unstructured.Unstructured, name string) (*unstructured.Unstructured, error) {
	return BranchInstance(source, name, name)
}

func (e *SnapshotEngine) Create(ctx context.Context, target engine.Target, branch *v1alpha1.Branch, hooks engine.Hooks) (engine.Result, error) {
	name := branch.Spec.InstanceName
	uid := string(branch.UID)
	inst, err := e.object(ctx, InstanceGVK, branch.Namespace, name)
	if err != nil {
		return engine.Result{}, err
	}
	if inst != nil {
		if !madeFor(inst, uid) {
			return engine.Result{}, engine.Failed(engine.ReasonInstanceExists, "instance %q already exists", name)
		}
		return e.waitForInstance(ctx, branch, inst)
	}

	source, err := e.object(ctx, InstanceGVK, branch.Namespace, target.Instance)
	if err != nil {
		return engine.Result{}, err
	}
	if source == nil {
		return engine.Result{}, engine.Pending(engine.ReasonNotReady, "instance %q not found", target.Instance)
	}
	snapName := SnapshotName(branch)
	snap, err := e.object(ctx, VolumeSnapshotGVK, branch.Namespace, snapName)
	if err != nil {
		return engine.Result{}, err
	}
	if snap != nil && !madeFor(snap, uid) {
		return engine.Result{}, engine.Failed(engine.ReasonInstanceExists, "volume snapshot %q already exists", snapName)
	}
	if snap == nil {
		return engine.Result{}, e.snapshot(ctx, target, branch, hooks)
	}

	if ready, _, _ := unstructured.NestedBool(snap.Object, "status", "readyToUse"); !ready {
		if message, _, _ := unstructured.NestedString(snap.Object, "status", "error", "message"); message != "" {
			return engine.Result{}, engine.Pending(engine.ReasonInProgress, "snapshot: %s", message)
		}
		return engine.Result{}, engine.Pending(engine.ReasonInProgress, "taking the snapshot")
	}

	inst, err = BranchInstance(source, name, snapName)
	if err != nil {
		return engine.Result{}, engine.Failed(engine.ReasonUnsupportedSource, "%v", err)
	}
	// No owner reference: the finalizer deletes the Instance, then the
	// snapshot, and not at all with deletionPolicy Retain.
	inst.SetLabels(branchLabels(branch.Name, uid))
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

// snapshot checkpoints the instance to snapshot, once a standby has
// replayed what the primary had when the branch was requested, and takes the
// snapshot.
func (e *SnapshotEngine) snapshot(ctx context.Context, target engine.Target, branch *v1alpha1.Branch, hooks engine.Hooks) error {
	plan := sourceSnapshot{
		name:        SnapshotName(branch),
		labels:      branchLabels(branch.Name, string(branch.UID)),
		annotations: map[string]string{BootstrapInstanceAnnotation: branch.Spec.InstanceName},
		lsn:         branch.Status.TargetLSN,
		source:      branch.Status.SnapshotSource,
		beforeChange: func(ctx context.Context) error {
			return hooks.BeforeCreate(ctx)
		},
		record: func(ctx context.Context, lsn, source string) error {
			return hooks.Update(ctx, func(s *v1alpha1.BranchStatus) {
				s.TargetLSN = lsn
				s.SnapshotSource = source
			})
		},
	}
	if err := e.snapshotSource(ctx, target, &plan); err != nil {
		return err
	}
	if err := hooks.Update(ctx, func(s *v1alpha1.BranchStatus) { s.VolumeSnapshot = plan.name }); err != nil {
		return err
	}
	return engine.Pending(engine.ReasonInProgress, "taking the snapshot")
}

// sourceSnapshot is a snapshot of an instance taken for a branch.
type sourceSnapshot struct {
	name        string
	labels      map[string]string
	annotations map[string]string
	// lsn and source were recorded by an earlier attempt.
	lsn    string
	source string
	// beforeChange runs before anything changes.
	beforeChange func(ctx context.Context) error
	// record persists the primary's WAL position at the first attempt and
	// the instance chosen to snapshot.
	record func(ctx context.Context, lsn, source string) error
}

// snapshotSource takes a crash-consistent snapshot of the instance with
// everything the primary had committed at the first attempt: it snapshots a
// healthy standby once it has replayed up to there, or the primary, right
// after a checkpoint so that starting from the snapshot replays little WAL.
// The snapshot is created, not necessarily ready.
func (e *SnapshotEngine) snapshotSource(ctx context.Context, target engine.Target, plan *sourceSnapshot) error {
	c, err := e.readyCluster(ctx, target)
	if err != nil {
		return err
	}
	if c.walStorage {
		return engine.Failed(engine.ReasonUnsupportedSource, "the instance keeps WAL on a separate volume: one snapshot can't capture it consistently")
	}
	source := plan.source
	if !slices.Contains(c.healthy, source) {
		source = pickSnapshotSource(c)
	}
	if source == "" {
		return engine.Pending(engine.ReasonNotReady, "no healthy instance to snapshot")
	}
	class, err := e.snapshotClass(ctx, c.namespace, source)
	if err != nil {
		return err
	}
	if plan.beforeChange != nil {
		if err := plan.beforeChange(ctx); err != nil {
			return err
		}
	}
	primary, err := e.checkpointer(ctx, c)
	if err != nil {
		return err
	}
	defer primary.close(ctx)

	lsn := plan.lsn
	if lsn == "" {
		if lsn, err = primary.currentLSN(ctx); err != nil {
			return err
		}
	}
	if lsn != plan.lsn || source != plan.source {
		if err := plan.record(ctx, lsn, source); err != nil {
			return err
		}
		plan.lsn, plan.source = lsn, source
	}

	checkpointed := primary
	if source != c.primary {
		standby, err := e.dialInstance(ctx, c, source)
		if err != nil {
			return err
		}
		defer standby.close(ctx)
		caughtUp, err := standby.replayedTo(ctx, lsn)
		if err != nil {
			return err
		}
		if !caughtUp {
			return engine.Pending(engine.ReasonInProgress, "waiting for standby %s to replay the source up to %s", source, lsn)
		}
		checkpointed = standby
	}
	// What an instance started from the snapshot replays is the WAL since
	// the last checkpoint.
	if err := checkpointed.checkpoint(ctx); err != nil {
		return err
	}
	return e.createSnapshot(ctx, c.namespace, plan.name, source, class, plan.labels, plan.annotations)
}

// checkpointer connects to the primary as the branching role, once it can
// checkpoint.
func (e *SnapshotEngine) checkpointer(ctx context.Context, c cluster) (session, error) {
	role, err := e.declareRole(ctx, c)
	if err != nil {
		return nil, err
	}
	primary, err := e.dialBranching(ctx, c)
	if err != nil {
		return nil, err
	}
	if roles, err := primary.existingRoles(ctx, []string{checkpointRole}); err != nil {
		primary.close(ctx)
		return nil, err
	} else if len(roles) == 0 {
		primary.close(ctx)
		return nil, engine.Failed(engine.ReasonUnsupportedVersion, "the Snapshot method needs PostgreSQL 15 or later to checkpoint without a superuser")
	}
	if err := e.syncMemberships(ctx, primary, role, ""); err != nil {
		primary.close(ctx)
		return nil, err
	}
	if ok, message := roleApplied(role); !ok {
		primary.close(ctx)
		return nil, engine.Pending(engine.ReasonRoleNotApplied, "%s", message)
	}
	return primary, nil
}

// createSnapshot creates a VolumeSnapshot of a PVC.
func (e *Engine) createSnapshot(ctx context.Context, namespace, name, pvc, class string, labels, annotations map[string]string) error {
	snap := &unstructured.Unstructured{Object: map[string]any{
		"spec": map[string]any{
			"volumeSnapshotClassName": class,
			"source":                  map[string]any{"persistentVolumeClaimName": pvc},
		},
	}}
	snap.SetGroupVersionKind(VolumeSnapshotGVK)
	snap.SetNamespace(namespace)
	snap.SetName(name)
	snap.SetLabels(labels)
	snap.SetAnnotations(annotations)
	if err := e.writer.Create(ctx, snap); err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("create volume snapshot %q: %w", name, err)
	}
	return nil
}

// snapshotReady returns the snapshot's creation time once it's ready to use,
// or a pending error.
func (e *Engine) snapshotReady(ctx context.Context, namespace, name string) (time.Time, error) {
	snap := &unstructured.Unstructured{}
	snap.SetGroupVersionKind(VolumeSnapshotGVK)
	if err := e.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, snap); err != nil {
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
		t = e.now()
	}
	return t, nil
}

func (e *SnapshotEngine) waitForInstance(ctx context.Context, branch *v1alpha1.Branch, inst *unstructured.Unstructured) (engine.Result, error) {
	phase, _, _ := unstructured.NestedString(inst.Object, "status", "phase")
	switch phase {
	case instancePhaseReady:
	case instancePhaseFailed:
		message, _, _ := unstructured.NestedString(inst.Object, "status", "message")
		return engine.Result{}, engine.Failed(engine.ReasonNotReady, "the branch instance failed: %s", message)
	default:
		if phase == "" {
			phase = "pending"
		}
		return engine.Result{}, engine.Pending(engine.ReasonInProgress, "the branch instance is %s", phase)
	}
	result := engine.Result{
		Instance:       inst.GetName(),
		VolumeSnapshot: SnapshotName(branch),
		SnapshotSource: branch.Status.SnapshotSource,
		CreatedAt:      e.now(),
	}
	snap, err := e.object(ctx, VolumeSnapshotGVK, branch.Namespace, SnapshotName(branch))
	if err != nil {
		return engine.Result{}, err
	}
	// The branch point is when the snapshot was taken.
	if snap != nil {
		if at, ok, _ := unstructured.NestedString(snap.Object, "status", "creationTime"); ok {
			if t, err := time.Parse(time.RFC3339, at); err == nil {
				result.CreatedAt = t
			}
		}
	}
	if start := branch.Status.CreateStartedAt; start != nil {
		result.Duration = e.now().Sub(start.Time)
	}
	return result, nil
}

func (e *SnapshotEngine) Observe(ctx context.Context, _ engine.Target, branch *v1alpha1.Branch) error {
	inst, err := e.object(ctx, InstanceGVK, branch.Namespace, branch.Spec.InstanceName)
	if err != nil {
		return err
	}
	if inst == nil || !madeFor(inst, string(branch.UID)) {
		return engine.Failed(engine.ReasonInstanceMissing, "branch instance %q no longer exists", branch.Spec.InstanceName)
	}
	return nil
}

// Delete deletes the branch Instance, then its snapshots: storage that
// clones snapshots can't drop a snapshot that a volume was cloned from.
func (e *SnapshotEngine) Delete(ctx context.Context, _ engine.Target, branch *v1alpha1.Branch) error {
	inst, err := e.object(ctx, InstanceGVK, branch.Namespace, branch.Spec.InstanceName)
	if err != nil {
		return err
	}
	if inst != nil && madeFor(inst, string(branch.UID)) {
		if inst.GetDeletionTimestamp() == nil {
			if err := e.writer.Delete(ctx, inst); client.IgnoreNotFound(err) != nil {
				return fmt.Errorf("delete the branch instance: %w", err)
			}
		}
		return engine.Pending(engine.ReasonInProgress, "deleting the branch instance")
	}
	left, err := e.countSnapshots(ctx, branch.Namespace, BranchUIDLabel, string(branch.UID))
	if err != nil || left == 0 {
		return err
	}
	if err := e.deleteSnapshots(ctx, branch.Namespace, BranchUIDLabel, string(branch.UID)); err != nil {
		return err
	}
	return engine.Pending(engine.ReasonInProgress, "deleting the snapshots")
}

func (e *SnapshotEngine) Info(ctx context.Context, target engine.Target) (engine.InstanceInfo, error) {
	return engine.InstanceInfo{Methods: []engine.MethodInfo{e.availability(ctx, target)}}, nil
}

func (e *SnapshotEngine) availability(ctx context.Context, target engine.Target) engine.MethodInfo {
	info := engine.MethodInfo{Method: v1alpha1.MethodSnapshot}
	c, err := e.cluster(ctx, target)
	if err != nil {
		info.Reason = err.Error()
		return info
	}
	if c.walStorage {
		info.Reason = "the instance keeps WAL on a separate volume"
		return info
	}
	if c.majorVersion > 0 && c.majorVersion < 15 {
		info.Reason = "the Snapshot method needs PostgreSQL 15 or later"
		return info
	}
	source := pickSnapshotSource(c)
	if source == "" {
		info.Reason = "no healthy instance to snapshot"
		return info
	}
	driver, class, err := e.snapshotDriver(ctx, c.namespace, source)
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
		"standby":        fmt.Sprint(source != c.primary),
		"driver":         driver,
		"copyOnWrite":    fmt.Sprint(copyOnWriteDrivers[driver]),
	}
	return info
}

// pickSnapshotSource picks the instance to snapshot: the first healthy standby,
// or the primary.
func pickSnapshotSource(c cluster) string {
	if standbys := c.standbys(); len(standbys) > 0 {
		return standbys[0]
	}
	if c.primary != "" && slices.Contains(c.healthy, c.primary) {
		return c.primary
	}
	return ""
}

// snapshotClass returns the VolumeSnapshotClass for the PVC's storage.
func (e *SnapshotEngine) snapshotClass(ctx context.Context, namespace, pvc string) (string, error) {
	driver, class, err := e.snapshotDriver(ctx, namespace, pvc)
	if err != nil {
		return "", err
	}
	if class == "" {
		return "", engine.Failed(engine.ReasonUnsupportedSource, "the instance's storage (%s) can't take volume snapshots: it has no VolumeSnapshotClass", driver)
	}
	return class, nil
}

// snapshotDriver returns the CSI driver of the PVC's storage class and the
// VolumeSnapshotClass of that driver, the default one if several.
func (e *SnapshotEngine) snapshotDriver(ctx context.Context, namespace, pvcName string) (string, string, error) {
	var pvc corev1.PersistentVolumeClaim
	if err := e.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: pvcName}, &pvc); err != nil {
		return "", "", fmt.Errorf("get PVC %q: %w", pvcName, err)
	}
	if pvc.Spec.StorageClassName == nil || *pvc.Spec.StorageClassName == "" {
		return "", "", fmt.Errorf("PVC %q has no storage class", pvcName)
	}
	var sc storagev1.StorageClass
	if err := e.reader.Get(ctx, client.ObjectKey{Name: *pvc.Spec.StorageClassName}, &sc); err != nil {
		return "", "", fmt.Errorf("get storage class %q: %w", *pvc.Spec.StorageClassName, err)
	}
	classes := &unstructured.UnstructuredList{}
	classes.SetGroupVersionKind(VolumeSnapshotClassGVK.GroupVersion().WithKind("VolumeSnapshotClassList"))
	if err := e.reader.List(ctx, classes); err != nil {
		if apierrors.IsNotFound(err) || isNoMatch(err) {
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

// dialInstance connects to one instance of the cluster, by its pod's IP.
func (e *SnapshotEngine) dialInstance(ctx context.Context, c cluster, name string) (session, error) {
	var pod corev1.Pod
	if err := e.reader.Get(ctx, client.ObjectKey{Namespace: c.namespace, Name: name}, &pod); err != nil {
		return nil, fmt.Errorf("get pod %q: %w", name, err)
	}
	if pod.Status.PodIP == "" {
		return nil, engine.Pending(engine.ReasonNotReady, "instance %s has no IP yet", name)
	}
	password, err := e.roleCredentials(ctx, c)
	if err != nil {
		return nil, err
	}
	c.addr = pod.Status.PodIP
	s, err := e.dial(ctx, c, maintenanceDatabase, roleName, password)
	if err != nil {
		return nil, engine.Pending(engine.ReasonNotReady, "%v", err)
	}
	return s, nil
}

// object returns the object, or nil if it doesn't exist.
func (e *SnapshotEngine) object(ctx context.Context, gvk schema.GroupVersionKind, namespace, name string) (*unstructured.Unstructured, error) {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(gvk)
	err := e.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, obj)
	if apierrors.IsNotFound(err) || isNoMatch(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get %s %q: %w", gvk.Kind, name, err)
	}
	return obj, nil
}
