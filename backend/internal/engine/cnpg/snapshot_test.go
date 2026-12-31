package cnpg

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/solanicaio/plugin-branching/backend/api/v1alpha1"
	"github.com/solanicaio/plugin-branching/backend/internal/engine"
)

const (
	zfsDriver   = "zfs.csi.openebs.io"
	zfsClass    = "openebs-zfspv"
	standbyName = instance + "-2"
	standbyIP   = "10.0.0.2"
	branchInst  = "orders-feature-x"
)

func sourceInstance() *unstructured.Unstructured {
	obj := &unstructured.Unstructured{Object: map[string]any{
		"spec": map[string]any{
			"providerRef": map[string]any{"name": ProviderName},
			"version":     "18.6",
			"topology":    map[string]any{"type": "replicaSet"},
			"backup":      map[string]any{"storages": []any{}},
			"components": map[string]any{
				"engine": map[string]any{
					"type":      "postgresql",
					"replicas":  int64(3),
					"resources": map[string]any{"requests": map[string]any{"cpu": "1"}},
					"storage":   map[string]any{"size": "20Gi", "storageClass": zfsClass},
					"parameters": map[string]any{
						"bootstrap":  map[string]any{"initdb": map[string]any{"database": "app", "owner": "app"}},
						"postgresql": map[string]any{"parameters": map[string]any{"file_copy_method": "clone"}, "synchronous": map[string]any{"method": "any", "number": int64(1)}},
					},
				},
				"proxy": map[string]any{"type": "pgbouncer", "replicas": int64(1)},
			},
		},
	}}
	obj.SetGroupVersionKind(InstanceGVK)
	obj.SetNamespace(ns)
	obj.SetName(instance)
	return obj
}

// snapshotCluster is a ready cluster with a primary and a standby.
func snapshotCluster(walStorage bool) *unstructured.Unstructured {
	obj := clusterObj(2, true)
	_ = unstructured.SetNestedField(obj.Object, instance+"-1", "status", "currentPrimary")
	_ = unstructured.SetNestedStringSlice(obj.Object, []string{instance + "-1", standbyName}, "status", "instancesStatus", "healthy")
	if walStorage {
		_ = unstructured.SetNestedField(obj.Object, map[string]any{"size": "1Gi"}, "spec", "walStorage")
	}
	return obj
}

func storageObjects(withSnapshotClass bool) []client.Object {
	objs := []client.Object{
		&storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: zfsClass}, Provisioner: zfsDriver},
		&corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: standbyName},
			Spec: corev1.PersistentVolumeClaimSpec{
				StorageClassName: ptr.To(zfsClass),
				Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("20Gi")}},
			},
		},
		&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: standbyName}, Status: corev1.PodStatus{PodIP: standbyIP}},
	}
	if withSnapshotClass {
		vsc := &unstructured.Unstructured{Object: map[string]any{"driver": zfsDriver, "deletionPolicy": "Delete"}}
		vsc.SetGroupVersionKind(VolumeSnapshotClassGVK)
		vsc.SetName(zfsClass)
		objs = append(objs, vsc)
	}
	return objs
}

type snapshotHarness struct {
	engine   *SnapshotEngine
	client   client.Client
	primary  *fakeSession
	standby  *fakeSession
	branch   *v1alpha1.Branch
	hooks    engine.Hooks
	hookRuns int
}

func newSnapshotHarness(t *testing.T, objs ...client.Object) *snapshotHarness {
	t.Helper()
	scheme := newScheme(t)
	for _, gvk := range []schema.GroupVersionKind{InstanceGVK, VolumeSnapshotGVK, VolumeSnapshotClassGVK, VolumeSnapshotContentGVK} {
		scheme.AddKnownTypeWithName(gvk, &unstructured.Unstructured{})
		scheme.AddKnownTypeWithName(gvk.GroupVersion().WithKind(gvk.Kind+"List"), &unstructured.UnstructuredList{})
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
	h := &snapshotHarness{client: c, primary: newFakeSession(), standby: newFakeSession()}
	h.primary.lsn = "0/5000000"
	clock := time.Date(2026, 11, 10, 12, 0, 0, 0, time.UTC)
	h.engine = &SnapshotEngine{Engine: &Engine{
		reader: c,
		writer: c,
		dial: func(_ context.Context, cl cluster, _, user, _ string) (session, error) {
			if user != roleName {
				t.Errorf("dialed as %s", user)
			}
			if cl.addr == standbyIP {
				return h.standby, nil
			}
			return h.primary, nil
		},
		now: func() time.Time {
			clock = clock.Add(time.Second)
			return clock
		},
		sleep: func(time.Duration) {},
	}}
	h.branch = &v1alpha1.Branch{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "feature-x", UID: "branch-uid"},
		Spec: v1alpha1.BranchSpec{
			InstanceRef:  v1alpha1.InstanceReference{Name: instance},
			Method:       v1alpha1.MethodSnapshot,
			InstanceName: branchInst,
		},
	}
	h.hooks = engine.Hooks{
		BeforeCreate: func(context.Context) error {
			if h.branch.Status.CreateStartedAt == nil {
				h.branch.Status.CreateStartedAt = &metav1.Time{Time: clock}
			}
			return nil
		},
		Update: func(_ context.Context, mutate func(*v1alpha1.BranchStatus)) error {
			h.hookRuns++
			mutate(&h.branch.Status)
			return nil
		},
	}
	return h
}

func readySnapshotHarness(t *testing.T, extra ...client.Object) *snapshotHarness {
	objs := append([]client.Object{snapshotCluster(false), sourceInstance(), roleSecret(), appliedRole(checkpointRole, signalRole), appliedDatabase()}, storageObjects(true)...)
	return newSnapshotHarness(t, append(objs, extra...)...)
}

func (h *snapshotHarness) create(t *testing.T) (engine.Result, error) {
	t.Helper()
	return h.engine.Create(context.Background(), engine.Target{Namespace: ns, Instance: instance}, h.branch, h.hooks)
}

func (h *snapshotHarness) get(t *testing.T, gvk schema.GroupVersionKind, name string) *unstructured.Unstructured {
	t.Helper()
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(gvk)
	if err := h.client.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: name}, obj); err != nil {
		return nil
	}
	return obj
}

func (h *snapshotHarness) patch(t *testing.T, obj *unstructured.Unstructured, value any, fields ...string) {
	t.Helper()
	if err := unstructured.SetNestedField(obj.Object, value, fields...); err != nil {
		t.Fatal(err)
	}
	if err := h.client.Update(context.Background(), obj); err != nil {
		t.Fatal(err)
	}
}

func TestSnapshotCreate(t *testing.T) {
	h := readySnapshotHarness(t)
	h.standby.replayed = "0/4000000"

	// The standby hasn't replayed what the primary had at the request yet.
	_, err := h.create(t)
	wantPending(t, err, engine.ReasonInProgress)
	if h.branch.Status.TargetLSN != "0/5000000" || h.branch.Status.SnapshotSource != standbyName || h.branch.Status.CreateStartedAt == nil {
		t.Fatalf("status %+v", h.branch.Status)
	}
	if h.standby.checkpoints != 0 || h.get(t, VolumeSnapshotGVK, SnapshotName(h.branch)) != nil {
		t.Fatal("snapshotted a standby that wasn't caught up")
	}

	// Caught up, though the primary moved on: checkpoint and snapshot the standby.
	h.standby.replayed = "0/5000000"
	h.primary.lsn = "0/9000000"
	_, err = h.create(t)
	wantPending(t, err, engine.ReasonInProgress)
	if h.branch.Status.TargetLSN != "0/5000000" {
		t.Errorf("target LSN moved to %s", h.branch.Status.TargetLSN)
	}
	if h.standby.checkpoints != 1 || h.primary.checkpoints != 0 {
		t.Errorf("checkpoints: standby %d primary %d", h.standby.checkpoints, h.primary.checkpoints)
	}
	snap := h.get(t, VolumeSnapshotGVK, SnapshotName(h.branch))
	if snap == nil {
		t.Fatal("no snapshot")
	}
	pvc, _, _ := unstructured.NestedString(snap.Object, "spec", "source", "persistentVolumeClaimName")
	class, _, _ := unstructured.NestedString(snap.Object, "spec", "volumeSnapshotClassName")
	if pvc != standbyName || class != zfsClass || !madeFor(snap, "branch-uid") || h.branch.Status.VolumeSnapshot != SnapshotName(h.branch) {
		t.Errorf("snapshot %v", snap.Object)
	}
	// Authorized for the branch instance only, under a name others can't guess,
	// with the key both provider releases read until GA.
	if snap.GetAnnotations()[BootstrapInstanceAnnotation] != branchInst || snap.GetAnnotations()[LegacyBootstrapInstanceAnnotation] != branchInst ||
		snap.GetName() == branchInst || len(snap.GetOwnerReferences()) != 0 {
		t.Errorf("snapshot metadata %v", snap.Object["metadata"])
	}

	// The snapshot isn't ready yet.
	_, err = h.create(t)
	wantPending(t, err, engine.ReasonInProgress)
	if h.get(t, InstanceGVK, branchInst) != nil {
		t.Fatal("created the instance before the snapshot was ready")
	}

	// Ready: the branch instance is created from it.
	h.patch(t, snap, true, "status", "readyToUse")
	h.patch(t, snap, "2026-11-10T12:00:05Z", "status", "creationTime")
	_, err = h.create(t)
	wantPending(t, err, engine.ReasonInProgress)
	inst := h.get(t, InstanceGVK, branchInst)
	if inst == nil {
		t.Fatal("no branch instance")
	}
	snapshotName, _, _ := unstructured.NestedString(inst.Object, "spec", "components", "engine", "parameters", "bootstrap", "volumeSnapshot", "name")
	if snapshotName != SnapshotName(h.branch) || !madeFor(inst, "branch-uid") || len(inst.GetOwnerReferences()) != 0 || h.branch.Status.Instance != branchInst {
		t.Errorf("instance %v", inst.Object)
	}

	// Ready once the instance is.
	_, err = h.create(t)
	wantPending(t, err, engine.ReasonInProgress)
	h.patch(t, inst, []any{map[string]any{"type": "Ready", "status": "True"}}, "status", "conditions")
	res, err := h.create(t)
	if err != nil {
		t.Fatal(err)
	}
	if res.Instance != branchInst || res.VolumeSnapshot != SnapshotName(h.branch) || res.SnapshotSource != standbyName {
		t.Errorf("result %+v", res)
	}
	if !res.CreatedAt.Equal(time.Date(2026, 11, 10, 12, 0, 5, 0, time.UTC)) || res.Duration <= 0 {
		t.Errorf("created at %v duration %v", res.CreatedAt, res.Duration)
	}
}

func TestSnapshotCreateWithoutStandby(t *testing.T) {
	cl := snapshotCluster(false)
	_ = unstructured.SetNestedStringSlice(cl.Object, []string{instance + "-1"}, "status", "instancesStatus", "healthy")
	objs := append([]client.Object{cl, sourceInstance(), roleSecret(), appliedRole(checkpointRole, signalRole), appliedDatabase()}, storageObjects(true)...)
	objs = append(objs, &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: instance + "-1"},
		Spec:       corev1.PersistentVolumeClaimSpec{StorageClassName: ptr.To(zfsClass)},
	})
	h := newSnapshotHarness(t, objs...)
	_, err := h.create(t)
	wantPending(t, err, engine.ReasonInProgress)
	if h.primary.checkpoints != 1 || h.branch.Status.SnapshotSource != instance+"-1" {
		t.Errorf("checkpoints %d, source %s", h.primary.checkpoints, h.branch.Status.SnapshotSource)
	}
}

func TestSnapshotCreateRejects(t *testing.T) {
	foreign := func(gvk schema.GroupVersionKind) client.Object {
		obj := &unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{}}}
		obj.SetGroupVersionKind(gvk)
		obj.SetNamespace(ns)
		obj.SetName(branchInst)
		if gvk == VolumeSnapshotGVK {
			obj.SetName(SnapshotName(&v1alpha1.Branch{ObjectMeta: metav1.ObjectMeta{UID: "branch-uid"}, Spec: v1alpha1.BranchSpec{InstanceName: branchInst}}))
		}
		return obj
	}
	tests := map[string]struct {
		objs   []client.Object
		reason string
	}{
		"WAL on its own volume": {
			objs:   append([]client.Object{snapshotCluster(true), sourceInstance(), roleSecret(), appliedRole(signalRole), appliedDatabase()}, storageObjects(true)...),
			reason: engine.ReasonUnsupportedSource,
		},
		"storage without snapshots": {
			objs:   append([]client.Object{snapshotCluster(false), sourceInstance(), roleSecret(), appliedRole(signalRole), appliedDatabase()}, storageObjects(false)...),
			reason: engine.ReasonUnsupportedSource,
		},
		"instance name taken": {
			objs:   append([]client.Object{snapshotCluster(false), sourceInstance(), foreign(InstanceGVK)}, storageObjects(true)...),
			reason: engine.ReasonInstanceExists,
		},
		"snapshot name taken": {
			objs:   append([]client.Object{snapshotCluster(false), sourceInstance(), foreign(VolumeSnapshotGVK)}, storageObjects(true)...),
			reason: engine.ReasonInstanceExists,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := newSnapshotHarness(t, tt.objs...)
			_, err := h.create(t)
			wantFailed(t, err, tt.reason)
			if h.standby.checkpoints+h.primary.checkpoints != 0 {
				t.Error("checkpointed")
			}
		})
	}
}

func TestSnapshotCreateNeedsPostgreSQL15(t *testing.T) {
	h := readySnapshotHarness(t)
	delete(h.primary.roles, checkpointRole)
	_, err := h.create(t)
	wantFailed(t, err, engine.ReasonUnsupportedVersion)
	if h.get(t, VolumeSnapshotGVK, SnapshotName(h.branch)) != nil {
		t.Error("took a snapshot")
	}

	cl := snapshotCluster(false)
	_ = unstructured.SetNestedField(cl.Object, "ghcr.io/cloudnative-pg/postgresql:14.23-standard-trixie", "status", "image")
	h = newSnapshotHarness(t, append([]client.Object{cl}, storageObjects(true)...)...)
	info, _ := h.engine.Info(context.Background(), engine.Target{Namespace: ns, Instance: instance})
	if info.Methods[0].Supported {
		t.Errorf("PostgreSQL 14 supported: %+v", info.Methods[0])
	}
}

func TestSnapshotDelete(t *testing.T) {
	h := readySnapshotHarness(t)
	h.standby.replayed = "0/5000000"
	if _, err := h.create(t); err == nil {
		t.Fatal("want in progress")
	}
	snap := h.get(t, VolumeSnapshotGVK, SnapshotName(h.branch))
	h.patch(t, snap, true, "status", "readyToUse")
	if _, err := h.create(t); err == nil {
		t.Fatal("want in progress")
	}
	target := engine.Target{Namespace: ns, Instance: instance}

	// The instance goes first: the snapshot is the origin of its volume.
	wantPending(t, h.engine.Delete(context.Background(), target, h.branch), engine.ReasonInProgress)
	if h.get(t, InstanceGVK, branchInst) != nil || h.get(t, VolumeSnapshotGVK, SnapshotName(h.branch)) == nil {
		t.Fatal("deleted out of order")
	}
	wantPending(t, h.engine.Delete(context.Background(), target, h.branch), engine.ReasonInProgress)
	if h.get(t, VolumeSnapshotGVK, SnapshotName(h.branch)) != nil {
		t.Fatal("snapshot left")
	}
	if err := h.engine.Delete(context.Background(), target, h.branch); err != nil {
		t.Fatal(err)
	}
	if h.get(t, InstanceGVK, instance) == nil {
		t.Fatal("deleted the source instance")
	}
}

func TestSnapshotDeleteKeepsForeignObjects(t *testing.T) {
	inst := sourceInstance()
	inst.SetName(branchInst)
	h := newSnapshotHarness(t, inst)
	if err := h.engine.Delete(context.Background(), engine.Target{Namespace: ns, Instance: instance}, h.branch); err != nil {
		t.Fatal(err)
	}
	if h.get(t, InstanceGVK, branchInst) == nil {
		t.Fatal("deleted an instance the branch didn't make")
	}
}

func TestSnapshotObserve(t *testing.T) {
	h := newSnapshotHarness(t)
	wantFailed(t, h.engine.Observe(context.Background(), engine.Target{}, h.branch), engine.ReasonInstanceMissing)
}

func TestSnapshotInfo(t *testing.T) {
	h := readySnapshotHarness(t)
	info, err := h.engine.Info(context.Background(), engine.Target{Namespace: ns, Instance: instance})
	if err != nil {
		t.Fatal(err)
	}
	m := info.Methods[0]
	if !m.Supported || m.Details["snapshotSource"] != standbyName || m.Details["copyOnWrite"] != "true" {
		t.Errorf("method %+v", m)
	}
	h = newSnapshotHarness(t, append([]client.Object{snapshotCluster(false)}, storageObjects(false)...)...)
	info, _ = h.engine.Info(context.Background(), engine.Target{Namespace: ns, Instance: instance})
	if info.Methods[0].Supported || info.Methods[0].Reason == "" {
		t.Errorf("method %+v", info.Methods[0])
	}
}

func TestBranchInstance(t *testing.T) {
	inst, err := BranchInstance(sourceInstance(), branchInst, "snap-1")
	if err != nil {
		t.Fatal(err)
	}
	spec := inst.Object["spec"].(map[string]any)
	if _, ok := spec["backup"]; ok {
		t.Error("copied backups")
	}
	components := spec["components"].(map[string]any)
	if _, ok := components["proxy"]; ok || len(components) != 1 {
		t.Errorf("components %v", components)
	}
	replicas, _, _ := unstructured.NestedInt64(inst.Object, "spec", "components", "engine", "replicas")
	size, _, _ := unstructured.NestedString(inst.Object, "spec", "components", "engine", "storage", "size")
	snap, _, _ := unstructured.NestedString(inst.Object, "spec", "components", "engine", "parameters", "bootstrap", "volumeSnapshot", "name")
	db, _, _ := unstructured.NestedString(inst.Object, "spec", "components", "engine", "parameters", "bootstrap", "initdb", "database")
	_, sync, _ := unstructured.NestedMap(inst.Object, "spec", "components", "engine", "parameters", "postgresql", "synchronous")
	method, _, _ := unstructured.NestedString(inst.Object, "spec", "components", "engine", "parameters", "postgresql", "parameters", "file_copy_method")
	version, _, _ := unstructured.NestedString(inst.Object, "spec", "version")
	if replicas != 1 || size != "20Gi" || snap != "snap-1" || db != "app" || sync || method != "clone" || version != "18.6" {
		t.Errorf("spec %v", spec)
	}
	if inst.GetAnnotations()[SourceInstanceAnnotation] != instance || inst.GetName() != branchInst {
		t.Errorf("metadata %v", inst.GetAnnotations())
	}
	// The source isn't modified.
	src := sourceInstance()
	if r, _, _ := unstructured.NestedInt64(src.Object, "spec", "components", "engine", "replicas"); r != 3 {
		t.Error("modified the source")
	}
}
