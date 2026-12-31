package mssql

import (
	"context"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stypes "k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/solanicaio/plugin-branching/backend/api/v1alpha1"
	"github.com/solanicaio/plugin-branching/backend/internal/engine"
	"github.com/solanicaio/plugin-branching/backend/internal/engine/volume"
)

const (
	ns     = "team-a"
	zfs    = "openebs-zfspv"
	driver = "zfs.csi.openebs.io"
)

type harness struct {
	t      *testing.T
	e      *Engine
	client client.Client
	// lsns are the hardened LSNs each pod reports.
	lsns  map[string]map[string]string
	calls []string
}

// podByIP names the pod the engine dials by IP.
var podByIP = map[string]string{}

type fakeSession struct {
	pod string
	h   *harness
}

func (f *fakeSession) value(_ context.Context, query string, _ ...any) (string, error) {
	f.h.calls = append(f.h.calls, f.pod+": "+strings.TrimSpace(query))
	return "1", nil
}

func (f *fakeSession) pairs(_ context.Context, query string, _ ...any) (map[string]string, error) {
	f.h.calls = append(f.h.calls, f.pod+": LSNs")
	return f.h.lsns[f.pod], nil
}

func (f *fakeSession) exec(_ context.Context, query string, _ ...any) error {
	if strings.Contains(query, "CHECKPOINT") {
		query = "CHECKPOINT"
	}
	f.h.calls = append(f.h.calls, f.pod+": "+query)
	return nil
}

func (f *fakeSession) close() {}

func newScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	for _, gvk := range []schema.GroupVersionKind{engine.InstanceGVK, InstanceGVK, AGGVK, volume.SnapshotGVK, volume.SnapshotClassGVK, volume.SnapshotContentGVK} {
		s.AddKnownTypeWithName(gvk, &unstructured.Unstructured{})
		s.AddKnownTypeWithName(gvk.GroupVersion().WithKind(gvk.Kind+"List"), &unstructured.UnstructuredList{})
	}
	return s
}

func newHarness(t *testing.T, objs ...client.Object) *harness {
	t.Helper()
	c := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(objs...).Build()
	h := &harness{t: t, client: c, lsns: map[string]map[string]string{}}
	clock := time.Date(2026, 11, 12, 12, 0, 0, 0, time.UTC)
	h.e = &Engine{reader: c, writer: c, now: func() time.Time { clock = clock.Add(time.Second); return clock }}
	h.e.dial = func(_ context.Context, addr, password string) (session, error) {
		h.calls = append(h.calls, podByIP[addr]+": login "+password)
		return &fakeSession{pod: podByIP[addr], h: h}, nil
	}
	return h
}

func pod(name, inst, ip string) *corev1.Pod {
	podByIP[ip] = name
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, Labels: map[string]string{"app.kubernetes.io/instance": inst, "app.kubernetes.io/name": appName}},
		Status:     corev1.PodStatus{PodIP: ip, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}},
	}
}

func pvc(pod, inst string) *corev1.PersistentVolumeClaim {
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: pvcName(pod), Labels: map[string]string{"app.kubernetes.io/instance": inst, "app.kubernetes.io/name": appName}},
		Spec:       corev1.PersistentVolumeClaimSpec{StorageClassName: ptr.To(zfs), AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}},
	}
}

func applied(inst, password string) *corev1.Secret {
	return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: appliedSecretName(inst)}, Data: map[string][]byte{saPasswordKey: []byte(password)}}
}

func storage() []client.Object {
	sc := &storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: zfs}, Provisioner: driver}
	vsc := &unstructured.Unstructured{Object: map[string]any{"driver": driver, "deletionPolicy": "Delete"}}
	vsc.SetGroupVersionKind(volume.SnapshotClassGVK)
	vsc.SetName(zfs)
	return []client.Object{sc, vsc}
}

func everestInstance(name, topology string, replicas int64, params map[string]any) *unstructured.Unstructured {
	eng := map[string]any{
		"type": "mssql", "replicas": replicas, "image": "mcr.microsoft.com/mssql/server:2025-latest",
		"storage": map[string]any{"size": "30Gi", "storageClass": zfs},
	}
	if params != nil {
		eng["parameters"] = params
	}
	obj := &unstructured.Unstructured{Object: map[string]any{
		"spec": map[string]any{
			"providerRef": map[string]any{"name": ProviderName},
			"version":     "2025-CU9",
			"topology":    map[string]any{"type": topology},
			"components":  map[string]any{"engine": eng},
			"backup":      map[string]any{"enabled": true},
		},
		"status": map[string]any{"conditions": []any{map[string]any{"type": "Ready", "status": "True"}}},
	}}
	obj.SetGroupVersionKind(engine.InstanceGVK)
	obj.SetNamespace(ns)
	obj.SetName(name)
	return obj
}

func operatorCR(gvk schema.GroupVersionKind, name string, size int64, status map[string]any) *unstructured.Unstructured {
	obj := &unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{"size": size}, "status": status}}
	obj.SetGroupVersionKind(gvk)
	obj.SetNamespace(ns)
	obj.SetName(name)
	return obj
}

// standaloneSource is "src": one SQL Server, SA password "src-pw".
func standaloneSource() []client.Object {
	return append(storage(),
		everestInstance("src", "standalone", 1, map[string]any{"edition": "Enterprise"}),
		operatorCR(InstanceGVK, "src", 1, map[string]any{"state": "Ready"}),
		pod("src-0", "src", "10.0.0.10"), pvc("src-0", "src"), applied("src", "src-pw"))
}

// agSource is "ag": an Availability Group with primary ag-0 and synchronized
// secondary ag-1.
func agSource() []client.Object {
	status := map[string]any{"state": "Ready", "availabilityGroup": map[string]any{
		"primary": "ag-0",
		"replicas": []any{
			map[string]any{"name": "ag-0", "role": "PRIMARY", "syncHealth": "HEALTHY", "connected": true},
			map[string]any{"name": "ag-1", "role": "SECONDARY", "syncHealth": "HEALTHY", "connected": true},
		},
	}}
	cr := operatorCR(AGGVK, "ag", 2, status)
	_ = unstructured.SetNestedField(cr.Object, "agx", "spec", "availabilityGroup", "name")
	return append(storage(),
		everestInstance("ag", "availabilityGroup", 2, map[string]any{"edition": "Enterprise"}), cr,
		pod("ag-0", "ag", "10.0.0.20"), pod("ag-1", "ag", "10.0.0.21"),
		pvc("ag-0", "ag"), pvc("ag-1", "ag"), applied("ag", "ag-pw"))
}

func branchFor(source, inst string) *v1alpha1.Branch {
	return &v1alpha1.Branch{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "feature", UID: "branch-uid"},
		Spec: v1alpha1.BranchSpec{
			InstanceRef:  v1alpha1.InstanceReference{Name: source},
			Method:       v1alpha1.MethodSnapshot,
			InstanceName: inst,
		},
	}
}

func hooksFor(b *v1alpha1.Branch) engine.Hooks {
	return engine.Hooks{
		BeforeCreate: func(context.Context) error { return nil },
		Update: func(_ context.Context, mutate func(*v1alpha1.BranchStatus)) error {
			mutate(&b.Status)
			return nil
		},
	}
}

func (h *harness) get(gvk schema.GroupVersionKind, name string) *unstructured.Unstructured {
	h.t.Helper()
	obj, err := h.e.kit().Object(context.Background(), gvk, ns, name)
	if err != nil {
		h.t.Fatal(err)
	}
	return obj
}

func (h *harness) secret(name string) *corev1.Secret {
	h.t.Helper()
	var s corev1.Secret
	if err := h.client.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: name}, &s); err != nil {
		h.t.Fatal(err)
	}
	return &s
}

// storageReady marks every snapshot ready, as the storage would.
func (h *harness) storageReady() {
	ctx := context.Background()
	snaps := &unstructured.UnstructuredList{}
	snaps.SetGroupVersionKind(volume.SnapshotGVK.GroupVersion().WithKind("VolumeSnapshotList"))
	_ = h.client.List(ctx, snaps)
	for i := range snaps.Items {
		if ready, _, _ := unstructured.NestedBool(snaps.Items[i].Object, "status", "readyToUse"); !ready {
			snaps.Items[i].SetUID(k8stypes.UID("uid-" + snaps.Items[i].GetName()))
			_ = unstructured.SetNestedField(snaps.Items[i].Object, true, "status", "readyToUse")
			_ = unstructured.SetNestedField(snaps.Items[i].Object, "2026-11-12T12:00:00Z", "status", "creationTime")
			_ = h.client.Update(ctx, &snaps.Items[i])
		}
	}
}

func wantPending(t *testing.T, err error, contains string) {
	t.Helper()
	p, ok := engine.IsPending(err)
	if !ok || !strings.Contains(p.Message, contains) {
		t.Fatalf("err = %v, want pending %q", err, contains)
	}
}

func TestLSNs(t *testing.T) {
	want := map[string]string{"shop": "85000012396000001", "inv": "1200"}
	enc := encodeLSNs(want)
	if enc != "inv=1200,shop=85000012396000001" {
		t.Fatalf("encode = %q", enc)
	}
	if got := decodeLSNs(enc); got["shop"] != want["shop"] || got["inv"] != want["inv"] {
		t.Fatalf("decode = %v", got)
	}
	if ok, _ := lsnsCover(map[string]string{"shop": "85000012396000001", "inv": "1300"}, want); !ok {
		t.Error("equal and ahead should cover")
	}
	if ok, db := lsnsCover(map[string]string{"shop": "9500000000000000", "inv": "1300"}, want); ok || db != "shop" {
		t.Errorf("a shorter LSN is behind: ok=%v db=%s", ok, db)
	}
	if ok, db := lsnsCover(map[string]string{"shop": "85000012396000001"}, want); ok || db != "inv" {
		t.Errorf("a missing database is behind: ok=%v db=%s", ok, db)
	}
}

func TestBranchInstance(t *testing.T) {
	src := everestInstance("ag", "availabilityGroup", 3, map[string]any{
		"edition": "Enterprise", "configuration": "[memory]\nmemorylimitmb = 2048\n",
		"bootstrap": map[string]any{"volumeSnapshot": map[string]any{"name": "older"}, "keepAgentJobs": true},
	})
	inst, err := BranchInstance(src, "feature", "ag-snap")
	if err != nil {
		t.Fatal(err)
	}
	eng, _, _ := unstructured.NestedMap(inst.Object, "spec", "components", "engine")
	if eng["replicas"] != int64(1) || eng["image"] != "mcr.microsoft.com/mssql/server:2025-latest" {
		t.Errorf("engine = %v", eng)
	}
	if topo, _, _ := unstructured.NestedString(inst.Object, "spec", "topology", "type"); topo != "standalone" {
		t.Errorf("topology = %q", topo)
	}
	params, _, _ := unstructured.NestedMap(eng, "parameters")
	if params["edition"] != branchEdition || params["configuration"] == nil {
		t.Errorf("parameters = %v", params)
	}
	bs, _, _ := unstructured.NestedMap(params, "bootstrap")
	if name, _, _ := unstructured.NestedString(bs, "volumeSnapshot", "name"); name != "ag-snap" || bs["keepAgentJobs"] != nil {
		t.Errorf("bootstrap = %v, want only the new snapshot", bs)
	}
	if _, found, _ := unstructured.NestedMap(inst.Object, "spec", "backup"); found {
		t.Error("the branch must not inherit backups")
	}
	if v, _, _ := unstructured.NestedString(inst.Object, "spec", "version"); v != "2025-CU9" {
		t.Errorf("version = %q", v)
	}

	separate := everestInstance("sep", "standalone", 1, map[string]any{"volumes": map[string]any{}})
	if _, err := BranchInstance(separate, "x", "snap"); err == nil {
		t.Error("separate volumes must be refused")
	}
}

func TestCreateFromStandalone(t *testing.T) {
	h := newHarness(t, standaloneSource()...)
	branch := branchFor("src", "src-feature")
	target := engine.Target{Namespace: ns, Instance: "src"}
	ctx := context.Background()

	_, err := h.e.Create(ctx, target, branch, hooksFor(branch))
	wantPending(t, err, "taking the snapshot")
	snapName := engine.SnapshotName(branch)
	snap := h.get(volume.SnapshotGVK, snapName)
	if snap == nil {
		t.Fatal("no snapshot")
	}
	if pvcSrc, _, _ := unstructured.NestedString(snap.Object, "spec", "source", "persistentVolumeClaimName"); pvcSrc != "mssql-data-src-0" {
		t.Errorf("snapshot of %q", pvcSrc)
	}
	if snap.GetAnnotations()["mssql.providers.openeverest.io/bootstrap-instance"] != "src-feature" || !engine.MadeFor(snap, "branch-uid") {
		t.Errorf("snapshot metadata = %v %v", snap.GetAnnotations(), snap.GetLabels())
	}
	if !strings.Contains(strings.Join(h.calls, "\n"), "src-0: CHECKPOINT") {
		t.Errorf("no checkpoint before the snapshot: %v", h.calls)
	}
	if got := string(h.secret(snapshotSASecretName(snapName)).Data[saPasswordKey]); got != "src-pw" {
		t.Errorf("recorded SA password = %q", got)
	}
	if branch.Status.SnapshotSource != "src-0" || branch.Status.VolumeSnapshot != snapName {
		t.Errorf("status = %+v", branch.Status)
	}

	h.storageReady()
	_, err = h.e.Create(ctx, target, branch, hooksFor(branch))
	wantPending(t, err, "starting the branch instance")
	bootstrap := h.secret("src-feature-credentials-bootstrap")
	if string(bootstrap.Data[saPasswordKey]) != "src-pw" || !engine.MadeFor(bootstrap, "branch-uid") {
		t.Errorf("bootstrap secret = %v %v", bootstrap.Labels, bootstrap.Data)
	}
	inst := h.get(engine.InstanceGVK, "src-feature")
	if inst == nil || !engine.MadeFor(inst, "branch-uid") {
		t.Fatal("branch instance not created")
	}
	if name, _, _ := unstructured.NestedString(inst.Object, "spec", "components", "engine", "parameters", "bootstrap", "volumeSnapshot", "name"); name != snapName {
		t.Errorf("branch bootstraps from %q", name)
	}

	_ = unstructured.SetNestedSlice(inst.Object, []any{map[string]any{"type": "Ready", "status": "False", "reason": "Creating", "message": "cleaning up copied data (fencing)"}}, "status", "conditions")
	_ = h.client.Update(ctx, inst)
	_, err = h.e.Create(ctx, target, branch, hooksFor(branch))
	wantPending(t, err, "cleaning up copied data")

	_ = unstructured.SetNestedSlice(inst.Object, []any{map[string]any{"type": "Ready", "status": "True"}}, "status", "conditions")
	_ = h.client.Update(ctx, inst)
	res, err := h.e.Create(ctx, target, branch, hooksFor(branch))
	if err != nil || res.Instance != "src-feature" || res.VolumeSnapshot != snapName {
		t.Fatalf("result=%+v err=%v", res, err)
	}
}

func TestCreateFromAvailabilityGroupWaitsForSecondary(t *testing.T) {
	h := newHarness(t, agSource()...)
	h.lsns["ag-0"] = map[string]string{"shop": "1000"}
	h.lsns["ag-1"] = map[string]string{"shop": "900"}
	branch := branchFor("ag", "ag-feature")
	target := engine.Target{Namespace: ns, Instance: "ag"}
	ctx := context.Background()

	_, err := h.e.Create(ctx, target, branch, hooksFor(branch))
	wantPending(t, err, "waiting for secondary ag-1")
	if branch.Status.TargetLSN != "shop=1000" || branch.Status.SnapshotSource != "ag-1" {
		t.Errorf("status = %+v", branch.Status)
	}
	if h.get(volume.SnapshotGVK, engine.SnapshotName(branch)) != nil {
		t.Fatal("snapshot taken before the secondary caught up")
	}

	// The primary moved on; the target stays what it was first.
	h.lsns["ag-0"] = map[string]string{"shop": "5000"}
	h.lsns["ag-1"] = map[string]string{"shop": "1000"}
	_, err = h.e.Create(ctx, target, branch, hooksFor(branch))
	wantPending(t, err, "taking the snapshot")
	snap := h.get(volume.SnapshotGVK, engine.SnapshotName(branch))
	if pvcSrc, _, _ := unstructured.NestedString(snap.Object, "spec", "source", "persistentVolumeClaimName"); pvcSrc != "mssql-data-ag-1" {
		t.Errorf("snapshot of %q, want the secondary's", pvcSrc)
	}
	if strings.Contains(strings.Join(h.calls, "\n"), "CHECKPOINT") {
		t.Errorf("secondaries aren't checkpointed: %v", h.calls)
	}
}

func TestInfo(t *testing.T) {
	h := newHarness(t, agSource()...)
	info, err := h.e.Info(context.Background(), engine.Target{Namespace: ns, Instance: "ag"})
	if err != nil {
		t.Fatal(err)
	}
	m := info.Methods[0]
	if !m.Supported || m.Details["snapshotSource"] != "ag-1" || m.Details["standby"] != "true" || m.Details["copyOnWrite"] != "true" {
		t.Errorf("method = %+v", m)
	}

	multi := newHarness(t, append(storage(), operatorCR(InstanceGVK, "multi", 2, map[string]any{"state": "Ready"}))...)
	info, _ = multi.e.Info(context.Background(), engine.Target{Namespace: ns, Instance: "multi"})
	if info.Methods[0].Supported || !strings.Contains(info.Methods[0].Reason, "independent") {
		t.Errorf("independent instances: %+v", info.Methods[0])
	}
}

func TestPausedWorkload(t *testing.T) {
	h := newHarness(t, standaloneSource()...)
	ctx := context.Background()
	s, err := h.e.server(ctx, engine.Target{Namespace: ns, Instance: "src"})
	if err != nil {
		t.Fatal(err)
	}
	w := &paused{e: h.e, s: s, sa: "snapshot-pw"}

	// Not paused: the password isn't touched.
	if err := w.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if got := string(h.secret(appliedSecretName("src")).Data[saPasswordKey]); got != "src-pw" {
		t.Errorf("applied password changed while running: %q", got)
	}

	if err := w.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if p, _, _ := unstructured.NestedBool(h.get(InstanceGVK, "src").Object, "spec", "paused"); !p {
		t.Fatal("not paused")
	}
	if err := w.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if got := string(h.secret(appliedSecretName("src")).Data[saPasswordKey]); got != "snapshot-pw" {
		t.Errorf("applied password = %q, want the snapshot's", got)
	}
	if p, _, _ := unstructured.NestedBool(h.get(InstanceGVK, "src").Object, "spec", "paused"); p {
		t.Error("still paused")
	}

	cr := h.get(InstanceGVK, "src")
	_ = unstructured.SetNestedField(cr.Object, map[string]any{"phase": "Fencing"}, "status", "sanitize")
	_ = h.client.Update(ctx, cr)
	if ready, _ := w.Ready(ctx); ready {
		t.Error("ready while the operator cleans the copy up")
	}
	unstructured.RemoveNestedField(cr.Object, "status", "sanitize")
	_ = h.client.Update(ctx, cr)
	if ready, _ := w.Ready(ctx); !ready {
		t.Error("not ready")
	}
}

func TestUnsupportedOperations(t *testing.T) {
	h := newHarness(t, agSource()...)
	ctx := context.Background()
	target := engine.Target{Namespace: ns, Instance: "ag"}
	rp := &v1alpha1.RestorePoint{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "rp", UID: "rp-uid"}}

	if _, err := h.e.CreateRestorePoint(ctx, target, rp, &engine.Progress{}); err == nil {
		t.Error("restore points of Availability Groups aren't supported")
	} else if f, ok := engine.IsFailed(err); !ok || f.Reason != engine.ReasonUnsupported {
		t.Errorf("err = %v", err)
	}
	if err := h.e.Promote(ctx, target, branchFor("ag", "x"), &engine.Progress{}); err == nil {
		t.Error("promote isn't supported")
	} else if f, ok := engine.IsFailed(err); !ok || f.Reason != engine.ReasonUnsupported {
		t.Errorf("err = %v", err)
	}
}

func TestRestorePointOfStandalone(t *testing.T) {
	h := newHarness(t, standaloneSource()...)
	ctx := context.Background()
	target := engine.Target{Namespace: ns, Instance: "src"}
	rp := &v1alpha1.RestorePoint{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "rp", UID: "rp-uid"}}
	p := &engine.Progress{}

	_, err := h.e.CreateRestorePoint(ctx, target, rp, p)
	wantPending(t, err, "taking snapshot")
	h.storageReady()
	res, err := h.e.CreateRestorePoint(ctx, target, rp, p)
	if err != nil {
		t.Fatal(err)
	}
	snapName := engine.RestorePointSnapshotName(rp, "src-0")
	if len(res.Snapshots) != 1 || res.Snapshots[0].VolumeSnapshot != snapName || !res.Snapshots[0].Primary {
		t.Fatalf("result = %+v", res)
	}
	if got := string(h.secret(snapshotSASecretName(snapName)).Data[saPasswordKey]); got != "src-pw" {
		t.Errorf("recorded SA password = %q", got)
	}
}
