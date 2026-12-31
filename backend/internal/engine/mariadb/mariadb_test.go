package mariadb

import (
	"context"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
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
	source = "shop"
	zfs    = "openebs-zfspv"
	driver = "zfs.csi.openebs.io"
)

// fakeSession records the statements and answers the GTID queries.
type fakeSession struct {
	pod   string
	h     *harness
	calls []string
}

func (f *fakeSession) value(_ context.Context, query string, args ...any) (string, error) {
	f.h.calls = append(f.h.calls, f.pod+": "+query)
	switch {
	case strings.Contains(query, "gtid_binlog_pos"):
		return f.h.primaryGTID, nil
	case strings.Contains(query, "MASTER_GTID_WAIT"):
		if f.h.replicaCaughtUp {
			return "0", nil
		}
		return "-1", nil
	}
	return "1", nil
}

func (f *fakeSession) exec(_ context.Context, query string, _ ...any) error {
	f.h.calls = append(f.h.calls, f.pod+": "+query)
	return nil
}

func (f *fakeSession) close() {}

type harness struct {
	t               *testing.T
	e               *Engine
	client          client.Client
	primaryGTID     string
	replicaCaughtUp bool
	calls           []string
	// passwords the pods were dialed with, by IP
	dialed []string
}

func newScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	gvks := []schema.GroupVersionKind{engine.InstanceGVK, MariaDBGVK, volume.SnapshotGVK, volume.SnapshotClassGVK, volume.SnapshotContentGVK}
	for _, kind := range sqlResourceKinds {
		gvks = append(gvks, MariaDBGVK.GroupVersion().WithKind(kind))
	}
	for _, gvk := range gvks {
		s.AddKnownTypeWithName(gvk, &unstructured.Unstructured{})
		s.AddKnownTypeWithName(gvk.GroupVersion().WithKind(gvk.Kind+"List"), &unstructured.UnstructuredList{})
	}
	return s
}

func newHarness(t *testing.T, objs ...client.Object) *harness {
	t.Helper()
	c := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(objs...).
		WithIndex(&corev1.Pod{}, "spec.nodeName", func(o client.Object) []string { return []string{o.(*corev1.Pod).Spec.NodeName} }).
		Build()
	h := &harness{t: t, client: c, primaryGTID: "0-10-30"}
	clock := time.Date(2026, 11, 11, 12, 0, 0, 0, time.UTC)
	h.e = &Engine{
		reader: c,
		writer: c,
		now: func() time.Time {
			clock = clock.Add(time.Second)
			return clock
		},
	}
	h.e.dial = func(_ context.Context, addr, password string) (session, error) {
		h.dialed = append(h.dialed, addr+"/"+password)
		return &fakeSession{pod: podByIP[addr], h: h}, nil
	}
	return h
}

var podByIP = map[string]string{}

func mariaDB(name string, replicas int64, replication bool, primary string) *unstructured.Unstructured {
	obj := &unstructured.Unstructured{Object: map[string]any{
		"spec": map[string]any{"replicas": replicas, "replication": map[string]any{"enabled": replication}},
		"status": map[string]any{
			"currentPrimary": primary,
			"conditions":     []any{map[string]any{"type": "Ready", "status": "True"}},
		},
	}}
	obj.SetGroupVersionKind(MariaDBGVK)
	obj.SetNamespace(ns)
	obj.SetName(name)
	return obj
}

func pod(name, inst, ip string) *corev1.Pod {
	podByIP[ip] = name
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, Labels: map[string]string{"app.kubernetes.io/instance": inst, "app.kubernetes.io/name": "mariadb"}},
		Status: corev1.PodStatus{
			PodIP:      ip,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}
}

func pvc(podName, inst string) *corev1.PersistentVolumeClaim {
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: pvcName(podName), Labels: map[string]string{"app.kubernetes.io/instance": inst, "app.kubernetes.io/name": "mariadb", "pvc.k8s.mariadb.com/role": "storage"}},
		Spec:       corev1.PersistentVolumeClaimSpec{StorageClassName: ptr.To(zfs), AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, VolumeName: "pv-" + podName},
	}
}

func secret(name, password string) *corev1.Secret {
	return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}, Data: map[string][]byte{rootPasswordKey: []byte(password)}}
}

func statefulSet(name string, replicas int32) *appsv1.StatefulSet {
	return &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}, Spec: appsv1.StatefulSetSpec{Replicas: ptr.To(replicas)}}
}

func instance(name string, labels map[string]string) *unstructured.Unstructured {
	obj := &unstructured.Unstructured{Object: map[string]any{
		"spec": map[string]any{
			"providerRef": map[string]any{"name": ProviderName},
			"version":     "12.3",
			"topology":    map[string]any{"type": "replication"},
			"components": map[string]any{
				"engine": map[string]any{
					"type": "mariadb", "replicas": int64(2),
					"storage":    map[string]any{"size": "20Gi", "storageClass": zfs},
					"parameters": map[string]any{"tls": map[string]any{"required": true, "galeraSSTEnabled": true}},
				},
				"proxy": map[string]any{"type": "maxscale"},
			},
		},
		"status": map[string]any{"conditions": []any{map[string]any{"type": "Ready", "status": "True"}}},
	}}
	obj.SetGroupVersionKind(engine.InstanceGVK)
	obj.SetNamespace(ns)
	obj.SetName(name)
	obj.SetLabels(labels)
	return obj
}

func storageObjects() []client.Object {
	sc := &storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: zfs}, Provisioner: driver}
	vsc := &unstructured.Unstructured{Object: map[string]any{"driver": driver, "deletionPolicy": "Delete"}}
	vsc.SetGroupVersionKind(volume.SnapshotClassGVK)
	vsc.SetName(zfs)
	return []client.Object{sc, vsc}
}

// replicationSource is shop: a 2-node replication MariaDB, shop-0 primary.
// sqlResource is an operator User, Grant or Database of a MariaDB.
func sqlResource(kind, name, mdb string) *unstructured.Unstructured {
	obj := &unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{"mariaDbRef": map[string]any{"name": mdb}}}}
	obj.SetGroupVersionKind(MariaDBGVK.GroupVersion().WithKind(kind))
	obj.SetNamespace(ns)
	obj.SetName(name)
	return obj
}

func replicationSource() []client.Object {
	objs := append(storageObjects(),
		sqlResource("User", "shop-user", source), sqlResource("Grant", "shop-grant", source), sqlResource("User", "other-user", "other"),
		instance(source, nil), mariaDB(source, 2, true, "shop-0"), statefulSet(source, 2),
		pod("shop-0", source, "10.0.0.10"), pod("shop-1", source, "10.0.0.11"),
		pvc("shop-0", source), pvc("shop-1", source),
		secret(rootSecretName(source), "shop-root"), secret(internalSecretName(source), "shop-root"),
	)
	return objs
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

// operator plays the operators and the storage between engine calls: the
// StatefulSet's pods follow its replicas, snapshots get ready, and
// provider-mariadb rotates a root password it's asked to.
func (h *harness) operator(inst string, ips ...string) {
	h.t.Helper()
	ctx := context.Background()
	var sts appsv1.StatefulSet
	if err := h.client.Get(ctx, client.ObjectKey{Namespace: ns, Name: inst}, &sts); err == nil {
		for i, ip := range ips {
			name := podName(inst, i)
			var p corev1.Pod
			err := h.client.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, &p)
			switch {
			case int32(i) >= *sts.Spec.Replicas && err == nil:
				_ = h.client.Delete(ctx, &p)
			case int32(i) < *sts.Spec.Replicas && err != nil:
				_ = h.client.Create(ctx, pod(name, inst, ip))
			}
		}
	}
	snaps := &unstructured.UnstructuredList{}
	snaps.SetGroupVersionKind(volume.SnapshotGVK.GroupVersion().WithKind("VolumeSnapshotList"))
	_ = h.client.List(ctx, snaps)
	for i := range snaps.Items {
		if ready, _, _ := unstructured.NestedBool(snaps.Items[i].Object, "status", "readyToUse"); !ready {
			snaps.Items[i].SetUID(types(snaps.Items[i].GetName()))
			_ = unstructured.SetNestedField(snaps.Items[i].Object, true, "status", "readyToUse")
			_ = unstructured.SetNestedField(snaps.Items[i].Object, "2026-11-11T12:00:00Z", "status", "creationTime")
			_ = h.client.Update(ctx, &snaps.Items[i])
		}
	}
	var root corev1.Secret
	if err := h.client.Get(ctx, client.ObjectKey{Namespace: ns, Name: rootSecretName(inst)}, &root); err == nil && root.Annotations[rotateRootAnnotation] != "" {
		root.Data[rootPasswordKey] = []byte("rotated")
		delete(root.Annotations, rotateRootAnnotation)
		_ = h.client.Update(ctx, &root)
	}
}

func types(s string) k8stypes.UID { return k8stypes.UID("uid-" + s) }

// run calls step until done, with the operator acting in between.
func (h *harness) run(inst string, ips []string, step func() error) []string {
	h.t.Helper()
	var messages []string
	for i := 0; i < 40; i++ {
		err := step()
		if err == nil {
			return messages
		}
		p, ok := engine.IsPending(err)
		if !ok {
			h.t.Fatalf("after %v: %v", messages, err)
		}
		messages = append(messages, p.Message)
		h.operator(inst, ips...)
	}
	h.t.Fatalf("not done: %v", messages)
	return nil
}

func newBranch() *v1alpha1.Branch {
	return &v1alpha1.Branch{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "feature-x", UID: "branch-uid"},
		Spec: v1alpha1.BranchSpec{
			InstanceRef:  v1alpha1.InstanceReference{Name: source},
			Method:       v1alpha1.MethodSnapshot,
			InstanceName: "shop-feature-x",
		},
	}
}

func hooks(b *v1alpha1.Branch) engine.Hooks {
	return engine.Hooks{
		BeforeCreate: func(context.Context) error { return nil },
		Update: func(_ context.Context, mutate func(*v1alpha1.BranchStatus)) error {
			mutate(&b.Status)
			return nil
		},
	}
}

func TestBranchInstance(t *testing.T) {
	inst, err := BranchInstance(instance(source, nil), "shop-feature-x", "snap")
	if err != nil {
		t.Fatal(err)
	}
	spec := inst.Object["spec"].(map[string]any)
	if topology, _, _ := unstructured.NestedString(spec, "topology", "type"); topology != "standalone" {
		t.Errorf("topology %q", topology)
	}
	if _, ok, _ := unstructured.NestedMap(spec, "components", "proxy"); ok {
		t.Error("kept the proxy")
	}
	if n, _, _ := unstructured.NestedInt64(spec, "components", "engine", "replicas"); n != 1 {
		t.Errorf("replicas %d", n)
	}
	params, _, _ := unstructured.NestedMap(spec, "components", "engine", "parameters")
	if name, _, _ := unstructured.NestedString(params, "bootstrap", "volumeSnapshot", "name"); name != "snap" {
		t.Errorf("parameters %v", params)
	}
	if _, ok, _ := unstructured.NestedBool(params, "tls", "galeraSSTEnabled"); ok {
		t.Error("kept a Galera parameter on a standalone instance")
	}
	if required, _, _ := unstructured.NestedBool(params, "tls", "required"); !required {
		t.Error("dropped tls.required")
	}
	if inst.GetAnnotations()[engine.SourceInstanceAnnotation] != source {
		t.Error("no source annotation")
	}
}

func TestCreateFromACaughtUpReplica(t *testing.T) {
	h := newHarness(t, replicationSource()...)
	b := newBranch()
	target := engine.Target{Namespace: ns, Instance: source}

	_, err := h.e.Create(context.Background(), target, b, hooks(b))
	if p, ok := engine.IsPending(err); !ok || !strings.Contains(p.Message, "waiting for replica shop-1") {
		t.Fatalf("snapshotted a replica that wasn't caught up: %v", err)
	}
	if b.Status.TargetLSN != "0-10-30" || b.Status.SnapshotSource != "shop-1" || h.get(volume.SnapshotGVK, engine.SnapshotName(b)) != nil {
		t.Fatalf("status %+v", b.Status)
	}

	h.replicaCaughtUp = true
	var res engine.Result
	messages := h.run("shop-feature-x", []string{"10.0.1.10"}, func() (err error) {
		res, err = h.e.Create(context.Background(), target, b, hooks(b))
		if p, ok := engine.IsPending(err); ok && strings.Contains(p.Message, "starting the branch instance") {
			// provider-mariadb starts it.
			inst := h.get(engine.InstanceGVK, "shop-feature-x")
			_ = unstructured.SetNestedSlice(inst.Object, []any{map[string]any{"type": "Ready", "status": "True"}}, "status", "conditions")
			_ = h.client.Update(context.Background(), inst)
			_ = h.client.Create(context.Background(), pod("shop-feature-x-0", "shop-feature-x", "10.0.1.10"))
			_ = h.client.Create(context.Background(), secret(rootSecretName("shop-feature-x"), "branch-root"))
		}
		return err
	})

	snap := h.get(volume.SnapshotGVK, engine.SnapshotName(b))
	if src, _, _ := unstructured.NestedString(snap.Object, "spec", "source", "persistentVolumeClaimName"); src != "storage-shop-1" {
		t.Errorf("snapshotted %s", src)
	}
	if snap.GetAnnotations()[BootstrapInstanceAnnotation] != "shop-feature-x" || !engine.MadeFor(snap, "branch-uid") {
		t.Errorf("snapshot metadata %v %v", snap.GetAnnotations(), snap.GetLabels())
	}
	if root := h.secret(snapshotRootSecretName(snap.GetName())); string(root.Data[rootPasswordKey]) != "shop-root" || root.OwnerReferences[0].Name != snap.GetName() {
		t.Errorf("recorded root %+v", root)
	}
	// The branch started with the password its data holds, marked for
	// provider-mariadb to replace, which it did.
	if root := h.secret("shop-feature-x-credentials-root"); string(root.Data[rootPasswordKey]) != "rotated" || !engine.MadeFor(root, "branch-uid") {
		t.Errorf("branch root Secret %s %v %v", root.Data[rootPasswordKey], root.Annotations, root.Labels)
	}
	inst := h.get(engine.InstanceGVK, "shop-feature-x")
	if !engine.MadeFor(inst, "branch-uid") || res.Instance != "shop-feature-x" || res.SnapshotSource != "shop-1" {
		t.Errorf("result %+v, messages %v", res, messages)
	}
	if !contains(h.calls, "shop-feature-x-0: RESET SLAVE ALL") {
		t.Errorf("didn't clear the branch's replication settings: %v", h.calls)
	}
}

func contains(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

func TestRollback(t *testing.T) {
	h := newHarness(t, replicationSource()...)
	target := engine.Target{Namespace: ns, Instance: source}
	rp := &v1alpha1.RestorePoint{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "rp1", UID: "rp-uid"},
		Spec:       v1alpha1.RestorePointSpec{InstanceRef: v1alpha1.InstanceReference{Name: source}, Method: v1alpha1.MethodSnapshot},
	}
	ips := []string{"10.0.0.10", "10.0.0.11"}

	p := &engine.Progress{Values: map[string]string{}}
	var res engine.RestorePointResult
	h.run(source, ips, func() (err error) {
		res, err = h.e.CreateRestorePoint(context.Background(), target, rp, p)
		return err
	})
	if len(res.Snapshots) != 2 || res.Snapshots[0].Instance != "shop-1" || !res.Snapshots[1].Primary {
		t.Fatalf("snapshots %+v", res.Snapshots)
	}
	rp.Status.Snapshots = res.Snapshots

	// The root password changed since.
	root := h.secret(rootSecretName(source))
	root.Data[rootPasswordKey] = []byte("changed")
	if err := h.client.Update(context.Background(), root); err != nil {
		t.Fatal(err)
	}

	p = &engine.Progress{Values: map[string]string{engine.ProgressID: "op-uid"}}
	messages := h.run(source, ips, func() error { return h.e.Rollback(context.Background(), target, rp, p) })
	for _, pod := range []string{"shop-0", "shop-1"} {
		var c corev1.PersistentVolumeClaim
		if err := h.client.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: pvcName(pod)}, &c); err != nil {
			t.Fatal(err)
		}
		if c.Spec.DataSource == nil || c.Spec.DataSource.Name != engine.RestorePointSnapshotName(rp, pod) || c.Labels["pvc.k8s.mariadb.com/role"] != "storage" {
			t.Errorf("%s: %+v", pod, c)
		}
	}
	// The data's root password, without rotation: it's the instance's own.
	for _, name := range []string{rootSecretName(source), internalSecretName(source)} {
		if s := h.secret(name); string(s.Data[rootPasswordKey]) != "shop-root" || s.Annotations[rotateRootAnnotation] != "" {
			t.Errorf("%s: %s %v", name, s.Data[rootPasswordKey], s.Annotations)
		}
	}
	// The operator applies the instance's users and grants to the data again.
	for kind, name := range map[string]string{"User": "shop-user", "Grant": "shop-grant"} {
		if h.get(MariaDBGVK.GroupVersion().WithKind(kind), name).GetAnnotations()[resyncedAtAnnotation] != "op-uid" {
			t.Errorf("%s %s not resynced", kind, name)
		}
	}
	if h.get(MariaDBGVK.GroupVersion().WithKind("User"), "other-user").GetAnnotations()[resyncedAtAnnotation] != "" {
		t.Error("resynced another MariaDB's user")
	}
	mdb := h.get(MariaDBGVK, source)
	if suspend, _, _ := unstructured.NestedBool(mdb.Object, "spec", "suspend"); suspend {
		t.Error("left the operator paused")
	}
	var sts appsv1.StatefulSet
	_ = h.client.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: source}, &sts)
	if *sts.Spec.Replicas != 2 || !strings.Contains(strings.Join(messages, ";"), "stopping") {
		t.Errorf("replicas %d, messages %v", *sts.Spec.Replicas, messages)
	}
}

func TestRollbackNeedsTheSamePrimary(t *testing.T) {
	objs := replicationSource()
	for i, obj := range objs {
		if u, ok := obj.(*unstructured.Unstructured); ok && u.GetKind() == MariaDBGVK.Kind {
			objs[i] = mariaDB(source, 2, true, "shop-1")
		}
	}
	h := newHarness(t, objs...)
	rp := &v1alpha1.RestorePoint{Status: v1alpha1.RestorePointStatus{Snapshots: []v1alpha1.RestorePointSnapshot{
		{Instance: "shop-1", VolumeSnapshot: "a"}, {Instance: "shop-0", VolumeSnapshot: "b", Primary: true},
	}}}
	err := h.e.Rollback(context.Background(), engine.Target{Namespace: ns, Instance: source}, rp, &engine.Progress{Values: map[string]string{}})
	if f, ok := engine.IsFailed(err); !ok || !strings.Contains(f.Message, "switch over to shop-0") {
		t.Fatalf("got %v", err)
	}
}

func TestResetRotatesTheSourcesRootPassword(t *testing.T) {
	b := newBranch()
	b.Status.Instance = "shop-feature-x"
	b.Status.VolumeSnapshot = engine.SnapshotName(b)
	objs := append(replicationSource(),
		instance("shop-feature-x", engine.BranchLabels(b.Name, string(b.UID))),
		mariaDB("shop-feature-x", 1, false, ""), statefulSet("shop-feature-x", 1),
		pod("shop-feature-x-0", "shop-feature-x", "10.0.1.10"), pvc("shop-feature-x-0", "shop-feature-x"),
		secret(rootSecretName("shop-feature-x"), "branch-root"), secret(internalSecretName("shop-feature-x"), "branch-root"),
	)
	h := newHarness(t, objs...)
	h.replicaCaughtUp = true
	p := &engine.Progress{Values: map[string]string{engine.ProgressID: "op-uid"}}
	var res engine.Result
	h.run("shop-feature-x", []string{"10.0.1.10"}, func() (err error) {
		res, err = h.e.Reset(context.Background(), engine.Target{Namespace: ns, Instance: source}, b, p)
		return err
	})
	newSnap := engine.SnapshotName(b) + "-r1"
	var c corev1.PersistentVolumeClaim
	_ = h.client.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: "storage-shop-feature-x-0"}, &c)
	if c.Spec.DataSource == nil || c.Spec.DataSource.Name != newSnap || res.VolumeSnapshot != newSnap {
		t.Errorf("PVC %+v, result %+v", c.Spec.DataSource, res)
	}
	// It started with the source's password, then provider-mariadb replaced it.
	if root := h.secret(internalSecretName("shop-feature-x")); string(root.Data[rootPasswordKey]) != "shop-root" {
		t.Errorf("operator's root password %s", root.Data[rootPasswordKey])
	}
	if root := h.secret(rootSecretName("shop-feature-x")); string(root.Data[rootPasswordKey]) != "rotated" {
		t.Errorf("root password %s", root.Data[rootPasswordKey])
	}
	if !contains(h.calls, "shop-feature-x-0: RESET SLAVE ALL") {
		t.Errorf("calls %v", h.calls)
	}
}

func TestDeleteKeepsAnotherInstancesVolumes(t *testing.T) {
	b := newBranch()
	b.Status.Instance = "shop-feature-x"
	// The branch's Instance was deleted, and another one took its name.
	h := newHarness(t, instance("shop-feature-x", nil), pvc("shop-feature-x-0", "shop-feature-x"))
	if err := h.e.Delete(context.Background(), engine.Target{Namespace: ns, Instance: source}, b); err != nil {
		t.Fatal(err)
	}
	var c corev1.PersistentVolumeClaim
	if err := h.client.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: "storage-shop-feature-x-0"}, &c); err != nil {
		t.Errorf("deleted another instance's volume: %v", err)
	}
}

func TestStartLeavesTheRootPasswordOnceResumed(t *testing.T) {
	h := newHarness(t, replicationSource()...)
	c, err := h.e.cluster(context.Background(), engine.Target{Namespace: ns, Instance: source})
	if err != nil {
		t.Fatal(err)
	}
	w := &suspended{e: h.e, c: c, root: "snapshot-root", rotate: true}
	// A retried Start, after the operator resumed and the password was replaced.
	if err := w.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{rootSecretName(source), internalSecretName(source)} {
		if got := string(h.secret(name).Data[rootPasswordKey]); got != "shop-root" {
			t.Errorf("%s: %s", name, got)
		}
	}
	if err := w.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := w.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := h.secret(internalSecretName(source)); string(got.Data[rootPasswordKey]) != "snapshot-root" {
		t.Errorf("paused: operator's root password %s", got.Data[rootPasswordKey])
	}
	if got := h.secret(rootSecretName(source)); got.Annotations[rotateRootAnnotation] != "true" {
		t.Errorf("paused: root Secret %v", got.Annotations)
	}
}

func TestTakeSnapshotRecordsTheRootPasswordFirst(t *testing.T) {
	h := newHarness(t, replicationSource()...)
	c, err := h.e.cluster(context.Background(), engine.Target{Namespace: ns, Instance: source})
	if err != nil {
		t.Fatal(err)
	}
	// An attempt that crashed after writing the password, before the
	// snapshot: the password changed since.
	if err := h.e.writeSnapshotRoot(context.Background(), ns, "snap", "old", nil); err != nil {
		t.Fatal(err)
	}
	if err := h.e.takeSnapshot(context.Background(), c, "shop-1", zfs, "snap", nil, nil); err != nil {
		t.Fatal(err)
	}
	root := h.secret(snapshotRootSecretName("snap"))
	if string(root.Data[rootPasswordKey]) != "shop-root" || len(root.OwnerReferences) != 1 || root.OwnerReferences[0].Name != "snap" {
		t.Errorf("recorded %s, owners %+v", root.Data[rootPasswordKey], root.OwnerReferences)
	}
	// A retry once the snapshot exists keeps the password it was taken with.
	src := h.secret(rootSecretName(source))
	src.Data[rootPasswordKey] = []byte("rotated-since")
	if err := h.client.Update(context.Background(), src); err != nil {
		t.Fatal(err)
	}
	if err := h.e.takeSnapshot(context.Background(), c, "shop-1", zfs, "snap", nil, nil); err != nil {
		t.Fatal(err)
	}
	if got := string(h.secret(snapshotRootSecretName("snap")).Data[rootPasswordKey]); got != "shop-root" {
		t.Errorf("retry recorded %s", got)
	}
}

// galeraSource is shop as a 3-node Galera cluster.
func galeraSource() []client.Object {
	mdb := mariaDB(source, 3, false, "shop-0")
	_ = unstructured.SetNestedField(mdb.Object, true, "spec", "galera", "enabled")
	return append(storageObjects(),
		instance(source, nil), mdb, statefulSet(source, 3),
		pod("shop-0", source, "10.0.0.10"), pod("shop-1", source, "10.0.0.11"), pod("shop-2", source, "10.0.0.12"),
		pvc("shop-0", source), pvc("shop-1", source), pvc("shop-2", source),
		secret(rootSecretName(source), "shop-root"), secret(internalSecretName(source), "shop-root"),
	)
}

// galeraOperator plays mariadb-operator's recovery: once resumed with a
// forced bootstrap, it reports the cluster ready. It returns the pod the
// bootstrap was forced in, if any.
func (h *harness) galeraOperator() string {
	h.t.Helper()
	mdb := h.get(MariaDBGVK, source)
	forced, _, _ := unstructured.NestedString(mdb.Object, "spec", "galera", "recovery", "forceClusterBootstrapInPod")
	if suspended, _, _ := unstructured.NestedBool(mdb.Object, "spec", "suspend"); forced != "" && !suspended {
		_ = unstructured.SetNestedSlice(mdb.Object, []any{map[string]any{"type": "GaleraReady", "status": "True"}}, "status", "conditions")
		if err := h.client.Update(context.Background(), mdb); err != nil {
			h.t.Fatal(err)
		}
	}
	return forced
}

func TestGaleraRollbackBootstrapsFromOneNode(t *testing.T) {
	h := newHarness(t, galeraSource()...)
	target := engine.Target{Namespace: ns, Instance: source}
	rp := &v1alpha1.RestorePoint{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "rp1", UID: "rp-uid"},
		Status: v1alpha1.RestorePointStatus{Snapshots: []v1alpha1.RestorePointSnapshot{
			{Instance: "shop-1", VolumeSnapshot: "rp-shop-1"}, {Instance: "shop-2", VolumeSnapshot: "rp-shop-2"},
			{Instance: "shop-0", VolumeSnapshot: "rp-shop-0", Primary: true},
		}},
	}
	// The root password recorded with the restore point's snapshot.
	if err := h.client.Create(context.Background(), secret(snapshotRootSecretName("rp-shop-0"), "shop-root")); err != nil {
		t.Fatal(err)
	}
	ips := []string{"10.0.0.10", "10.0.0.11", "10.0.0.12"}
	p := &engine.Progress{Values: map[string]string{engine.ProgressID: "op-uid"}}
	var forcedIn []string
	h.run(source, ips, func() error {
		err := h.e.Rollback(context.Background(), target, rp, p)
		if f := h.galeraOperator(); f != "" {
			forcedIn = append(forcedIn, f)
		}
		return err
	})

	var c corev1.PersistentVolumeClaim
	if err := h.client.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: pvcName("shop-0")}, &c); err != nil {
		t.Fatal(err)
	}
	if c.Spec.DataSource == nil || c.Spec.DataSource.Name != "rp-shop-0" {
		t.Errorf("shop-0: %+v", c.Spec.DataSource)
	}
	// The other nodes get empty volumes, made by the StatefulSet, and copy
	// shop-0's data when they join.
	for _, pod := range []string{"shop-1", "shop-2"} {
		err := h.client.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: pvcName(pod)}, &c)
		if !apierrors.IsNotFound(err) {
			t.Errorf("%s: volume not replaced: %v %+v", pod, err, c.Spec.DataSource)
		}
	}
	if len(forcedIn) == 0 || forcedIn[0] != "shop-0" {
		t.Errorf("bootstrap forced in %v, want shop-0", forcedIn)
	}
	mdb := h.get(MariaDBGVK, source)
	if f, found, _ := unstructured.NestedString(mdb.Object, "spec", "galera", "recovery", "forceClusterBootstrapInPod"); found {
		t.Errorf("forced bootstrap left in %s", f)
	}
}

func TestGaleraRecovered(t *testing.T) {
	ready := []any{map[string]any{"type": "GaleraReady", "status": "True"}}
	notReady := []any{map[string]any{"type": "GaleraReady", "status": "False"}}
	for name, tc := range map[string]struct {
		status map[string]any
		want   bool
	}{
		"ready":                        {map[string]any{"conditions": ready}, true},
		"not ready":                    {map[string]any{"conditions": notReady}, false},
		"bootstrapping":                {map[string]any{"conditions": ready, "galeraRecovery": map[string]any{"bootstrap": map[string]any{"pod": "shop-0"}}}, false},
		"ready, last recovery kept":    {map[string]any{"conditions": ready, "galeraRecovery": map[string]any{"podsRestarted": true}}, true},
		"restarted, not yet ready":     {map[string]any{"conditions": notReady, "galeraRecovery": map[string]any{"podsRestarted": true}}, false},
		"no condition reported at all": {map[string]any{}, false},
	} {
		mdb := &unstructured.Unstructured{Object: map[string]any{"status": tc.status}}
		if got := galeraRecovered(mdb); got != tc.want {
			t.Errorf("%s: got %v, want %v", name, got, tc.want)
		}
	}
}