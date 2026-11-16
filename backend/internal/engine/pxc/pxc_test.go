package pxc

import (
	"context"
	"encoding/base64"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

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
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/solanicaio/plugin-branching/backend/api/v1alpha1"
	"github.com/solanicaio/plugin-branching/backend/internal/engine"
	"github.com/solanicaio/plugin-branching/backend/internal/engine/volume"
)

const (
	ns     = "team-a"
	source = "shop"
	branch = "shop-feature-x"
	zfs    = "openebs-zfspv"
	driver = "zfs.csi.openebs.io"
)

// fakeSession records the statements and answers wsrep_local_state_comment.
type fakeSession struct {
	pod string
	h   *harness
}

func (f *fakeSession) value(_ context.Context, query string, _ ...any) (string, error) {
	f.h.calls = append(f.h.calls, f.pod+": "+query)
	if strings.Contains(query, "wsrep_local_state_comment") {
		if state, ok := f.h.states[f.pod]; ok {
			return state, nil
		}
		return synced, nil
	}
	return "1", nil
}

func (f *fakeSession) exec(_ context.Context, query string, _ ...any) error {
	f.h.calls = append(f.h.calls, f.pod+": "+query)
	return nil
}

func (f *fakeSession) close() {}

type harness struct {
	t      *testing.T
	e      *Engine
	client client.Client
	// states are the nodes' wsrep_local_state_comment; Synced if unset.
	states map[string]string
	calls  []string
	// dialed are the pods dialed, with the root password.
	dialed []string
	// writes are the engine's and the test's changes, in order.
	writes []string
	// loggedInWith is the root password the operator logged in with to
	// change an instance's passwords, by instance.
	loggedInWith map[string]string
	// rotating are the instances whose passwords the operator has seen
	// differ: it changes them on its next pass.
	rotating map[string]bool
	// signalled are the pods sent the recovery signal.
	signalled []string
}

func newScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	for _, gvk := range []schema.GroupVersionKind{engine.InstanceGVK, PXCGVK, volume.SnapshotGVK, volume.SnapshotClassGVK, volume.SnapshotContentGVK} {
		s.AddKnownTypeWithName(gvk, &unstructured.Unstructured{})
		s.AddKnownTypeWithName(gvk.GroupVersion().WithKind(gvk.Kind+"List"), &unstructured.UnstructuredList{})
	}
	return s
}

func describe(obj client.Object) string {
	kind := obj.GetObjectKind().GroupVersionKind().Kind
	switch obj.(type) {
	case *corev1.Secret:
		kind = "Secret"
	case *corev1.PersistentVolumeClaim:
		kind = "PVC"
	case *corev1.Pod:
		kind = "Pod"
	}
	return kind + " " + obj.GetName()
}

func newHarness(t *testing.T, objs ...client.Object) *harness {
	t.Helper()
	h := &harness{t: t, states: map[string]string{}, loggedInWith: map[string]string{}, rotating: map[string]bool{}}
	pxcObj := &unstructured.Unstructured{}
	pxcObj.SetGroupVersionKind(PXCGVK)
	c := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(objs...).
		WithStatusSubresource(pxcObj).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				h.writes = append(h.writes, "create "+describe(obj))
				return c.Create(ctx, obj, opts...)
			},
			Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				h.writes = append(h.writes, "delete "+describe(obj))
				return c.Delete(ctx, obj, opts...)
			},
			Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				data, _ := patch.Data(obj)
				h.writes = append(h.writes, "patch "+describe(obj)+" "+string(data))
				return c.Patch(ctx, obj, patch, opts...)
			},
			SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
				data, _ := patch.Data(obj)
				h.writes = append(h.writes, "patch "+sub+" "+describe(obj)+" "+string(data))
				return c.SubResource(sub).Patch(ctx, obj, patch, opts...)
			},
		}).Build()
	h.client = c
	clock := time.Date(2026, 11, 11, 12, 0, 0, 0, time.UTC)
	h.e = &Engine{
		reader: c,
		writer: c,
		status: c.Status(),
		now: func() time.Time {
			clock = clock.Add(time.Second)
			return clock
		},
	}
	h.e.dial = func(_ context.Context, addr, password string) (session, error) {
		h.dialed = append(h.dialed, podByIP[addr]+"/"+password)
		return &fakeSession{pod: podByIP[addr], h: h}, nil
	}
	h.e.exec = func(_ context.Context, _, pod string, command []string) (string, error) {
		if !strings.Contains(strings.Join(command, " "), "kill -s USR1 1") {
			h.t.Errorf("ran %v in %s", command, pod)
		}
		h.signalled = append(h.signalled, pod)
		return "signalled", nil
	}
	return h
}

var podByIP = map[string]string{}

func ip(inst string, i int) string {
	if inst == source {
		return fmt.Sprintf("10.0.0.%d", 10+i)
	}
	return fmt.Sprintf("10.0.1.%d", 10+i)
}

func perconaXtraDBCluster(name string, size int64, recovery map[string]any) *unstructured.Unstructured {
	status := map[string]any{"state": stateReady, "pxc": map[string]any{"size": size, "ready": size}}
	if recovery != nil {
		status["recovery"] = recovery
	}
	obj := &unstructured.Unstructured{Object: map[string]any{
		"spec":   map[string]any{"pxc": map[string]any{"size": size}},
		"status": status,
	}}
	obj.SetGroupVersionKind(PXCGVK)
	obj.SetNamespace(ns)
	obj.SetName(name)
	return obj
}

func pod(inst string, i int, ready bool) *corev1.Pod {
	name := podName(inst, i)
	podByIP[ip(inst, i)] = name
	status := corev1.ConditionTrue
	if !ready {
		status = corev1.ConditionFalse
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, Labels: pxcLabels(inst)},
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			PodIP:      ip(inst, i),
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: status}},
		},
	}
}

func pvc(inst string, i int) *corev1.PersistentVolumeClaim {
	pod := podName(inst, i)
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: pvcName(pod), Labels: pxcLabels(inst)},
		Spec:       corev1.PersistentVolumeClaimSpec{StorageClassName: ptr.To(zfs), AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, VolumeName: "pv-" + pod},
	}
}

// users is a Secret of the system users' passwords, each prefix-user.
func users(name, prefix string) *corev1.Secret {
	data := map[string][]byte{}
	for _, user := range systemUsers {
		data[user] = []byte(prefix + "-" + user)
	}
	return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}, Data: data}
}

func instance(name, phase string, labels map[string]string) *unstructured.Unstructured {
	obj := &unstructured.Unstructured{Object: map[string]any{
		"spec": map[string]any{
			"providerRef": map[string]any{"name": ProviderName},
			"version":     "8.4.8",
			"topology":    map[string]any{"type": "cluster"},
			"components": map[string]any{
				"engine": map[string]any{
					"replicas":   int64(3),
					"resources":  map[string]any{"cpu": "1", "memory": "2Gi"},
					"storage":    map[string]any{"size": "20Gi", "storageClass": zfs},
					"parameters": map[string]any{"configuration": "[mysqld]\nmax_connections=500\n"},
				},
				"proxy": map[string]any{
					"type": "haproxy", "replicas": int64(3),
					"parameters": map[string]any{"exposeType": "internal"},
				},
			},
			"backup":     map[string]any{"enabled": true, "schedules": []any{map[string]any{"name": "daily"}}},
			"dataSource": map[string]any{"backupName": "b1"},
			"monitoring": map[string]any{"enabled": true},
			"parameters": map[string]any{"tls": map[string]any{"mode": "required", "certificateSecretName": "shop-tls"}},
		},
		"status": map[string]any{"phase": phase},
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

// sourceCluster is shop: a 3-node PXC cluster.
func sourceCluster() []client.Object {
	return append(storageObjects(),
		instance(source, "Ready", nil), perconaXtraDBCluster(source, 3, nil),
		pod(source, 0, true), pod(source, 1, true), pod(source, 2, true),
		pvc(source, 0), pvc(source, 1), pvc(source, 2),
		users(usersSecretName(source), "shop"), users(internalSecretName(source), "shop"),
	)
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

// operator plays the PXC operator and the storage between engine calls:
// snapshots get ready; a paused cluster's pods stop; a resumed one's start,
// and it recovers from the full crash unless its last recovery is newer
// than the data; a running instance's passwords are changed to its own.
// A resumed cluster of several nodes, whose pxc-0 alone has data, waits
// until pxc-0 is signalled to start it.
func (h *harness) operator(inst string) {
	h.t.Helper()
	ctx := context.Background()
	snaps := &unstructured.UnstructuredList{}
	snaps.SetGroupVersionKind(volume.SnapshotGVK.GroupVersion().WithKind("VolumeSnapshotList"))
	_ = h.client.List(ctx, snaps)
	for i := range snaps.Items {
		if ready, _, _ := unstructured.NestedBool(snaps.Items[i].Object, "status", "readyToUse"); !ready {
			snaps.Items[i].SetUID(k8stypes.UID("uid-" + snaps.Items[i].GetName()))
			_ = unstructured.SetNestedField(snaps.Items[i].Object, true, "status", "readyToUse")
			_ = unstructured.SetNestedField(snaps.Items[i].Object, "2026-11-11T12:00:00Z", "status", "creationTime")
			_ = h.client.Update(ctx, &snaps.Items[i])
		}
	}

	cr := h.get(PXCGVK, inst)
	if cr != nil {
		paused, _, _ := unstructured.NestedBool(cr.Object, "spec", "pause")
		state, _, _ := unstructured.NestedString(cr.Object, "status", "state")
		size, _, _ := unstructured.NestedInt64(cr.Object, "spec", "pxc", "size")
		switch {
		case paused:
			for i := 0; i < int(size); i++ {
				_ = h.client.Delete(ctx, pod(inst, i, true))
			}
			state = "paused"
		case state == "paused":
			for i := 0; i < int(size); i++ {
				_ = h.client.Create(ctx, pod(inst, i, true))
			}
			state = "waiting"
		case state == "waiting":
			switch _, found, _ := unstructured.NestedFieldNoCopy(cr.Object, "status", "recovery"); {
			case found:
				// AutomaticRecoveryRefused: the data's seqno is behind.
				state = "initializing"
			case size == 1:
				_ = unstructured.SetNestedField(cr.Object, map[string]any{"clusterUUID": "new", "lastRecoverySeqNo": int64(5)}, "status", "recovery")
				state = stateReady
			case slices.Contains(h.signalled, podName(inst, 0)):
				state = stateReady
			}
		}
		_ = unstructured.SetNestedField(cr.Object, state, "status", "state")
		_ = unstructured.SetNestedField(cr.Object, cr.GetGeneration(), "status", "observedGeneration")
		if err := h.client.Status().Update(ctx, cr); err != nil {
			h.t.Fatal(err)
		}
		if paused || state != stateReady {
			return
		}
	}
	var internal, want corev1.Secret
	if h.client.Get(ctx, client.ObjectKey{Namespace: ns, Name: internalSecretName(inst)}, &internal) != nil ||
		h.client.Get(ctx, client.ObjectKey{Namespace: ns, Name: usersSecretName(inst)}, &want) != nil {
		return
	}
	if string(internal.Data[rootKey]) != string(want.Data[rootKey]) {
		if !h.rotating[inst] {
			h.rotating[inst] = true
			return
		}
		delete(h.rotating, inst)
		h.loggedInWith[inst] = string(internal.Data[rootKey])
		proxySQL := false
		if cr != nil {
			proxySQL, _, _ = unstructured.NestedBool(cr.Object, "spec", "proxysql", "enabled")
		}
		for _, user := range systemUsers {
			// Like the operator, which changes proxyadmin only with ProxySQL.
			if user == proxyAdminUser && !proxySQL {
				continue
			}
			internal.Data[user] = want.Data[user]
		}
		if err := h.client.Update(ctx, &internal); err != nil {
			h.t.Fatal(err)
		}
	}
}

// run calls step until done, with the operator acting in between.
func (h *harness) run(inst string, step func() error) []string {
	h.t.Helper()
	var messages []string
	for i := 0; i < 60; i++ {
		err := step()
		if err == nil {
			return messages
		}
		p, ok := engine.IsPending(err)
		if !ok {
			h.t.Fatalf("after %v: %v", messages, err)
		}
		messages = append(messages, p.Message)
		h.operator(inst)
	}
	h.t.Fatalf("not done: %v", messages)
	return nil
}

// index is the position of the first write containing all of parts.
func (h *harness) index(parts ...string) int {
	h.t.Helper()
	for i, w := range h.writes {
		all := true
		for _, part := range parts {
			all = all && strings.Contains(w, part)
		}
		if all {
			return i
		}
	}
	h.t.Fatalf("no write of %v in %v", parts, h.writes)
	return -1
}

func newBranch() *v1alpha1.Branch {
	return &v1alpha1.Branch{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "feature-x", UID: "branch-uid"},
		Spec: v1alpha1.BranchSpec{
			InstanceRef:  v1alpha1.InstanceReference{Name: source},
			Method:       v1alpha1.MethodSnapshot,
			InstanceName: branch,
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
	inst, err := BranchInstance(instance(source, "Ready", nil), branch, "snap")
	if err != nil {
		t.Fatal(err)
	}
	spec := inst.Object["spec"].(map[string]any)
	for _, field := range []string{"backup", "dataSource", "monitoring"} {
		if _, ok := spec[field]; ok {
			t.Errorf("kept spec.%s", field)
		}
	}
	if params := spec["parameters"]; fmt.Sprint(params) != "map[tls:map[mode:required]]" {
		t.Errorf("parameters %v", params)
	}
	if provider, _, _ := unstructured.NestedString(spec, "providerRef", "name"); provider != ProviderName {
		t.Errorf("provider %q", provider)
	}
	if topology, _, _ := unstructured.NestedString(spec, "topology", "type"); topology != "cluster" || spec["version"] != "8.4.8" {
		t.Errorf("topology %q, version %v", topology, spec["version"])
	}
	eng, _, _ := unstructured.NestedMap(spec, "components", "engine")
	if eng["replicas"] != int64(1) {
		t.Errorf("engine replicas %v", eng["replicas"])
	}
	if name, _, _ := unstructured.NestedString(eng, "parameters", "bootstrap", "volumeSnapshot", "name"); name != "snap" {
		t.Errorf("engine parameters %v", eng["parameters"])
	}
	if conf, _, _ := unstructured.NestedString(eng, "parameters", "configuration"); !strings.Contains(conf, "max_connections") {
		t.Error("dropped the engine configuration")
	}
	if size, _, _ := unstructured.NestedString(eng, "storage", "size"); size != "20Gi" {
		t.Errorf("storage %v", eng["storage"])
	}
	proxy, _, _ := unstructured.NestedMap(spec, "components", "proxy")
	if proxy["replicas"] != int64(1) || proxy["type"] != "haproxy" || fmt.Sprint(proxy["parameters"]) != "map[exposeType:internal]" {
		t.Errorf("proxy %v", proxy)
	}
	if inst.GetAnnotations()[engine.SourceInstanceAnnotation] != source || inst.GetName() != branch {
		t.Errorf("metadata %s %v", inst.GetName(), inst.GetAnnotations())
	}
	// The source is untouched.
	if n, _, _ := unstructured.NestedInt64(instance(source, "Ready", nil).Object, "spec", "components", "engine", "replicas"); n != 3 {
		t.Error("changed the source")
	}
}

func TestSnapshotSource(t *testing.T) {
	for name, tc := range map[string]struct {
		size     int
		notReady []int
		states   map[string]string
		want     string
	}{
		"highest ordinal":            {size: 3, want: "shop-pxc-2"},
		"skips a donor":              {size: 3, states: map[string]string{"shop-pxc-2": "Donor/Desynced"}, want: "shop-pxc-1"},
		"skips a pod that's unready": {size: 3, notReady: []int{2}, want: "shop-pxc-1"},
		"pxc-0 last":                 {size: 3, states: map[string]string{"shop-pxc-2": "Joining", "shop-pxc-1": "Joined"}, want: "shop-pxc-0"},
		"single node":                {size: 1, want: "shop-pxc-0"},
	} {
		t.Run(name, func(t *testing.T) {
			objs := append(storageObjects(), perconaXtraDBCluster(source, int64(tc.size), nil),
				users(internalSecretName(source), "shop"))
			for i := 0; i < tc.size; i++ {
				objs = append(objs, pod(source, i, !slices.Contains(tc.notReady, i)), pvc(source, i))
			}
			h := newHarness(t, objs...)
			h.states = tc.states
			var recorded string
			plan := snapshotPlan{name: "snap", record: func(_ context.Context, s string) error { recorded = s; return nil }}
			if err := h.e.snapshot(context.Background(), engine.Target{Namespace: ns, Instance: source}, &plan); err != nil {
				t.Fatal(err)
			}
			snap := h.get(volume.SnapshotGVK, "snap")
			if pvc, _, _ := unstructured.NestedString(snap.Object, "spec", "source", "persistentVolumeClaimName"); pvc != pvcName(tc.want) || recorded != tc.want {
				t.Errorf("snapshotted %s, recorded %s", pvc, recorded)
			}
			want := []string{tc.want + ": SET SESSION wsrep_sync_wait = 1", tc.want + ": SELECT 1"}
			if n := len(h.calls); n < 2 || !slices.Equal(h.calls[n-2:], want) {
				t.Errorf("no causal read on %s before the snapshot: %v", tc.want, h.calls)
			}
			if !slices.Contains(h.dialed, tc.want+"/shop-root") {
				t.Errorf("dialed %v", h.dialed)
			}
		})
	}
}

func TestSnapshotNeedsASyncedNode(t *testing.T) {
	h := newHarness(t, sourceCluster()...)
	h.states = map[string]string{"shop-pxc-0": "Donor/Desynced", "shop-pxc-1": "Joining", "shop-pxc-2": "Joined"}
	plan := snapshotPlan{name: "snap"}
	err := h.e.snapshot(context.Background(), engine.Target{Namespace: ns, Instance: source}, &plan)
	if p, ok := engine.IsPending(err); !ok || !strings.Contains(p.Message, "no Synced node") {
		t.Fatalf("got %v", err)
	}
	if h.get(volume.SnapshotGVK, "snap") != nil {
		t.Error("took a snapshot")
	}
}

func TestCreate(t *testing.T) {
	h := newHarness(t, sourceCluster()...)
	b := newBranch()
	target := engine.Target{Namespace: ns, Instance: source}
	var res engine.Result
	messages := h.run(branch, func() (err error) {
		res, err = h.e.Create(context.Background(), target, b, hooks(b))
		p, _ := engine.IsPending(err)
		switch {
		case p != nil && p.Message == "taking the snapshot":
			// The source's passwords change after the snapshot: the
			// branch's data still holds the old ones.
			src := h.secret(internalSecretName(source))
			src.Data[rootKey] = []byte("shop-root-changed")
			if err := h.client.Update(context.Background(), src); err != nil {
				t.Fatal(err)
			}
		case p != nil && p.Message == "starting the branch instance":
			// provider-percona-xtradb-cluster starts it; the operator
			// generates the branch's own passwords.
			inst := h.get(engine.InstanceGVK, branch)
			_ = unstructured.SetNestedField(inst.Object, "Ready", "status", "phase")
			_ = h.client.Update(context.Background(), inst)
			_ = h.client.Create(context.Background(), users(usersSecretName(branch), "branch"))
		}
		return err
	})

	snapName := engine.SnapshotName(b)
	snap := h.get(volume.SnapshotGVK, snapName)
	if pvc, _, _ := unstructured.NestedString(snap.Object, "spec", "source", "persistentVolumeClaimName"); pvc != pvcName("shop-pxc-2") {
		t.Errorf("snapshotted %s", pvc)
	}
	if snap.GetAnnotations()[BootstrapInstanceAnnotation] != branch || !engine.MadeFor(snap, "branch-uid") {
		t.Errorf("snapshot metadata %v %v", snap.GetAnnotations(), snap.GetLabels())
	}
	recorded := h.secret(snapshotUsersSecretName(snapName))
	for _, user := range systemUsers {
		if string(recorded.Data[user]) != "shop-"+user {
			t.Errorf("recorded %s: %s", user, recorded.Data[user])
		}
	}
	if len(recorded.OwnerReferences) != 1 || recorded.OwnerReferences[0].Name != snapName || !engine.MadeFor(recorded, "branch-uid") {
		t.Errorf("recorded Secret %v %v", recorded.OwnerReferences, recorded.Labels)
	}
	// The operator logged in with the passwords of the snapshot, not the
	// source's current ones, and changed them to the branch's own.
	if got := h.loggedInWith[branch]; got != "shop-root" {
		t.Errorf("operator logged in with %q", got)
	}
	internal := h.secret(internalSecretName(branch))
	if string(internal.Data[rootKey]) != "branch-root" || !engine.MadeFor(internal, "branch-uid") {
		t.Errorf("branch internal Secret %s %v", internal.Data[rootKey], internal.Labels)
	}
	if h.index("create Secret "+internalSecretName(branch)) > h.index("create Instance "+branch) {
		t.Error("created the Instance before its internal Secret")
	}
	var everest corev1.Secret
	if h.client.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: usersSecretName(branch)}, &everest); everest.Labels[engine.BranchUIDLabel] != "" {
		t.Error("made the branch's users Secret")
	}
	inst := h.get(engine.InstanceGVK, branch)
	if !engine.MadeFor(inst, "branch-uid") || res.Instance != branch || res.SnapshotSource != "shop-pxc-2" || res.VolumeSnapshot != snapName {
		t.Errorf("result %+v, messages %v", res, messages)
	}
	if !slices.Contains(messages, "changing the system users' passwords of "+branch) {
		t.Errorf("didn't wait for the passwords to change: %v", messages)
	}
}

func TestBranchUsersKeepsAnExistingSecret(t *testing.T) {
	b := newBranch()
	existing := users(internalSecretName(branch), "copied-by-provider")
	h := newHarness(t, existing, users(snapshotUsersSecretName("snap"), "shop"))
	if err := h.e.branchUsers(context.Background(), b, "snap"); err != nil {
		t.Fatal(err)
	}
	got := h.secret(internalSecretName(branch))
	if string(got.Data[rootKey]) != "copied-by-provider-root" || engine.MadeFor(got, "branch-uid") {
		t.Errorf("changed an existing Secret: %s %v", got.Data[rootKey], got.Labels)
	}
	if len(h.writes) != 0 {
		t.Errorf("writes %v", h.writes)
	}
}

func resetBranch() (*v1alpha1.Branch, []client.Object) {
	b := newBranch()
	b.Status.Instance = branch
	b.Status.VolumeSnapshot = engine.SnapshotName(b)
	old := &unstructured.Unstructured{Object: map[string]any{"status": map[string]any{"readyToUse": true}}}
	old.SetGroupVersionKind(volume.SnapshotGVK)
	old.SetNamespace(ns)
	old.SetName(b.Status.VolumeSnapshot)
	old.SetLabels(engine.BranchLabels(b.Name, string(b.UID)))
	return b, append(sourceCluster(), old,
		instance(branch, "Ready", engine.BranchLabels(b.Name, string(b.UID))),
		perconaXtraDBCluster(branch, 1, map[string]any{"clusterUUID": "old", "lastRecoverySeqNo": int64(900)}),
		pod(branch, 0, true), pvc(branch, 0),
		users(usersSecretName(branch), "branch"), users(internalSecretName(branch), "branch"),
	)
}

func TestReset(t *testing.T) {
	b, objs := resetBranch()
	h := newHarness(t, objs...)
	p := &engine.Progress{Values: map[string]string{engine.ProgressID: "op-uid"}}
	var res engine.Result
	h.run(branch, func() (err error) {
		res, err = h.e.Reset(context.Background(), engine.Target{Namespace: ns, Instance: source}, b, p)
		return err
	})

	newSnap := engine.SnapshotName(b) + "-r1"
	order := []int{
		h.index("patch PerconaXtraDBCluster "+branch, `"pause":true`),
		h.index("delete PVC " + pvcName(podName(branch, 0))),
		h.index("create PVC " + pvcName(podName(branch, 0))),
		h.index("patch Secret "+internalSecretName(branch), `"root":"`+base64.StdEncoding.EncodeToString([]byte("shop-root"))),
		h.index("patch status PerconaXtraDBCluster "+branch, `"recovery":null`),
		h.index("patch PerconaXtraDBCluster "+branch, `"pause":false`),
	}
	if !slices.IsSorted(order) {
		t.Errorf("out of order %v: %v", order, h.writes)
	}
	var c corev1.PersistentVolumeClaim
	if err := h.client.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: pvcName(podName(branch, 0))}, &c); err != nil {
		t.Fatal(err)
	}
	if c.Spec.DataSource == nil || c.Spec.DataSource.Name != newSnap || res.VolumeSnapshot != newSnap || res.SnapshotSource != "shop-pxc-2" {
		t.Errorf("PVC %+v, result %+v", c.Spec.DataSource, res)
	}
	// The operator logged in with the new data's passwords and changed
	// them back to the branch's own.
	if got := h.loggedInWith[branch]; got != "shop-root" {
		t.Errorf("operator logged in with %q", got)
	}
	if got := h.secret(internalSecretName(branch)); string(got.Data[rootKey]) != "branch-root" {
		t.Errorf("branch internal root %s", got.Data[rootKey])
	}
	if state, _, _ := unstructured.NestedString(h.get(PXCGVK, branch).Object, "status", "state"); state != stateReady {
		t.Errorf("state %s", state)
	}
	if h.get(volume.SnapshotGVK, b.Status.VolumeSnapshot) != nil {
		t.Error("kept the old snapshot")
	}
	if snap := h.get(volume.SnapshotGVK, newSnap); snap.GetAnnotations()[BootstrapInstanceAnnotation] != "" || !engine.MadeFor(snap, "branch-uid") {
		t.Errorf("new snapshot %v %v", snap.GetAnnotations(), snap.GetLabels())
	}
	for _, w := range h.writes {
		if strings.Contains(w, "Instance "+branch) {
			t.Errorf("changed the branch Instance: %s", w)
		}
	}
}

func TestResetRefusesABranchOfManyNodes(t *testing.T) {
	b, objs := resetBranch()
	for i, obj := range objs {
		if cr, ok := obj.(*unstructured.Unstructured); ok && cr.GetKind() == PXCGVK.Kind && cr.GetName() == branch {
			objs[i] = perconaXtraDBCluster(branch, 3, nil)
		}
	}
	h := newHarness(t, objs...)
	p := &engine.Progress{Values: map[string]string{engine.ProgressID: "op-uid"}}
	_, err := h.e.Reset(context.Background(), engine.Target{Namespace: ns, Instance: source}, b, p)
	if f, ok := engine.IsFailed(err); !ok || f.Reason != engine.ReasonUnsupported {
		t.Fatalf("got %v", err)
	}
	if len(h.writes) != 0 {
		t.Errorf("writes %v", h.writes)
	}
}

func TestStartLeavesThePasswordsOnceResumed(t *testing.T) {
	_, objs := resetBranch()
	h := newHarness(t, objs...)
	c, err := h.e.cluster(context.Background(), engine.Target{Namespace: ns, Instance: branch})
	if err != nil {
		t.Fatal(err)
	}
	w := &paused{e: h.e, c: c, users: users("", "shop").Data}
	// A retried Start, after the cluster resumed and the operator changed
	// the passwords.
	if err := w.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := h.secret(internalSecretName(branch)); string(got.Data[rootKey]) != "branch-root" {
		t.Errorf("internal root %s", got.Data[rootKey])
	}
	if _, found, _ := unstructured.NestedFieldNoCopy(h.get(PXCGVK, branch).Object, "status", "recovery"); !found {
		t.Error("cleared the recovery of a running cluster")
	}
}

func TestPromoteUnsupported(t *testing.T) {
	b, objs := resetBranch()
	h := newHarness(t, objs...)
	ctx := context.Background()
	target := engine.Target{Namespace: ns, Instance: source}
	p := &engine.Progress{Values: map[string]string{engine.ProgressID: "op-uid"}}
	for name, err := range map[string]error{
		"CanPromote": h.e.CanPromote(ctx, target, b),
		"Promote":    h.e.Promote(ctx, target, b, p),
	} {
		if f, ok := engine.IsFailed(err); !ok || f.Reason != engine.ReasonUnsupported || !strings.Contains(f.Message, "not supported yet for "+ProviderName) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if len(h.writes) != 0 {
		t.Errorf("writes %v", h.writes)
	}
}

func newRestorePoint() *v1alpha1.RestorePoint {
	return &v1alpha1.RestorePoint{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "rp1", UID: "rp-uid"}}
}

// createRestorePoint takes a restore point of shop and records its result.
func (h *harness) createRestorePoint(rp *v1alpha1.RestorePoint) engine.RestorePointResult {
	h.t.Helper()
	p := &engine.Progress{Values: map[string]string{engine.ProgressID: "rp-op"}}
	var res engine.RestorePointResult
	h.run(source, func() (err error) {
		res, err = h.e.CreateRestorePoint(context.Background(), engine.Target{Namespace: ns, Instance: source}, rp, p)
		return err
	})
	rp.Status.Snapshots = res.Snapshots
	return res
}

func TestCreateRestorePoint(t *testing.T) {
	h := newHarness(t, sourceCluster()...)
	rp := newRestorePoint()
	res := h.createRestorePoint(rp)

	first := podName(source, 0)
	snapName := engine.RestorePointSnapshotName(rp, first)
	if len(res.Snapshots) != 1 || res.Snapshots[0] != (v1alpha1.RestorePointSnapshot{Instance: first, VolumeSnapshot: snapName, Primary: true}) || res.CreatedAt.IsZero() {
		t.Fatalf("result %+v", res)
	}
	// pxc-0, though a branch would snapshot pxc-2, after a causal read.
	snap := h.get(volume.SnapshotGVK, snapName)
	if pvc, _, _ := unstructured.NestedString(snap.Object, "spec", "source", "persistentVolumeClaimName"); pvc != pvcName(first) {
		t.Errorf("snapshotted %s", pvc)
	}
	if n := len(h.calls); n < 2 || h.calls[n-2] != first+": SET SESSION wsrep_sync_wait = 1" {
		t.Errorf("no causal read on %s: %v", first, h.calls)
	}
	if snap.GetLabels()[engine.RestorePointUIDLabel] != "rp-uid" || snap.GetAnnotations()[BootstrapInstanceAnnotation] != "" {
		t.Errorf("snapshot metadata %v %v", snap.GetLabels(), snap.GetAnnotations())
	}
	recorded := h.secret(snapshotUsersSecretName(snapName))
	if string(recorded.Data[rootKey]) != "shop-root" || len(recorded.OwnerReferences) != 1 || recorded.OwnerReferences[0].Name != snapName {
		t.Errorf("recorded Secret %s %v", recorded.Data[rootKey], recorded.OwnerReferences)
	}
}

func TestCreateRestorePointWaitsForTheFirstNode(t *testing.T) {
	objs := sourceCluster()
	for i, obj := range objs {
		if obj.GetName() == podName(source, 0) {
			objs[i] = pod(source, 0, false)
		}
	}
	h := newHarness(t, objs...)
	p := &engine.Progress{Values: map[string]string{engine.ProgressID: "rp-op"}}
	_, err := h.e.CreateRestorePoint(context.Background(), engine.Target{Namespace: ns, Instance: source}, newRestorePoint(), p)
	if pe, ok := engine.IsPending(err); !ok || !strings.Contains(pe.Message, "shop-pxc-0 isn't ready") {
		t.Fatalf("got %v", err)
	}
	if len(h.writes) != 0 {
		t.Errorf("writes %v", h.writes)
	}
}

func TestRollback(t *testing.T) {
	h := newHarness(t, sourceCluster()...)
	rp := newRestorePoint()
	h.createRestorePoint(rp)
	snapName := rp.Status.Snapshots[0].VolumeSnapshot
	// The instance's passwords change after the restore point: its data
	// holds the old ones.
	for _, name := range []string{usersSecretName(source), internalSecretName(source)} {
		changed := users(name, "shop2")
		changed.ResourceVersion = h.secret(name).ResourceVersion
		if err := h.client.Update(context.Background(), changed); err != nil {
			t.Fatal(err)
		}
	}
	h.writes, h.signalled = nil, nil

	p := &engine.Progress{Values: map[string]string{engine.ProgressID: "op-uid"}}
	h.run(source, func() error {
		return h.e.Rollback(context.Background(), engine.Target{Namespace: ns, Instance: source}, rp, p)
	})

	order := []int{
		h.index("patch PerconaXtraDBCluster "+source, `"pause":true`),
		h.index("delete PVC " + pvcName(podName(source, 0))),
		h.index("create PVC " + pvcName(podName(source, 0))),
		h.index("patch Secret "+internalSecretName(source), `"root":"`+base64.StdEncoding.EncodeToString([]byte("shop-root"))),
		h.index("patch PerconaXtraDBCluster "+source, `"pause":false`),
	}
	if !slices.IsSorted(order) {
		t.Errorf("out of order %v: %v", order, h.writes)
	}
	var c corev1.PersistentVolumeClaim
	if err := h.client.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: pvcName(podName(source, 0))}, &c); err != nil {
		t.Fatal(err)
	}
	if c.Spec.DataSource == nil || c.Spec.DataSource.Name != snapName {
		t.Errorf("pxc-0 PVC from %+v", c.Spec.DataSource)
	}
	// The other nodes' volumes are deleted, for the operator to make empty
	// ones that copy pxc-0's data.
	for _, i := range []int{1, 2} {
		if err := h.client.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: pvcName(podName(source, i))}, &c); !apierrors.IsNotFound(err) {
			t.Errorf("node %d kept its volume: %v", i, err)
		}
	}
	if !slices.Equal(slices.Compact(h.signalled), []string{podName(source, 0)}) {
		t.Errorf("signalled %v", h.signalled)
	}
	// The operator logged in with the restore point's passwords and changed
	// them to the instance's current ones.
	if got := h.loggedInWith[source]; got != "shop-root" {
		t.Errorf("operator logged in with %q", got)
	}
	if got := h.secret(internalSecretName(source)); string(got.Data[rootKey]) != "shop2-root" {
		t.Errorf("internal root %s", got.Data[rootKey])
	}
	if h.get(volume.SnapshotGVK, snapName) == nil {
		t.Error("deleted the restore point's snapshot")
	}
}

func TestRollbackOfOneNodeLeavesTheRecoveryToTheOperator(t *testing.T) {
	b, objs := resetBranch()
	h := newHarness(t, objs...)
	rp := newRestorePoint()
	snapName := engine.RestorePointSnapshotName(rp, podName(branch, 0))
	snap := &unstructured.Unstructured{Object: map[string]any{"status": map[string]any{"readyToUse": true}}}
	snap.SetGroupVersionKind(volume.SnapshotGVK)
	snap.SetNamespace(ns)
	snap.SetName(snapName)
	if err := h.client.Create(context.Background(), snap); err != nil {
		t.Fatal(err)
	}
	if err := h.client.Create(context.Background(), users(snapshotUsersSecretName(snapName), "branch")); err != nil {
		t.Fatal(err)
	}
	rp.Status.Snapshots = []v1alpha1.RestorePointSnapshot{{Instance: podName(branch, 0), VolumeSnapshot: snapName, Primary: true}}
	p := &engine.Progress{Values: map[string]string{engine.ProgressID: "op-uid"}}
	h.run(b.Status.Instance, func() error {
		return h.e.Rollback(context.Background(), engine.Target{Namespace: ns, Instance: branch}, rp, p)
	})
	if len(h.signalled) != 0 {
		t.Errorf("signalled %v", h.signalled)
	}
	h.index("patch status PerconaXtraDBCluster "+branch, `"recovery":null`)
}

func TestRollbackRefuses(t *testing.T) {
	_, objs := resetBranch()
	manyNodes := perconaXtraDBCluster(branch, 3, nil)
	_ = unstructured.SetNestedField(manyNodes.Object, map[string]any{"kind": "VolumeSnapshot", "name": "snap"}, "spec", "pxc", "volumeSpec", "persistentVolumeClaim", "dataSource")
	for name, tc := range map[string]struct {
		snapshots []v1alpha1.RestorePointSnapshot
		cr        *unstructured.Unstructured
		reason    string
		message   string
	}{
		"no snapshot of pxc-0": {
			snapshots: []v1alpha1.RestorePointSnapshot{{Instance: podName(branch, 1), VolumeSnapshot: "rp-x"}},
			reason:    engine.ReasonUnsupportedSource,
			message:   "has no snapshot of " + podName(branch, 0),
		},
		"a branch of many nodes": {
			snapshots: []v1alpha1.RestorePointSnapshot{{Instance: podName(branch, 0), VolumeSnapshot: "rp-x"}},
			cr:        manyNodes,
			reason:    engine.ReasonUnsupported,
			message:   "scale " + branch + " to 1 node first",
		},
	} {
		t.Run(name, func(t *testing.T) {
			objs := slices.Clone(objs)
			for i, obj := range objs {
				if cr, ok := obj.(*unstructured.Unstructured); ok && tc.cr != nil && cr.GetKind() == PXCGVK.Kind && cr.GetName() == branch {
					objs[i] = tc.cr
				}
			}
			h := newHarness(t, objs...)
			rp := newRestorePoint()
			rp.Status.Snapshots = tc.snapshots
			p := &engine.Progress{Values: map[string]string{engine.ProgressID: "op-uid"}}
			err := h.e.Rollback(context.Background(), engine.Target{Namespace: ns, Instance: branch}, rp, p)
			if f, ok := engine.IsFailed(err); !ok || f.Reason != tc.reason || !strings.Contains(f.Message, tc.message) {
				t.Fatalf("got %v", err)
			}
			if len(h.writes) != 0 {
				t.Errorf("writes %v", h.writes)
			}
		})
	}
}

func TestDeleteRestorePoint(t *testing.T) {
	h := newHarness(t, sourceCluster()...)
	rp := newRestorePoint()
	h.createRestorePoint(rp)
	h.run(source, func() error {
		return h.e.DeleteRestorePoint(context.Background(), engine.Target{Namespace: ns, Instance: source}, rp)
	})
	if h.get(volume.SnapshotGVK, rp.Status.Snapshots[0].VolumeSnapshot) != nil {
		t.Error("kept the snapshot")
	}
}

func TestDelete(t *testing.T) {
	b, objs := resetBranch()
	h := newHarness(t, objs...)
	made := h.secret(internalSecretName(branch))
	made.Labels = engine.BranchLabels(b.Name, string(b.UID))
	if err := h.client.Update(context.Background(), made); err != nil {
		t.Fatal(err)
	}
	h.run(branch, func() error {
		return h.e.Delete(context.Background(), engine.Target{Namespace: ns, Instance: source}, b)
	})
	for _, obj := range []client.Object{
		&corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: pvcName(podName(branch, 0))}},
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: internalSecretName(branch)}},
	} {
		if err := h.client.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: obj.GetName()}, obj); !apierrors.IsNotFound(err) {
			t.Errorf("%s left: %v", obj.GetName(), err)
		}
	}
	if h.get(engine.InstanceGVK, branch) != nil || h.get(volume.SnapshotGVK, b.Status.VolumeSnapshot) != nil {
		t.Error("left the Instance or the snapshot")
	}
	// The source's are untouched.
	if h.get(engine.InstanceGVK, source) == nil {
		t.Error("deleted the source")
	}
	h.secret(internalSecretName(source))
}
