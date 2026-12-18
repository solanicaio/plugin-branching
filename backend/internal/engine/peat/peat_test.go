package peat

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/solanicaio/plugin-branching/backend/api/v1alpha1"
	"github.com/solanicaio/plugin-branching/backend/internal/engine"
)

const testNamespace = "shop"

func scheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	for _, gvk := range []schema.GroupVersionKind{engine.InstanceGVK} {
		s.AddKnownTypeWithName(gvk, &unstructured.Unstructured{})
		s.AddKnownTypeWithName(gvk.GroupVersion().WithKind(gvk.Kind+"List"), &unstructured.UnstructuredList{})
	}
	return s
}

func sourceInstance() *unstructured.Unstructured {
	obj := &unstructured.Unstructured{Object: map[string]any{
		"spec": map[string]any{
			"providerRef": map[string]any{"name": ProviderName},
			"version":     "19",
			"topology":    map[string]any{"type": "single"},
			"components": map[string]any{
				"engine": map[string]any{"type": "postgresql", "version": "19"},
			},
		},
		"status": map[string]any{
			"observedGeneration": int64(1),
			"conditions": []any{map[string]any{
				"type": "Ready", "status": "True",
			}},
		},
	}}
	obj.SetGroupVersionKind(engine.InstanceGVK)
	obj.SetNamespace(testNamespace)
	obj.SetName("orders")
	obj.SetGeneration(1)
	return obj
}

func branch() *v1alpha1.Branch {
	return &v1alpha1.Branch{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "orders-dev",
			Namespace: testNamespace,
			UID:       "branch-uid",
		},
		Spec: v1alpha1.BranchSpec{
			InstanceRef:  v1alpha1.InstanceReference{Name: "orders"},
			Method:       v1alpha1.MethodSnapshot,
			InstanceName: "orders-dev",
		},
	}
}

func newEngine(t *testing.T, objects ...client.Object) (*Engine, client.Client) {
	t.Helper()
	c := fake.NewClientBuilder().WithScheme(scheme(t)).WithObjects(objects...).Build()
	now := time.Date(2026, 12, 9, 13, 0, 0, 0, time.UTC)
	return &Engine{reader: c, writer: c, now: func() time.Time { return now }}, c
}

func TestBranchInstance(t *testing.T) {
	t.Parallel()

	inst, err := BranchInstance(sourceInstance(), "orders-dev")
	if err != nil {
		t.Fatal(err)
	}
	if inst.GetName() != "orders-dev" || inst.GetNamespace() != testNamespace {
		t.Fatalf("metadata: %s/%s", inst.GetNamespace(), inst.GetName())
	}
	parent, _, _ := unstructured.NestedString(inst.Object, "spec", "parameters", "parent")
	if parent != "orders" {
		t.Fatalf("parent = %q", parent)
	}
	provider, _, _ := unstructured.NestedString(inst.Object, "spec", "providerRef", "name")
	if provider != ProviderName {
		t.Fatalf("provider = %q", provider)
	}
	if _, found, _ := unstructured.NestedFieldNoCopy(inst.Object, "status"); found {
		t.Fatal("branch copied source status")
	}
}

func TestCreateAndAdoptBranchInstance(t *testing.T) {
	t.Parallel()

	source := sourceInstance()
	e, c := newEngine(t, source)
	b := branch()
	beforeCreate := false
	hooks := engine.Hooks{
		BeforeCreate: func(context.Context) error {
			beforeCreate = true
			return nil
		},
	}

	_, err := e.Create(
		context.Background(),
		engine.Target{Namespace: testNamespace, Instance: "orders"},
		b,
		hooks,
	)
	if !isPending(err) {
		t.Fatalf("create error = %v", err)
	}
	if !beforeCreate {
		t.Fatal("BeforeCreate wasn't called")
	}
	child := &unstructured.Unstructured{}
	child.SetGroupVersionKind(engine.InstanceGVK)
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: testNamespace, Name: "orders-dev"}, child); err != nil {
		t.Fatal(err)
	}
	if !engine.MadeFor(child, string(b.UID)) {
		t.Fatal("branch Instance is missing ownership labels")
	}

	ready := source.DeepCopy()
	ready.SetName("orders-dev")
	ready.SetLabels(child.GetLabels())
	ready.SetAnnotations(child.GetAnnotations())
	ready.SetResourceVersion("")
	ready.SetUID("")
	if err := c.Delete(context.Background(), child); err != nil {
		t.Fatal(err)
	}
	if err := c.Create(context.Background(), ready); err != nil {
		t.Fatal(err)
	}
	b.Status.CreateStartedAt = &metav1.Time{Time: time.Date(2026, 12, 9, 12, 59, 0, 0, time.UTC)}
	result, err := e.Create(
		context.Background(),
		engine.Target{Namespace: testNamespace, Instance: "orders"},
		b,
		engine.Hooks{},
	)
	if err != nil {
		t.Fatal(err)
	}
	if result.Instance != "orders-dev" || result.CopyMethod != "peat-timeline" {
		t.Fatalf("result = %+v", result)
	}
}

func TestInfoAndDeleteOwnership(t *testing.T) {
	t.Parallel()

	source := sourceInstance()
	b := branch()
	child, err := BranchInstance(source, b.Spec.InstanceName)
	if err != nil {
		t.Fatal(err)
	}
	child.SetLabels(engine.BranchLabels(b.Name, string(b.UID)))
	source.Object["status"].(map[string]any)["connectionSecretRef"] = map[string]any{"name": "orders-conn"}
	sourceSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: "orders-conn"},
		Data:       map[string][]byte{"capabilities.repoint": []byte("true")},
	}
	e, c := newEngine(t, source, child, sourceSecret)

	info, err := e.Info(context.Background(), engine.Target{Namespace: testNamespace, Instance: "orders"})
	if err != nil {
		t.Fatal(err)
	}
	if len(info.Methods) != 1 || !info.Methods[0].Supported ||
		info.Methods[0].Details["copyOnWrite"] != "true" ||
		info.Methods[0].Details["operations"] != "true" ||
		info.Methods[0].Details["promote"] != "false" ||
		info.Methods[0].Details["restorePoints"] != "true" {
		t.Fatalf("method info = %+v", info.Methods)
	}

	err = e.Delete(context.Background(), engine.Target{}, b)
	if !isPending(err) {
		t.Fatalf("delete error = %v", err)
	}
	found := &unstructured.Unstructured{}
	found.SetGroupVersionKind(engine.InstanceGVK)
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: testNamespace, Name: b.Spec.InstanceName}, found); err == nil {
		if found.GetDeletionTimestamp() == nil {
			t.Fatal("owned branch Instance was not deleted")
		}
	}
}

func TestInfoHidesOperationsWithoutProviderCapability(t *testing.T) {
	t.Parallel()

	source := sourceInstance()
	e, _ := newEngine(t, source)
	info, err := e.Info(context.Background(), engine.Target{Namespace: testNamespace, Instance: "orders"})
	if err != nil {
		t.Fatal(err)
	}
	if info.Methods[0].Details["operations"] != "false" ||
		info.Methods[0].Details["restorePoints"] != "false" {
		t.Fatalf("method info = %+v", info.Methods)
	}
}

func TestResetAndRollbackRequests(t *testing.T) {
	t.Parallel()

	child, err := BranchInstance(sourceInstance(), "orders-dev")
	if err != nil {
		t.Fatal(err)
	}
	child.SetLabels(engine.BranchLabels("orders-dev", "branch-uid"))
	child.Object["status"] = map[string]any{
		"observedGeneration":  int64(1),
		"conditions":          []any{map[string]any{"type": "Ready", "status": "True"}},
		"connectionSecretRef": map[string]any{"name": "orders-dev-conn"},
	}
	source := sourceInstance()
	source.Object["status"].(map[string]any)["connectionSecretRef"] = map[string]any{"name": "orders-conn"}
	source.Object["spec"].(map[string]any)["parameters"] = map[string]any{"reset": "old-reset"}
	childSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: "orders-dev-conn"},
		Data:       map[string][]byte{"capabilities.repoint": []byte("true")},
	}
	sourceSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: "orders-conn"},
		Data:       map[string][]byte{"capabilities.repoint": []byte("true")},
	}
	e, c := newEngine(t, source, child, childSecret, sourceSecret)

	p := &engine.Progress{Values: map[string]string{engine.ProgressID: "reset-uid"}}
	_, err = e.Reset(
		context.Background(),
		engine.Target{Namespace: testNamespace, Instance: "orders"},
		branch(),
		p,
	)
	if !isPending(err) {
		t.Fatalf("reset initial error = %v", err)
	}
	updated := &unstructured.Unstructured{}
	updated.SetGroupVersionKind(engine.InstanceGVK)
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: testNamespace, Name: "orders-dev"}, updated); err != nil {
		t.Fatal(err)
	}
	reset, _, _ := unstructured.NestedString(updated.Object, "spec", "parameters", "reset")
	if reset != "reset-uid" {
		t.Fatalf("reset request = %q", reset)
	}
	childSecret.Data = map[string][]byte{
		"capabilities.repoint": []byte("true"),
		"repoint.request":      []byte("reset-uid"),
		"repoint.state":        []byte("done"),
	}
	if err := c.Update(context.Background(), childSecret); err != nil {
		t.Fatal(err)
	}
	result, err := e.Reset(
		context.Background(),
		engine.Target{Namespace: testNamespace, Instance: "orders"},
		branch(),
		p,
	)
	if err != nil {
		t.Fatal(err)
	}
	if result.Instance != "orders-dev" || result.CopyMethod != "peat-timeline-reset" {
		t.Fatalf("reset result = %+v", result)
	}

	rp := &v1alpha1.RestorePoint{
		ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: "before", UID: "rp-uid"},
		Spec:       v1alpha1.RestorePointSpec{InstanceRef: v1alpha1.InstanceReference{Name: "orders"}, Method: v1alpha1.MethodSnapshot},
		Status: v1alpha1.RestorePointStatus{
			CreatedAt: &metav1.Time{Time: time.Date(2026, 12, 18, 8, 0, 0, 123, time.UTC)},
		},
	}
	rollback := &engine.Progress{Values: map[string]string{engine.ProgressID: "rollback-uid"}}
	err = e.Rollback(context.Background(), engine.Target{Namespace: testNamespace, Instance: "orders"}, rp, rollback)
	if !isPending(err) {
		t.Fatalf("rollback initial error = %v", err)
	}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: testNamespace, Name: "orders"}, updated); err != nil {
		t.Fatal(err)
	}
	restore, _, _ := unstructured.NestedMap(updated.Object, "spec", "parameters", "restore")
	if _, found, _ := unstructured.NestedString(updated.Object, "spec", "parameters", "reset"); found {
		t.Fatal("rollback left the old reset request")
	}
	if restore["id"] != "rollback-uid" ||
		restore["source"] != "orders" ||
		restore["at"] != "2026-12-18T08:00:00.000000123Z" {
		t.Fatalf("restore request = %#v", restore)
	}
	sourceSecret.Data = map[string][]byte{
		"capabilities.repoint": []byte("true"),
		"repoint.request":      []byte("rollback-uid"),
		"repoint.state":        []byte("done"),
	}
	if err := c.Update(context.Background(), sourceSecret); err != nil {
		t.Fatal(err)
	}
	if err := e.Rollback(
		context.Background(),
		engine.Target{Namespace: testNamespace, Instance: "orders"},
		rp,
		rollback,
	); err != nil {
		t.Fatal(err)
	}
}

func TestPeatRestorePointIsMetadataOnly(t *testing.T) {
	t.Parallel()

	source := sourceInstance()
	source.Object["status"].(map[string]any)["connectionSecretRef"] = map[string]any{"name": "orders-conn"}
	sourceSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: "orders-conn"},
		Data:       map[string][]byte{"capabilities.repoint": []byte("true")},
	}
	e, _ := newEngine(t, source, sourceSecret)
	p := &engine.Progress{Values: map[string]string{engine.ProgressID: "rp-uid"}}
	rp := &v1alpha1.RestorePoint{
		ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: "before", UID: "rp-uid"},
		Spec:       v1alpha1.RestorePointSpec{InstanceRef: v1alpha1.InstanceReference{Name: "orders"}, Method: v1alpha1.MethodSnapshot},
	}
	result, err := e.CreateRestorePoint(
		context.Background(),
		engine.Target{Namespace: testNamespace, Instance: "orders"},
		rp,
		p,
	)
	if err != nil {
		t.Fatal(err)
	}
	if result.CreatedAt.IsZero() {
		t.Fatal("restore point time is empty")
	}
	if err := e.DeleteRestorePoint(context.Background(), engine.Target{}, rp); err != nil {
		t.Fatal(err)
	}
	if err := e.CanPromote(context.Background(), engine.Target{}, branch()); err == nil {
		t.Fatal("promote unexpectedly supported")
	}
}

func isPending(err error) bool {
	_, ok := engine.IsPending(err)
	return ok
}
