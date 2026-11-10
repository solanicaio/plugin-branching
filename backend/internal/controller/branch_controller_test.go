package controller

import (
	"context"
	"errors"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/solanicaio/plugin-branching/backend/api/v1alpha1"
	"github.com/solanicaio/plugin-branching/backend/internal/engine"
)

const (
	ns       = "team-a"
	provider = "provider-cloudnative-pg"
)

type fakeEngine struct {
	createErr  error
	observeErr error
	deleteErr  error
	result     engine.Result
	created    int
	deleted    int
	// phaseAtCreate is the stored phase when Create's hook has run.
	phaseAtCreate string
	client        client.Client
}

func (f *fakeEngine) Create(ctx context.Context, _ engine.Target, b *v1alpha1.Branch, hooks engine.Hooks) (engine.Result, error) {
	if f.createErr != nil {
		return engine.Result{}, f.createErr
	}
	if err := hooks.BeforeCreate(ctx); err != nil {
		return engine.Result{}, err
	}
	var stored v1alpha1.Branch
	if err := f.client.Get(ctx, client.ObjectKeyFromObject(b), &stored); err != nil {
		return engine.Result{}, err
	}
	f.phaseAtCreate = stored.Status.Phase
	f.created++
	return f.result, nil
}

func (f *fakeEngine) Observe(context.Context, engine.Target, *v1alpha1.Branch) error {
	return f.observeErr
}

func (f *fakeEngine) Delete(context.Context, engine.Target, *v1alpha1.Branch) error {
	f.deleted++
	return f.deleteErr
}

func (f *fakeEngine) Info(context.Context, engine.Target) (engine.InstanceInfo, error) {
	return engine.InstanceInfo{}, nil
}

func newScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := v1alpha1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	s.AddKnownTypeWithName(InstanceGVK, &unstructured.Unstructured{})
	s.AddKnownTypeWithName(InstanceGVK.GroupVersion().WithKind("InstanceList"), &unstructured.UnstructuredList{})
	return s
}

func instanceObj(providerName string) *unstructured.Unstructured {
	obj := &unstructured.Unstructured{Object: map[string]any{
		"spec": map[string]any{"providerRef": map[string]any{"name": providerName}},
	}}
	obj.SetGroupVersionKind(InstanceGVK)
	obj.SetNamespace(ns)
	obj.SetName("orders")
	obj.SetUID("instance-uid")
	return obj
}

func branchObj() *v1alpha1.Branch {
	return &v1alpha1.Branch{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "feature-x", Generation: 1},
		Spec: v1alpha1.BranchSpec{
			InstanceRef:    v1alpha1.InstanceReference{Name: "orders"},
			Method:         v1alpha1.MethodClone,
			Source:         v1alpha1.BranchSource{Database: "app"},
			Database:       "app_feature_x",
			DeletionPolicy: v1alpha1.DeletionPolicyDelete,
		},
	}
}

type harness struct {
	r      *Reconciler
	client client.Client
	engine *fakeEngine
}

func newHarness(t *testing.T, objs ...client.Object) *harness {
	t.Helper()
	c := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(objs...).
		WithStatusSubresource(&v1alpha1.Branch{}).
		WithIndex(&v1alpha1.Operation{}, OperationInstanceIndex, func(o client.Object) []string {
			return []string{o.(*v1alpha1.Operation).Spec.InstanceRef.Name}
		}).Build()
	eng := &fakeEngine{client: c}
	return &harness{
		r: &Reconciler{
			Client:  c,
			Reader:  c,
			Engines: map[engine.Key]engine.Engine{{Provider: provider, Method: v1alpha1.MethodClone}: eng},
		},
		client: c,
		engine: eng,
	}
}

func (h *harness) reconcile(t *testing.T) ctrl.Result {
	t.Helper()
	res, err := h.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: "feature-x"}})
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	return res
}

func (h *harness) branch(t *testing.T) *v1alpha1.Branch {
	t.Helper()
	var b v1alpha1.Branch
	if err := h.client.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: "feature-x"}, &b); err != nil {
		t.Fatal(err)
	}
	return &b
}

func condition(b *v1alpha1.Branch, condType string) *metav1.Condition {
	for i := range b.Status.Conditions {
		if b.Status.Conditions[i].Type == condType {
			return &b.Status.Conditions[i]
		}
	}
	return nil
}

func TestReconcileCreates(t *testing.T) {
	h := newHarness(t, instanceObj(provider), branchObj())
	cow := false
	h.engine.result = engine.Result{
		Database: "app_feature_x", DatabaseOID: 20001, Owner: "app", CopyMethod: "clone",
		CreatedAt: time.Date(2026, 11, 10, 12, 0, 0, 0, time.UTC), Duration: 412 * time.Millisecond,
		TerminatedConnections: 2, ReplicasCopyOnWrite: &cow,
	}
	res := h.reconcile(t)
	if res.RequeueAfter != readyRequeue {
		t.Errorf("requeue %v", res.RequeueAfter)
	}
	if h.engine.phaseAtCreate != v1alpha1.PhaseCreating {
		t.Errorf("phase while creating %q", h.engine.phaseAtCreate)
	}
	b := h.branch(t)
	s := b.Status
	if s.Phase != v1alpha1.PhaseReady || s.DatabaseOID != 20001 || s.Owner != "app" || s.Duration != "412ms" || s.TerminatedConnections != 2 {
		t.Errorf("status %+v", s)
	}
	if c := condition(b, v1alpha1.ConditionReady); c == nil || c.Status != metav1.ConditionTrue {
		t.Errorf("ready condition %+v", c)
	}
	if c := condition(b, v1alpha1.ConditionReplicasCopyOnWrite); c == nil || c.Status != metav1.ConditionFalse {
		t.Errorf("replicas condition %+v", c)
	}
	if b.Labels[InstanceLabel] != "orders" || len(b.OwnerReferences) != 1 || b.OwnerReferences[0].UID != "instance-uid" || len(b.Finalizers) != 1 {
		t.Errorf("metadata %+v", b.ObjectMeta)
	}

	// Once created, the branch is observed, not created again.
	h.reconcile(t)
	if h.engine.created != 1 {
		t.Errorf("created %d times", h.engine.created)
	}
	h.engine.observeErr = engine.Failed(engine.ReasonDatabaseMissing, "gone")
	h.reconcile(t)
	if b := h.branch(t); b.Status.Phase != v1alpha1.PhaseFailed || condition(b, v1alpha1.ConditionReady).Reason != engine.ReasonDatabaseMissing {
		t.Errorf("status %+v", b.Status)
	}
}

func TestReconcileErrors(t *testing.T) {
	tests := map[string]struct {
		instance client.Object
		err      error
		phase    string
		reason   string
	}{
		"pending":              {instance: instanceObj(provider), err: engine.Pending(engine.ReasonSourceBusy, "busy"), phase: v1alpha1.PhasePending, reason: engine.ReasonSourceBusy},
		"failed":               {instance: instanceObj(provider), err: engine.Failed(engine.ReasonUnsupportedVersion, "old"), phase: v1alpha1.PhaseFailed, reason: engine.ReasonUnsupportedVersion},
		"unsupported provider": {instance: instanceObj("percona-server-mongodb"), phase: v1alpha1.PhaseFailed, reason: engine.ReasonUnsupported},
		"missing instance":     {phase: v1alpha1.PhasePending, reason: engine.ReasonNotReady},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			objs := []client.Object{branchObj()}
			if tt.instance != nil {
				objs = append(objs, tt.instance)
			}
			h := newHarness(t, objs...)
			h.engine.createErr = tt.err
			if res := h.reconcile(t); res.RequeueAfter == 0 {
				t.Error("not requeued")
			}
			b := h.branch(t)
			if b.Status.Phase != tt.phase || condition(b, v1alpha1.ConditionReady).Reason != tt.reason {
				t.Errorf("status %+v", b.Status)
			}
		})
	}
}

func deleteBranch(t *testing.T, h *harness) {
	t.Helper()
	if err := h.client.Delete(context.Background(), h.branch(t)); err != nil {
		t.Fatal(err)
	}
}

func TestReconcileDeletes(t *testing.T) {
	tests := map[string]struct {
		mutate   func(*v1alpha1.Branch)
		instance client.Object
		drops    bool
	}{
		"created": {mutate: func(b *v1alpha1.Branch) {
			b.Status.DatabaseOID = 20001
			b.Status.CreatedAt = &metav1.Time{Time: time.Now()}
		}, instance: instanceObj(provider), drops: true},
		"interrupted": {mutate: func(b *v1alpha1.Branch) {
			b.Status.Phase = v1alpha1.PhasePending
			b.Status.CreateStartedAt = &metav1.Time{Time: time.Now()}
		}, instance: instanceObj(provider), drops: true},
		"never created": {mutate: func(*v1alpha1.Branch) {}, instance: instanceObj(provider)},
		"retained": {mutate: func(b *v1alpha1.Branch) {
			b.Status.DatabaseOID = 20001
			b.Status.CreatedAt = &metav1.Time{Time: time.Now()}
			b.Spec.DeletionPolicy = v1alpha1.DeletionPolicyRetain
		}, instance: instanceObj(provider)},
		"instance gone": {mutate: func(b *v1alpha1.Branch) {
			b.Status.DatabaseOID = 20001
			b.Status.CreatedAt = &metav1.Time{Time: time.Now()}
		}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			b := branchObj()
			b.Finalizers = []string{Finalizer}
			tt.mutate(b)
			objs := []client.Object{b}
			if tt.instance != nil {
				objs = append(objs, tt.instance)
			}
			h := newHarness(t, objs...)
			deleteBranch(t, h)
			h.reconcile(t)
			if (h.engine.deleted == 1) != tt.drops {
				t.Errorf("engine deletes: %d", h.engine.deleted)
			}
			var gone v1alpha1.Branch
			if err := h.client.Get(context.Background(), client.ObjectKeyFromObject(b), &gone); err == nil {
				t.Error("branch still exists")
			}
		})
	}
}

// A create that fails after it started stays recognizable as started, so the
// next reconcile can adopt its database and deleting the Branch drops it.
func TestReconcileKeepsCreateStarted(t *testing.T) {
	h := newHarness(t, instanceObj(provider), branchObj())
	h.r.Engines[engine.Key{Provider: provider, Method: v1alpha1.MethodClone}] = &startedThenFails{}
	if _, err := h.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: "feature-x"}}); err == nil {
		t.Fatal("want the engine's error")
	}
	b := h.branch(t)
	if b.Status.Phase != v1alpha1.PhasePending || b.Status.CreateStartedAt == nil {
		t.Errorf("status %+v", b.Status)
	}
}

type startedThenFails struct{ fakeEngine }

func (*startedThenFails) Create(ctx context.Context, _ engine.Target, _ *v1alpha1.Branch, hooks engine.Hooks) (engine.Result, error) {
	if err := hooks.BeforeCreate(ctx); err != nil {
		return engine.Result{}, err
	}
	return engine.Result{}, errors.New("connection reset")
}

// A Snapshot branch is an Instance of its own: it's deleted, in order, with
// its source, even once the source is gone, and kept with Retain.
func TestReconcileDeletesSnapshotBranches(t *testing.T) {
	snapshotBranch := func(policy string) *v1alpha1.Branch {
		b := branchObj()
		b.Finalizers = []string{Finalizer}
		b.Labels = map[string]string{ProviderLabel: provider}
		b.Spec.Method = v1alpha1.MethodSnapshot
		b.Spec.Source = v1alpha1.BranchSource{}
		b.Spec.Database = ""
		b.Spec.InstanceName = "orders-feature-x"
		b.Spec.DeletionPolicy = policy
		b.Status.CreatedAt = &metav1.Time{Time: time.Now()}
		return b
	}
	tests := map[string]struct {
		branch *v1alpha1.Branch
		drops  bool
	}{
		"source gone":           {branch: snapshotBranch(v1alpha1.DeletionPolicyDelete), drops: true},
		"source gone, retained": {branch: snapshotBranch(v1alpha1.DeletionPolicyRetain)},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, tt.branch)
			h.r.Engines[engine.Key{Provider: provider, Method: v1alpha1.MethodSnapshot}] = h.engine
			deleteBranch(t, h)
			h.reconcile(t)
			if (h.engine.deleted == 1) != tt.drops {
				t.Errorf("engine deletes: %d", h.engine.deleted)
			}
		})
	}
}

func TestReconcileDeleteWaits(t *testing.T) {
	b := branchObj()
	b.Finalizers = []string{Finalizer}
	// An interrupted create: retrying the drop must not forget it.
	b.Status.CreateStartedAt = &metav1.Time{Time: time.Now()}
	h := newHarness(t, b, instanceObj(provider))
	h.engine.deleteErr = engine.Pending(engine.ReasonNotReady, "cluster not ready")
	deleteBranch(t, h)
	if res := h.reconcile(t); res.RequeueAfter != pendingRequeue {
		t.Errorf("requeue %v", res.RequeueAfter)
	}
	if got := h.branch(t); got.Status.Phase != v1alpha1.PhaseDeleting || got.Status.Message != "cluster not ready" {
		t.Errorf("status %+v", got.Status)
	}
	h.engine.deleteErr = nil
	h.reconcile(t)
	if h.engine.deleted != 2 {
		t.Errorf("engine deletes: %d", h.engine.deleted)
	}
	var gone v1alpha1.Branch
	if err := h.client.Get(context.Background(), client.ObjectKeyFromObject(b), &gone); err == nil {
		t.Error("branch still exists")
	}
}
