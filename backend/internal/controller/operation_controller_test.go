package controller

import (
	"context"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/solanicaio/plugin-branching/backend/api/v1alpha1"
	"github.com/solanicaio/plugin-branching/backend/internal/engine"
)

// fakeOps is an engine with operations, counting them.
type fakeOps struct {
	fakeEngine
	resets, promotes, rollbacks int
	promoteErr                  error
	// rollbackOIDs, when set, are the replaced and restored databases' OIDs
	// a Clone rollback records.
	rollbackOIDs []string
}

func (f *fakeOps) Reset(context.Context, engine.Target, *v1alpha1.Branch, *engine.Progress) (engine.Result, error) {
	f.resets++
	return engine.Result{CreatedAt: time.Date(2026, 11, 10, 13, 0, 0, 0, time.UTC), Database: "app_feature_x", DatabaseOID: 99}, nil
}

func (f *fakeOps) Promote(context.Context, engine.Target, *v1alpha1.Branch, *engine.Progress) error {
	f.promotes++
	return f.promoteErr
}

func (f *fakeOps) CreateRestorePoint(context.Context, engine.Target, *v1alpha1.RestorePoint, *engine.Progress) (engine.RestorePointResult, error) {
	return engine.RestorePointResult{}, nil
}

func (f *fakeOps) DeleteRestorePoint(context.Context, engine.Target, *v1alpha1.RestorePoint) error {
	return nil
}

func (f *fakeOps) Rollback(ctx context.Context, _ engine.Target, _ *v1alpha1.RestorePoint, p *engine.Progress) error {
	f.rollbacks++
	if len(f.rollbackOIDs) == 2 {
		return p.Set(ctx, engine.ProgressReplacedOID, f.rollbackOIDs[0], engine.ProgressRestoredOID, f.rollbackOIDs[1])
	}
	return nil
}

type opHarness struct {
	r      *OperationReconciler
	client client.Client
	ops    *fakeOps
}

func newOpHarness(t *testing.T, objs ...client.Object) *opHarness {
	t.Helper()
	c := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(objs...).
		WithStatusSubresource(&v1alpha1.Branch{}, &v1alpha1.Operation{}, &v1alpha1.RestorePoint{}).
		WithIndex(&v1alpha1.Operation{}, OperationInstanceIndex, func(o client.Object) []string {
			return []string{o.(*v1alpha1.Operation).Spec.InstanceRef.Name}
		}).
		WithIndex(&v1alpha1.Branch{}, InstanceIndex, func(o client.Object) []string {
			return []string{o.(*v1alpha1.Branch).Spec.InstanceRef.Name}
		}).Build()
	ops := &fakeOps{fakeEngine: fakeEngine{client: c}}
	return &opHarness{
		r:      NewOperationReconciler(c, c, map[engine.Key]engine.Engine{{Provider: provider, Method: v1alpha1.MethodClone}: ops}),
		client: c,
		ops:    ops,
	}
}

func (h *opHarness) reconcile(t *testing.T, name string) ctrl.Result {
	t.Helper()
	res, err := h.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: name}})
	if err != nil {
		t.Fatalf("reconcile %s: %v", name, err)
	}
	return res
}

func (h *opHarness) op(t *testing.T, name string) *v1alpha1.Operation {
	t.Helper()
	var op v1alpha1.Operation
	if err := h.client.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: name}, &op); err != nil {
		t.Fatal(err)
	}
	return &op
}

func operation(name string, typ string, created time.Time) *v1alpha1.Operation {
	op := &v1alpha1.Operation{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, UID: types.UID(name + "-uid"), CreationTimestamp: metav1.NewTime(created)},
		Spec:       v1alpha1.OperationSpec{Type: typ, InstanceRef: v1alpha1.InstanceReference{Name: "orders"}},
	}
	if typ == v1alpha1.OperationRollback {
		op.Spec.RestorePointRef = &v1alpha1.LocalReference{Name: "rp1"}
	} else {
		op.Spec.BranchRef = &v1alpha1.LocalReference{Name: "feature-x"}
	}
	return op
}

func readyBranch() *v1alpha1.Branch {
	b := branchObj()
	b.Status.Phase = v1alpha1.PhaseReady
	b.Status.CreatedAt = &metav1.Time{Time: time.Date(2026, 11, 10, 12, 0, 0, 0, time.UTC)}
	b.Status.Database, b.Status.DatabaseOID = "app_feature_x", 42
	return b
}

func TestOperationsRunOneAtATime(t *testing.T) {
	t0 := time.Date(2026, 11, 10, 12, 0, 0, 0, time.UTC)
	h := newOpHarness(t, instanceObj(provider), readyBranch(),
		operation("second", v1alpha1.OperationReset, t0.Add(time.Second)),
		operation("first", v1alpha1.OperationReset, t0))

	if res := h.reconcile(t, "second"); res.RequeueAfter == 0 || h.ops.resets != 0 {
		t.Fatalf("the later operation ran first: %+v", res)
	}
	if op := h.op(t, "second"); op.Status.Phase != v1alpha1.OperationPending || op.Status.Message != "waiting for operation first" {
		t.Errorf("second: %s %q", op.Status.Phase, op.Status.Message)
	}

	h.reconcile(t, "first")
	first := h.op(t, "first")
	if first.Status.Phase != v1alpha1.OperationSucceeded || h.ops.resets != 1 {
		t.Fatalf("first: %s %q, resets %d", first.Status.Phase, first.Status.Message, h.ops.resets)
	}
	var b v1alpha1.Branch
	_ = h.client.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: "feature-x"}, &b)
	if b.Status.Phase != v1alpha1.PhaseReady || b.Status.Resets != 1 || b.Status.DatabaseOID != 99 {
		t.Errorf("branch %+v", b.Status)
	}

	// A finished operation isn't run again.
	h.reconcile(t, "first")
	h.reconcile(t, "second")
	if h.ops.resets != 2 || h.op(t, "second").Status.Phase != v1alpha1.OperationSucceeded {
		t.Errorf("resets %d", h.ops.resets)
	}
}

func TestPromoteTakesARestorePointFirst(t *testing.T) {
	h := newOpHarness(t, instanceObj(provider), readyBranch(), operation("promote", v1alpha1.OperationPromote, time.Now()))

	h.reconcile(t, "promote")
	op := h.op(t, "promote")
	if op.Status.RestorePoint == "" || h.ops.promotes != 0 {
		t.Fatalf("promoted before taking a restore point: %+v", op.Status)
	}
	var rp v1alpha1.RestorePoint
	if err := h.client.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: op.Status.RestorePoint}, &rp); err != nil {
		t.Fatal(err)
	}
	if rp.Spec.Method != v1alpha1.MethodClone || rp.Spec.Database != "app" || rp.Spec.InstanceRef.Name != "orders" {
		t.Errorf("restore point %+v", rp.Spec)
	}

	// The restore point controller readies it.
	rp.Status.Phase = v1alpha1.PhaseReady
	if err := h.client.Status().Update(context.Background(), &rp); err != nil {
		t.Fatal(err)
	}
	h.reconcile(t, "promote")
	op = h.op(t, "promote")
	if op.Status.Phase != v1alpha1.OperationSucceeded || h.ops.promotes != 1 {
		t.Fatalf("promote: %s %q", op.Status.Phase, op.Status.Message)
	}
	var b v1alpha1.Branch
	_ = h.client.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: "feature-x"}, &b)
	if b.Status.Phase != v1alpha1.PhasePromoted || b.Status.PromotedAt == nil {
		t.Errorf("branch %+v", b.Status)
	}

	// A promoted branch isn't promoted again.
	again := operation("again", v1alpha1.OperationPromote, time.Now())
	if err := h.client.Create(context.Background(), again); err != nil {
		t.Fatal(err)
	}
	h.reconcile(t, "again")
	if op := h.op(t, "again"); op.Status.Phase != v1alpha1.OperationFailed || h.ops.promotes != 1 {
		t.Errorf("again: %s %q", op.Status.Phase, op.Status.Message)
	}
}

// refusingOps can't promote.
type refusingOps struct{ *fakeOps }

func (r refusingOps) CanPromote(context.Context, engine.Target, *v1alpha1.Branch) error {
	return engine.Failed(engine.ReasonUnsupported, "can't promote")
}

func TestPromoteRefusedBeforeTheRestorePoint(t *testing.T) {
	h := newOpHarness(t, instanceObj(provider), readyBranch(), operation("promote", v1alpha1.OperationPromote, time.Now()))
	h.r = NewOperationReconciler(h.client, h.client, map[engine.Key]engine.Engine{{Provider: provider, Method: v1alpha1.MethodClone}: refusingOps{h.ops}})

	h.reconcile(t, "promote")
	op := h.op(t, "promote")
	if op.Status.Phase != v1alpha1.OperationFailed || op.Status.RestorePoint != "" || h.ops.promotes != 0 {
		t.Fatalf("promote: %s %q, restore point %q", op.Status.Phase, op.Status.Message, op.Status.RestorePoint)
	}
	var rps v1alpha1.RestorePointList
	if err := h.client.List(context.Background(), &rps); err != nil || len(rps.Items) != 0 {
		t.Errorf("restore points taken for a refused promotion: %d (%v)", len(rps.Items), err)
	}
}

func TestRollbackWaitsForTheRestorePoint(t *testing.T) {
	rp := &v1alpha1.RestorePoint{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "rp1"},
		Spec:       v1alpha1.RestorePointSpec{InstanceRef: v1alpha1.InstanceReference{Name: "orders"}, Method: v1alpha1.MethodClone, Database: "app"},
		Status:     v1alpha1.RestorePointStatus{Phase: v1alpha1.PhaseCreating},
	}
	h := newOpHarness(t, instanceObj(provider), rp, operation("rollback", v1alpha1.OperationRollback, time.Now()))
	if res := h.reconcile(t, "rollback"); res.RequeueAfter == 0 || h.ops.rollbacks != 0 {
		t.Fatalf("rolled back to a restore point that isn't ready: %+v", res)
	}
	rp.Status.Phase = v1alpha1.PhaseReady
	if err := h.client.Status().Update(context.Background(), rp); err != nil {
		t.Fatal(err)
	}
	h.reconcile(t, "rollback")
	if op := h.op(t, "rollback"); op.Status.Phase != v1alpha1.OperationSucceeded || h.ops.rollbacks != 1 {
		t.Errorf("rollback: %s %q", op.Status.Phase, op.Status.Message)
	}
}

func TestBoundedName(t *testing.T) {
	long := "a-very-long-instance-name-that-goes-on-before-a-very-long-branch-name"
	if n := boundedName(long, "uid"); len(n) > 63 || n[len(n)-len(shortID("uid"))-1:] != "-"+shortID("uid") {
		t.Errorf("%q", n)
	}
}

func TestDeletingWhatAnOperationUses(t *testing.T) {
	rp := &v1alpha1.RestorePoint{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "rp1", Finalizers: []string{RestorePointFinalizer}},
		Spec:       v1alpha1.RestorePointSpec{InstanceRef: v1alpha1.InstanceReference{Name: "orders"}, Method: v1alpha1.MethodClone, Database: "app"},
		Status:     v1alpha1.RestorePointStatus{Phase: v1alpha1.PhaseReady},
	}
	op := operation("rollback", v1alpha1.OperationRollback, time.Now())
	// The rollback has begun swapping.
	op.Status.Phase = v1alpha1.OperationRunning
	op.Status.Progress = map[string]string{engineProgressID: "rollback-uid", "aside.done": "true"}
	h := newOpHarness(t, instanceObj(provider), rp, op)
	rpr := NewRestorePointReconciler(h.client, h.client, h.r.Engines)
	if err := h.client.Delete(context.Background(), rp); err != nil {
		t.Fatal(err)
	}

	// The restore point stays while the rollback runs, which finishes.
	res, err := rpr.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: "rp1"}})
	if err != nil || res.RequeueAfter == 0 {
		t.Fatalf("restore point: %v %+v", err, res)
	}
	var got v1alpha1.RestorePoint
	if err := h.client.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: "rp1"}, &got); err != nil || got.Status.Message != "deleting after operation rollback" {
		t.Fatalf("restore point: %v %q", err, got.Status.Message)
	}
	h.reconcile(t, "rollback")
	if op := h.op(t, "rollback"); op.Status.Phase != v1alpha1.OperationSucceeded || h.ops.rollbacks != 1 {
		t.Fatalf("rollback: %s %q", op.Status.Phase, op.Status.Message)
	}
	if _, err := rpr.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: "rp1"}}); err != nil {
		t.Fatal(err)
	}
	if err := h.client.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: "rp1"}, &got); err == nil {
		t.Error("restore point not deleted")
	}

	// One not begun fails instead.
	rp2 := rp.DeepCopy()
	rp2.ResourceVersion, rp2.DeletionTimestamp = "", nil
	if err := h.client.Create(context.Background(), rp2); err != nil {
		t.Fatal(err)
	}
	if err := h.client.Delete(context.Background(), rp2); err != nil {
		t.Fatal(err)
	}
	if err := h.client.Create(context.Background(), operation("later", v1alpha1.OperationRollback, time.Now())); err != nil {
		t.Fatal(err)
	}
	h.reconcile(t, "later")
	if op := h.op(t, "later"); op.Status.Phase != v1alpha1.OperationFailed || h.ops.rollbacks != 1 {
		t.Errorf("later: %s %q", op.Status.Phase, op.Status.Message)
	}
}

// Rolling back a branch's database moves the branch to the restored one;
// other branches, and a promoted one, keep theirs.
func TestRollbackMovesTheBranch(t *testing.T) {
	rp := &v1alpha1.RestorePoint{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "rp1"},
		Spec:       v1alpha1.RestorePointSpec{InstanceRef: v1alpha1.InstanceReference{Name: "orders"}, Method: v1alpha1.MethodClone, Database: "app_feature_x"},
		Status:     v1alpha1.RestorePointStatus{Phase: v1alpha1.PhaseReady},
	}
	other := readyBranch()
	other.Name, other.Status.Database, other.Status.DatabaseOID = "other", "app_other", 43
	promoted := readyBranch()
	promoted.Name, promoted.Status.PromotedAt = "promoted", &metav1.Time{Time: time.Now()}
	h := newOpHarness(t, instanceObj(provider), rp, readyBranch(), other, promoted, operation("rollback", v1alpha1.OperationRollback, time.Now()))
	h.ops.rollbackOIDs = []string{"42", "77"}

	h.reconcile(t, "rollback")
	if op := h.op(t, "rollback"); op.Status.Phase != v1alpha1.OperationSucceeded {
		t.Fatalf("rollback: %s %q", op.Status.Phase, op.Status.Message)
	}
	for name, want := range map[string]int64{"feature-x": 77, "other": 43, "promoted": 42} {
		var b v1alpha1.Branch
		if err := h.client.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: name}, &b); err != nil {
			t.Fatal(err)
		}
		if b.Status.DatabaseOID != want {
			t.Errorf("%s: OID %d, want %d", name, b.Status.DatabaseOID, want)
		}
	}
}

// A Clone branch's database is deleted only once no rollback may still be
// moving it to a restored database.
func TestBlocksDeleting(t *testing.T) {
	clone := readyBranch()
	snapshot := readyBranch()
	snapshot.Spec.Method = v1alpha1.MethodSnapshot
	rollback := operation("rollback", v1alpha1.OperationRollback, time.Now())
	resetOther := operation("reset", v1alpha1.OperationReset, time.Now())
	resetOther.Spec.BranchRef.Name = "other"
	resetThis := operation("reset", v1alpha1.OperationReset, time.Now())

	for _, tc := range []struct {
		name   string
		branch *v1alpha1.Branch
		op     *v1alpha1.Operation
		want   bool
	}{
		{"clone, rollback", clone, rollback, true},
		{"clone, its own reset", clone, resetThis, true},
		{"clone, another branch's reset", clone, resetOther, false},
		{"snapshot, rollback", snapshot, rollback, false},
		{"snapshot, its own reset", snapshot, resetThis, true},
	} {
		if got := blocksDeleting(tc.branch)(tc.op); got != tc.want {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}
