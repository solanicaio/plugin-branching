package main

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/solanicaio/plugin-branching/backend/api/v1alpha1"
)

func readyBranchOf(name string, method string) *v1alpha1.Branch {
	b := branchOf("orders", name, "app_"+name)
	b.Spec.Method = method
	if method == v1alpha1.MethodSnapshot {
		b.Spec.InstanceName = "orders-" + name
	}
	b.Status.CreatedAt = &metav1.Time{Time: time.Now()}
	return b
}

func operations(t *testing.T, kube client.Client) []v1alpha1.Operation {
	t.Helper()
	var list v1alpha1.OperationList
	if err := kube.List(context.Background(), &list); err != nil {
		t.Fatal(err)
	}
	return list.Items
}

func TestResetAndPromote(t *testing.T) {
	s, kube, api := newTestServerWithAPI(t, readyBranchOf("dev", v1alpha1.MethodSnapshot), readyBranchOf("clone", v1alpha1.MethodClone))

	// Resetting a Snapshot branch replaces its instance's data.
	if rec := do(t, s, http.MethodPost, "/api/branches/dev/reset"+query, "manager", ""); rec.Code != http.StatusForbidden {
		t.Errorf("manager reset: %d %s", rec.Code, rec.Body)
	}
	if api.dryRuns[0] != "PATCH /v1/clusters/main/namespaces/team-a/instances/orders-dev" {
		t.Errorf("dry runs %v", api.dryRuns)
	}
	rec := do(t, s, http.MethodPost, "/api/branches/dev/reset"+query, "creator", "")
	if rec.Code != http.StatusCreated {
		t.Fatalf("reset: %d %s", rec.Code, rec.Body)
	}
	// A Clone branch's database is the caller's to drop already.
	if rec := do(t, s, http.MethodPost, "/api/branches/clone/reset"+query, "manager", ""); rec.Code != http.StatusCreated {
		t.Errorf("clone reset: %d %s", rec.Code, rec.Body)
	}

	// Promoting replaces the main instance's data.
	if rec := do(t, s, http.MethodPost, "/api/branches/clone/promote"+query, "manager", ""); rec.Code != http.StatusForbidden {
		t.Errorf("manager promote: %d %s", rec.Code, rec.Body)
	}
	if rec := do(t, s, http.MethodPost, "/api/branches/clone/promote"+query, "creator", ""); rec.Code != http.StatusCreated {
		t.Errorf("promote: %d %s", rec.Code, rec.Body)
	}

	ops := operations(t, kube)
	if len(ops) != 3 {
		t.Fatalf("operations %v", ops)
	}
	for _, op := range ops {
		if op.Spec.InstanceRef.Name != "orders" || op.Spec.BranchRef == nil || !strings.HasPrefix(op.Name, strings.ToLower(op.Spec.Type)+"-"+op.Spec.BranchRef.Name+"-") {
			t.Errorf("operation %s %+v", op.Name, op.Spec)
		}
	}

	if rec := do(t, s, http.MethodPost, "/api/branches/missing/reset"+query, "creator", ""); rec.Code != http.StatusNotFound {
		t.Errorf("missing: %d", rec.Code)
	}
}

func TestOperationsNeedAReadyBranch(t *testing.T) {
	promoted := readyBranchOf("done", v1alpha1.MethodClone)
	promoted.Status.PromotedAt = &metav1.Time{Time: time.Now()}
	creating := readyBranchOf("new", v1alpha1.MethodClone)
	creating.Status.CreatedAt = nil
	s, kube, _ := newTestServerWithAPI(t, promoted, creating)
	for _, path := range []string{"/api/branches/done/promote", "/api/branches/new/reset"} {
		if rec := do(t, s, http.MethodPost, path+query, "creator", ""); rec.Code != http.StatusConflict {
			t.Errorf("%s: %d %s", path, rec.Code, rec.Body)
		}
	}
	if len(operations(t, kube)) != 0 {
		t.Error("created an operation")
	}
}

func TestCreateRestorePoint(t *testing.T) {
	s, kube, _ := newTestServerWithAPI(t)
	for body, want := range map[string]int{
		`{"method":"Clone"}`:                     http.StatusBadRequest,
		`{"method":"Snapshot","database":"app"}`: http.StatusBadRequest,
		`{"method":"Other"}`:                     http.StatusBadRequest,
		`{"name":"Not_A_Name"}`:                  http.StatusBadRequest,
	} {
		if rec := do(t, s, http.MethodPost, "/api/restore-points"+query, "manager", body); rec.Code != want {
			t.Errorf("%s: %d %s", body, rec.Code, rec.Body)
		}
	}
	if rec := do(t, s, http.MethodPost, "/api/restore-points"+query, "reader", `{}`); rec.Code != http.StatusForbidden {
		t.Errorf("reader: %d", rec.Code)
	}

	rec := do(t, s, http.MethodPost, "/api/restore-points"+query, "manager", `{}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create: %d %s", rec.Code, rec.Body)
	}
	var view restorePointView
	_ = json.Unmarshal(rec.Body.Bytes(), &view)
	if view.Method != v1alpha1.MethodSnapshot || !strings.HasPrefix(view.Name, "orders-") {
		t.Errorf("view %+v", view)
	}
	rec = do(t, s, http.MethodPost, "/api/restore-points"+query, "manager", `{"name":"before","method":"Clone","database":"app"}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create: %d %s", rec.Code, rec.Body)
	}
	if rec := do(t, s, http.MethodPost, "/api/restore-points"+query, "manager", `{"name":"before","method":"Clone","database":"app"}`); rec.Code != http.StatusConflict {
		t.Errorf("duplicate: %d", rec.Code)
	}
	var rp v1alpha1.RestorePoint
	if err := kube.Get(context.Background(), client.ObjectKey{Namespace: "team-a", Name: "before"}, &rp); err != nil {
		t.Fatal(err)
	}
	if rp.Spec.InstanceRef.Name != "orders" || rp.Spec.Database != "app" {
		t.Errorf("restore point %+v", rp.Spec)
	}
}

func TestRollbackAndDeleteRestorePoint(t *testing.T) {
	rp := &v1alpha1.RestorePoint{
		ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "rp1"},
		Spec:       v1alpha1.RestorePointSpec{InstanceRef: v1alpha1.InstanceReference{Name: "orders"}, Method: v1alpha1.MethodSnapshot},
		Status:     v1alpha1.RestorePointStatus{Phase: v1alpha1.PhaseCreating},
	}
	other := &v1alpha1.RestorePoint{
		ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "rp2"},
		Spec:       v1alpha1.RestorePointSpec{InstanceRef: v1alpha1.InstanceReference{Name: "other"}},
		Status:     v1alpha1.RestorePointStatus{Phase: v1alpha1.PhaseReady},
	}
	s, kube, api := newTestServerWithAPI(t, rp, other)

	if rec := do(t, s, http.MethodPost, "/api/restore-points/rp1/rollback"+query, "creator", ""); rec.Code != http.StatusConflict {
		t.Errorf("not ready: %d", rec.Code)
	}
	rp.Status.Phase = v1alpha1.PhaseReady
	if err := kube.Status().Update(context.Background(), rp); err != nil {
		if err := kube.Update(context.Background(), rp); err != nil {
			t.Fatal(err)
		}
	}
	if rec := do(t, s, http.MethodPost, "/api/restore-points/rp1/rollback"+query, "manager", ""); rec.Code != http.StatusForbidden {
		t.Errorf("manager: %d", rec.Code)
	}
	rec := do(t, s, http.MethodPost, "/api/restore-points/rp1/rollback"+query, "creator", "")
	if rec.Code != http.StatusCreated {
		t.Fatalf("rollback: %d %s", rec.Code, rec.Body)
	}
	if last := api.dryRuns[len(api.dryRuns)-1]; last != "PATCH /v1/clusters/main/namespaces/team-a/instances/orders" {
		t.Errorf("dry run %s", last)
	}
	if ops := operations(t, kube); len(ops) != 1 || ops[0].Spec.RestorePointRef == nil || ops[0].Spec.RestorePointRef.Name != "rp1" {
		t.Errorf("operations %+v", ops)
	}

	// Another instance's restore point isn't found through this one.
	for _, method := range []string{http.MethodPost, http.MethodDelete} {
		path := "/api/restore-points/rp2"
		if method == http.MethodPost {
			path += "/rollback"
		}
		if rec := do(t, s, method, path+query, "creator", ""); rec.Code != http.StatusNotFound {
			t.Errorf("%s %s: %d", method, path, rec.Code)
		}
	}
	// The rollback uses it; then it's the only copy of what it keeps, which
	// only who may change the instance deletes.
	if rec := do(t, s, http.MethodDelete, "/api/restore-points/rp1"+query, "creator", ""); rec.Code != http.StatusConflict {
		t.Errorf("delete while rolling back: %d %s", rec.Code, rec.Body)
	}
	op := operations(t, kube)[0]
	op.Status.Phase = v1alpha1.OperationSucceeded
	if err := kube.Update(context.Background(), &op); err != nil {
		t.Fatal(err)
	}
	if rec := do(t, s, http.MethodDelete, "/api/restore-points/rp1"+query, "manager", ""); rec.Code != http.StatusForbidden {
		t.Errorf("manager delete: %d %s", rec.Code, rec.Body)
	}
	if rec := do(t, s, http.MethodDelete, "/api/restore-points/rp1"+query, "creator", ""); rec.Code != http.StatusNoContent {
		t.Errorf("delete: %d %s", rec.Code, rec.Body)
	}
}

func TestDeleteBranchWhileInUse(t *testing.T) {
	s, kube, _ := newTestServerWithAPI(t, readyBranchOf("clone", v1alpha1.MethodClone))
	if rec := do(t, s, http.MethodPost, "/api/branches/clone/reset"+query, "manager", ""); rec.Code != http.StatusCreated {
		t.Fatalf("reset: %d", rec.Code)
	}
	if rec := do(t, s, http.MethodDelete, "/api/branches/clone"+query, "manager", ""); rec.Code != http.StatusConflict {
		t.Errorf("delete while resetting: %d %s", rec.Code, rec.Body)
	}
	op := operations(t, kube)[0]
	op.Status.Phase = v1alpha1.OperationFailed
	if err := kube.Update(context.Background(), &op); err != nil {
		t.Fatal(err)
	}
	if rec := do(t, s, http.MethodDelete, "/api/branches/clone"+query, "manager", ""); rec.Code != http.StatusNoContent {
		t.Errorf("delete: %d %s", rec.Code, rec.Body)
	}
}
