package cnpg

import (
	"context"
	"slices"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/solanicaio/plugin-branching/backend/api/v1alpha1"
	"github.com/solanicaio/plugin-branching/backend/internal/engine"
)

func progress(id string) *engine.Progress {
	return &engine.Progress{Values: map[string]string{ProgressID: id}}
}

// clonedBranch is a Clone branch as Create left it.
func clonedBranch(t *testing.T, h *harness) *v1alpha1.Branch {
	t.Helper()
	b := newBranch(v1alpha1.SourceConnectionsTerminate)
	res, err := h.engine.Create(context.Background(), target, b, engine.Hooks{})
	if err != nil {
		t.Fatal(err)
	}
	b.Status.Database, b.Status.DatabaseOID = res.Database, res.DatabaseOID
	return b
}

func (f *fakeSession) oidOf(name string) int64 {
	for _, d := range f.dbs {
		if d.name == name {
			return d.oid
		}
	}
	return 0
}

func TestCloneReset(t *testing.T) {
	h := readyHarness(t, 1)
	b := clonedBranch(t, h)
	old := b.Status.DatabaseOID

	res, err := h.engine.Reset(context.Background(), target, b, progress("op"))
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(h.session.dropped, []string{"app_feature_x"}) || res.Database != "app_feature_x" || res.DatabaseOID == old {
		t.Errorf("dropped %v, result %+v", h.session.dropped, res)
	}
	if h.session.comments["app_feature_x"] != marker(b) {
		t.Error("the new clone isn't marked as the branch's")
	}
}

func TestCloneResetRefusesAnotherDatabase(t *testing.T) {
	h := readyHarness(t, 1)
	b := clonedBranch(t, h)
	b.Status.DatabaseOID = 1
	h.session.comments["app_feature_x"] = ""
	_, err := h.engine.Reset(context.Background(), target, b, progress("op"))
	wantFailed(t, err, engine.ReasonDatabaseExists)
	if len(h.session.dropped) != 0 {
		t.Error("dropped a database that isn't the branch's")
	}
}

func TestClonePromote(t *testing.T) {
	h := readyHarness(t, 1)
	b := clonedBranch(t, h)
	branchOID := b.Status.DatabaseOID
	h.session.sessions = 1
	p := progress("op")

	if err := h.engine.Promote(context.Background(), target, b, p); err != nil {
		t.Fatal(err)
	}
	aside := asideName("app", "pre", "op")
	if !slices.Equal(h.session.renames, []string{"app>" + aside, "app_feature_x>app"}) || !slices.Equal(h.session.dropped, []string{aside}) {
		t.Errorf("renames %v, dropped %v", h.session.renames, h.session.dropped)
	}
	if h.session.oidOf("app") != branchOID || h.session.terminated != 1 {
		t.Errorf("app is %d, terminated %d", h.session.oidOf("app"), h.session.terminated)
	}
	// Deleting the branch mustn't drop what is the source now.
	if _, marked := h.session.comments["app"]; marked {
		t.Error("the promoted database is still marked as the branch's")
	}
	// Done steps aren't redone.
	if err := h.engine.Promote(context.Background(), target, b, p); err != nil || len(h.session.renames) != 2 || len(h.session.dropped) != 1 {
		t.Errorf("rerun: %v, renames %v, dropped %v", err, h.session.renames, h.session.dropped)
	}
}

func TestCloneRestorePointAndRollback(t *testing.T) {
	h := readyHarness(t, 1)
	rp := &v1alpha1.RestorePoint{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "rp1", UID: "rp-uid"},
		Spec:       v1alpha1.RestorePointSpec{InstanceRef: v1alpha1.InstanceReference{Name: instance}, Method: v1alpha1.MethodClone, Database: "app"},
	}
	res, err := h.engine.CreateRestorePoint(context.Background(), target, rp, progress("rp"))
	if err != nil {
		t.Fatal(err)
	}
	saved := derivedName("app", "rp", "rp-uid")
	if res.Database != saved || res.DatabaseOID != h.session.oidOf(saved) {
		t.Fatalf("result %+v", res)
	}
	rp.Status.Database, rp.Status.DatabaseOID, rp.Status.Phase = res.Database, res.DatabaseOID, v1alpha1.PhaseReady

	h.session.renames, h.session.dropped = nil, nil
	if err := h.engine.Rollback(context.Background(), target, rp, progress("op")); err != nil {
		t.Fatal(err)
	}
	aside := asideName("app", "rb", "op")
	if !slices.Equal(h.session.renames, []string{"app>" + aside}) || !slices.Equal(h.session.dropped, []string{aside}) {
		t.Errorf("renames %v, dropped %v", h.session.renames, h.session.dropped)
	}
	if h.session.oidOf("app") == 0 || h.session.oidOf(saved) != rp.Status.DatabaseOID {
		t.Error("app wasn't cloned back, or the restore point is gone")
	}

	if err := h.engine.DeleteRestorePoint(context.Background(), target, rp); err != nil {
		t.Fatal(err)
	}
	if h.session.oidOf(saved) != 0 || h.session.oidOf("app") == 0 {
		t.Errorf("databases left %v", h.session.dbs)
	}
}

func TestCloneRollbackNeedsTheRestorePoint(t *testing.T) {
	h := readyHarness(t, 1)
	rp := &v1alpha1.RestorePoint{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "rp1", UID: "rp-uid"},
		Spec:       v1alpha1.RestorePointSpec{Method: v1alpha1.MethodClone, Database: "app"},
		Status:     v1alpha1.RestorePointStatus{Database: derivedName("app", "rp", "rp-uid"), DatabaseOID: 42},
	}
	wantFailed(t, h.engine.Rollback(context.Background(), target, rp, progress("op")), engine.ReasonDatabaseMissing)
	if len(h.session.renames) != 0 {
		t.Error("set the database aside")
	}
}
