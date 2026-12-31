package cnpg

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/solanicaio/plugin-branching/backend/api/v1alpha1"
	"github.com/solanicaio/plugin-branching/backend/internal/engine"
)

const (
	ns       = "team-a"
	instance = "orders"
)

var target = engine.Target{Namespace: ns, Instance: instance}

type fakeSession struct {
	info       serverInfo
	dbs        []dbInfo
	members    map[string]bool
	roles      map[string]bool
	sessions   int
	terminated int
	// cloneErrs are returned by successive cloneDatabase calls.
	cloneErrs []error
	clones    int
	comments  map[string]string
	dropped   []string
	nextOID   int64
	// lsn is a primary's current WAL position; replayed a standby's.
	lsn         string
	replayed    string
	checkpoints int
	// checkpointsAtTerminate is checkpoints when sessions were last terminated.
	checkpointsAtTerminate int
	renames                []string
}

func newFakeSession() *fakeSession {
	return &fakeSession{
		info: serverInfo{versionNum: 180006, version: "18.6", configCopyMethod: "copy"},
		dbs: []dbInfo{
			{oid: 5, name: "postgres", owner: "postgres", ownerSuper: true},
			{oid: 16384, name: "app", owner: "app"},
		},
		members:  map[string]bool{"app": true},
		roles:    map[string]bool{"app": true, "postgres": true, signalRole: true, checkpointRole: true, roleName: true},
		comments: map[string]string{},
		nextOID:  20000,
	}
}

func (f *fakeSession) server(context.Context) (serverInfo, error) { return f.info, nil }

func (f *fakeSession) databases(_ context.Context, name string, _ bool) ([]dbInfo, error) {
	var out []dbInfo
	for _, d := range f.dbs {
		if name == "" || d.name == name {
			if c, ok := f.comments[d.name]; ok {
				d.comment = c
			}
			out = append(out, d)
		}
	}
	return out, nil
}

func (f *fakeSession) existingRoles(_ context.Context, names []string) ([]string, error) {
	var out []string
	for _, n := range names {
		if f.roles[n] {
			out = append(out, n)
		}
	}
	return out, nil
}

func (f *fakeSession) canActAs(_ context.Context, role string) (bool, error) {
	return f.members[role], nil
}

func (f *fakeSession) otherSessions(context.Context, string) (int, error) { return f.sessions, nil }

func (f *fakeSession) terminateOtherSessions(context.Context, string) (int, error) {
	f.checkpointsAtTerminate = f.checkpoints
	n := f.sessions
	f.terminated += n
	f.sessions = 0
	return n, nil
}

func (f *fakeSession) cloneDatabase(_ context.Context, name, _, owner string) error {
	f.clones++
	if len(f.cloneErrs) > 0 {
		err := f.cloneErrs[0]
		f.cloneErrs = f.cloneErrs[1:]
		if err != nil {
			return err
		}
	}
	f.nextOID++
	f.dbs = append(f.dbs, dbInfo{oid: f.nextOID, name: name, owner: owner})
	return nil
}

func (f *fakeSession) commentDatabase(_ context.Context, name, comment string) error {
	f.comments[name] = comment
	return nil
}

func (f *fakeSession) dropDatabase(_ context.Context, name string) error {
	f.dropped = append(f.dropped, name)
	f.dbs = slices.DeleteFunc(f.dbs, func(d dbInfo) bool { return d.name == name })
	return nil
}

func (f *fakeSession) renameDatabase(_ context.Context, from, to string) error {
	if f.sessions > 0 {
		f.sessions = 0
		return &pgconn.PgError{Code: sqlStateObjectInUse}
	}
	for i := range f.dbs {
		if f.dbs[i].name == from {
			f.dbs[i].name = to
			if c, ok := f.comments[from]; ok {
				delete(f.comments, from)
				f.comments[to] = c
			}
			f.renames = append(f.renames, from+">"+to)
			return nil
		}
	}
	return fmt.Errorf("database %q does not exist", from)
}

func (f *fakeSession) clearComment(_ context.Context, name string) error {
	delete(f.comments, name)
	return nil
}

func (f *fakeSession) currentLSN(context.Context) (string, error) { return f.lsn, nil }

func (f *fakeSession) replayedTo(_ context.Context, lsn string) (bool, error) {
	return f.replayed >= lsn, nil
}

func (f *fakeSession) checkpoint(context.Context) error {
	f.checkpoints++
	return nil
}

func (f *fakeSession) close(context.Context) {}

func newScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	for _, gvk := range []schema.GroupVersionKind{ClusterGVK, DatabaseRoleGVK, DatabaseGVK} {
		s.AddKnownTypeWithName(gvk, &unstructured.Unstructured{})
		s.AddKnownTypeWithName(gvk.GroupVersion().WithKind(gvk.Kind+"List"), &unstructured.UnstructuredList{})
	}
	return s
}

func clusterObj(instances int64, ready bool) *unstructured.Unstructured {
	status := "False"
	if ready {
		status = "True"
	}
	obj := &unstructured.Unstructured{Object: map[string]any{
		"spec": map[string]any{
			"instances": instances,
			"bootstrap": map[string]any{"initdb": map[string]any{"database": "app", "owner": "app"}},
		},
		"status": map[string]any{
			"conditions": []any{map[string]any{"type": "Ready", "status": status}},
		},
	}}
	obj.SetGroupVersionKind(ClusterGVK)
	obj.SetNamespace(ns)
	obj.SetName(instance)
	obj.SetUID("cluster-uid")
	return obj
}

// appliedRole is the branching role as the operator reports it once applied.
func appliedRole(memberships ...string) *unstructured.Unstructured {
	role := desiredRole(clusterFrom(clusterObj(1, true)), memberships)
	role.SetGeneration(1)
	_ = unstructured.SetNestedField(role.Object, true, "status", "applied")
	_ = unstructured.SetNestedField(role.Object, int64(1), "status", "observedGeneration")
	return role
}

// appliedDatabase is the role's database as the operator reports it once created.
func appliedDatabase() *unstructured.Unstructured {
	db := desiredDatabase(clusterFrom(clusterObj(1, true)))
	_ = unstructured.SetNestedField(db.Object, true, "status", "applied")
	return db
}

func roleSecret() *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: instance + "-oe-branching"},
		Data:       map[string][]byte{"username": []byte(roleName), "password": []byte("secret")},
	}
}

type harness struct {
	engine  *Engine
	client  client.Client
	session *fakeSession
	dialed  []string
}

func newHarness(t *testing.T, objs ...client.Object) *harness {
	t.Helper()
	c := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(objs...).Build()
	h := &harness{client: c, session: newFakeSession()}
	clock := time.Date(2026, 11, 10, 12, 0, 0, 0, time.UTC)
	h.engine = &Engine{
		reader: c,
		writer: c,
		dial: func(_ context.Context, _ cluster, database, user, _ string) (session, error) {
			h.dialed = append(h.dialed, user+"@"+database)
			return h.session, nil
		},
		now: func() time.Time {
			clock = clock.Add(100 * time.Millisecond)
			return clock
		},
		sleep:         func(time.Duration) {},
		cloneAttempts: 3,
	}
	return h
}

func readyHarness(t *testing.T, instances int64) *harness {
	return newHarness(t, clusterObj(instances, true), roleSecret(), appliedRole("app", checkpointRole, signalRole), appliedDatabase())
}

func newBranch(sourceConnections string) *v1alpha1.Branch {
	return &v1alpha1.Branch{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "feature-x", UID: "branch-uid"},
		Spec: v1alpha1.BranchSpec{
			InstanceRef:       v1alpha1.InstanceReference{Name: instance},
			Method:            v1alpha1.MethodClone,
			Source:            v1alpha1.BranchSource{Database: "app"},
			Database:          "app_feature_x",
			SourceConnections: sourceConnections,
			DeletionPolicy:    v1alpha1.DeletionPolicyDelete,
		},
	}
}

func wantPending(t *testing.T, err error, reason string) {
	t.Helper()
	p, ok := engine.IsPending(err)
	if !ok || p.Reason != reason {
		t.Fatalf("want pending %s, got %v", reason, err)
	}
}

func wantFailed(t *testing.T, err error, reason string) {
	t.Helper()
	f, ok := engine.IsFailed(err)
	if !ok || f.Reason != reason {
		t.Fatalf("want failed %s, got %v", reason, err)
	}
}

func TestCreateClonesAndTerminatesSourceSessions(t *testing.T) {
	h := readyHarness(t, 1)
	h.session.sessions = 2
	var hooked bool
	res, err := h.engine.Create(context.Background(), target, newBranch(v1alpha1.SourceConnectionsTerminate), engine.Hooks{
		BeforeCreate: func(context.Context) error {
			if h.session.clones != 0 {
				t.Error("BeforeCreate ran after the clone")
			}
			hooked = true
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !hooked {
		t.Error("BeforeCreate didn't run")
	}
	if res.Database != "app_feature_x" || res.Owner != "app" || res.DatabaseOID != 20001 || res.CopyMethod != "clone" {
		t.Errorf("unexpected result %+v", res)
	}
	if res.TerminatedConnections != 2 || res.Duration != 100*time.Millisecond {
		t.Errorf("terminated %d duration %s", res.TerminatedConnections, res.Duration)
	}
	// Flushed before the source's sessions were kept out.
	if h.session.checkpointsAtTerminate != 1 {
		t.Errorf("%d checkpoints before terminating sessions, want 1", h.session.checkpointsAtTerminate)
	}
	if res.ReplicasCopyOnWrite != nil {
		t.Error("no replicas, yet ReplicasCopyOnWrite is set")
	}
	if got := h.session.comments["app_feature_x"]; got != CommentPrefix+"branch-uid" {
		t.Errorf("comment %q", got)
	}
	if !slices.Equal(h.dialed, []string{roleName + "@oe_branching"}) {
		t.Errorf("dialed %v", h.dialed)
	}
}

func TestCreateReportsStandbysCopying(t *testing.T) {
	h := readyHarness(t, 3)
	res, err := h.engine.Create(context.Background(), target, newBranch(""), engine.Hooks{})
	if err != nil {
		t.Fatal(err)
	}
	if res.ReplicasCopyOnWrite == nil || *res.ReplicasCopyOnWrite {
		t.Errorf("want standbys copying, got %v", res.ReplicasCopyOnWrite)
	}
	h = readyHarness(t, 3)
	h.session.info.configCopyMethod = "clone"
	res, err = h.engine.Create(context.Background(), target, newBranch(""), engine.Hooks{})
	if err != nil {
		t.Fatal(err)
	}
	if res.ReplicasCopyOnWrite == nil || !*res.ReplicasCopyOnWrite {
		t.Errorf("want standbys cloning, got %v", res.ReplicasCopyOnWrite)
	}
}

func TestCreateDeclaresRoleFirst(t *testing.T) {
	h := newHarness(t, clusterObj(1, true))
	_, err := h.engine.Create(context.Background(), target, newBranch(""), engine.Hooks{})
	wantPending(t, err, engine.ReasonRoleNotApplied)

	var secret corev1.Secret
	if err := h.client.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: instance + "-oe-branching"}, &secret); err != nil {
		t.Fatal(err)
	}
	if len(secret.Data["password"]) != passwordLength || string(secret.Data["username"]) != roleName {
		t.Errorf("unexpected secret data")
	}
	if secret.Labels[reloadLabel] != "true" || len(secret.OwnerReferences) != 1 || secret.OwnerReferences[0].UID != "cluster-uid" {
		t.Errorf("unexpected secret metadata %+v", secret.ObjectMeta)
	}
	role := &unstructured.Unstructured{}
	role.SetGroupVersionKind(DatabaseRoleGVK)
	if err := h.client.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: instance + "-oe-branching"}, role); err != nil {
		t.Fatal(err)
	}
	inRoles, _, _ := unstructured.NestedStringSlice(role.Object, "spec", "inRoles")
	createdb, _, _ := unstructured.NestedBool(role.Object, "spec", "createdb")
	superuser, _, _ := unstructured.NestedBool(role.Object, "spec", "superuser")
	if !slices.Equal(inRoles, []string{signalRole}) || !createdb || superuser {
		t.Errorf("unexpected role spec %v", role.Object["spec"])
	}
	if h.session.clones != 0 {
		t.Error("cloned before the role was applied")
	}
}

func TestCreateWaitsForRoleDatabase(t *testing.T) {
	h := newHarness(t, clusterObj(1, true), roleSecret(), appliedRole("app", checkpointRole, signalRole))
	_, err := h.engine.Create(context.Background(), target, newBranch(""), engine.Hooks{})
	wantPending(t, err, engine.ReasonNotReady)
	key := client.ObjectKey{Namespace: ns, Name: instance + "-oe-branching"}
	db := &unstructured.Unstructured{}
	db.SetGroupVersionKind(DatabaseGVK)
	if err := h.client.Get(context.Background(), key, db); err != nil {
		t.Fatal(err)
	}
	name, _, _ := unstructured.NestedString(db.Object, "spec", "name")
	owner, _, _ := unstructured.NestedString(db.Object, "spec", "owner")
	if name != "oe_branching" || owner != roleName || len(db.GetOwnerReferences()) != 1 {
		t.Errorf("unexpected Database %v", db.Object)
	}

	_ = unstructured.SetNestedField(db.Object, false, "status", "applied")
	_ = unstructured.SetNestedField(db.Object, "owner doesn't exist", "status", "message")
	if err := h.client.Update(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	_, err = h.engine.Create(context.Background(), target, newBranch(""), engine.Hooks{})
	wantPending(t, err, engine.ReasonNotReady)
	if !strings.Contains(err.Error(), "owner doesn't exist") {
		t.Errorf("error %q doesn't carry the operator's message", err)
	}
	if len(h.dialed) != 0 {
		t.Errorf("dialed %v before the database was created", h.dialed)
	}

	_ = unstructured.SetNestedField(db.Object, true, "status", "applied")
	if err := h.client.Update(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	if _, err := h.engine.Create(context.Background(), target, newBranch(""), engine.Hooks{}); err != nil {
		t.Fatal(err)
	}
}

func TestCreateGrantsSourceOwner(t *testing.T) {
	h := newHarness(t, clusterObj(1, true), roleSecret(), appliedRole(signalRole), appliedDatabase())
	h.session.members = map[string]bool{}
	_, err := h.engine.Create(context.Background(), target, newBranch(""), engine.Hooks{})
	wantPending(t, err, engine.ReasonRoleNotApplied)
	role := &unstructured.Unstructured{}
	role.SetGroupVersionKind(DatabaseRoleGVK)
	if err := h.client.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: instance + "-oe-branching"}, role); err != nil {
		t.Fatal(err)
	}
	inRoles, _, _ := unstructured.NestedStringSlice(role.Object, "spec", "inRoles")
	if !slices.Equal(inRoles, []string{"app", checkpointRole, signalRole}) {
		t.Errorf("inRoles %v", inRoles)
	}
	if h.session.clones != 0 {
		t.Error("cloned before the membership was applied")
	}
}

func TestCreateDropsMembershipsOfDroppedRoles(t *testing.T) {
	// The operator can't apply a role whose memberships include a dropped role.
	role := appliedRole("app", "gone", signalRole)
	_ = unstructured.SetNestedField(role.Object, false, "status", "applied")
	h := newHarness(t, clusterObj(1, true), roleSecret(), role, appliedDatabase())
	_, err := h.engine.Create(context.Background(), target, newBranch(""), engine.Hooks{})
	wantPending(t, err, engine.ReasonRoleNotApplied)
	got := &unstructured.Unstructured{}
	got.SetGroupVersionKind(DatabaseRoleGVK)
	if err := h.client.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: instance + "-oe-branching"}, got); err != nil {
		t.Fatal(err)
	}
	inRoles, _, _ := unstructured.NestedStringSlice(got.Object, "spec", "inRoles")
	if !slices.Equal(inRoles, []string{"app", checkpointRole, signalRole}) {
		t.Errorf("inRoles %v", inRoles)
	}
	if h.session.clones != 0 {
		t.Error("cloned before the role was applied")
	}
}

func TestCreateWaitsForAppliedRole(t *testing.T) {
	role := appliedRole("app", signalRole)
	_ = unstructured.SetNestedField(role.Object, false, "status", "applied")
	h := newHarness(t, clusterObj(1, true), roleSecret(), role, appliedDatabase())
	_, err := h.engine.Create(context.Background(), target, newBranch(""), engine.Hooks{})
	wantPending(t, err, engine.ReasonRoleNotApplied)
	if h.session.clones != 0 {
		t.Error("cloned before the role was applied")
	}
}

func TestCreateWaitsForMembershipInDatabase(t *testing.T) {
	h := readyHarness(t, 1)
	h.session.members = map[string]bool{}
	_, err := h.engine.Create(context.Background(), target, newBranch(""), engine.Hooks{})
	wantPending(t, err, engine.ReasonRoleNotApplied)
}

func TestCreateRejects(t *testing.T) {
	tests := map[string]struct {
		mutate func(*fakeSession, *v1alpha1.Branch)
		reason string
	}{
		"PostgreSQL 17": {
			mutate: func(s *fakeSession, _ *v1alpha1.Branch) { s.info = serverInfo{versionNum: 170005, version: "17.5"} },
			reason: engine.ReasonUnsupportedVersion,
		},
		"system source": {
			mutate: func(_ *fakeSession, b *v1alpha1.Branch) { b.Spec.Source.Database = "postgres" },
			reason: engine.ReasonInvalidSource,
		},
		"superuser-owned source": {
			mutate: func(s *fakeSession, _ *v1alpha1.Branch) { s.dbs[1].owner, s.dbs[1].ownerSuper = "admin", true },
			reason: engine.ReasonInvalidSource,
		},
		"operator-owned source": {
			mutate: func(s *fakeSession, _ *v1alpha1.Branch) { s.dbs[1].owner = "streaming_replica" },
			reason: engine.ReasonInvalidSource,
		},
		"branch is its source": {
			mutate: func(_ *fakeSession, b *v1alpha1.Branch) { b.Spec.Database = "app" },
			reason: engine.ReasonInvalidSource,
		},
		"database taken": {
			mutate: func(s *fakeSession, _ *v1alpha1.Branch) {
				s.dbs = append(s.dbs, dbInfo{oid: 1, name: "app_feature_x", owner: "app"})
			},
			reason: engine.ReasonDatabaseExists,
		},
		"database of another branch": {
			mutate: func(s *fakeSession, _ *v1alpha1.Branch) {
				s.dbs = append(s.dbs, dbInfo{oid: 1, name: "app_feature_x", owner: "app"})
				s.comments["app_feature_x"] = CommentPrefix + "other"
			},
			reason: engine.ReasonDatabaseExists,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := readyHarness(t, 1)
			b := newBranch("")
			tt.mutate(h.session, b)
			_, err := h.engine.Create(context.Background(), target, b, engine.Hooks{})
			wantFailed(t, err, tt.reason)
			if h.session.clones != 0 || h.session.terminated != 0 {
				t.Error("changed the database")
			}
		})
	}
}

// A source that doesn't exist yet is waited for: GitOps applies a branch of
// a branch, or a restore point of one, along with what makes the source.
func TestCreateWaitsForAMissingSource(t *testing.T) {
	h := readyHarness(t, 1)
	b := newBranch("")
	b.Spec.Source.Database = "app_feature_y"
	_, err := h.engine.Create(context.Background(), target, b, engine.Hooks{})
	wantPending(t, err, engine.ReasonInvalidSource)
	h.session.dbs = append(h.session.dbs, dbInfo{oid: 17000, name: "app_feature_y", owner: "app"})
	if _, err := h.engine.Create(context.Background(), target, b, engine.Hooks{}); err != nil {
		t.Fatalf("once the source exists: %v", err)
	}
}

func TestCreateAdopts(t *testing.T) {
	t.Run("commented", func(t *testing.T) {
		h := readyHarness(t, 1)
		h.session.dbs = append(h.session.dbs, dbInfo{oid: 777, name: "app_feature_x", owner: "app"})
		h.session.comments["app_feature_x"] = CommentPrefix + "branch-uid"
		res, err := h.engine.Create(context.Background(), target, newBranch(""), engine.Hooks{})
		if err != nil {
			t.Fatal(err)
		}
		if res.DatabaseOID != 777 || h.session.clones != 0 {
			t.Errorf("result %+v, clones %d", res, h.session.clones)
		}
	})
	t.Run("interrupted before the comment", func(t *testing.T) {
		h := readyHarness(t, 1)
		h.session.dbs = append(h.session.dbs, dbInfo{oid: 777, name: "app_feature_x", owner: "app"})
		b := newBranch("")
		b.Status.Phase = v1alpha1.PhasePending
		b.Status.CreateStartedAt = &metav1.Time{Time: time.Now()}
		res, err := h.engine.Create(context.Background(), target, b, engine.Hooks{})
		if err != nil {
			t.Fatal(err)
		}
		if res.DatabaseOID != 777 || h.session.comments["app_feature_x"] != CommentPrefix+"branch-uid" {
			t.Errorf("result %+v, comments %v", res, h.session.comments)
		}
	})
}

func TestCreateWithFailPolicyDoesntTerminate(t *testing.T) {
	h := readyHarness(t, 1)
	h.session.sessions = 1
	_, err := h.engine.Create(context.Background(), target, newBranch(v1alpha1.SourceConnectionsFail), engine.Hooks{})
	wantPending(t, err, engine.ReasonSourceBusy)
	if h.session.terminated != 0 || h.session.clones != 0 {
		t.Error("touched the source's sessions")
	}
	h.session.sessions = 0
	if _, err := h.engine.Create(context.Background(), target, newBranch(v1alpha1.SourceConnectionsFail), engine.Hooks{}); err != nil {
		t.Fatal(err)
	}
}

func TestCreateRetriesWhileSourceInUse(t *testing.T) {
	inUse := &pgconn.PgError{Code: sqlStateObjectInUse, Message: "source database \"app\" is being accessed by other users"}
	h := readyHarness(t, 1)
	h.session.cloneErrs = []error{inUse, inUse}
	if _, err := h.engine.Create(context.Background(), target, newBranch(""), engine.Hooks{}); err != nil {
		t.Fatal(err)
	}
	if h.session.clones != 3 {
		t.Errorf("clones %d", h.session.clones)
	}

	h = readyHarness(t, 1)
	h.session.cloneErrs = []error{inUse, inUse, inUse}
	_, err := h.engine.Create(context.Background(), target, newBranch(""), engine.Hooks{})
	wantPending(t, err, engine.ReasonSourceBusy)

	h = readyHarness(t, 1)
	h.session.cloneErrs = []error{errors.New("disk full")}
	_, err = h.engine.Create(context.Background(), target, newBranch(""), engine.Hooks{})
	if _, ok := engine.IsPending(err); ok || err == nil {
		t.Fatalf("want a plain error, got %v", err)
	}
	if h.session.clones != 1 {
		t.Errorf("retried a non-retryable error: %d clones", h.session.clones)
	}
}

func TestCreateWaitsForCluster(t *testing.T) {
	h := newHarness(t)
	_, err := h.engine.Create(context.Background(), target, newBranch(""), engine.Hooks{})
	wantPending(t, err, engine.ReasonNotReady)
	h = newHarness(t, clusterObj(1, false))
	_, err = h.engine.Create(context.Background(), target, newBranch(""), engine.Hooks{})
	wantPending(t, err, engine.ReasonNotReady)
}

func createdBranch(oid int64) *v1alpha1.Branch {
	b := newBranch("")
	b.Status.Phase = v1alpha1.PhaseReady
	b.Status.Database = "app_feature_x"
	b.Status.DatabaseOID = oid
	return b
}

func TestDelete(t *testing.T) {
	t.Run("drops its own database", func(t *testing.T) {
		h := readyHarness(t, 1)
		h.session.dbs = append(h.session.dbs, dbInfo{oid: 900, name: "app_feature_x", owner: "app"})
		if err := h.engine.Delete(context.Background(), target, createdBranch(900)); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(h.session.dropped, []string{"app_feature_x"}) {
			t.Errorf("dropped %v", h.session.dropped)
		}
	})
	t.Run("keeps a database with another OID", func(t *testing.T) {
		h := readyHarness(t, 1)
		h.session.dbs = append(h.session.dbs, dbInfo{oid: 901, name: "app_feature_x", owner: "app"})
		if err := h.engine.Delete(context.Background(), target, createdBranch(900)); err != nil {
			t.Fatal(err)
		}
		if len(h.session.dropped) != 0 {
			t.Errorf("dropped %v", h.session.dropped)
		}
	})
	t.Run("interrupted create: drops only a commented database", func(t *testing.T) {
		h := readyHarness(t, 1)
		h.session.dbs = append(h.session.dbs, dbInfo{oid: 901, name: "app_feature_x", owner: "app"})
		b := newBranch("")
		b.Status.Phase = v1alpha1.PhaseDeleting
		b.Status.CreateStartedAt = &metav1.Time{Time: time.Now()}
		if err := h.engine.Delete(context.Background(), target, b); err != nil {
			t.Fatal(err)
		}
		if len(h.session.dropped) != 0 {
			t.Fatalf("dropped %v", h.session.dropped)
		}
		h.session.comments["app_feature_x"] = CommentPrefix + "branch-uid"
		if err := h.engine.Delete(context.Background(), target, b); err != nil {
			t.Fatal(err)
		}
		if len(h.session.dropped) != 1 {
			t.Errorf("dropped %v", h.session.dropped)
		}
	})
	t.Run("cluster gone", func(t *testing.T) {
		h := newHarness(t)
		if err := h.engine.Delete(context.Background(), target, createdBranch(900)); err != nil {
			t.Fatal(err)
		}
	})
}

func TestObserve(t *testing.T) {
	h := readyHarness(t, 1)
	h.session.dbs = append(h.session.dbs, dbInfo{oid: 900, name: "app_feature_x", owner: "app"})
	if err := h.engine.Observe(context.Background(), target, createdBranch(900)); err != nil {
		t.Fatal(err)
	}
	wantFailed(t, h.engine.Observe(context.Background(), target, createdBranch(901)), engine.ReasonDatabaseMissing)
}

func TestInfo(t *testing.T) {
	app := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: instance + "-app"},
		Data:       map[string][]byte{"username": []byte("app"), "password": []byte("pw")},
	}
	h := newHarness(t, clusterObj(2, true), app)
	h.session.dbs = append(h.session.dbs,
		dbInfo{oid: 1, name: "template1", owner: "postgres", ownerSuper: true},
		dbInfo{oid: 900, name: "app_feature_x", owner: "app"})
	h.session.comments["app_feature_x"] = CommentPrefix + "branch-uid"
	info, err := h.engine.Info(context.Background(), target)
	if err != nil {
		t.Fatal(err)
	}
	if !info.Supported || info.ServerVersion != "18.6" || info.Replicas != 1 || info.ReplicasCopyOnWrite {
		t.Errorf("unexpected info %+v", info)
	}
	if !slices.Equal(h.dialed, []string{"app@app"}) {
		t.Errorf("dialed %v", h.dialed)
	}
	byName := map[string]engine.Database{}
	for _, d := range info.Databases {
		byName[d.Name] = d
	}
	if _, ok := byName["template1"]; ok {
		t.Error("lists templates")
	}
	if byName["postgres"].Branchable || !byName["app"].Branchable || !byName["app_feature_x"].Branch {
		t.Errorf("databases %+v", info.Databases)
	}
}

func TestInfoWarnsThatZFSCountsBranchesAgainstTheVolume(t *testing.T) {
	app := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: instance + "-app"},
		Data:       map[string][]byte{"username": []byte("app"), "password": []byte("pw")},
	}
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: instance + "-1"},
		Spec:       corev1.PersistentVolumeClaimSpec{StorageClassName: ptr.To(zfsClass)},
		Status:     corev1.PersistentVolumeClaimStatus{Capacity: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")}},
	}
	sc := &storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: zfsClass}, Provisioner: zfsDriver}
	h := newHarness(t, snapshotCluster(false), app, pvc, sc)
	info, err := h.engine.Info(context.Background(), target)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"driver": zfsDriver, "quotaCountsClones": "true", "volumeSize": "10Gi"}
	if got := info.Methods[0].Details; !maps.Equal(got, want) {
		t.Errorf("details %v, want %v", got, want)
	}

	sc.Provisioner = "linodebs.csi.linode.com"
	if err := h.client.Update(context.Background(), sc); err != nil {
		t.Fatal(err)
	}
	info, err = h.engine.Info(context.Background(), target)
	if err != nil {
		t.Fatal(err)
	}
	if info.Methods[0].Details["quotaCountsClones"] != "" {
		t.Errorf("warns for %s: %v", sc.Provisioner, info.Methods[0].Details)
	}
}
