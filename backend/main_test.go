package main

import (
	"context"
	"encoding/json"
	"k8s.io/client-go/rest"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/solanicaio/plugin-branching/backend/api/v1alpha1"
	"github.com/solanicaio/plugin-branching/backend/internal/controller"
	"github.com/solanicaio/plugin-branching/backend/internal/engine"
	"github.com/solanicaio/plugin-branching/backend/internal/engine/cnpg"
)

const testProvider = "provider-cloudnative-pg"

type fakeEngine struct{ engine.Engine }

func (fakeEngine) Info(context.Context, engine.Target) (engine.InstanceInfo, error) {
	return engine.InstanceInfo{ServerVersion: "18.6", Supported: true, Databases: []engine.Database{{Name: "app", Owner: "app", Branchable: true}},
		Methods: []engine.MethodInfo{{Method: v1alpha1.MethodClone, Supported: true}}}, nil
}

type fakeSnapshotEngine struct{ engine.Engine }

func (fakeSnapshotEngine) Info(context.Context, engine.Target) (engine.InstanceInfo, error) {
	return engine.InstanceInfo{Methods: []engine.MethodInfo{{Method: v1alpha1.MethodSnapshot, Supported: true}}}, nil
}

func (fakeSnapshotEngine) BranchInstance(source *unstructured.Unstructured, name string) (*unstructured.Unstructured, error) {
	out := &unstructured.Unstructured{Object: map[string]any{"spec": source.Object["spec"]}}
	out.SetName(name)
	return out, nil
}

// everestAPI serves the Everest API: users who can read the instance, those
// who can read its connection details, and those who can create and change
// instances. It records the dry-run requests.
type everestAPI struct {
	readers, managers, creators map[string]bool
	dryRuns                     []string
	deletes                     []string
	lastBody                    map[string]any
}

func (e *everestAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	const instances = "/v1/clusters/main/namespaces/team-a/instances"
	switch {
	case r.Method == http.MethodGet && r.URL.Path == instances+"/orders" && e.readers[token]:
		_, _ = w.Write([]byte(`{"metadata":{"name":"orders"},"spec":{"providerRef":{"name":"` + testProvider + `"},"components":{"engine":{"replicas":2}}}}`))
	case r.Method == http.MethodGet && r.URL.Path == instances+"/orders/connection" && e.managers[token]:
		_, _ = w.Write([]byte(`{}`))
	case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, instances+"/"):
		e.deletes = append(e.deletes, strings.TrimPrefix(r.URL.Path, instances+"/"))
		if !e.creators[token] {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	case r.URL.Query().Get("dryRun") == "All":
		e.dryRuns = append(e.dryRuns, r.Method+" "+r.URL.Path)
		e.lastBody = nil
		_ = json.NewDecoder(r.Body).Decode(&e.lastBody)
		switch {
		case !e.creators[token]:
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"message":"forbidden"}`))
		default:
			w.WriteHeader(http.StatusCreated)
		}
	default:
		w.WriteHeader(http.StatusForbidden)
	}
}

func newTestServer(t *testing.T, objs ...client.Object) (*server, client.Client) {
	t.Helper()
	s, kube, _ := newTestServerWithAPI(t, objs...)
	return s, kube
}

func newTestServerWithAPI(t *testing.T, objs ...client.Object) (*server, client.Client, *everestAPI) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	scheme.AddKnownTypeWithName(cnpg.InstanceGVK, &unstructured.Unstructured{})
	kube := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).
		WithIndex(&v1alpha1.Branch{}, controller.InstanceIndex, func(obj client.Object) []string {
			return []string{obj.(*v1alpha1.Branch).Spec.InstanceRef.Name}
		}).
		WithIndex(&v1alpha1.Operation{}, controller.OperationInstanceIndex, func(obj client.Object) []string {
			return []string{obj.(*v1alpha1.Operation).Spec.InstanceRef.Name}
		}).
		WithIndex(&v1alpha1.RestorePoint{}, controller.RestorePointInstanceIndex, func(obj client.Object) []string {
			return []string{obj.(*v1alpha1.RestorePoint).Spec.InstanceRef.Name}
		}).Build()
	api := &everestAPI{
		readers:  map[string]bool{"reader": true, "manager": true, "creator": true},
		managers: map[string]bool{"manager": true, "creator": true},
		creators: map[string]bool{"creator": true},
	}
	everest := httptest.NewServer(api)
	t.Cleanup(everest.Close)
	return &server{
		everest:    newEverestClient(coreLocation{URL: everest.URL, URLFrom: openeverestURLEnv}),
		k8sCluster: defaultK8sCluster,
		kube:       kube,
		reader:     kube,
		engines: map[engine.Key]engine.Engine{
			{Provider: testProvider, Method: v1alpha1.MethodClone}:    fakeEngine{},
			{Provider: testProvider, Method: v1alpha1.MethodSnapshot}: fakeSnapshotEngine{},
		},
	}, kube, api
}

func do(t *testing.T, s *server, method, path, token, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if token != "" {
		// As core's plugin proxy forwards it.
		req.Header.Set("OpenEverest-Delegated-Token", token)
	}
	rec := httptest.NewRecorder()
	newMux(s).ServeHTTP(rec, req)
	return rec
}

func branchOf(instance, name, database string) *v1alpha1.Branch {
	return &v1alpha1.Branch{
		ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: name},
		Spec: v1alpha1.BranchSpec{
			InstanceRef: v1alpha1.InstanceReference{Name: instance},
			Source:      v1alpha1.BranchSource{Database: "app"},
			Database:    database,
		},
	}
}

const query = "?namespace=team-a&instance=orders"

func TestListBranches(t *testing.T) {
	s, _ := newTestServer(t, branchOf("orders", "a", "app_a"), branchOf("other", "b", "app_b"))
	rec := do(t, s, http.MethodGet, "/api/branches"+query, "reader", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	var resp branchesResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.Branches) != 1 || resp.Branches[0].Name != "a" || resp.Branches[0].Phase != v1alpha1.PhasePending {
		t.Errorf("branches %+v", resp.Branches)
	}
	if resp.CanManage || resp.Instance == nil || resp.Instance.ServerVersion != "18.6" {
		t.Errorf("response %+v", resp)
	}
	if rec := do(t, s, http.MethodGet, "/api/branches"+query, "stranger", ""); rec.Code != http.StatusForbidden {
		t.Errorf("stranger: status %d", rec.Code)
	}
	// Everest authorizes per cluster; the plugin acts on its own cluster only.
	if rec := do(t, s, http.MethodGet, "/api/branches"+query+"&k8sCluster=other", "reader", ""); rec.Code != http.StatusNotFound {
		t.Errorf("other cluster: status %d", rec.Code)
	}
	if rec := do(t, s, http.MethodGet, "/api/branches"+query, "", ""); rec.Code != http.StatusUnauthorized {
		t.Errorf("anonymous: status %d", rec.Code)
	}
}

func TestCreateBranch(t *testing.T) {
	s, kube := newTestServer(t, branchOf("orders", "taken", "app_taken"))
	rec := do(t, s, http.MethodPost, "/api/branches"+query, "manager", `{"name":"feature-x","sourceDatabase":"app"}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	var b v1alpha1.Branch
	if err := kube.Get(context.Background(), client.ObjectKey{Namespace: "team-a", Name: "feature-x"}, &b); err != nil {
		t.Fatal(err)
	}
	if b.Spec.Database != "app_feature_x" || b.Spec.SourceConnections != v1alpha1.SourceConnectionsTerminate ||
		b.Spec.InstanceRef.Name != "orders" || b.Labels[controller.InstanceLabel] != "orders" {
		t.Errorf("branch %+v", b)
	}

	tests := map[string]struct {
		token, body string
		status      int
	}{
		"reader can't":         {"reader", `{"name":"y","sourceDatabase":"app"}`, http.StatusForbidden},
		"invalid name":         {"manager", `{"name":"Not_A_Name","sourceDatabase":"app"}`, http.StatusBadRequest},
		"invalid database":     {"manager", `{"name":"y","sourceDatabase":"app","database":"Bad-Name"}`, http.StatusBadRequest},
		"missing source":       {"manager", `{"name":"y"}`, http.StatusBadRequest},
		"invalid policy":       {"manager", `{"name":"y","sourceDatabase":"app","sourceConnections":"Wait"}`, http.StatusBadRequest},
		"unknown field":        {"manager", `{"name":"y","sourceDatabase":"app","superuser":true}`, http.StatusBadRequest},
		"database of a branch": {"manager", `{"name":"y","sourceDatabase":"app","database":"app_taken"}`, http.StatusConflict},
		"name taken":           {"manager", `{"name":"feature-x","sourceDatabase":"app","database":"app_other"}`, http.StatusConflict},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if rec := do(t, s, http.MethodPost, "/api/branches"+query, tt.token, tt.body); rec.Code != tt.status {
				t.Errorf("status %d, want %d: %s", rec.Code, tt.status, rec.Body)
			}
		})
	}
}

func TestDeleteBranch(t *testing.T) {
	s, kube := newTestServer(t, branchOf("orders", "mine", "app_mine"), branchOf("other", "theirs", "app_theirs"))
	if rec := do(t, s, http.MethodDelete, "/api/branches/mine"+query, "reader", ""); rec.Code != http.StatusForbidden {
		t.Errorf("reader: status %d", rec.Code)
	}
	if rec := do(t, s, http.MethodDelete, "/api/branches/theirs"+query, "manager", ""); rec.Code != http.StatusNotFound {
		t.Errorf("another instance's branch: status %d", rec.Code)
	}
	if rec := do(t, s, http.MethodDelete, "/api/branches/mine"+query, "manager", ""); rec.Code != http.StatusNoContent {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	var b v1alpha1.Branch
	if err := kube.Get(context.Background(), client.ObjectKey{Namespace: "team-a", Name: "mine"}, &b); err == nil {
		t.Error("branch still exists")
	}
}

func TestDefaultDatabase(t *testing.T) {
	tests := map[[2]string]string{
		{"app", "feature-x"}:             "app_feature_x",
		{"Orders.DB", "pr-12"}:           "orders_db_pr_12",
		{"1st", "x"}:                     "_1st_x",
		{"app", strings.Repeat("a", 80)}: "app_" + strings.Repeat("a", 59),
	}
	for in, want := range tests {
		got := defaultDatabase(in[0], in[1])
		if got != want || !databasePattern.MatchString(got) {
			t.Errorf("defaultDatabase(%q, %q) = %q, want %q", in[0], in[1], got, want)
		}
	}
}

func TestCreateSnapshotBranch(t *testing.T) {
	s, kube, api := newTestServerWithAPI(t, &v1alpha1.Branch{
		ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "taken"},
		Spec:       v1alpha1.BranchSpec{InstanceRef: v1alpha1.InstanceReference{Name: "orders"}, Method: v1alpha1.MethodSnapshot, InstanceName: "orders-taken"},
	})
	rec := do(t, s, http.MethodPost, "/api/branches"+query, "creator", `{"name":"feature-x","method":"Snapshot"}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	var b v1alpha1.Branch
	if err := kube.Get(context.Background(), client.ObjectKey{Namespace: "team-a", Name: "feature-x"}, &b); err != nil {
		t.Fatal(err)
	}
	if b.Spec.Method != v1alpha1.MethodSnapshot || b.Spec.InstanceName != "orders-feature-x" || b.Spec.Database != "" {
		t.Errorf("branch %+v", b.Spec)
	}
	// The caller's right to create the branch instance is checked with a dry run.
	if len(api.dryRuns) != 1 || api.dryRuns[0] != "POST /v1/clusters/main/namespaces/team-a/instances" {
		t.Errorf("dry runs %v", api.dryRuns)
	}
	if name, _, _ := unstructured.NestedString(api.lastBody, "metadata", "name"); name != "orders-feature-x" {
		t.Errorf("dry-run body %v", api.lastBody)
	}

	tests := map[string]struct {
		token, body string
		status      int
	}{
		"manager who can't create instances": {"manager", `{"name":"y","method":"Snapshot"}`, http.StatusForbidden},
		"database fields":                    {"creator", `{"name":"y","method":"Snapshot","sourceDatabase":"app"}`, http.StatusBadRequest},
		"invalid instance name":              {"creator", `{"name":"y","method":"Snapshot","instanceName":"Bad_Name"}`, http.StatusBadRequest},
		"instance of another branch":         {"creator", `{"name":"y","method":"Snapshot","instanceName":"orders-taken"}`, http.StatusConflict},
		"unknown method":                     {"creator", `{"name":"y","method":"Backup"}`, http.StatusBadRequest},
		"instance name for Clone":            {"creator", `{"name":"y","sourceDatabase":"app","instanceName":"x"}`, http.StatusBadRequest},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if rec := do(t, s, http.MethodPost, "/api/branches"+query, tt.token, tt.body); rec.Code != tt.status {
				t.Errorf("status %d, want %d: %s", rec.Code, tt.status, rec.Body)
			}
		})
	}
}

func TestDeleteSnapshotBranch(t *testing.T) {
	snapshotBranch := func(name, uid string) *v1alpha1.Branch {
		b := branchOf("orders", name, "")
		b.UID = types.UID(uid)
		b.Spec.Method = v1alpha1.MethodSnapshot
		b.Spec.InstanceName = "orders-" + name
		return b
	}
	branchInstance := func(name, uid string) *unstructured.Unstructured {
		inst := &unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{}}}
		inst.SetGroupVersionKind(cnpg.InstanceGVK)
		inst.SetNamespace("team-a")
		inst.SetName(name)
		if uid != "" {
			inst.SetLabels(map[string]string{cnpg.BranchUIDLabel: uid})
		}
		return inst
	}
	s, kube, api := newTestServerWithAPI(t,
		snapshotBranch("mine", "uid-mine"), branchInstance("orders-mine", "uid-mine"),
		snapshotBranch("gone", "uid-gone"),
		snapshotBranch("foreign", "uid-foreign"), branchInstance("orders-foreign", ""),
	)
	// Deleting it deletes the branch instance, through Everest as the caller.
	if rec := do(t, s, http.MethodDelete, "/api/branches/mine"+query, "manager", ""); rec.Code != http.StatusForbidden {
		t.Errorf("manager: status %d", rec.Code)
	}
	if err := kube.Get(context.Background(), client.ObjectKey{Namespace: "team-a", Name: "mine"}, &v1alpha1.Branch{}); err != nil {
		t.Errorf("branch deleted though its instance couldn't be: %v", err)
	}
	if rec := do(t, s, http.MethodDelete, "/api/branches/mine"+query, "creator", ""); rec.Code != http.StatusNoContent {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	// A branch whose instance is gone, or isn't the branch's, deletes no instance.
	for _, name := range []string{"gone", "foreign"} {
		if rec := do(t, s, http.MethodDelete, "/api/branches/"+name+query, "creator", ""); rec.Code != http.StatusNoContent {
			t.Errorf("%s: status %d: %s", name, rec.Code, rec.Body)
		}
	}
	if len(api.deletes) != 2 || api.deletes[0] != "orders-mine" || api.deletes[1] != "orders-mine" {
		t.Errorf("deletes through Everest: %v", api.deletes)
	}
	var list v1alpha1.BranchList
	if err := kube.List(context.Background(), &list); err != nil || len(list.Items) != 0 {
		t.Errorf("branches left: %d", len(list.Items))
	}
}

func TestListMergesMethods(t *testing.T) {
	s, _ := newTestServer(t)
	rec := do(t, s, http.MethodGet, "/api/branches"+query, "reader", "")
	var resp branchesResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.Instance.Methods) != 2 || resp.Instance.Methods[0].Method != v1alpha1.MethodClone || resp.Instance.Methods[1].Method != v1alpha1.MethodSnapshot {
		t.Errorf("methods %+v", resp.Instance.Methods)
	}
	if len(resp.Instance.Databases) != 1 {
		t.Errorf("databases %+v", resp.Instance.Databases)
	}
}

func TestListSnapshotOnlyProvider(t *testing.T) {
	s, _ := newTestServer(t)
	// Like provider-mariadb: no Clone engine, so no database list.
	s.engines = map[engine.Key]engine.Engine{{Provider: testProvider, Method: v1alpha1.MethodSnapshot}: fakeSnapshotEngine{}}
	rec := do(t, s, http.MethodGet, "/api/branches"+query, "reader", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	if !strings.Contains(rec.Body.String(), `"databases":[]`) {
		t.Errorf("databases must be a list: %s", rec.Body)
	}
	var resp branchesResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if !resp.Instance.Supported || len(resp.Instance.Methods) != 1 || resp.Instance.Methods[0].Method != v1alpha1.MethodSnapshot {
		t.Errorf("instance %+v", resp.Instance)
	}
}

func TestDefaultInstanceName(t *testing.T) {
	if got := defaultInstanceName("orders", "feature-x"); got != "orders-feature-x" {
		t.Errorf("got %q", got)
	}
	long := defaultInstanceName("orders", strings.Repeat("a", 60))
	if len(long) > maxInstanceNameLength || !instanceNamePattern.MatchString(long) {
		t.Errorf("got %q", long)
	}
}

func TestRateLimits(t *testing.T) {
	cfg := &rest.Config{}
	setRateLimits(cfg)
	if cfg.QPS != defaultQPS || cfg.Burst != defaultBurst {
		t.Errorf("defaults: %v/%d", cfg.QPS, cfg.Burst)
	}
	t.Setenv("KUBE_API_QPS", "200")
	t.Setenv("KUBE_API_BURST", "400")
	setRateLimits(cfg)
	if cfg.QPS != 200 || cfg.Burst != 400 {
		t.Errorf("from env: %v/%d", cfg.QPS, cfg.Burst)
	}
}
