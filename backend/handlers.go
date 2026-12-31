package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"regexp"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/solanicaio/plugin-branching/backend/api/v1alpha1"
	"github.com/solanicaio/plugin-branching/backend/internal/controller"
	"github.com/solanicaio/plugin-branching/backend/internal/engine"
	"github.com/solanicaio/plugin-branching/backend/internal/engine/cnpg"
)

const (
	defaultK8sCluster = "main"
	maxBodyBytes      = 64 << 10
	maxDatabaseLength = 63
	infoTimeout       = 10 * time.Second
)

// Mirrors the Branch CRD's database pattern.
var databasePattern = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,62}$`)

var invalidDatabaseChars = regexp.MustCompile(`[^a-z0-9_]+`)

// Mirrors the Branch CRD's instanceName pattern.
var instanceNamePattern = regexp.MustCompile(`^[a-z]([a-z0-9-]{0,48}[a-z0-9])?$`)

const maxInstanceNameLength = 50

// instanceBuilder is implemented by engines whose branches are Instances, so
// the API can check the caller may create it before the controller does.
type instanceBuilder interface {
	BranchInstance(source *unstructured.Unstructured, name string) (*unstructured.Unstructured, error)
}

type server struct {
	everest *everestClient
	// k8sCluster is the Everest name of the cluster the plugin runs in: the
	// only one whose instances it can branch.
	k8sCluster string
	kube       client.Client
	// reader reads Instances directly, rather than caching them all.
	reader  client.Reader
	engines map[engine.Key]engine.Engine
}

type instanceRef struct {
	k8sCluster string
	namespace  string
	name       string
}

type branchView struct {
	Name                  string     `json:"name"`
	Method                string     `json:"method"`
	SourceDatabase        string     `json:"sourceDatabase,omitempty"`
	Database              string     `json:"database,omitempty"`
	InstanceName          string     `json:"instanceName,omitempty"`
	SnapshotSource        string     `json:"snapshotSource,omitempty"`
	SourceConnections     string     `json:"sourceConnections,omitempty"`
	DeletionPolicy        string     `json:"deletionPolicy"`
	Phase                 string     `json:"phase"`
	Message               string     `json:"message,omitempty"`
	Owner                 string     `json:"owner,omitempty"`
	CreatedAt             *time.Time `json:"createdAt,omitempty"`
	CopyMethod            string     `json:"copyMethod,omitempty"`
	Duration              string     `json:"duration,omitempty"`
	TerminatedConnections int32      `json:"terminatedConnections,omitempty"`
	// ReplicasCopyOnWrite is unset when the instance has no replicas.
	ReplicasCopyOnWrite *bool     `json:"replicasCopyOnWrite,omitempty"`
	CreationTimestamp   time.Time `json:"creationTimestamp"`
	Deleting            bool      `json:"deleting,omitempty"`
}

type branchesResponse struct {
	Branches []branchView `json:"branches"`
	// CanManage tells whether the caller may create and delete branches.
	CanManage bool `json:"canManage"`
	// Instance describes the instance; InstanceError says why it's missing.
	Instance      *engine.InstanceInfo `json:"instance,omitempty"`
	InstanceError string               `json:"instanceError,omitempty"`
	// RestorePoints of the instance, and its recent Operations, newest first.
	RestorePoints []restorePointView `json:"restorePoints"`
	Operations    []operationView    `json:"operations"`
}

type createBranchRequest struct {
	Name string `json:"name"`
	// Method defaults to Clone.
	Method         string `json:"method"`
	SourceDatabase string `json:"sourceDatabase"`
	// Database defaults to <source>_<name>, for Clone.
	Database          string `json:"database"`
	SourceConnections string `json:"sourceConnections"`
	// InstanceName defaults to <instance>-<name>, for Snapshot.
	InstanceName string `json:"instanceName"`
	// Resources of the branch Instance's engine, for Snapshot; the source's
	// by default.
	Resources *corev1.ResourceRequirements `json:"resources,omitempty"`
}

func badRequest(message string) error {
	return &statusError{status: http.StatusBadRequest, message: message}
}

// delegatedTokenHeader carries, on every request core's plugin proxy
// forwards for a signed-in user, the delegated user token core mints for it:
// the plugin calls the OpenEverest API with it, as a bearer token, to act for
// the user. The proxy drops any value the caller sent.
const delegatedTokenHeader = "OpenEverest-Delegated-Token"

// userToken returns the caller's token: the delegated user token core's
// plugin proxy forwards or, for a request that didn't come through the proxy
// (such as one through a port-forward during development), its own bearer
// token. The proxy never forwards the caller's Authorization header.
func userToken(r *http.Request) (string, error) {
	if v := strings.TrimSpace(r.Header.Get(delegatedTokenHeader)); v != "" {
		return v, nil
	}
	if token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer "); ok && token != "" {
		return token, nil
	}
	return "", &statusError{status: http.StatusUnauthorized, message: "missing auth token"}
}

func parseInstanceRef(r *http.Request) (instanceRef, error) {
	q := r.URL.Query()
	ref := instanceRef{
		k8sCluster: q.Get("k8sCluster"),
		namespace:  q.Get("namespace"),
		name:       q.Get("instance"),
	}
	if ref.k8sCluster == "" {
		ref.k8sCluster = defaultK8sCluster
	}
	if len(validation.IsDNS1123Subdomain(ref.k8sCluster)) > 0 {
		return ref, badRequest("invalid k8sCluster")
	}
	if len(validation.IsDNS1123Label(ref.namespace)) > 0 {
		return ref, badRequest("invalid namespace")
	}
	if len(validation.IsDNS1123Subdomain(ref.name)) > 0 {
		return ref, badRequest("invalid instance")
	}
	return ref, nil
}

// access is a request authorized against an instance.
type access struct {
	token string
	ref   instanceRef
	// source is the Instance, as the caller sees it.
	source *instance
	// engines of the instance's provider, by method.
	engines   map[string]engine.Engine
	target    engine.Target
	canManage bool
}

// methods returns the methods the provider has engines for, Clone first.
func (a access) methods() []string {
	methods := make([]string, 0, len(a.engines))
	for m := range a.engines {
		methods = append(methods, m)
	}
	sort.Slice(methods, func(i, j int) bool {
		return methods[i] == v1alpha1.MethodClone || (methods[j] != v1alpha1.MethodClone && methods[i] < methods[j])
	})
	return methods
}

// authorize resolves the instance as the calling user and the engines that
// branch it. With requireManage, it also requires the caller to be allowed
// to make and delete branches.
func (s *server) authorize(r *http.Request, requireManage bool) (access, error) {
	token, err := userToken(r)
	if err != nil {
		return access{}, err
	}
	ref, err := parseInstanceRef(r)
	if err != nil {
		return access{}, err
	}
	if ref.k8sCluster != s.k8sCluster {
		return access{}, &statusError{status: http.StatusNotFound, message: "the plugin only branches instances of cluster " + s.k8sCluster}
	}
	in, err := s.everest.getInstance(r.Context(), token, ref)
	if err != nil {
		return access{}, err
	}
	engines := map[string]engine.Engine{}
	for key, eng := range s.engines {
		if key.Provider == in.Spec.ProviderRef.Name {
			engines[key.Method] = eng
		}
	}
	if len(engines) == 0 {
		return access{}, &statusError{status: http.StatusNotFound, message: "branching is not supported for this provider"}
	}
	canManage, err := s.everest.canManage(r.Context(), token, ref)
	if err != nil {
		return access{}, err
	}
	if requireManage && !canManage {
		return access{}, &statusError{status: http.StatusForbidden, message: "managing branches requires the read-connection permission on the instance"}
	}
	return access{
		token:     token,
		ref:       ref,
		source:    in,
		engines:   engines,
		target:    engine.Target{Namespace: ref.namespace, Instance: ref.name},
		canManage: canManage,
	}, nil
}

func decodeBody(r *http.Request, w http.ResponseWriter, v any) error {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return badRequest("invalid request body")
	}
	return nil
}

// defaultDatabase names a branch database after its source and the branch.
func defaultDatabase(source, name string) string {
	db := invalidDatabaseChars.ReplaceAllString(strings.ToLower(source+"_"+name), "_")
	if db == "" || (db[0] >= '0' && db[0] <= '9') {
		db = "_" + db
	}
	if len(db) > maxDatabaseLength {
		db = db[:maxDatabaseLength]
	}
	return db
}

func viewOf(b *v1alpha1.Branch) branchView {
	v := branchView{
		Name:                  b.Name,
		Method:                b.Spec.Method,
		SourceDatabase:        b.Spec.Source.Database,
		Database:              b.Spec.Database,
		InstanceName:          b.Spec.InstanceName,
		SnapshotSource:        b.Status.SnapshotSource,
		SourceConnections:     b.Spec.SourceConnections,
		DeletionPolicy:        b.Spec.DeletionPolicy,
		Phase:                 b.Status.Phase,
		Message:               b.Status.Message,
		Owner:                 b.Status.Owner,
		CopyMethod:            b.Status.CopyMethod,
		Duration:              b.Status.Duration,
		TerminatedConnections: b.Status.TerminatedConnections,
		CreationTimestamp:     b.CreationTimestamp.Time,
		Deleting:              !b.DeletionTimestamp.IsZero(),
	}
	if v.Phase == "" {
		v.Phase = v1alpha1.PhasePending
	}
	if v.Method == "" {
		v.Method = v1alpha1.MethodClone
	}
	// Defaulted by the CRD for every branch, it only applies to Clone.
	if v.Method != v1alpha1.MethodClone {
		v.SourceConnections = ""
	}
	if b.Status.CreatedAt != nil {
		t := b.Status.CreatedAt.Time
		v.CreatedAt = &t
	}
	for _, c := range b.Status.Conditions {
		if c.Type == v1alpha1.ConditionReplicasCopyOnWrite {
			cow := c.Status == metav1.ConditionTrue
			v.ReplicasCopyOnWrite = &cow
		}
	}
	return v
}

func (s *server) branches(ctx context.Context, target engine.Target) ([]v1alpha1.Branch, error) {
	var list v1alpha1.BranchList
	err := s.kube.List(ctx, &list, client.InNamespace(target.Namespace), client.MatchingFields{controller.InstanceIndex: target.Instance})
	return list.Items, err
}

// GET /api/branches
func (s *server) handleListBranches(w http.ResponseWriter, r *http.Request) {
	a, err := s.authorize(r, false)
	if err != nil {
		writeError(w, err)
		return
	}
	items, err := s.branches(r.Context(), a.target)
	if err != nil {
		writeError(w, err)
		return
	}
	resp := branchesResponse{Branches: make([]branchView, 0, len(items)), CanManage: a.canManage}
	for i := range items {
		resp.Branches = append(resp.Branches, viewOf(&items[i]))
	}
	sort.Slice(resp.Branches, func(i, j int) bool {
		return resp.Branches[i].CreationTimestamp.After(resp.Branches[j].CreationTimestamp)
	})
	resp.RestorePoints, resp.Operations, err = s.restorePointsAndOperations(r.Context(), a.target)
	if err != nil {
		writeError(w, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), infoTimeout)
	defer cancel()
	var info *engine.InstanceInfo
	var methods []engine.MethodInfo
	for _, method := range a.methods() {
		got, err := a.engines[method].Info(ctx, a.target)
		if err != nil {
			methods = append(methods, engine.MethodInfo{Method: method, Reason: err.Error()})
			if method == v1alpha1.MethodClone {
				resp.InstanceError = err.Error()
			}
			continue
		}
		if method == v1alpha1.MethodClone {
			info = &got
		}
		methods = append(methods, got.Methods...)
	}
	if info == nil {
		info = &engine.InstanceInfo{Databases: []engine.Database{}}
	}
	info.Methods = methods
	// Supported tells whether any method can branch the instance; each
	// method says why it can't in its reason.
	info.Supported = false
	for _, m := range methods {
		info.Supported = info.Supported || m.Supported
	}
	if info.Supported {
		info.UnsupportedReason = ""
	}
	resp.Instance = info
	writeJSON(w, http.StatusOK, resp)
}

// POST /api/branches
func (s *server) handleCreateBranch(w http.ResponseWriter, r *http.Request) {
	a, err := s.authorize(r, true)
	if err != nil {
		writeError(w, err)
		return
	}
	var req createBranchRequest
	if err := decodeBody(r, w, &req); err != nil {
		writeError(w, err)
		return
	}
	if errs := validation.IsDNS1123Label(req.Name); len(errs) > 0 {
		writeError(w, badRequest("invalid name: "+strings.Join(errs, "; ")))
		return
	}
	if req.Method == "" {
		req.Method = v1alpha1.MethodClone
	}
	eng, ok := a.engines[req.Method]
	if !ok {
		writeError(w, badRequest("method "+req.Method+" isn't supported for this instance"))
		return
	}
	existing, err := s.branches(r.Context(), a.target)
	if err != nil {
		writeError(w, err)
		return
	}
	branch := &v1alpha1.Branch{
		ObjectMeta: metav1.ObjectMeta{
			Name:      req.Name,
			Namespace: a.target.Namespace,
			Labels:    map[string]string{controller.InstanceLabel: a.target.Instance},
		},
		Spec: v1alpha1.BranchSpec{
			InstanceRef:    v1alpha1.InstanceReference{Name: a.target.Instance},
			Method:         req.Method,
			DeletionPolicy: v1alpha1.DeletionPolicyDelete,
		},
	}
	switch req.Method {
	case v1alpha1.MethodClone:
		err = s.cloneSpec(&branch.Spec, req, existing)
	case v1alpha1.MethodSnapshot:
		err = s.snapshotSpec(r.Context(), a, eng, &branch.Spec, req, existing)
	}
	if err != nil {
		writeError(w, err)
		return
	}
	if err := s.kube.Create(r.Context(), branch); err != nil {
		if apierrors.IsAlreadyExists(err) {
			writeError(w, &statusError{status: http.StatusConflict, message: "a branch named " + req.Name + " already exists"})
			return
		}
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, viewOf(branch))
}

func (s *server) cloneSpec(spec *v1alpha1.BranchSpec, req createBranchRequest, existing []v1alpha1.Branch) error {
	if req.InstanceName != "" || req.Resources != nil {
		return badRequest("instanceName and resources are for the Snapshot method")
	}
	if req.SourceDatabase == "" || len(req.SourceDatabase) > maxDatabaseLength {
		return badRequest("invalid source database")
	}
	if req.Database == "" {
		req.Database = defaultDatabase(req.SourceDatabase, req.Name)
	}
	if !databasePattern.MatchString(req.Database) {
		return badRequest("invalid database: use lowercase letters, digits and underscores, starting with a letter or an underscore")
	}
	switch req.SourceConnections {
	case "":
		req.SourceConnections = v1alpha1.SourceConnectionsTerminate
	case v1alpha1.SourceConnectionsTerminate, v1alpha1.SourceConnectionsFail:
	default:
		return badRequest("sourceConnections must be Terminate or Fail")
	}
	for _, b := range existing {
		if b.Spec.Database == req.Database {
			return &statusError{status: http.StatusConflict, message: "branch " + b.Name + " already uses database " + req.Database}
		}
	}
	spec.Source = v1alpha1.BranchSource{Database: req.SourceDatabase}
	spec.Database = req.Database
	spec.SourceConnections = req.SourceConnections
	return nil
}

// snapshotSpec checks a Snapshot branch's Instance can be made by the caller:
// the plugin creates it, so the caller must be allowed to create it.
func (s *server) snapshotSpec(ctx context.Context, a access, eng engine.Engine, spec *v1alpha1.BranchSpec, req createBranchRequest, existing []v1alpha1.Branch) error {
	if req.SourceDatabase != "" || req.Database != "" || req.SourceConnections != "" {
		return badRequest("the Snapshot method branches the whole instance: sourceDatabase, database and sourceConnections don't apply")
	}
	if req.InstanceName == "" {
		req.InstanceName = defaultInstanceName(a.target.Instance, req.Name)
	}
	if !instanceNamePattern.MatchString(req.InstanceName) {
		return badRequest(fmt.Sprintf("invalid instance name: up to %d lowercase letters, digits and hyphens, starting with a letter", maxInstanceNameLength))
	}
	for _, b := range existing {
		if b.Spec.InstanceName == req.InstanceName {
			return &statusError{status: http.StatusConflict, message: "branch " + b.Name + " already uses instance " + req.InstanceName}
		}
	}
	builder, ok := eng.(instanceBuilder)
	if !ok {
		return badRequest("method " + req.Method + " can't be checked")
	}
	inst, err := builder.BranchInstance(&unstructured.Unstructured{Object: a.source.raw}, req.InstanceName)
	if err != nil {
		return badRequest(err.Error())
	}
	if err := engine.SetResources(inst, req.Resources); err != nil {
		return badRequest(err.Error())
	}
	body, err := json.Marshal(inst.Object)
	if err != nil {
		return err
	}
	if err := s.everest.createInstanceDryRun(ctx, a.token, a.ref, body); err != nil {
		var se *statusError
		if errors.As(err, &se) && (se.status == http.StatusUnauthorized || se.status == http.StatusForbidden) {
			return &statusError{status: http.StatusForbidden, message: "a Snapshot branch is a new instance: creating it requires the permissions to create one in the namespace (create on instances, and read on the provider)"}
		}
		return err
	}
	spec.InstanceName = req.InstanceName
	spec.Resources = req.Resources
	return nil
}

// deleteBranchInstance deletes the Instance the branch made, as the caller.
func (s *server) deleteBranchInstance(ctx context.Context, a access, branch *v1alpha1.Branch) error {
	inst := &unstructured.Unstructured{}
	inst.SetGroupVersionKind(cnpg.InstanceGVK)
	err := s.reader.Get(ctx, client.ObjectKey{Namespace: branch.Namespace, Name: branch.Spec.InstanceName}, inst)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	// Only the Instance this branch made.
	if inst.GetLabels()[cnpg.BranchUIDLabel] != string(branch.UID) || !inst.GetDeletionTimestamp().IsZero() {
		return nil
	}
	ref := a.ref
	ref.name = branch.Spec.InstanceName
	err = s.everest.deleteInstance(ctx, a.token, ref)
	var se *statusError
	switch {
	case errors.As(err, &se) && se.status == http.StatusNotFound:
		return nil
	case errors.As(err, &se) && (se.status == http.StatusUnauthorized || se.status == http.StatusForbidden):
		return &statusError{status: http.StatusForbidden, message: "deleting this branch deletes instance " + branch.Spec.InstanceName + ", which you may not delete"}
	}
	return err
}

// defaultInstanceName names a branch Instance after its source and the branch.
func defaultInstanceName(instance, name string) string {
	n := strings.Trim(instance+"-"+name, "-")
	if len(n) > maxInstanceNameLength {
		n = strings.TrimRight(n[:maxInstanceNameLength], "-")
	}
	return n
}

// DELETE /api/branches/{name}
func (s *server) handleDeleteBranch(w http.ResponseWriter, r *http.Request) {
	a, err := s.authorize(r, true)
	if err != nil {
		writeError(w, err)
		return
	}
	var branch v1alpha1.Branch
	err = s.kube.Get(r.Context(), client.ObjectKey{Namespace: a.target.Namespace, Name: r.PathValue("name")}, &branch)
	// A branch of another instance is out of the caller's authorization.
	if apierrors.IsNotFound(err) || (err == nil && branch.Spec.InstanceRef.Name != a.target.Instance) {
		writeError(w, &statusError{status: http.StatusNotFound, message: "branch not found"})
		return
	}
	if err != nil {
		writeError(w, err)
		return
	}
	if err := s.refuseWhileInUse(r.Context(), a, controller.UsesBranch(branch.Name)); err != nil {
		writeError(w, err)
		return
	}
	// Deleting a Snapshot branch deletes its Instance: delete it through the
	// Everest API as the caller first, so Everest checks the caller may. The
	// finalizer then waits for it and deletes the snapshot.
	if branch.Spec.Method == v1alpha1.MethodSnapshot && branch.Spec.DeletionPolicy != v1alpha1.DeletionPolicyRetain {
		if err := s.deleteBranchInstance(r.Context(), a, &branch); err != nil {
			writeError(w, err)
			return
		}
	}
	if err := s.kube.Delete(r.Context(), &branch, client.Preconditions{UID: &branch.UID}); client.IgnoreNotFound(err) != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Printf("write response: %v", err)
	}
}

func writeError(w http.ResponseWriter, err error) {
	status, msg := http.StatusInternalServerError, "internal error"
	var se *statusError
	switch {
	case errors.As(err, &se):
		status, msg = se.status, se.message
	case apierrors.IsInvalid(err):
		status, msg = http.StatusBadRequest, err.Error()
	default:
		log.Printf("request failed: %v", err)
	}
	writeJSON(w, status, map[string]string{"error": msg})
}
