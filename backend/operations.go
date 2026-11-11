package main

import (
	"context"
	"errors"
	"net/http"
	"regexp"
	"sort"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/solanicaio/plugin-branching/backend/api/v1alpha1"
	"github.com/solanicaio/plugin-branching/backend/internal/controller"
	"github.com/solanicaio/plugin-branching/backend/internal/engine"
)

// How many recent operations the list returns.
const recentOperations = 10

var invalidNameChars = regexp.MustCompile(`[^a-z0-9-]+`)

type restorePointView struct {
	Name              string     `json:"name"`
	Method            string     `json:"method"`
	Database          string     `json:"database,omitempty"`
	Phase             string     `json:"phase"`
	Message           string     `json:"message,omitempty"`
	CreatedAt         *time.Time `json:"createdAt,omitempty"`
	Duration          string     `json:"duration,omitempty"`
	Snapshots         int        `json:"snapshots,omitempty"`
	CreationTimestamp time.Time  `json:"creationTimestamp"`
	Deleting          bool       `json:"deleting,omitempty"`
}

type operationView struct {
	Name         string     `json:"name"`
	Type         string     `json:"type"`
	Branch       string     `json:"branch,omitempty"`
	RestorePoint string     `json:"restorePoint,omitempty"`
	Phase        string     `json:"phase"`
	Message      string     `json:"message,omitempty"`
	StartedAt    *time.Time `json:"startedAt,omitempty"`
	CompletedAt  *time.Time `json:"completedAt,omitempty"`
	Duration     string     `json:"duration,omitempty"`
	// SafetyRestorePoint is the restore point a Promote took first.
	SafetyRestorePoint string    `json:"safetyRestorePoint,omitempty"`
	CreationTimestamp  time.Time `json:"creationTimestamp"`
}

type createRestorePointRequest struct {
	// Name defaults to <instance>-<timestamp>.
	Name string `json:"name"`
	// Method defaults to Snapshot when the instance supports it, else Clone.
	Method string `json:"method"`
	// Database to keep, for Clone.
	Database string `json:"database"`
}

func timePtr(t *metav1.Time) *time.Time {
	if t == nil {
		return nil
	}
	v := t.Time
	return &v
}

func restorePointViewOf(rp *v1alpha1.RestorePoint) restorePointView {
	v := restorePointView{
		Name:              rp.Name,
		Method:            rp.Spec.Method,
		Database:          rp.Spec.Database,
		Phase:             rp.Status.Phase,
		Message:           rp.Status.Message,
		CreatedAt:         timePtr(rp.Status.CreatedAt),
		Duration:          rp.Status.Duration,
		Snapshots:         len(rp.Status.Snapshots),
		CreationTimestamp: rp.CreationTimestamp.Time,
		Deleting:          !rp.DeletionTimestamp.IsZero(),
	}
	if v.Phase == "" {
		v.Phase = v1alpha1.PhasePending
	}
	if v.Method == "" {
		v.Method = v1alpha1.MethodSnapshot
	}
	return v
}

func operationViewOf(op *v1alpha1.Operation) operationView {
	v := operationView{
		Name:               op.Name,
		Type:               op.Spec.Type,
		Phase:              op.Status.Phase,
		Message:            op.Status.Message,
		StartedAt:          timePtr(op.Status.StartedAt),
		CompletedAt:        timePtr(op.Status.CompletedAt),
		Duration:           op.Status.Duration,
		SafetyRestorePoint: op.Status.RestorePoint,
		CreationTimestamp:  op.CreationTimestamp.Time,
	}
	if op.Spec.BranchRef != nil {
		v.Branch = op.Spec.BranchRef.Name
	}
	if op.Spec.RestorePointRef != nil {
		v.RestorePoint = op.Spec.RestorePointRef.Name
	}
	if v.Phase == "" {
		v.Phase = v1alpha1.OperationPending
	}
	return v
}

// restorePointsAndOperations lists the instance's restore points and recent
// operations, newest first.
func (s *server) restorePointsAndOperations(ctx context.Context, target engine.Target) ([]restorePointView, []operationView, error) {
	var rps v1alpha1.RestorePointList
	if err := s.kube.List(ctx, &rps, client.InNamespace(target.Namespace), client.MatchingFields{controller.RestorePointInstanceIndex: target.Instance}); err != nil {
		return nil, nil, err
	}
	var ops v1alpha1.OperationList
	if err := s.kube.List(ctx, &ops, client.InNamespace(target.Namespace), client.MatchingFields{controller.OperationInstanceIndex: target.Instance}); err != nil {
		return nil, nil, err
	}
	rpViews := make([]restorePointView, 0, len(rps.Items))
	for i := range rps.Items {
		rpViews = append(rpViews, restorePointViewOf(&rps.Items[i]))
	}
	sort.Slice(rpViews, func(i, j int) bool { return rpViews[i].CreationTimestamp.After(rpViews[j].CreationTimestamp) })
	opViews := make([]operationView, 0, len(ops.Items))
	for i := range ops.Items {
		opViews = append(opViews, operationViewOf(&ops.Items[i]))
	}
	sort.Slice(opViews, func(i, j int) bool { return opViews[i].CreationTimestamp.After(opViews[j].CreationTimestamp) })
	if len(opViews) > recentOperations {
		opViews = opViews[:recentOperations]
	}
	return rpViews, opViews, nil
}

// mayChange checks the caller may change an instance: operations replace its
// data.
func (s *server) mayChange(ctx context.Context, a access, instance string) error {
	ref := a.ref
	ref.name = instance
	err := s.everest.updateInstanceDryRun(ctx, a.token, ref)
	var se *statusError
	if errors.As(err, &se) && (se.status == http.StatusUnauthorized || se.status == http.StatusForbidden) {
		return &statusError{status: http.StatusForbidden, message: "this replaces the data of instance " + instance + ", which you may not change"}
	}
	return err
}

// refuseWhileInUse refuses to delete what an unfinished operation uses.
func (s *server) refuseWhileInUse(ctx context.Context, a access, refers func(*v1alpha1.Operation) bool) error {
	op, err := controller.ActiveOperation(ctx, s.kube, a.target.Namespace, a.target.Instance, refers)
	if err != nil {
		return err
	}
	if op != "" {
		return &statusError{status: http.StatusConflict, message: "operation " + op + " uses it; try again once it's done"}
	}
	return nil
}

// branchOf returns a branch of the authorized instance.
func (s *server) branchOf(ctx context.Context, a access, name string) (*v1alpha1.Branch, error) {
	var b v1alpha1.Branch
	err := s.kube.Get(ctx, client.ObjectKey{Namespace: a.target.Namespace, Name: name}, &b)
	if apierrors.IsNotFound(err) || (err == nil && b.Spec.InstanceRef.Name != a.target.Instance) {
		return nil, &statusError{status: http.StatusNotFound, message: "branch not found"}
	}
	if err != nil {
		return nil, err
	}
	switch {
	case b.Status.PromotedAt != nil:
		return nil, &statusError{status: http.StatusConflict, message: "branch " + name + " was promoted"}
	case b.Status.CreatedAt == nil || !b.DeletionTimestamp.IsZero():
		return nil, &statusError{status: http.StatusConflict, message: "branch " + name + " isn't ready"}
	}
	return &b, nil
}

func (s *server) createOperation(ctx context.Context, a access, opType string, branch, restorePoint string) (*v1alpha1.Operation, error) {
	target := branch + restorePoint
	op := &v1alpha1.Operation{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:    a.target.Namespace,
			GenerateName: strings.ToLower(opType) + "-" + strings.Trim(invalidNameChars.ReplaceAllString(target, "-"), "-") + "-",
			Labels:       map[string]string{controller.InstanceLabel: a.target.Instance},
		},
		Spec: v1alpha1.OperationSpec{InstanceRef: v1alpha1.InstanceReference{Name: a.target.Instance}, Type: opType},
	}
	if len(op.GenerateName) > 57 {
		op.GenerateName = op.GenerateName[:56] + "-"
	}
	if branch != "" {
		op.Spec.BranchRef = &v1alpha1.LocalReference{Name: branch}
	}
	if restorePoint != "" {
		op.Spec.RestorePointRef = &v1alpha1.LocalReference{Name: restorePoint}
	}
	if err := s.kube.Create(ctx, op); err != nil {
		return nil, err
	}
	return op, nil
}

// POST /api/branches/{name}/reset
func (s *server) handleResetBranch(w http.ResponseWriter, r *http.Request) {
	a, err := s.authorize(r, true)
	if err != nil {
		writeError(w, err)
		return
	}
	b, err := s.branchOf(r.Context(), a, r.PathValue("name"))
	if err != nil {
		writeError(w, err)
		return
	}
	if b.Spec.Method == v1alpha1.MethodSnapshot {
		if err := s.mayChange(r.Context(), a, b.Spec.InstanceName); err != nil {
			writeError(w, err)
			return
		}
	}
	op, err := s.createOperation(r.Context(), a, v1alpha1.OperationReset, b.Name, "")
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, operationViewOf(op))
}

// POST /api/branches/{name}/promote
func (s *server) handlePromoteBranch(w http.ResponseWriter, r *http.Request) {
	a, err := s.authorize(r, true)
	if err != nil {
		writeError(w, err)
		return
	}
	b, err := s.branchOf(r.Context(), a, r.PathValue("name"))
	if err != nil {
		writeError(w, err)
		return
	}
	if err := s.mayChange(r.Context(), a, a.target.Instance); err != nil {
		writeError(w, err)
		return
	}
	op, err := s.createOperation(r.Context(), a, v1alpha1.OperationPromote, b.Name, "")
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, operationViewOf(op))
}

// POST /api/restore-points
func (s *server) handleCreateRestorePoint(w http.ResponseWriter, r *http.Request) {
	a, err := s.authorize(r, true)
	if err != nil {
		writeError(w, err)
		return
	}
	var req createRestorePointRequest
	if err := decodeBody(r, w, &req); err != nil {
		writeError(w, err)
		return
	}
	if req.Method == "" {
		req.Method = v1alpha1.MethodSnapshot
		if _, ok := a.engines[v1alpha1.MethodSnapshot]; !ok {
			req.Method = v1alpha1.MethodClone
		}
	}
	if _, ok := a.engines[req.Method]; !ok {
		writeError(w, badRequest("method "+req.Method+" isn't supported for this instance"))
		return
	}
	switch req.Method {
	case v1alpha1.MethodClone:
		if req.Database == "" || len(req.Database) > maxDatabaseLength {
			writeError(w, badRequest("the Clone method needs the database to keep"))
			return
		}
	default:
		if req.Database != "" {
			writeError(w, badRequest("the Snapshot method keeps the whole instance: database doesn't apply"))
			return
		}
	}
	if req.Name == "" {
		req.Name = boundedName(a.target.Instance, "-"+time.Now().UTC().Format("20060102-150405"))
	}
	if errs := validation.IsDNS1123Label(req.Name); len(errs) > 0 {
		writeError(w, badRequest("invalid name: "+strings.Join(errs, "; ")))
		return
	}
	rp := &v1alpha1.RestorePoint{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: a.target.Namespace,
			Name:      req.Name,
			Labels:    map[string]string{controller.InstanceLabel: a.target.Instance},
		},
		Spec: v1alpha1.RestorePointSpec{
			InstanceRef: v1alpha1.InstanceReference{Name: a.target.Instance},
			Method:      req.Method,
			Database:    req.Database,
		},
	}
	if err := s.kube.Create(r.Context(), rp); err != nil {
		if apierrors.IsAlreadyExists(err) {
			writeError(w, &statusError{status: http.StatusConflict, message: "a restore point named " + req.Name + " already exists"})
			return
		}
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, restorePointViewOf(rp))
}

// restorePointOf returns a restore point of the authorized instance.
func (s *server) restorePointOf(ctx context.Context, a access, name string) (*v1alpha1.RestorePoint, error) {
	var rp v1alpha1.RestorePoint
	err := s.kube.Get(ctx, client.ObjectKey{Namespace: a.target.Namespace, Name: name}, &rp)
	if apierrors.IsNotFound(err) || (err == nil && rp.Spec.InstanceRef.Name != a.target.Instance) {
		return nil, &statusError{status: http.StatusNotFound, message: "restore point not found"}
	}
	return &rp, err
}

// DELETE /api/restore-points/{name}
func (s *server) handleDeleteRestorePoint(w http.ResponseWriter, r *http.Request) {
	a, err := s.authorize(r, true)
	if err != nil {
		writeError(w, err)
		return
	}
	rp, err := s.restorePointOf(r.Context(), a, r.PathValue("name"))
	if err != nil {
		writeError(w, err)
		return
	}
	// A restore point may be the only copy of the data from before a
	// promotion or rollback.
	if err := s.mayChange(r.Context(), a, a.target.Instance); err != nil {
		writeError(w, err)
		return
	}
	if err := s.refuseWhileInUse(r.Context(), a, controller.UsesRestorePoint(rp.Name)); err != nil {
		writeError(w, err)
		return
	}
	if err := s.kube.Delete(r.Context(), rp, client.Preconditions{UID: &rp.UID}); client.IgnoreNotFound(err) != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// POST /api/restore-points/{name}/rollback
func (s *server) handleRollback(w http.ResponseWriter, r *http.Request) {
	a, err := s.authorize(r, true)
	if err != nil {
		writeError(w, err)
		return
	}
	rp, err := s.restorePointOf(r.Context(), a, r.PathValue("name"))
	if err != nil {
		writeError(w, err)
		return
	}
	if rp.Status.Phase != v1alpha1.PhaseReady || !rp.DeletionTimestamp.IsZero() {
		writeError(w, &statusError{status: http.StatusConflict, message: "restore point " + rp.Name + " isn't ready"})
		return
	}
	if err := s.mayChange(r.Context(), a, a.target.Instance); err != nil {
		writeError(w, err)
		return
	}
	op, err := s.createOperation(r.Context(), a, v1alpha1.OperationRollback, "", rp.Name)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, operationViewOf(op))
}

// boundedName is prefix+suffix within a Kubernetes label's 63 characters.
func boundedName(prefix, suffix string) string {
	if len(prefix)+len(suffix) > 63 {
		prefix = strings.TrimRight(prefix[:63-len(suffix)], "-")
	}
	return prefix + suffix
}
