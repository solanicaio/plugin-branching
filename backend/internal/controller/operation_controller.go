package controller

import (
	"context"
	"fmt"
	"strconv"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/solanicaio/plugin-branching/backend/api/v1alpha1"
	"github.com/solanicaio/plugin-branching/backend/internal/engine"
)

const (
	// OperationInstanceIndex indexes Operations by spec.instanceRef.name.
	OperationInstanceIndex = "operation.spec.instanceRef.name"
	// RestorePointInstanceIndex indexes RestorePoints by spec.instanceRef.name.
	RestorePointInstanceIndex = "restorepoint.spec.instanceRef.name"
	// PhaseResetting is a Branch being reset by an operation.
	PhaseResetting = "Resetting"
	waitingRequeue = 3 * time.Second
	// stepBranchUpdated records that an operation updated its Branch, the
	// last step: it isn't repeated.
	stepBranchUpdated = "branch-updated"
)

// IndexOperations indexes Operations and RestorePoints by their instance.
func IndexOperations(ctx context.Context, mgr ctrl.Manager) error {
	if err := mgr.GetFieldIndexer().IndexField(ctx, &v1alpha1.Operation{}, OperationInstanceIndex, func(obj client.Object) []string {
		return []string{obj.(*v1alpha1.Operation).Spec.InstanceRef.Name}
	}); err != nil {
		return err
	}
	return mgr.GetFieldIndexer().IndexField(ctx, &v1alpha1.RestorePoint{}, RestorePointInstanceIndex, func(obj client.Object) []string {
		return []string{obj.(*v1alpha1.RestorePoint).Spec.InstanceRef.Name}
	})
}

// OperationReconciler runs Operations, one at a time per instance.
type OperationReconciler struct {
	base
}

// NewOperationReconciler returns the reconciler.
func NewOperationReconciler(c client.Client, reader client.Reader, engines map[engine.Key]engine.Engine) *OperationReconciler {
	return &OperationReconciler{base{Client: c, Reader: reader, Engines: engines}}
}

func (r *OperationReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).For(&v1alpha1.Operation{}).Complete(r)
}

func finished(op *v1alpha1.Operation) bool {
	return op.Status.Phase == v1alpha1.OperationSucceeded || op.Status.Phase == v1alpha1.OperationFailed
}

func (r *OperationReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	ctx, cancel := context.WithTimeout(ctx, reconcileTimeout)
	defer cancel()
	// Read past the cache: a reconcile queued before the last status patch
	// would otherwise run a finished operation again.
	var op v1alpha1.Operation
	if err := r.Reader.Get(ctx, req.NamespacedName, &op); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if finished(&op) || !op.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}
	instance, err := r.instance(ctx, op.Namespace, op.Spec.InstanceRef.Name)
	if err != nil {
		return ctrl.Result{}, err
	}
	if instance == nil {
		return ctrl.Result{}, r.fail(ctx, &op, fmt.Sprintf("instance %q not found", op.Spec.InstanceRef.Name))
	}
	if err := ensureMetadata(ctx, r.Client, &op, instance, ""); err != nil {
		return ctrl.Result{}, err
	}

	// One operation at a time per instance, in creation order.
	if op.Status.Phase != v1alpha1.OperationRunning {
		var list v1alpha1.OperationList
		if err := r.Client.List(ctx, &list, client.InNamespace(op.Namespace), client.MatchingFields{OperationInstanceIndex: op.Spec.InstanceRef.Name}); err != nil {
			return ctrl.Result{}, err
		}
		for i := range list.Items {
			other := &list.Items[i]
			if other.Name == op.Name || finished(other) {
				continue
			}
			earlier := other.CreationTimestamp.Before(&op.CreationTimestamp) ||
				(other.CreationTimestamp.Equal(&op.CreationTimestamp) && other.Name < op.Name)
			if other.Status.Phase == v1alpha1.OperationRunning || earlier {
				return ctrl.Result{RequeueAfter: waitingRequeue}, r.status(ctx, &op, v1alpha1.OperationPending, "waiting for operation "+other.Name)
			}
		}
		if err := patchStatusOf(ctx, r.Client, &op, func(op *v1alpha1.Operation) {
			op.Status.Phase = v1alpha1.OperationRunning
			op.Status.Message = ""
			op.Status.StartedAt = &metav1.Time{Time: time.Now()}
		}); err != nil {
			return ctrl.Result{}, err
		}
	}

	p := &engine.Progress{Values: copyMap(op.Status.Progress)}
	p.Persist = func(ctx context.Context) error {
		return patchStatusOf(ctx, r.Client, &op, func(op *v1alpha1.Operation) { op.Status.Progress = copyMap(p.Values) })
	}
	if p.Get(engineProgressID) == "" {
		if err := p.Set(ctx, engineProgressID, string(op.UID)); err != nil {
			return ctrl.Result{}, err
		}
	}
	provider := providerOf(instance, op.Labels)
	target := engine.Target{Namespace: op.Namespace, Instance: op.Spec.InstanceRef.Name}

	switch op.Spec.Type {
	case v1alpha1.OperationReset:
		err = r.reset(ctx, &op, provider, target, p)
	case v1alpha1.OperationPromote:
		err = r.promote(ctx, &op, provider, target, p)
	case v1alpha1.OperationRollback:
		err = r.rollback(ctx, &op, provider, target, p)
	default:
		err = engine.Failed(engine.ReasonUnsupported, "unknown operation %q", op.Spec.Type)
	}
	if pe, ok := engine.IsPending(err); ok {
		return requeueFor(pe), r.status(ctx, &op, v1alpha1.OperationRunning, pe.Message)
	}
	if f, ok := engine.IsFailed(err); ok {
		return ctrl.Result{}, r.fail(ctx, &op, f.Message)
	}
	if err != nil {
		_ = r.status(ctx, &op, v1alpha1.OperationRunning, err.Error())
		return ctrl.Result{}, err
	}
	log.FromContext(ctx).Info("operation succeeded", "type", op.Spec.Type, "instance", op.Spec.InstanceRef.Name)
	return ctrl.Result{}, patchStatusOf(ctx, r.Client, &op, func(op *v1alpha1.Operation) {
		now := metav1.Now()
		op.Status.Phase = v1alpha1.OperationSucceeded
		op.Status.Message = ""
		op.Status.CompletedAt = &now
		if op.Status.StartedAt != nil {
			op.Status.Duration = now.Sub(op.Status.StartedAt.Time).Round(time.Millisecond).String()
		}
	})
}

// started tells whether the engine has begun changing things: from then on
// the operation finishes even if its branch or restore point is being
// deleted, whose finalizers wait for it.
func started(p *engine.Progress) bool {
	for k := range p.Values {
		if k != engineProgressID {
			return true
		}
	}
	return false
}

// branch returns the operation's Branch, which must be a ready branch of
// the operation's instance.
func (r *OperationReconciler) branch(ctx context.Context, op *v1alpha1.Operation, p *engine.Progress) (*v1alpha1.Branch, error) {
	var b v1alpha1.Branch
	err := r.Client.Get(ctx, types.NamespacedName{Namespace: op.Namespace, Name: op.Spec.BranchRef.Name}, &b)
	if apierrors.IsNotFound(err) {
		return nil, engine.Failed(engine.ReasonNotReady, "branch %q not found", op.Spec.BranchRef.Name)
	}
	if err != nil {
		return nil, err
	}
	switch {
	case b.Spec.InstanceRef.Name != op.Spec.InstanceRef.Name:
		return nil, engine.Failed(engine.ReasonInvalidSource, "branch %q isn't a branch of %q", b.Name, op.Spec.InstanceRef.Name)
	case b.Status.PromotedAt != nil && !started(p):
		return nil, engine.Failed(engine.ReasonInvalidSource, "branch %q was promoted", b.Name)
	case !b.DeletionTimestamp.IsZero() && !started(p):
		return nil, engine.Failed(engine.ReasonInvalidSource, "branch %q is being deleted", b.Name)
	case b.Status.CreatedAt == nil:
		if b.Status.Phase == v1alpha1.PhaseFailed {
			return nil, engine.Failed(engine.ReasonNotReady, "branch %q failed: %s", b.Name, b.Status.Message)
		}
		return nil, engine.Pending(engine.ReasonNotReady, "branch %q isn't ready", b.Name)
	}
	return &b, nil
}

func (r *OperationReconciler) reset(ctx context.Context, op *v1alpha1.Operation, provider string, target engine.Target, p *engine.Progress) error {
	if p.Done(stepBranchUpdated) {
		return nil
	}
	b, err := r.branch(ctx, op, p)
	if err != nil {
		return err
	}
	ops, err := r.operations(provider, methodOf(b.Spec.Method, v1alpha1.MethodClone))
	if err != nil {
		return engine.Failed(engine.ReasonUnsupported, "%v", err)
	}
	if err := patchStatusOf(ctx, r.Client, b, func(b *v1alpha1.Branch) {
		b.Status.Phase = PhaseResetting
		b.Status.Message = "reset by operation " + op.Name
	}); err != nil {
		return err
	}
	res, err := ops.Reset(ctx, target, b, p)
	if f, ok := engine.IsFailed(err); ok {
		_ = patchStatusOf(ctx, r.Client, b, func(b *v1alpha1.Branch) {
			b.Status.Phase = v1alpha1.PhaseFailed
			b.Status.Message = "reset failed: " + f.Message
		})
	}
	if err != nil {
		return err
	}
	if err := patchStatusOf(ctx, r.Client, b, func(b *v1alpha1.Branch) {
		b.Status.Phase = v1alpha1.PhaseReady
		b.Status.Message = ""
		b.Status.CreatedAt = &metav1.Time{Time: res.CreatedAt}
		b.Status.Resets++
		if res.Database != "" {
			b.Status.Database = res.Database
			b.Status.DatabaseOID = res.DatabaseOID
			b.Status.Duration = res.Duration.Round(time.Millisecond).String()
			b.Status.TerminatedConnections = int32(res.TerminatedConnections)
		}
		if res.VolumeSnapshot != "" {
			b.Status.VolumeSnapshot = res.VolumeSnapshot
			b.Status.SnapshotSource = res.SnapshotSource
			b.Status.TargetLSN = p.Get("lsn")
		}
	}); err != nil {
		return err
	}
	return p.Finish(ctx, stepBranchUpdated)
}

func (r *OperationReconciler) promote(ctx context.Context, op *v1alpha1.Operation, provider string, target engine.Target, p *engine.Progress) error {
	if p.Done(stepBranchUpdated) {
		return nil
	}
	b, err := r.branch(ctx, op, p)
	if err != nil {
		return err
	}
	method := methodOf(b.Spec.Method, v1alpha1.MethodClone)
	ops, err := r.operations(provider, method)
	if err != nil {
		return engine.Failed(engine.ReasonUnsupported, "%v", err)
	}

	// A restore point of the source first, to undo the promotion; not for
	// a promotion the engine can't make.
	if op.Status.RestorePoint == "" {
		if checker, ok := ops.(engine.PromoteChecker); ok {
			if err := checker.CanPromote(ctx, target, b); err != nil {
				return err
			}
		}
		rp := &v1alpha1.RestorePoint{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: op.Namespace,
				Name:      boundedName(op.Spec.InstanceRef.Name+"-before-"+b.Name, string(op.UID)),
				Labels:    map[string]string{InstanceLabel: op.Spec.InstanceRef.Name},
			},
			Spec: v1alpha1.RestorePointSpec{InstanceRef: op.Spec.InstanceRef, Method: method},
		}
		if method == v1alpha1.MethodClone {
			rp.Spec.Database = b.Spec.Source.Database
		}
		if err := r.Client.Create(ctx, rp); err != nil && !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("create restore point: %w", err)
		}
		if err := patchStatusOf(ctx, r.Client, op, func(op *v1alpha1.Operation) { op.Status.RestorePoint = rp.Name }); err != nil {
			return err
		}
	}
	if !started(p) {
		var rp v1alpha1.RestorePoint
		err := r.Client.Get(ctx, types.NamespacedName{Namespace: op.Namespace, Name: op.Status.RestorePoint}, &rp)
		switch {
		case apierrors.IsNotFound(err), err == nil && !rp.DeletionTimestamp.IsZero():
			return engine.Failed(engine.ReasonNotReady, "the restore point before promoting, %s, was deleted", op.Status.RestorePoint)
		case err != nil:
			return fmt.Errorf("get restore point: %w", err)
		case rp.Status.Phase == v1alpha1.PhaseReady:
		case rp.Status.Phase == v1alpha1.PhaseFailed:
			return engine.Failed(engine.ReasonNotReady, "the restore point before promoting failed: %s", rp.Status.Message)
		default:
			return engine.Pending(engine.ReasonInProgress, "taking restore point %s first", rp.Name)
		}
	}

	if err := ops.Promote(ctx, target, b, p); err != nil {
		return err
	}
	if err := patchStatusOf(ctx, r.Client, b, func(b *v1alpha1.Branch) {
		now := metav1.Now()
		b.Status.PromotedAt = &now
		b.Status.Phase = v1alpha1.PhasePromoted
		b.Status.Message = "promoted into " + op.Spec.InstanceRef.Name + "; restore point " + op.Status.RestorePoint + " has its data from before"
	}); err != nil {
		return err
	}
	return p.Finish(ctx, stepBranchUpdated)
}

func (r *OperationReconciler) rollback(ctx context.Context, op *v1alpha1.Operation, provider string, target engine.Target, p *engine.Progress) error {
	var rp v1alpha1.RestorePoint
	err := r.Client.Get(ctx, types.NamespacedName{Namespace: op.Namespace, Name: op.Spec.RestorePointRef.Name}, &rp)
	if apierrors.IsNotFound(err) {
		return engine.Failed(engine.ReasonNotReady, "restore point %q not found", op.Spec.RestorePointRef.Name)
	}
	if err != nil {
		return err
	}
	switch {
	case rp.Spec.InstanceRef.Name != op.Spec.InstanceRef.Name:
		return engine.Failed(engine.ReasonInvalidSource, "restore point %q isn't of %q", rp.Name, op.Spec.InstanceRef.Name)
	case started(p):
		// Its finalizer waits for this operation.
	case !rp.DeletionTimestamp.IsZero():
		return engine.Failed(engine.ReasonInvalidSource, "restore point %q is being deleted", rp.Name)
	case rp.Status.Phase == v1alpha1.PhaseFailed:
		return engine.Failed(engine.ReasonNotReady, "restore point %q failed", rp.Name)
	case rp.Status.Phase != v1alpha1.PhaseReady:
		return engine.Pending(engine.ReasonNotReady, "restore point %q isn't ready", rp.Name)
	}
	ops, err := r.operations(provider, methodOf(rp.Spec.Method, v1alpha1.MethodSnapshot))
	if err != nil {
		return engine.Failed(engine.ReasonUnsupported, "%v", err)
	}
	if err := ops.Rollback(ctx, target, &rp, p); err != nil {
		return err
	}
	return r.followRollback(ctx, op, p)
}

// followRollback moves the branches whose database a rollback replaced
// over to the restored one: a branch only resets, promotes and drops the
// database with its recorded OID.
func (r *OperationReconciler) followRollback(ctx context.Context, op *v1alpha1.Operation, p *engine.Progress) error {
	replaced, restored := p.Get(engine.ProgressReplacedOID), p.Get(engine.ProgressRestoredOID)
	if p.Done(stepBranchUpdated) || replaced == "" || restored == "" || replaced == restored {
		return nil
	}
	oldOID, err := strconv.ParseInt(replaced, 10, 64)
	if err != nil {
		return fmt.Errorf("replaced OID %q: %w", replaced, err)
	}
	newOID, err := strconv.ParseInt(restored, 10, 64)
	if err != nil {
		return fmt.Errorf("restored OID %q: %w", restored, err)
	}
	var list v1alpha1.BranchList
	if err := r.Client.List(ctx, &list, client.InNamespace(op.Namespace), client.MatchingFields{InstanceIndex: op.Spec.InstanceRef.Name}); err != nil {
		return fmt.Errorf("list branches: %w", err)
	}
	for i := range list.Items {
		b := &list.Items[i]
		if methodOf(b.Spec.Method, v1alpha1.MethodClone) != v1alpha1.MethodClone || b.Status.PromotedAt != nil || b.Status.DatabaseOID != oldOID {
			continue
		}
		if err := patchStatusOf(ctx, r.Client, b, func(b *v1alpha1.Branch) {
			b.Status.DatabaseOID = newOID
		}); err != nil {
			return err
		}
	}
	return p.Finish(ctx, stepBranchUpdated)
}

func (r *OperationReconciler) status(ctx context.Context, op *v1alpha1.Operation, phase, message string) error {
	return patchStatusOf(ctx, r.Client, op, func(op *v1alpha1.Operation) {
		op.Status.Phase = phase
		op.Status.Message = message
		op.Status.ObservedGeneration = op.Generation
	})
}

func (r *OperationReconciler) fail(ctx context.Context, op *v1alpha1.Operation, message string) error {
	return patchStatusOf(ctx, r.Client, op, func(op *v1alpha1.Operation) {
		now := metav1.Now()
		op.Status.Phase = v1alpha1.OperationFailed
		op.Status.Message = message
		op.Status.CompletedAt = &now
	})
}

// boundedName is name, cut to fit a Kubernetes name with a short hash of id.
func boundedName(name, id string) string {
	suffix := "-" + shortID(id)
	if len(name)+len(suffix) > 63 {
		name = name[:63-len(suffix)]
	}
	for len(name) > 0 && name[len(name)-1] == '-' {
		name = name[:len(name)-1]
	}
	return name + suffix
}
