package controller

import (
	"context"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	"github.com/solanicaio/plugin-branching/backend/api/v1alpha1"
	"github.com/solanicaio/plugin-branching/backend/internal/engine"
)

// RestorePointFinalizer deletes what a restore point keeps.
const RestorePointFinalizer = "plugin-branching.plugins.openeverest.io/restore-point"

// RestorePointReconciler takes and deletes restore points.
type RestorePointReconciler struct {
	base
}

// NewRestorePointReconciler returns the reconciler.
func NewRestorePointReconciler(c client.Client, reader client.Reader, engines map[engine.Key]engine.Engine) *RestorePointReconciler {
	return &RestorePointReconciler{base{Client: c, Reader: reader, Engines: engines}}
}

func (r *RestorePointReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.RestorePoint{}, builder.WithPredicates(predicate.Or(
			predicate.GenerationChangedPredicate{},
			predicate.Funcs{UpdateFunc: func(e eventUpdate) bool { return !e.ObjectNew.GetDeletionTimestamp().IsZero() }},
		))).
		Complete(r)
}

func (r *RestorePointReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	ctx, cancel := context.WithTimeout(ctx, reconcileTimeout)
	defer cancel()
	var rp v1alpha1.RestorePoint
	if err := r.Reader.Get(ctx, req.NamespacedName, &rp); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	instance, err := r.instance(ctx, rp.Namespace, rp.Spec.InstanceRef.Name)
	if err != nil {
		return ctrl.Result{}, err
	}
	method := methodOf(rp.Spec.Method, v1alpha1.MethodSnapshot)
	target := engine.Target{Namespace: rp.Namespace, Instance: rp.Spec.InstanceRef.Name}

	if !rp.DeletionTimestamp.IsZero() {
		if !controllerutil.ContainsFinalizer(&rp, RestorePointFinalizer) {
			return ctrl.Result{}, nil
		}
		if op, err := ActiveOperation(ctx, r.Client, rp.Namespace, rp.Spec.InstanceRef.Name, UsesRestorePoint(rp.Name)); err != nil || op != "" {
			if err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{RequeueAfter: waitingRequeue}, patchStatusOf(ctx, r.Client, &rp, func(rp *v1alpha1.RestorePoint) {
				rp.Status.Message = "deleting after operation " + op
			})
		}
		if rp.Status.Phase != "" && rp.Status.Phase != v1alpha1.PhasePending {
			ops, err := r.operations(providerOf(instance, rp.Labels), method)
			if err == nil {
				err = ops.DeleteRestorePoint(ctx, target, &rp)
				if p, ok := engine.IsPending(err); ok {
					return requeueFor(p), r.status(ctx, &rp, v1alpha1.PhaseDeleting, p.Message)
				}
				if err != nil {
					return ctrl.Result{}, err
				}
			}
		}
		orig := rp.DeepCopy()
		controllerutil.RemoveFinalizer(&rp, RestorePointFinalizer)
		return ctrl.Result{}, client.IgnoreNotFound(r.Client.Patch(ctx, &rp, client.MergeFrom(orig)))
	}
	if instance == nil {
		return ctrl.Result{RequeueAfter: pendingRequeue}, r.status(ctx, &rp, v1alpha1.PhasePending, "instance not found")
	}
	if err := ensureMetadata(ctx, r.Client, &rp, instance, RestorePointFinalizer); err != nil {
		return ctrl.Result{}, err
	}
	if rp.Status.Phase == v1alpha1.PhaseReady || rp.Status.Phase == v1alpha1.PhaseFailed {
		return ctrl.Result{}, nil
	}
	ops, err := r.operations(providerOf(instance, rp.Labels), method)
	if err != nil {
		return ctrl.Result{}, r.status(ctx, &rp, v1alpha1.PhaseFailed, err.Error())
	}

	p := &engine.Progress{Values: copyMap(rp.Status.Progress)}
	p.Persist = func(ctx context.Context) error {
		return patchStatusOf(ctx, r.Client, &rp, func(rp *v1alpha1.RestorePoint) { rp.Status.Progress = copyMap(p.Values) })
	}
	if p.Get(engineProgressID) == "" {
		if err := p.Set(ctx, engineProgressID, string(rp.UID), "start", time.Now().UTC().Format(time.RFC3339Nano)); err != nil {
			return ctrl.Result{}, err
		}
	}
	res, err := ops.CreateRestorePoint(ctx, target, &rp, p)
	if pe, ok := engine.IsPending(err); ok {
		return requeueFor(pe), r.status(ctx, &rp, v1alpha1.PhaseCreating, pe.Message)
	}
	if f, ok := engine.IsFailed(err); ok {
		return ctrl.Result{}, r.status(ctx, &rp, v1alpha1.PhaseFailed, f.Message)
	}
	if err != nil {
		_ = r.status(ctx, &rp, v1alpha1.PhaseCreating, err.Error())
		return ctrl.Result{}, err
	}
	start, _ := time.Parse(time.RFC3339Nano, p.Get("start"))
	log.FromContext(ctx).Info("restore point taken", "method", method, "snapshots", len(res.Snapshots), "database", res.Database)
	return ctrl.Result{}, patchStatusOf(ctx, r.Client, &rp, func(rp *v1alpha1.RestorePoint) {
		rp.Status.Phase = v1alpha1.PhaseReady
		rp.Status.Message = ""
		rp.Status.CreatedAt = &metav1.Time{Time: res.CreatedAt}
		rp.Status.Snapshots = res.Snapshots
		rp.Status.Database = res.Database
		rp.Status.DatabaseOID = res.DatabaseOID
		rp.Status.Duration = durationSince(start)
		rp.Status.Progress = nil
		rp.Status.ObservedGeneration = rp.Generation
	})
}

func (r *RestorePointReconciler) status(ctx context.Context, rp *v1alpha1.RestorePoint, phase, message string) error {
	return patchStatusOf(ctx, r.Client, rp, func(rp *v1alpha1.RestorePoint) {
		rp.Status.Phase = phase
		rp.Status.Message = message
		rp.Status.ObservedGeneration = rp.Generation
	})
}
