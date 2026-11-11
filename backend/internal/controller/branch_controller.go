// Package controller reconciles Branches with the engine of their
// instance's provider and method.
package controller

import (
	"context"
	"errors"
	"fmt"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	"github.com/solanicaio/plugin-branching/backend/api/v1alpha1"
	"github.com/solanicaio/plugin-branching/backend/internal/engine"
)

var InstanceGVK = schema.GroupVersionKind{Group: "core.openeverest.io", Version: "v1alpha1", Kind: "Instance"}

const (
	// Finalizer removes the branch before the Branch goes away.
	Finalizer = "plugin-branching.plugins.openeverest.io/drop-database"
	// InstanceLabel holds the name of the Branch's instance.
	InstanceLabel = "plugin-branching.plugins.openeverest.io/instance"
	// ProviderLabel records the source instance's provider, to delete a
	// branch whose source is gone.
	ProviderLabel = "plugin-branching.plugins.openeverest.io/provider"
	// InstanceIndex indexes Branches by spec.instanceRef.name.
	InstanceIndex = "spec.instanceRef.name"

	pendingRequeue = 10 * time.Second
	// Roles are applied, snapshots taken and branch instances started within
	// seconds.
	progressRequeue = 2 * time.Second
	failedRequeue   = 5 * time.Minute
	readyRequeue    = 10 * time.Minute
	// A branch of a large database on storage without copy-on-write copies
	// all of it.
	reconcileTimeout = 30 * time.Minute
	statusTimeout    = 10 * time.Second
)

// Reconciler reconciles Branches.
type Reconciler struct {
	Client client.Client
	// Reader reads Instances directly, rather than caching them all.
	Reader  client.Reader
	Engines map[engine.Key]engine.Engine
}

// IndexInstance indexes Branches by their instance.
func IndexInstance(ctx context.Context, mgr ctrl.Manager) error {
	return mgr.GetFieldIndexer().IndexField(ctx, &v1alpha1.Branch{}, InstanceIndex, func(obj client.Object) []string {
		return []string{obj.(*v1alpha1.Branch).Spec.InstanceRef.Name}
	})
}

func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.Branch{}, builder.WithPredicates(predicate.Or(
			predicate.GenerationChangedPredicate{},
			predicate.AnnotationChangedPredicate{},
			// Deletion sets the timestamp without changing the generation.
			predicate.Funcs{UpdateFunc: func(e event.UpdateEvent) bool {
				return !e.ObjectNew.GetDeletionTimestamp().IsZero()
			}},
		))).
		// Branches of different instances don't wait on each other's copies.
		WithOptions(controller.Options{MaxConcurrentReconciles: 4}).
		Complete(r)
}

func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	ctx, cancel := context.WithTimeout(ctx, reconcileTimeout)
	defer cancel()
	var branch v1alpha1.Branch
	if err := r.Client.Get(ctx, req.NamespacedName, &branch); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	instance, err := r.instance(ctx, branch.Namespace, branch.Spec.InstanceRef.Name)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !branch.DeletionTimestamp.IsZero() {
		return r.finalize(ctx, &branch, instance)
	}
	if instance == nil {
		return r.pending(ctx, &branch, engine.ReasonNotReady, fmt.Sprintf("instance %q not found", branch.Spec.InstanceRef.Name))
	}
	if err := ensureMetadata(ctx, r.Client, &branch, instance, Finalizer); err != nil {
		return ctrl.Result{}, err
	}
	eng, err := r.engine(instance, &branch)
	if err != nil {
		return r.failed(ctx, &branch, engine.ReasonUnsupported, err.Error())
	}
	target := engine.Target{Namespace: branch.Namespace, Instance: instance.GetName()}

	if branch.Status.Phase == PhaseResetting {
		// An operation is replacing its data.
		return ctrl.Result{RequeueAfter: pendingRequeue}, nil
	}
	if branch.Status.PromotedAt != nil && branch.Spec.Method != v1alpha1.MethodSnapshot {
		// Its database is the source's now.
		return ctrl.Result{}, nil
	}
	if branch.Status.CreatedAt != nil {
		return r.observe(ctx, &branch, eng, target)
	}
	result, err := eng.Create(ctx, target, &branch, engine.Hooks{
		BeforeCreate: func(ctx context.Context) error {
			return r.patchStatus(ctx, &branch, func(s *v1alpha1.BranchStatus) {
				s.Phase = v1alpha1.PhaseCreating
				s.Message = "copying the source database"
				if s.CreateStartedAt == nil {
					s.CreateStartedAt = &metav1.Time{Time: time.Now()}
				}
			})
		},
		Update: func(ctx context.Context, mutate func(*v1alpha1.BranchStatus)) error {
			return r.patchStatus(ctx, &branch, mutate)
		},
	})
	if err != nil {
		return r.fromError(ctx, &branch, err)
	}
	log.FromContext(ctx).Info("branch created", "database", result.Database, "instance", result.Instance, "duration", result.Duration, "terminatedConnections", result.TerminatedConnections)
	return ctrl.Result{RequeueAfter: readyRequeue}, r.patchStatus(ctx, &branch, func(s *v1alpha1.BranchStatus) {
		s.Phase = v1alpha1.PhaseReady
		s.Message = ""
		s.Database = result.Database
		s.DatabaseOID = result.DatabaseOID
		s.Owner = result.Owner
		s.Instance = result.Instance
		if result.VolumeSnapshot != "" {
			s.VolumeSnapshot = result.VolumeSnapshot
		}
		if result.SnapshotSource != "" {
			s.SnapshotSource = result.SnapshotSource
		}
		s.CreatedAt = &metav1.Time{Time: result.CreatedAt}
		s.CopyMethod = result.CopyMethod
		if result.Duration > 0 {
			s.Duration = result.Duration.Round(time.Millisecond).String()
		}
		s.TerminatedConnections = int32(result.TerminatedConnections)
		setCondition(s, branch.Generation, v1alpha1.ConditionReady, metav1.ConditionTrue, "Created", "")
		setReplicasCondition(s, branch.Generation, result.ReplicasCopyOnWrite)
	})
}

func (r *Reconciler) observe(ctx context.Context, branch *v1alpha1.Branch, eng engine.Engine, target engine.Target) (ctrl.Result, error) {
	err := eng.Observe(ctx, target, branch)
	if _, ok := engine.IsPending(err); ok {
		// The cluster is unavailable; the branch is still there.
		return ctrl.Result{RequeueAfter: pendingRequeue}, nil
	}
	if f, ok := engine.IsFailed(err); ok {
		return r.failed(ctx, branch, f.Reason, f.Message)
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	if branch.Status.Phase != v1alpha1.PhaseReady && branch.Status.PromotedAt == nil {
		err = r.patchStatus(ctx, branch, func(s *v1alpha1.BranchStatus) {
			s.Phase = v1alpha1.PhaseReady
			s.Message = ""
			setCondition(s, branch.Generation, v1alpha1.ConditionReady, metav1.ConditionTrue, "Created", "")
		})
	}
	return ctrl.Result{RequeueAfter: readyRequeue}, err
}

func (r *Reconciler) finalize(ctx context.Context, branch *v1alpha1.Branch, instance *unstructured.Unstructured) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(branch, Finalizer) {
		return ctrl.Result{}, nil
	}
	if op, err := ActiveOperation(ctx, r.Client, branch.Namespace, branch.Spec.InstanceRef.Name, UsesBranch(branch.Name)); err != nil || op != "" {
		if err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: waitingRequeue}, r.patchStatus(ctx, branch, func(s *v1alpha1.BranchStatus) {
			s.Message = "deleting after operation " + op
		})
	}
	created := branch.Status.CreatedAt != nil || branch.Status.CreateStartedAt != nil
	drop := branch.Spec.DeletionPolicy != v1alpha1.DeletionPolicyRetain && created
	if branch.Status.PromotedAt != nil && branch.Spec.Method != v1alpha1.MethodSnapshot {
		// A promoted Clone branch's database is the source's now.
		drop = false
	}
	if branch.Spec.Method != v1alpha1.MethodSnapshot {
		// A Clone branch is a database of the instance: nothing to drop when
		// the instance is going away with its databases.
		drop = drop && instance != nil && instance.GetDeletionTimestamp().IsZero()
	}
	// The engine is the provider's; a Snapshot branch's outlives the source.
	if drop && instance == nil {
		instance = r.lastKnownInstance(branch)
		drop = instance != nil
	}
	if drop {
		eng, err := r.engine(instance, branch)
		if err == nil {
			if branch.Status.Phase != v1alpha1.PhaseDeleting {
				if err := r.patchStatus(ctx, branch, func(s *v1alpha1.BranchStatus) {
					s.Phase = v1alpha1.PhaseDeleting
					s.Message = "deleting the branch"
				}); err != nil {
					return ctrl.Result{}, err
				}
			}
			err = eng.Delete(ctx, engine.Target{Namespace: branch.Namespace, Instance: instance.GetName()}, branch)
			if p, ok := engine.IsPending(err); ok {
				requeue := pendingRequeue
				if p.Reason == engine.ReasonInProgress {
					requeue = progressRequeue
				}
				return ctrl.Result{RequeueAfter: requeue}, r.patchStatus(ctx, branch, func(s *v1alpha1.BranchStatus) {
					s.Message = p.Message
				})
			}
			if err != nil {
				_ = r.patchStatus(ctx, branch, func(s *v1alpha1.BranchStatus) { s.Message = err.Error() })
				return ctrl.Result{}, err
			}
			log.FromContext(ctx).Info("branch deleted", "database", branch.Status.Database, "instance", branch.Status.Instance)
		}
	}
	orig := branch.DeepCopy()
	controllerutil.RemoveFinalizer(branch, Finalizer)
	return ctrl.Result{}, client.IgnoreNotFound(r.Client.Patch(ctx, branch, client.MergeFrom(orig)))
}

// lastKnownInstance stands in for a source Instance that's gone, so a
// Snapshot branch can still be deleted: its engine only needs the provider,
// which the Branch's label records.
func (r *Reconciler) lastKnownInstance(branch *v1alpha1.Branch) *unstructured.Unstructured {
	provider := branch.Labels[ProviderLabel]
	if provider == "" {
		return nil
	}
	obj := &unstructured.Unstructured{Object: map[string]any{
		"spec": map[string]any{"providerRef": map[string]any{"name": provider}},
	}}
	obj.SetGroupVersionKind(InstanceGVK)
	obj.SetNamespace(branch.Namespace)
	obj.SetName(branch.Spec.InstanceRef.Name)
	return obj
}

func (r *Reconciler) engine(instance *unstructured.Unstructured, branch *v1alpha1.Branch) (engine.Engine, error) {
	provider, _, _ := unstructured.NestedString(instance.Object, "spec", "providerRef", "name")
	method := branch.Spec.Method
	if method == "" {
		method = v1alpha1.MethodClone
	}
	eng, ok := r.Engines[engine.Key{Provider: provider, Method: method}]
	if !ok {
		return nil, fmt.Errorf("method %s isn't supported for provider %q", method, provider)
	}
	return eng, nil
}

func (r *Reconciler) instance(ctx context.Context, namespace, name string) (*unstructured.Unstructured, error) {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(InstanceGVK)
	err := r.Reader.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, obj)
	if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get instance: %w", err)
	}
	return obj, nil
}

func (r *Reconciler) fromError(ctx context.Context, branch *v1alpha1.Branch, err error) (ctrl.Result, error) {
	if p, ok := engine.IsPending(err); ok {
		return r.pending(ctx, branch, p.Reason, p.Message)
	}
	if f, ok := engine.IsFailed(err); ok {
		return r.failed(ctx, branch, f.Reason, f.Message)
	}
	if errors.Is(err, context.Canceled) {
		return ctrl.Result{}, err
	}
	// Unexpected errors are retried with the controller's backoff.
	if perr := r.patchStatus(ctx, branch, func(s *v1alpha1.BranchStatus) {
		s.Phase = v1alpha1.PhasePending
		s.Message = err.Error()
		setCondition(s, branch.Generation, v1alpha1.ConditionReady, metav1.ConditionFalse, "Error", err.Error())
	}); perr != nil {
		log.FromContext(ctx).Error(perr, "update status")
	}
	return ctrl.Result{}, err
}

func (r *Reconciler) pending(ctx context.Context, branch *v1alpha1.Branch, reason, message string) (ctrl.Result, error) {
	requeue := pendingRequeue
	if reason == engine.ReasonRoleNotApplied || reason == engine.ReasonInProgress {
		requeue = progressRequeue
	}
	return ctrl.Result{RequeueAfter: requeue}, r.patchStatus(ctx, branch, func(s *v1alpha1.BranchStatus) {
		// A branch being made stays Creating while it waits.
		s.Phase = v1alpha1.PhasePending
		if s.CreateStartedAt != nil {
			s.Phase = v1alpha1.PhaseCreating
		}
		s.Message = message
		setCondition(s, branch.Generation, v1alpha1.ConditionReady, metav1.ConditionFalse, reason, message)
	})
}

func (r *Reconciler) failed(ctx context.Context, branch *v1alpha1.Branch, reason, message string) (ctrl.Result, error) {
	return ctrl.Result{RequeueAfter: failedRequeue}, r.patchStatus(ctx, branch, func(s *v1alpha1.BranchStatus) {
		s.Phase = v1alpha1.PhaseFailed
		s.Message = message
		setCondition(s, branch.Generation, v1alpha1.ConditionReady, metav1.ConditionFalse, reason, message)
	})
}

// patchStatus applies mutate to the status and patches it, even when the
// reconcile's deadline has passed: a copy that outlived it must be recorded.
func (r *Reconciler) patchStatus(ctx context.Context, branch *v1alpha1.Branch, mutate func(*v1alpha1.BranchStatus)) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), statusTimeout)
	defer cancel()
	orig := branch.DeepCopy()
	mutate(&branch.Status)
	branch.Status.ObservedGeneration = branch.Generation
	if equality.Semantic.DeepEqual(orig.Status, branch.Status) {
		return nil
	}
	return client.IgnoreNotFound(r.Client.Status().Patch(ctx, branch, client.MergeFrom(orig)))
}

func setCondition(s *v1alpha1.BranchStatus, generation int64, condType string, status metav1.ConditionStatus, reason, message string) {
	meta.SetStatusCondition(&s.Conditions, metav1.Condition{
		Type:               condType,
		Status:             status,
		Reason:             reason,
		Message:            message,
		ObservedGeneration: generation,
	})
}

func setReplicasCondition(s *v1alpha1.BranchStatus, generation int64, cow *bool) {
	switch {
	case cow == nil:
		meta.RemoveStatusCondition(&s.Conditions, v1alpha1.ConditionReplicasCopyOnWrite)
	case *cow:
		setCondition(s, generation, v1alpha1.ConditionReplicasCopyOnWrite, metav1.ConditionTrue, "StandbysClone", "")
	default:
		setCondition(s, generation, v1alpha1.ConditionReplicasCopyOnWrite, metav1.ConditionFalse, "StandbysCopy",
			"standbys copy the branch in full: set file_copy_method: clone in the instance's PostgreSQL parameters")
	}
}
