package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"

	"github.com/solanicaio/plugin-branching/backend/api/v1alpha1"
	"github.com/solanicaio/plugin-branching/backend/internal/engine"
)

// base holds what the restore point and operation reconcilers share.
type base struct {
	Client client.Client
	// Reader reads Instances directly, rather than caching them all.
	Reader  client.Reader
	Engines map[engine.Key]engine.Engine
}

func (b *base) instance(ctx context.Context, namespace, name string) (*unstructured.Unstructured, error) {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(InstanceGVK)
	err := b.Reader.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, obj)
	if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get instance: %w", err)
	}
	return obj, nil
}

// operations returns the engine of the provider and method, which must run
// operations.
func (b *base) operations(provider, method string) (engine.Operations, error) {
	eng, ok := b.Engines[engine.Key{Provider: provider, Method: method}]
	if !ok {
		return nil, fmt.Errorf("method %s isn't supported for provider %q", method, provider)
	}
	ops, ok := eng.(engine.Operations)
	if !ok {
		return nil, fmt.Errorf("method %s of provider %q has no operations", method, provider)
	}
	return ops, nil
}

func providerOf(instance *unstructured.Unstructured, labels map[string]string) string {
	if instance != nil {
		if p, _, _ := unstructured.NestedString(instance.Object, "spec", "providerRef", "name"); p != "" {
			return p
		}
	}
	return labels[ProviderLabel]
}

// requeueFor is how soon to look again at a pending error.
func requeueFor(p *engine.PendingError) ctrl.Result {
	if p.Reason == engine.ReasonInProgress || p.Reason == engine.ReasonRoleNotApplied {
		return ctrl.Result{RequeueAfter: progressRequeue}
	}
	return ctrl.Result{RequeueAfter: pendingRequeue}
}

// patchStatusOf merge-patches obj's status after mutate, unless unchanged,
// even when the reconcile's deadline has passed.
func patchStatusOf[T client.Object](ctx context.Context, c client.Client, obj T, mutate func(T)) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), statusTimeout)
	defer cancel()
	orig, _ := obj.DeepCopyObject().(T)
	mutate(obj)
	if equality.Semantic.DeepEqual(orig, obj) {
		return nil
	}
	return client.IgnoreNotFound(c.Status().Patch(ctx, obj, client.MergeFrom(orig)))
}

func copyMap(m map[string]string) map[string]string {
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func durationSince(start time.Time) string {
	return time.Since(start).Round(time.Millisecond).String()
}

// methodOf defaults a method.
func methodOf(method, fallback string) string {
	if method == "" {
		return fallback
	}
	return method
}

// engineProgressID is the Progress key engines name what they create after.
const engineProgressID = "id"

type eventUpdate = event.UpdateEvent

func shortID(id string) string {
	sum := sha256.Sum256([]byte(id))
	return hex.EncodeToString(sum[:])[:6]
}

// ActiveOperation returns the name of an unfinished operation of the
// instance that refers to the object, or "": deleting what an operation is
// using would leave the instance half-swapped.
func ActiveOperation(ctx context.Context, c client.Reader, namespace, instance string, refers func(*v1alpha1.Operation) bool) (string, error) {
	var list v1alpha1.OperationList
	if err := c.List(ctx, &list, client.InNamespace(namespace), client.MatchingFields{OperationInstanceIndex: instance}); err != nil {
		return "", fmt.Errorf("list operations: %w", err)
	}
	for i := range list.Items {
		if op := &list.Items[i]; !finished(op) && refers(op) {
			return op.Name, nil
		}
	}
	return "", nil
}

// UsesBranch tells whether an operation is on the branch.
func UsesBranch(name string) func(*v1alpha1.Operation) bool {
	return func(op *v1alpha1.Operation) bool { return op.Spec.BranchRef != nil && op.Spec.BranchRef.Name == name }
}

// blocksDeleting tells whether an operation must finish before the branch's
// data is deleted: one on the branch, or for a Clone branch any rollback,
// which may replace its database with one the branch doesn't recognize
// until the rollback moves it over.
func blocksDeleting(branch *v1alpha1.Branch) func(*v1alpha1.Operation) bool {
	clone := branch.Spec.Method == "" || branch.Spec.Method == v1alpha1.MethodClone
	uses := UsesBranch(branch.Name)
	return func(op *v1alpha1.Operation) bool {
		return uses(op) || (clone && op.Spec.Type == v1alpha1.OperationRollback)
	}
}

// UsesRestorePoint tells whether an operation rolls back to, or takes first,
// the restore point.
func UsesRestorePoint(name string) func(*v1alpha1.Operation) bool {
	return func(op *v1alpha1.Operation) bool {
		return (op.Spec.RestorePointRef != nil && op.Spec.RestorePointRef.Name == name) || op.Status.RestorePoint == name
	}
}
