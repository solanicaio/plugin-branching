package controller

import (
	"context"
	"slices"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

// ensureMetadata adds the finalizer (unless empty), the instance and
// provider labels and an owner reference to the Instance, so deleting the
// instance deletes the object.
func ensureMetadata(ctx context.Context, c client.Client, obj client.Object, instance *unstructured.Unstructured, finalizer string) error {
	orig, ok := obj.DeepCopyObject().(client.Object)
	if !ok {
		return nil
	}
	changed := false
	if finalizer != "" {
		changed = controllerutil.AddFinalizer(obj, finalizer)
	}
	labels := obj.GetLabels()
	provider, _, _ := unstructured.NestedString(instance.Object, "spec", "providerRef", "name")
	if labels[InstanceLabel] != instance.GetName() || labels[ProviderLabel] != provider {
		if labels == nil {
			labels = map[string]string{}
		}
		labels[InstanceLabel] = instance.GetName()
		labels[ProviderLabel] = provider
		obj.SetLabels(labels)
		changed = true
	}
	if !slices.ContainsFunc(obj.GetOwnerReferences(), func(ref metav1.OwnerReference) bool { return ref.UID == instance.GetUID() }) {
		// Not blockOwnerDeletion: that would need update on instances/finalizers.
		obj.SetOwnerReferences(append(slices.Clone(obj.GetOwnerReferences()), metav1.OwnerReference{
			APIVersion: InstanceGVK.GroupVersion().String(),
			Kind:       InstanceGVK.Kind,
			Name:       instance.GetName(),
			UID:        instance.GetUID(),
		}))
		changed = true
	}
	if !changed {
		return nil
	}
	return c.Patch(ctx, obj, client.MergeFrom(orig))
}
