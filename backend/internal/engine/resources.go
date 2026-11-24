package engine

import (
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// EngineComponent is the Instance component that runs the database, in
// every provider the plugin supports.
const EngineComponent = "engine"

// SetResources gives a branch Instance's engine the resources of the
// Branch's spec.resources, in place of the source's.
func SetResources(inst *unstructured.Unstructured, res *corev1.ResourceRequirements) error {
	if res == nil || (len(res.Requests) == 0 && len(res.Limits) == 0) {
		return nil
	}
	out := map[string]any{}
	for key, list := range map[string]corev1.ResourceList{"requests": res.Requests, "limits": res.Limits} {
		if len(list) == 0 {
			continue
		}
		m := map[string]any{}
		for name, q := range list {
			m[string(name)] = q.String()
		}
		out[key] = m
	}
	if err := unstructured.SetNestedField(inst.Object, out, "spec", "components", EngineComponent, "resources"); err != nil {
		return fmt.Errorf("set the branch's resources: %w", err)
	}
	return nil
}

// EngineRequests reads the requests of an Instance's engine.
func EngineRequests(inst *unstructured.Unstructured) corev1.ResourceList {
	raw, _, _ := unstructured.NestedMap(inst.Object, "spec", "components", EngineComponent, "resources", "requests")
	out := corev1.ResourceList{}
	for name, v := range raw {
		if q, err := resource.ParseQuantity(fmt.Sprint(v)); err == nil {
			out[corev1.ResourceName(name)] = q
		}
	}
	return out
}
