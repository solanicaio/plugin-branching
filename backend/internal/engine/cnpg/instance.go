package cnpg

import (
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var InstanceGVK = schema.GroupVersionKind{Group: "core.openeverest.io", Version: "v1alpha1", Kind: "Instance"}

const (
	// BranchLabel holds the name of the Branch an object was made for.
	BranchLabel = "plugin-branching.plugins.openeverest.io/branch"
	// BranchUIDLabel holds the Branch's UID: the plugin only deletes objects
	// with it.
	BranchUIDLabel = "plugin-branching.plugins.openeverest.io/branch-uid"
	// SourceInstanceAnnotation names the Instance a branch Instance was made from.
	SourceInstanceAnnotation = "plugin-branching.plugins.openeverest.io/source-instance"
	engineComponent          = "engine"
)

// BranchInstance returns the Instance a Snapshot branch of source makes: a
// single node with the source's provider, version, engine configuration and
// storage (a clone can't be resized), started from the snapshot. Backups,
// other components, synchronous replication and the data source are left
// out.
func BranchInstance(source *unstructured.Unstructured, name, snapshot string) (*unstructured.Unstructured, error) {
	spec, _, _ := unstructured.NestedMap(source.Object, "spec")
	engine, ok, _ := unstructured.NestedMap(spec, "components", engineComponent)
	if !ok {
		return nil, fmt.Errorf("instance %q has no %s component", source.GetName(), engineComponent)
	}
	engine = runtime.DeepCopyJSON(engine)
	engine["replicas"] = int64(1)
	params, _, _ := unstructured.NestedMap(engine, "parameters")
	if params == nil {
		params = map[string]any{}
	}
	unstructured.RemoveNestedField(params, "postgresql", "synchronous")
	if err := unstructured.SetNestedField(params, snapshot, "bootstrap", "volumeSnapshot", "name"); err != nil {
		return nil, err
	}
	engine["parameters"] = params

	branchSpec := map[string]any{
		"components": map[string]any{engineComponent: engine},
	}
	for _, field := range []string{"providerRef", "version", "topology"} {
		if v, ok := spec[field]; ok {
			branchSpec[field] = runtime.DeepCopyJSONValue(v)
		}
	}
	// The source's effective version, when it has none set.
	if _, ok := branchSpec["version"]; !ok {
		if v, ok, _ := unstructured.NestedString(source.Object, "status", "version"); ok && v != "" {
			branchSpec["version"] = v
		}
	}

	out := &unstructured.Unstructured{Object: map[string]any{"spec": branchSpec}}
	out.SetGroupVersionKind(InstanceGVK)
	out.SetNamespace(source.GetNamespace())
	out.SetName(name)
	out.SetAnnotations(map[string]string{SourceInstanceAnnotation: source.GetName()})
	return out, nil
}

// branchLabels mark an object made for a Branch.
func branchLabels(name string, uid string) map[string]string {
	return map[string]string{ManagedByLabel: managedBy, BranchLabel: name, BranchUIDLabel: uid}
}

// madeFor reports whether obj was made for the Branch with uid.
func madeFor(obj metav1.Object, uid string) bool {
	return obj.GetLabels()[BranchUIDLabel] == uid
}
