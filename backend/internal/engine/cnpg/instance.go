package cnpg

import (
	"fmt"

	"github.com/solanicaio/plugin-branching/backend/internal/engine"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
)

var InstanceGVK = engine.InstanceGVK

const (
	BranchLabel              = engine.BranchLabel
	BranchUIDLabel           = engine.BranchUIDLabel
	SourceInstanceAnnotation = engine.SourceInstanceAnnotation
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
func branchLabels(name string, uid string) map[string]string { return engine.BranchLabels(name, uid) }

// madeFor reports whether obj was made for the Branch with uid.
func madeFor(obj metav1.Object, uid string) bool { return engine.MadeFor(obj, uid) }
