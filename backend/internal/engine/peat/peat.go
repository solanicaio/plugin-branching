// Package peat implements Snapshot branches for provider-peat. A PEAT branch
// is a copy-on-write Database timeline exposed as a separate OpenEverest
// Instance, rather than a VolumeSnapshot or another database in the source.
package peat

import (
	"context"
	"fmt"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/solanicaio/plugin-branching/backend/api/v1alpha1"
	"github.com/solanicaio/plugin-branching/backend/internal/engine"
)

const ProviderName = "peat"

// Engine makes child PEAT Instances whose timeline starts at their parent.
type Engine struct {
	reader client.Reader
	writer client.Writer
	now    func() time.Time
}

var _ engine.Engine = (*Engine)(nil)
var _ instanceBuilder = (*Engine)(nil)

type instanceBuilder interface {
	BranchInstance(source *unstructured.Unstructured, name string) (*unstructured.Unstructured, error)
}

// NewSnapshot returns the PEAT Snapshot engine.
func NewSnapshot(reader client.Reader, writer client.Writer) *Engine {
	return &Engine{reader: reader, writer: writer, now: time.Now}
}

// BranchInstance creates the OpenEverest Instance used by the PEAT branch.
func (e *Engine) BranchInstance(source *unstructured.Unstructured, name string) (*unstructured.Unstructured, error) {
	return BranchInstance(source, name)
}

// BranchInstance copies the source's supported provider definition and sets
// the PEAT parent timeline. The provider maps these parameters to
// Database.spec.parent.
func BranchInstance(source *unstructured.Unstructured, name string) (*unstructured.Unstructured, error) {
	provider, _, _ := unstructured.NestedString(source.Object, "spec", "providerRef", "name")
	if provider != ProviderName {
		return nil, fmt.Errorf("instance %q does not use provider %q", source.GetName(), ProviderName)
	}
	spec, found, err := unstructured.NestedMap(source.Object, "spec")
	if err != nil {
		return nil, fmt.Errorf("read source Instance spec: %w", err)
	}
	if !found {
		return nil, fmt.Errorf("instance %q has no spec", source.GetName())
	}
	branchSpec := map[string]any{
		"parameters": map[string]any{"parent": source.GetName()},
	}
	for _, field := range []string{"providerRef", "version", "topology", "components"} {
		if value, ok := spec[field]; ok {
			branchSpec[field] = runtime.DeepCopyJSONValue(value)
		}
	}
	if _, ok := branchSpec["version"]; !ok {
		if version, ok, _ := unstructured.NestedString(source.Object, "status", "version"); ok && version != "" {
			branchSpec["version"] = version
		}
	}

	out := &unstructured.Unstructured{Object: map[string]any{"spec": branchSpec}}
	out.SetGroupVersionKind(engine.InstanceGVK)
	out.SetNamespace(source.GetNamespace())
	out.SetName(name)
	out.SetAnnotations(map[string]string{engine.SourceInstanceAnnotation: source.GetName()})
	return out, nil
}

func (e *Engine) Create(
	ctx context.Context,
	target engine.Target,
	branch *v1alpha1.Branch,
	hooks engine.Hooks,
) (engine.Result, error) {
	name := branch.Spec.InstanceName
	inst, err := e.instance(ctx, branch.Namespace, name)
	if err != nil {
		return engine.Result{}, err
	}
	if inst != nil {
		if !engine.MadeFor(inst, string(branch.UID)) {
			return engine.Result{}, engine.Failed(
				engine.ReasonInstanceExists,
				"instance %q already exists",
				name,
			)
		}
		return e.waitForInstance(ctx, branch, inst)
	}

	source, err := e.instance(ctx, target.Namespace, target.Instance)
	if err != nil {
		return engine.Result{}, err
	}
	if source == nil {
		return engine.Result{}, engine.Pending(
			engine.ReasonNotReady,
			"instance %q not found",
			target.Instance,
		)
	}
	if err := engine.InstanceReady(source); err != nil {
		return engine.Result{}, err
	}
	if hooks.BeforeCreate != nil {
		if err := hooks.BeforeCreate(ctx); err != nil {
			return engine.Result{}, err
		}
	}
	inst, err = BranchInstance(source, name)
	if err != nil {
		return engine.Result{}, engine.Failed(engine.ReasonUnsupportedSource, "%v", err)
	}
	inst.SetLabels(engine.BranchLabels(branch.Name, string(branch.UID)))
	if err := e.writer.Create(ctx, inst); err != nil && !apierrors.IsAlreadyExists(err) {
		if apierrors.IsInvalid(err) || apierrors.IsForbidden(err) {
			return engine.Result{}, engine.Failed(
				engine.ReasonUnsupportedSource,
				"create the branch instance: %v",
				err,
			)
		}
		return engine.Result{}, fmt.Errorf("create the branch instance: %w", err)
	}
	if hooks.Update != nil {
		if err := hooks.Update(ctx, func(status *v1alpha1.BranchStatus) {
			status.Instance = name
		}); err != nil {
			return engine.Result{}, err
		}
	}
	return engine.Result{}, engine.Pending(engine.ReasonInProgress, "starting the PEAT branch instance")
}

func (e *Engine) waitForInstance(
	_ context.Context,
	branch *v1alpha1.Branch,
	inst *unstructured.Unstructured,
) (engine.Result, error) {
	if err := engine.InstanceReady(inst); err != nil {
		return engine.Result{}, err
	}
	createdAt := e.now()
	if branch.Status.CreateStartedAt != nil {
		createdAt = branch.Status.CreateStartedAt.Time
	}
	result := engine.Result{
		Instance:   inst.GetName(),
		CreatedAt:  createdAt,
		CopyMethod: "peat-timeline",
	}
	if branch.Status.CreateStartedAt != nil {
		result.Duration = e.now().Sub(branch.Status.CreateStartedAt.Time)
	}
	return result, nil
}

func (e *Engine) Observe(
	ctx context.Context,
	_ engine.Target,
	branch *v1alpha1.Branch,
) error {
	inst, err := e.instance(ctx, branch.Namespace, branch.Spec.InstanceName)
	if err != nil {
		return err
	}
	if inst == nil || !engine.MadeFor(inst, string(branch.UID)) {
		return engine.Failed(
			engine.ReasonInstanceMissing,
			"branch instance %q no longer exists",
			branch.Spec.InstanceName,
		)
	}
	return engine.InstanceReady(inst)
}

func (e *Engine) Delete(
	ctx context.Context,
	_ engine.Target,
	branch *v1alpha1.Branch,
) error {
	inst, err := e.instance(ctx, branch.Namespace, branch.Spec.InstanceName)
	if err != nil {
		return err
	}
	if inst == nil || !engine.MadeFor(inst, string(branch.UID)) {
		return nil
	}
	if inst.GetDeletionTimestamp().IsZero() {
		if err := e.writer.Delete(ctx, inst); client.IgnoreNotFound(err) != nil {
			return fmt.Errorf("delete the branch instance: %w", err)
		}
	}
	return engine.Pending(engine.ReasonInProgress, "deleting the PEAT branch instance")
}

func (e *Engine) Info(
	ctx context.Context,
	target engine.Target,
) (engine.InstanceInfo, error) {
	source, err := e.instance(ctx, target.Namespace, target.Instance)
	if err != nil {
		return engine.InstanceInfo{}, err
	}
	method := engine.MethodInfo{
		Method: v1alpha1.MethodSnapshot,
		Details: map[string]string{
			"timeline":      "true",
			"copyOnWrite":   "true",
			"operations":    "false",
			"reset":         "false",
			"promote":       "false",
			"restorePoints": "false",
		},
	}
	if source == nil {
		method.Reason = "source Instance not found"
		return engine.InstanceInfo{Methods: []engine.MethodInfo{method}}, nil
	}
	if err := engine.InstanceReady(source); err != nil {
		method.Reason = err.Error()
		return engine.InstanceInfo{Methods: []engine.MethodInfo{method}}, nil
	}
	supported, err := e.supportsRepoint(ctx, source)
	if err != nil {
		return engine.InstanceInfo{}, err
	}
	if supported {
		method.Details["operations"] = "true"
		method.Details["reset"] = "true"
		method.Details["restorePoints"] = "true"
	}
	method.Supported = true
	return engine.InstanceInfo{Methods: []engine.MethodInfo{method}}, nil
}

func (e *Engine) instance(
	ctx context.Context,
	namespace, name string,
) (*unstructured.Unstructured, error) {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(engine.InstanceGVK)
	if err := e.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, obj); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("get Instance %q: %w", name, err)
	}
	return obj, nil
}
