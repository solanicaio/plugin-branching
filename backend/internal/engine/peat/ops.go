package peat

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/solanicaio/plugin-branching/backend/api/v1alpha1"
	"github.com/solanicaio/plugin-branching/backend/internal/engine"
)

var _ engine.Operations = (*Engine)(nil)
var _ engine.PromoteChecker = (*Engine)(nil)

const progressResetStarted = "reset.started"

func (e *Engine) Reset(
	ctx context.Context,
	_ engine.Target,
	branch *v1alpha1.Branch,
	p *engine.Progress,
) (engine.Result, error) {
	started := e.now()
	if p.Get(progressResetStarted) != "" {
		parsed, err := time.Parse(time.RFC3339Nano, p.Get(progressResetStarted))
		if err != nil {
			return engine.Result{}, fmt.Errorf("parse reset start: %w", err)
		}
		started = parsed
	} else if err := p.Set(ctx, progressResetStarted, started.UTC().Format(time.RFC3339Nano)); err != nil {
		return engine.Result{}, err
	}

	request := p.Get(engine.ProgressID)
	if err := e.request(
		ctx,
		branch.Namespace,
		branch.Spec.InstanceName,
		"reset",
		request,
	); err != nil {
		return engine.Result{}, err
	}
	if err := e.waitForRepoint(ctx, branch.Namespace, branch.Spec.InstanceName, request); err != nil {
		return engine.Result{}, err
	}
	return engine.Result{
		Instance:   branch.Spec.InstanceName,
		CreatedAt:  e.now(),
		Duration:   e.now().Sub(started),
		CopyMethod: "peat-timeline-reset",
	}, nil
}

func (e *Engine) Promote(
	context.Context,
	engine.Target,
	*v1alpha1.Branch,
	*engine.Progress,
) error {
	return engine.Failed(
		engine.ReasonUnsupported,
		"PEAT cannot promote an arbitrary branch; reset or rollback to a PEAT restore point instead",
	)
}

func (e *Engine) CanPromote(
	context.Context,
	engine.Target,
	*v1alpha1.Branch,
) error {
	return engine.Failed(
		engine.ReasonUnsupported,
		"PEAT cannot promote an arbitrary branch into its source",
	)
}

func (e *Engine) CreateRestorePoint(
	ctx context.Context,
	target engine.Target,
	rp *v1alpha1.RestorePoint,
	p *engine.Progress,
) (engine.RestorePointResult, error) {
	inst, err := e.instance(ctx, target.Namespace, target.Instance)
	if err != nil {
		return engine.RestorePointResult{}, err
	}
	if inst == nil {
		return engine.RestorePointResult{}, engine.Pending(
			engine.ReasonNotReady,
			"instance %q not found",
			target.Instance,
		)
	}
	if err := engine.InstanceReady(inst); err != nil {
		return engine.RestorePointResult{}, err
	}
	supported, err := e.supportsRepoint(ctx, inst)
	if err != nil {
		return engine.RestorePointResult{}, err
	}
	if !supported {
		return engine.RestorePointResult{}, engine.Failed(
			engine.ReasonUnsupported,
			"provider-peat does not expose PEAT in-place restore operations",
		)
	}

	createdAt := e.now().UTC()
	if at := p.Get("createdAt"); at != "" {
		createdAt, err = time.Parse(time.RFC3339Nano, at)
		if err != nil {
			return engine.RestorePointResult{}, fmt.Errorf("parse restore point time: %w", err)
		}
	} else if err := p.Set(ctx, "createdAt", createdAt.Format(time.RFC3339Nano)); err != nil {
		return engine.RestorePointResult{}, err
	}
	return engine.RestorePointResult{
		CreatedAt: createdAt,
		Duration:  e.now().Sub(createdAt),
	}, nil
}

func (e *Engine) DeleteRestorePoint(
	context.Context,
	engine.Target,
	*v1alpha1.RestorePoint,
) error {
	// A restore point is a timestamp in PEAT's retained native history.
	return nil
}

func (e *Engine) Rollback(
	ctx context.Context,
	target engine.Target,
	rp *v1alpha1.RestorePoint,
	p *engine.Progress,
) error {
	if rp.Status.CreatedAt == nil {
		return engine.Pending(engine.ReasonNotReady, "restore point %q has no time yet", rp.Name)
	}
	request := p.Get(engine.ProgressID)
	restore := map[string]any{
		"id":     request,
		"source": target.Instance,
		"at":     rp.Status.CreatedAt.Time.UTC().Format(time.RFC3339Nano),
	}
	if err := e.request(ctx, target.Namespace, target.Instance, "restore", restore); err != nil {
		return err
	}
	return e.waitForRepoint(ctx, target.Namespace, target.Instance, request)
}

func (e *Engine) request(
	ctx context.Context,
	namespace, name, action string,
	value any,
) error {
	inst, err := e.instance(ctx, namespace, name)
	if err != nil {
		return err
	}
	if inst == nil {
		return engine.Pending(engine.ReasonNotReady, "instance %q not found", name)
	}
	supported, err := e.supportsRepoint(ctx, inst)
	if err != nil {
		return err
	}
	if !supported {
		return engine.Failed(
			engine.ReasonUnsupported,
			"provider-peat does not expose PEAT in-place reset/restore operations",
		)
	}
	original := inst.DeepCopy()
	other := "reset"
	if action == "reset" {
		other = "restore"
	}
	unstructured.RemoveNestedField(inst.Object, "spec", "parameters", other)
	if err := unstructured.SetNestedField(
		inst.Object,
		runtimeDeepCopy(value),
		"spec",
		"parameters",
		action,
	); err != nil {
		return fmt.Errorf("set PEAT %s request: %w", action, err)
	}
	if err := e.writer.Patch(ctx, inst, client.MergeFrom(original)); err != nil {
		if apierrors.IsConflict(err) {
			return engine.Pending(engine.ReasonInProgress, "instance %q changed; retrying the %s request", name, action)
		}
		return fmt.Errorf("request PEAT %s on %q: %w", action, name, err)
	}
	return nil
}

func runtimeDeepCopy(value any) any {
	switch v := value.(type) {
	case map[string]any:
		out := make(map[string]any, len(v))
		for key, item := range v {
			out[key] = runtimeDeepCopy(item)
		}
		return out
	default:
		return value
	}
}

func (e *Engine) waitForRepoint(ctx context.Context, namespace, name, request string) error {
	inst, err := e.instance(ctx, namespace, name)
	if err != nil {
		return err
	}
	if inst == nil {
		return engine.Pending(engine.ReasonInProgress, "instance %q not found while the PEAT operation runs", name)
	}
	secret, err := e.connectionSecret(ctx, inst)
	if err != nil {
		return err
	}
	if secret == nil {
		return engine.Pending(engine.ReasonInProgress, "waiting for %q connection details", name)
	}
	answered := string(secret.Data["repoint.request"])
	state := string(secret.Data["repoint.state"])
	message := string(secret.Data["repoint.message"])
	if answered != request {
		return engine.Pending(engine.ReasonInProgress, "waiting for PEAT to acknowledge request %s", request)
	}
	switch state {
	case "done":
		return nil
	case "refused", "recoverable-failure":
		return engine.Failed(engine.ReasonUnsupported, "%s", message)
	default:
		return engine.Pending(engine.ReasonInProgress, "PEAT operation %s is %s", request, state)
	}
}

func (e *Engine) supportsRepoint(
	ctx context.Context,
	inst *unstructured.Unstructured,
) (bool, error) {
	secret, err := e.connectionSecret(ctx, inst)
	if err != nil || secret == nil {
		return false, err
	}
	return string(secret.Data["capabilities.repoint"]) == "true", nil
}

func (e *Engine) connectionSecret(
	ctx context.Context,
	inst *unstructured.Unstructured,
) (*corev1.Secret, error) {
	secretName, _, err := unstructured.NestedString(
		inst.Object,
		"status",
		"connectionSecretRef",
		"name",
	)
	if err != nil {
		return nil, fmt.Errorf("read connection Secret for %q: %w", inst.GetName(), err)
	}
	if secretName == "" {
		return nil, nil
	}
	var secret corev1.Secret
	if err := e.reader.Get(
		ctx,
		client.ObjectKey{Namespace: inst.GetNamespace(), Name: secretName},
		&secret,
	); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("get connection Secret for %q: %w", inst.GetName(), err)
	}
	return &secret, nil
}
