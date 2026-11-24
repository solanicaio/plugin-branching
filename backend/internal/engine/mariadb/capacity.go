package mariadb

import (
	"context"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/solanicaio/plugin-branching/backend/api/v1alpha1"
	"github.com/solanicaio/plugin-branching/backend/internal/engine"
	"github.com/solanicaio/plugin-branching/backend/internal/engine/volume"
)

// instanceLabel names the MariaDB a pod belongs to.
const instanceLabel = "app.kubernetes.io/instance"

// placement is what will run on a snapshot's node: on node-local storage a
// volume made from the snapshot lives there, and so must its pod.
type placement struct {
	// what is told in messages: "branch x".
	what string
	need corev1.ResourceList
	// leaving are pods that stop before the new one starts.
	leaving func(*corev1.Pod) bool
}

// pickSource returns the first candidate whose node has room for the
// placement, or the first candidate when there's nothing to place or the
// storage isn't node-local.
func (e *Engine) pickSource(ctx context.Context, c cluster, candidates []string, pl *placement) (string, error) {
	if len(candidates) == 0 {
		return "", nil
	}
	if pl == nil || len(pl.need) == 0 {
		return candidates[0], nil
	}
	k := e.kit()
	var short []string
	for _, pod := range candidates {
		node, err := k.LocalNode(ctx, c.namespace, pvcName(pod))
		if err != nil {
			return "", err
		}
		if node == "" {
			return pod, nil
		}
		capacity, err := k.NodeCapacity(ctx, node, pl.leaving)
		if err != nil {
			return "", err
		}
		lack := capacity.Lacks(pl.need)
		if lack == "" {
			return pod, nil
		}
		short = append(short, fmt.Sprintf("%s's node %s lacks %s", pod, node, lack))
	}
	return "", engine.Pending(engine.ReasonInsufficientCapacity,
		"%s runs on the node of the volume it's copied from (node-local storage), and none has room: %s; free room, or set the branch's resources",
		pl.what, strings.Join(short, "; "))
}

// branchPlacement is a new or reset branch's pod: its requests, without
// its old pod, which stops first.
func branchPlacement(branchName, inst string, need corev1.ResourceList) *placement {
	return &placement{
		what: "branch " + branchName,
		need: need,
		leaving: func(pod *corev1.Pod) bool {
			return pod.Labels[instanceLabel] == inst
		},
	}
}

// podRequests returns the requests of the pod, or nil if it doesn't exist.
func (e *Engine) podRequests(ctx context.Context, namespace, pod string) (corev1.ResourceList, error) {
	var p corev1.Pod
	if err := e.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: pod}, &p); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("get pod %q: %w", pod, err)
	}
	return volume.PodRequests(&p.Spec), nil
}

var _ engine.PromoteChecker = (*Engine)(nil)

// CanPromote refuses a promotion whose pods wouldn't fit: on node-local
// storage every node of the source that gets a clone of the branch runs on
// the branch's node, and one that can't be scheduled there would leave the
// source down, serving the branch's data with the branch's credentials. It
// runs before the controller takes the restore point, and again before the
// source is stopped.
func (e *Engine) CanPromote(ctx context.Context, target engine.Target, branch *v1alpha1.Branch) error {
	_, err := e.promotePlan(ctx, target, branch)
	return err
}

// promotePlan checks the promotion's pods fit on the branch's node, and
// returns the Galera node to bootstrap from.
func (e *Engine) promotePlan(ctx context.Context, target engine.Target, branch *v1alpha1.Branch) (string, error) {
	name := branch.Status.Instance
	if name == "" {
		return "", nil
	}
	c, err := e.cluster(ctx, target)
	if err == errClusterNotFound {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	k := e.kit()
	node, err := k.LocalNode(ctx, branch.Namespace, pvcName(podName(name, 0)))
	if err != nil {
		return "", err
	}
	bootstrap, err := e.promoteBootstrap(ctx, c, node)
	if err != nil || node == "" || !c.galera {
		bootstrap = c.primary
	}
	if err != nil || node == "" {
		return bootstrap, err
	}
	pods, err := e.instancePods(ctx, c.namespace, c.name)
	if err != nil {
		return "", err
	}
	requests := map[string]corev1.ResourceList{}
	var largest corev1.ResourceList
	for i := range pods {
		r := volume.PodRequests(&pods[i].Spec)
		requests[pods[i].Name] = r
		if largest == nil || r.Memory().Cmp(*largest.Memory()) > 0 {
			largest = r
		}
	}
	need := corev1.ResourceList{}
	var moving []string
	for _, pod := range c.pods() {
		on := node
		if c.galera && pod != bootstrap {
			// An empty volume, on the node of the one it replaces.
			if on, err = k.LocalNode(ctx, c.namespace, pvcName(pod)); err != nil {
				return "", err
			}
		}
		if on != node {
			continue
		}
		r, ok := requests[pod]
		if !ok {
			r = largest
		}
		for res, q := range r {
			cur := need[res]
			cur.Add(q)
			need[res] = cur
		}
		moving = append(moving, pod)
	}
	capacity, err := k.NodeCapacity(ctx, node, func(pod *corev1.Pod) bool {
		return pod.Namespace == c.namespace && pod.Labels[instanceLabel] == c.name
	})
	if err != nil {
		return "", err
	}
	if lack := capacity.Lacks(need); lack != "" {
		return "", engine.Failed(engine.ReasonInsufficientCapacity,
			"promoting runs %s on %s, the node of branch %s's volume (node-local storage), which lacks %s; free room on it and promote again. Nothing was changed",
			strings.Join(moving, ", "), node, branch.Name, lack)
	}
	return bootstrap, nil
}

// promoteBootstrap is the Galera node a promotion bootstraps from: the one
// already on the branch's node, so that every node keeps its place, or the
// primary.
func (e *Engine) promoteBootstrap(ctx context.Context, c cluster, branchNode string) (string, error) {
	if branchNode != "" {
		for _, pod := range c.pods() {
			node, err := e.kit().LocalNode(ctx, c.namespace, pvcName(pod))
			if err != nil {
				return "", err
			}
			if node == branchNode {
				return pod, nil
			}
		}
	}
	return c.primary, nil
}

// unschedulable returns why the scheduler can't place the pod, or "".
func (e *Engine) unschedulable(ctx context.Context, namespace, pod string) (string, error) {
	var p corev1.Pod
	if err := e.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: pod}, &p); err != nil {
		if apierrors.IsNotFound(err) {
			return "", nil
		}
		return "", fmt.Errorf("get pod %q: %w", pod, err)
	}
	for _, cond := range p.Status.Conditions {
		if cond.Type == corev1.PodScheduled && cond.Status == corev1.ConditionFalse && cond.Reason == corev1.PodReasonUnschedulable {
			return cond.Message, nil
		}
	}
	return "", nil
}

// branchRequests is what a branch's pod requests: its running pod's, or
// its Instance's.
func (e *Engine) branchRequests(ctx context.Context, namespace, inst string) (corev1.ResourceList, error) {
	need, err := e.podRequests(ctx, namespace, podName(inst, 0))
	if err != nil || need != nil {
		return need, err
	}
	obj, err := e.kit().Object(ctx, engine.InstanceGVK, namespace, inst)
	if err != nil || obj == nil {
		return nil, err
	}
	return engine.EngineRequests(obj), nil
}
