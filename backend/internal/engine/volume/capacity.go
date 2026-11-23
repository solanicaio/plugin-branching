package volume

import (
	"context"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// selectedNodeAnnotation is where the scheduler records the node a
// WaitForFirstConsumer volume was provisioned on.
const selectedNodeAnnotation = "volume.kubernetes.io/selected-node"

// LocalNode returns the node a PVC's volume lives on when the storage is
// node-local (the volume has a required node affinity), as with ZFS
// LocalPV: a volume made from a snapshot of it lives on that node too, so
// the pod that mounts it must run there. It returns "" for storage any node
// can mount, or a PVC not bound yet.
func (k *Kit) LocalNode(ctx context.Context, namespace, pvcName string) (string, error) {
	var pvc corev1.PersistentVolumeClaim
	if err := k.Reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: pvcName}, &pvc); err != nil {
		if apierrors.IsNotFound(err) {
			return "", nil
		}
		return "", fmt.Errorf("get PVC %q: %w", pvcName, err)
	}
	if pvc.Spec.VolumeName == "" {
		return "", nil
	}
	var pv corev1.PersistentVolume
	if err := k.Reader.Get(ctx, client.ObjectKey{Name: pvc.Spec.VolumeName}, &pv); err != nil {
		if apierrors.IsNotFound(err) {
			return "", nil
		}
		return "", fmt.Errorf("get PV %q: %w", pvc.Spec.VolumeName, err)
	}
	// Not the PVC's selected-node annotation: for a volume made from a
	// snapshot the scheduler may record another node than the one the
	// storage made the clone on.
	if pv.Spec.NodeAffinity == nil || pv.Spec.NodeAffinity.Required == nil {
		return "", nil
	}
	var nodes corev1.NodeList
	if err := k.Reader.List(ctx, &nodes); err != nil {
		return "", fmt.Errorf("list nodes: %w", err)
	}
	for i := range nodes.Items {
		if matchesNodeSelector(&nodes.Items[i], pv.Spec.NodeAffinity.Required) {
			return nodes.Items[i].Name, nil
		}
	}
	return "", nil
}

// matchesNodeSelector evaluates the label expressions of a volume's node
// affinity, which local storage drivers write as In expressions.
func matchesNodeSelector(node *corev1.Node, sel *corev1.NodeSelector) bool {
	for _, term := range sel.NodeSelectorTerms {
		if len(term.MatchExpressions) == 0 {
			continue
		}
		ok := true
		for _, expr := range term.MatchExpressions {
			v, has := node.Labels[expr.Key]
			switch expr.Operator {
			case corev1.NodeSelectorOpIn:
				ok = ok && has && contains(expr.Values, v)
			case corev1.NodeSelectorOpNotIn:
				ok = ok && !(has && contains(expr.Values, v))
			case corev1.NodeSelectorOpExists:
				ok = ok && has
			case corev1.NodeSelectorOpDoesNotExist:
				ok = ok && !has
			default:
				ok = false
			}
		}
		if ok {
			return true
		}
	}
	return false
}

func contains(values []string, v string) bool {
	for _, x := range values {
		if x == v {
			return true
		}
	}
	return false
}

// PodRequests is what the scheduler reserves for a pod: the larger of its
// containers' requests and any one init container's, plus its overhead.
func PodRequests(spec *corev1.PodSpec) corev1.ResourceList {
	out := corev1.ResourceList{}
	for _, c := range spec.Containers {
		addTo(out, c.Resources.Requests)
	}
	for _, c := range spec.InitContainers {
		if c.RestartPolicy != nil && *c.RestartPolicy == corev1.ContainerRestartPolicyAlways {
			// A sidecar runs along the containers.
			addTo(out, c.Resources.Requests)
			continue
		}
		for name, q := range c.Resources.Requests {
			if cur, ok := out[name]; !ok || q.Cmp(cur) > 0 {
				out[name] = q.DeepCopy()
			}
		}
	}
	addTo(out, spec.Overhead)
	return out
}

func addTo(out, in corev1.ResourceList) {
	for name, q := range in {
		cur := out[name]
		cur.Add(q)
		out[name] = cur
	}
}

// Capacity is what a node can still schedule.
type Capacity struct {
	Node string
	Free corev1.ResourceList
}

// NodeCapacity returns the node's allocatable CPU and memory less the
// requests of its pods that aren't done, leaving out the pods that leaving
// says will have stopped by the time new ones start.
func (k *Kit) NodeCapacity(ctx context.Context, nodeName string, leaving func(*corev1.Pod) bool) (Capacity, error) {
	var node corev1.Node
	if err := k.Reader.Get(ctx, client.ObjectKey{Name: nodeName}, &node); err != nil {
		return Capacity{}, fmt.Errorf("get node %q: %w", nodeName, err)
	}
	free := corev1.ResourceList{}
	for _, name := range []corev1.ResourceName{corev1.ResourceCPU, corev1.ResourceMemory} {
		if q, ok := node.Status.Allocatable[name]; ok {
			free[name] = q.DeepCopy()
		}
	}
	var pods corev1.PodList
	if err := k.Reader.List(ctx, &pods, client.MatchingFields{"spec.nodeName": nodeName}); err != nil {
		return Capacity{}, fmt.Errorf("list the pods of node %q: %w", nodeName, err)
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			continue
		}
		if leaving != nil && leaving(pod) {
			continue
		}
		for name, q := range PodRequests(&pod.Spec) {
			if cur, ok := free[name]; ok {
				cur.Sub(q)
				free[name] = cur
			}
		}
	}
	return Capacity{Node: nodeName, Free: free}, nil
}

// Lacks returns what the node lacks to schedule need, as text, or "" when
// need fits.
func (c Capacity) Lacks(need corev1.ResourceList) string {
	var short []string
	for _, name := range []corev1.ResourceName{corev1.ResourceCPU, corev1.ResourceMemory} {
		q, ok := need[name]
		if !ok || q.IsZero() {
			continue
		}
		free, ok := c.Free[name]
		if !ok {
			continue
		}
		if q.Cmp(free) > 0 {
			short = append(short, fmt.Sprintf("%s %s (%s free)", name, format(name, q), format(name, nonNegative(free))))
		}
	}
	return strings.Join(short, ", ")
}

func nonNegative(q resource.Quantity) resource.Quantity {
	if q.Sign() < 0 {
		return resource.Quantity{}
	}
	return q
}

func format(name corev1.ResourceName, q resource.Quantity) string {
	if name == corev1.ResourceMemory {
		return fmt.Sprintf("%.1fGi", float64(q.Value())/(1<<30))
	}
	return fmt.Sprintf("%.2g", float64(q.MilliValue())/1000)
}
