package engine

import (
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// ReasonInstanceStalled is a branch Instance that won't converge without a
// person.
const ReasonInstanceStalled = "InstanceStalled"

// Since OpenEverest 2.0.0-alpha.1, an Instance's phase only says where it is
// in its life (Pending, Provisioned, Terminating); its state is in its
// conditions.
const (
	instanceConditionReady      = "Ready"
	instanceConditionStalled    = "Stalled"
	instanceConditionUnattended = "Unattended"
)

// InstanceReady reports whether an OpenEverest Instance has carried out its
// current spec: Ready is True for the current generation. It fails when
// Stalled is True, which OpenEverest sets once the Instance won't converge
// without a person; otherwise it's pending with Ready's status word.
func InstanceReady(inst *unstructured.Unstructured) error {
	name := inst.GetName()
	if observed, _, _ := unstructured.NestedInt64(inst.Object, "status", "observedGeneration"); observed < inst.GetGeneration() {
		if c := instanceCondition(inst, instanceConditionUnattended); c != nil && c.message != "" {
			return Pending(ReasonInProgress, "instance %s is unattended: %s", name, c.message)
		}
		return Pending(ReasonInProgress, "instance %s is pending", name)
	}
	ready := instanceCondition(inst, instanceConditionReady)
	if ready == nil {
		return Pending(ReasonInProgress, "instance %s is pending", name)
	}
	if ready.status == "True" {
		return nil
	}
	if stalled := instanceCondition(inst, instanceConditionStalled); stalled != nil && stalled.status == "True" {
		return Failed(ReasonInstanceStalled, "instance %s is stalled: %s", name, ready.describe())
	}
	return Pending(ReasonInProgress, "instance %s isn't ready: %s", name, ready.describe())
}

type instanceCond struct {
	status, reason, message string
}

func (c *instanceCond) describe() string {
	switch {
	case c.message == "":
		return c.reason
	case c.reason == "":
		return c.message
	}
	return c.message + " (" + c.reason + ")"
}

func instanceCondition(inst *unstructured.Unstructured, typ string) *instanceCond {
	conditions, _, _ := unstructured.NestedSlice(inst.Object, "status", "conditions")
	for _, c := range conditions {
		m, _ := c.(map[string]any)
		if m["type"] != typ {
			continue
		}
		status, _ := m["status"].(string)
		reason, _ := m["reason"].(string)
		message, _ := m["message"].(string)
		return &instanceCond{status: status, reason: reason, message: message}
	}
	return nil
}
