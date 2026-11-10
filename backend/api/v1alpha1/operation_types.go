package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Operation types.
const (
	// OperationReset brings a branch back to its source's current state,
	// keeping its name, endpoint and credentials.
	OperationReset = "Reset"
	// OperationRollback brings an instance, or a database, back to a
	// restore point.
	OperationRollback = "Rollback"
	// OperationPromote makes a branch's data the source's: the source keeps
	// its name, endpoint and credentials. A restore point of the source is
	// taken first.
	OperationPromote = "Promote"
)

// Operation phases.
const (
	OperationPending   = "Pending"
	OperationRunning   = "Running"
	OperationSucceeded = "Succeeded"
	OperationFailed    = "Failed"
)

// Phase of a promoted Branch: its data is the source's now.
const PhasePromoted = "Promoted"

// LocalReference names an object in the same namespace.
type LocalReference struct {
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
}

// OperationSpec declares a one-off operation on branches and restore points.
// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="an operation is immutable"
// +kubebuilder:validation:XValidation:rule="self.type == 'Rollback' ? has(self.restorePointRef) : has(self.branchRef)",message="Reset and Promote need branchRef, Rollback needs restorePointRef"
type OperationSpec struct {
	// InstanceRef is the instance the operation is about: the source of the
	// branch, or the instance of the restore point.
	InstanceRef InstanceReference `json:"instanceRef"`
	// +kubebuilder:validation:Enum=Reset;Rollback;Promote
	Type string `json:"type"`
	// BranchRef is the branch to reset or promote.
	// +optional
	BranchRef *LocalReference `json:"branchRef,omitempty"`
	// RestorePointRef is the restore point to roll back to.
	// +optional
	RestorePointRef *LocalReference `json:"restorePointRef,omitempty"`
}

// OperationStatus is the observed state of an Operation.
type OperationStatus struct {
	// +optional
	Phase string `json:"phase,omitempty"`
	// +optional
	Message string `json:"message,omitempty"`
	// +optional
	StartedAt *metav1.Time `json:"startedAt,omitempty"`
	// +optional
	CompletedAt *metav1.Time `json:"completedAt,omitempty"`
	// Duration from start to completion.
	// +optional
	Duration string `json:"duration,omitempty"`
	// RestorePoint taken before a Promote, to undo it.
	// +optional
	RestorePoint string `json:"restorePoint,omitempty"`
	// Progress of the operation, between reconciles.
	// +optional
	Progress map[string]string `json:"progress,omitempty"`
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
}

// Operation resets or promotes a branch, or rolls back to a restore point.
// Operations on an instance run one at a time, in creation order.
//
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=brop
// +kubebuilder:printcolumn:name="Instance",type=string,JSONPath=`.spec.instanceRef.name`
// +kubebuilder:printcolumn:name="Type",type=string,JSONPath=`.spec.type`
// +kubebuilder:printcolumn:name="Branch",type=string,JSONPath=`.spec.branchRef.name`
// +kubebuilder:printcolumn:name="Restore Point",type=string,JSONPath=`.spec.restorePointRef.name`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Duration",type=string,JSONPath=`.status.duration`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type Operation struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   OperationSpec   `json:"spec"`
	Status OperationStatus `json:"status,omitempty"`
}

// OperationList is a list of Operations.
//
// +kubebuilder:object:root=true
type OperationList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Operation `json:"items"`
}

func init() {
	SchemeBuilder.Register(&Operation{}, &OperationList{})
}
