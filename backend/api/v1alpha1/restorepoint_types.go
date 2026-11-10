package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// RestorePointSnapshot is a volume snapshot of one instance of a cluster.
type RestorePointSnapshot struct {
	// Instance is the PostgreSQL instance, and its PVC's name.
	Instance string `json:"instance"`
	// VolumeSnapshot of the instance's PVC.
	VolumeSnapshot string `json:"volumeSnapshot"`
	// Primary tells whether the instance was the primary.
	Primary bool `json:"primary,omitempty"`
}

// RestorePointSpec declares a restore point of an instance, or of one of its
// databases.
// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="a restore point is immutable"
// +kubebuilder:validation:XValidation:rule="self.method != 'Clone' || has(self.database)",message="the Clone method needs database"
type RestorePointSpec struct {
	InstanceRef InstanceReference `json:"instanceRef"`
	// Method of the restore point. Snapshot snapshots the volumes of every
	// instance, standbys first; rolling back swaps them in. Clone keeps a
	// copy of one database with PostgreSQL 18's file_copy_method = clone;
	// rolling back clones it in place of the database.
	// +kubebuilder:validation:Enum=Snapshot;Clone
	// +kubebuilder:default=Snapshot
	// +optional
	Method string `json:"method,omitempty"`
	// Database to keep, for the Clone method.
	// +kubebuilder:validation:MaxLength=63
	// +optional
	Database string `json:"database,omitempty"`
}

// RestorePointStatus is the observed state of a RestorePoint.
type RestorePointStatus struct {
	// +optional
	Phase string `json:"phase,omitempty"`
	// +optional
	Message string `json:"message,omitempty"`
	// CreatedAt is the point the instance or database rolls back to.
	// +optional
	CreatedAt *metav1.Time `json:"createdAt,omitempty"`
	// Snapshots of the instances, for the Snapshot method.
	// +optional
	Snapshots []RestorePointSnapshot `json:"snapshots,omitempty"`
	// Database is the copy of the database, for the Clone method.
	// +optional
	Database string `json:"database,omitempty"`
	// +optional
	DatabaseOID int64 `json:"databaseOID,omitempty"`
	// Duration of taking the restore point.
	// +optional
	Duration string `json:"duration,omitempty"`
	// Progress of taking the restore point, between reconciles.
	// +optional
	Progress map[string]string `json:"progress,omitempty"`
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// RestorePoint is a point an instance, or one of its databases, can be
// rolled back to.
//
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=rp
// +kubebuilder:printcolumn:name="Instance",type=string,JSONPath=`.spec.instanceRef.name`
// +kubebuilder:printcolumn:name="Method",type=string,JSONPath=`.spec.method`
// +kubebuilder:printcolumn:name="Database",type=string,JSONPath=`.spec.database`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Created",type=date,JSONPath=`.status.createdAt`
type RestorePoint struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   RestorePointSpec   `json:"spec"`
	Status RestorePointStatus `json:"status,omitempty"`
}

// RestorePointList is a list of RestorePoints.
//
// +kubebuilder:object:root=true
type RestorePointList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []RestorePoint `json:"items"`
}

func init() {
	SchemeBuilder.Register(&RestorePoint{}, &RestorePointList{})
}
