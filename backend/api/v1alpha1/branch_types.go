package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Branching methods.
const (
	// MethodClone makes the branch a new database in the same instance,
	// copied with PostgreSQL 18's file_copy_method = clone.
	MethodClone = "Clone"
	// MethodSnapshot makes the branch a new single-node instance, started
	// from a volume snapshot of the source instance.
	MethodSnapshot = "Snapshot"
)

// What to do with sessions connected to the source database.
const (
	// SourceConnectionsTerminate terminates them, so the source can be copied.
	SourceConnectionsTerminate = "Terminate"
	// SourceConnectionsFail waits until the source is idle.
	SourceConnectionsFail = "Fail"
)

// Deletion policies of a Branch.
const (
	// DeletionPolicyDelete drops the branch database.
	DeletionPolicyDelete = "Delete"
	// DeletionPolicyRetain keeps the branch database.
	DeletionPolicyRetain = "Retain"
)

// Phases of a Branch.
const (
	PhasePending  = "Pending"
	PhaseCreating = "Creating"
	PhaseReady    = "Ready"
	PhaseFailed   = "Failed"
	PhaseDeleting = "Deleting"
)

// Condition types of a Branch.
const (
	ConditionReady = "Ready"
	// ConditionReplicasCopyOnWrite tells whether standbys clone the branch
	// too, or copy it in full.
	ConditionReplicasCopyOnWrite = "ReplicasCopyOnWrite"
)

// InstanceReference names an Instance in the Branch's namespace.
type InstanceReference struct {
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
}

// BranchSource is what the branch is a copy of.
type BranchSource struct {
	// Database of the instance to branch, for the Clone method. The Snapshot
	// method branches the whole instance.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +optional
	Database string `json:"database,omitempty"`
}

// BranchSpec declares a branch of a database.
// +kubebuilder:validation:XValidation:rule="self.instanceRef == oldSelf.instanceRef",message="instanceRef is immutable"
// +kubebuilder:validation:XValidation:rule="self.method == oldSelf.method",message="method is immutable"
// +kubebuilder:validation:XValidation:rule="has(self.source) == has(oldSelf.source) && (!has(self.source) || self.source == oldSelf.source)",message="source is immutable"
// +kubebuilder:validation:XValidation:rule="has(self.database) == has(oldSelf.database) && (!has(self.database) || self.database == oldSelf.database)",message="database is immutable"
// +kubebuilder:validation:XValidation:rule="has(self.instanceName) == has(oldSelf.instanceName) && (!has(self.instanceName) || self.instanceName == oldSelf.instanceName)",message="instanceName is immutable"
// +kubebuilder:validation:XValidation:rule="self.method != 'Clone' || (has(self.source) && has(self.source.database) && has(self.database))",message="the Clone method needs source.database and database"
// +kubebuilder:validation:XValidation:rule="self.method != 'Snapshot' || has(self.instanceName)",message="the Snapshot method needs instanceName"
// +kubebuilder:validation:XValidation:rule="has(self.resources) == has(oldSelf.resources) && (!has(self.resources) || self.resources == oldSelf.resources)",message="resources is immutable"
// +kubebuilder:validation:XValidation:rule="self.method == 'Snapshot' || !has(self.resources)",message="resources is for the Snapshot method"
type BranchSpec struct {
	// InstanceRef is the Instance whose database is branched.
	InstanceRef InstanceReference `json:"instanceRef"`
	// Method of branching. Clone makes a new database in the same instance
	// with PostgreSQL 18's file_copy_method = clone. Snapshot makes a new
	// single-node instance from a volume snapshot of the source instance.
	// +kubebuilder:validation:Enum=Clone;Snapshot
	// +kubebuilder:default=Clone
	// +optional
	Method string `json:"method,omitempty"`
	// Source is what to branch.
	// +optional
	Source BranchSource `json:"source,omitempty"`
	// Database is the name of the branch database, for the Clone method:
	// lowercase letters, digits and underscores, starting with a letter or an
	// underscore.
	// +kubebuilder:validation:Pattern=`^[a-z_][a-z0-9_]{0,62}$`
	// +optional
	Database string `json:"database,omitempty"`
	// InstanceName is the name of the branch Instance, for the Snapshot
	// method, in the Branch's namespace.
	// +kubebuilder:validation:Pattern=`^[a-z]([a-z0-9-]{0,48}[a-z0-9])?$`
	// +optional
	InstanceName string `json:"instanceName,omitempty"`
	// Resources of the branch Instance's engine, for the Snapshot method, in
	// place of the source's: a branch for a developer or an agent rarely
	// needs production's. On node-local storage, such as ZFS LocalPV, the
	// branch runs on its snapshot's node and needs room there. For MariaDB,
	// a memory limit or request also sizes the InnoDB buffer pool.
	// +optional
	Resources *corev1.ResourceRequirements `json:"resources,omitempty"`
	// SourceConnections tells what to do with sessions connected to the
	// source, since PostgreSQL copies a database only while nobody else is
	// connected to it. Terminate disconnects them for the duration of the
	// copy; Fail waits until the source is idle.
	// +kubebuilder:validation:Enum=Terminate;Fail
	// +kubebuilder:default=Terminate
	// +optional
	SourceConnections string `json:"sourceConnections,omitempty"`
	// DeletionPolicy tells what deleting the Branch does to its database:
	// Delete drops it, Retain keeps it.
	// +kubebuilder:validation:Enum=Delete;Retain
	// +kubebuilder:default=Delete
	// +optional
	DeletionPolicy string `json:"deletionPolicy,omitempty"`
}

// BranchStatus is the observed state of a Branch.
type BranchStatus struct {
	// +optional
	Phase string `json:"phase,omitempty"`
	// +optional
	Message string `json:"message,omitempty"`
	// Database is the branch database, once created.
	// +optional
	Database string `json:"database,omitempty"`
	// DatabaseOID identifies the branch database: the plugin only drops the
	// database with this OID.
	// +optional
	DatabaseOID int64 `json:"databaseOID,omitempty"`
	// Owner of the branch database, the source's owner.
	// +optional
	Owner string `json:"owner,omitempty"`
	// Instance is the branch Instance, for the Snapshot method.
	// +optional
	Instance string `json:"instance,omitempty"`
	// VolumeSnapshot is the snapshot the branch Instance started from.
	// +optional
	VolumeSnapshot string `json:"volumeSnapshot,omitempty"`
	// SnapshotSource is the source instance's PVC that was snapshotted: a
	// standby's when there is one.
	// +optional
	SnapshotSource string `json:"snapshotSource,omitempty"`
	// Resets is how many times the branch was reset to its source.
	// +optional
	Resets int32 `json:"resets,omitempty"`
	// PromotedAt is when the branch's data became its source's. A promoted
	// branch no longer owns that data: deleting it leaves it in place.
	// +optional
	PromotedAt *metav1.Time `json:"promotedAt,omitempty"`
	// TargetLSN is the source primary's WAL position when the branch was
	// requested: the snapshotted standby replays up to it first, so the
	// branch has everything committed before.
	// +optional
	TargetLSN string `json:"targetLSN,omitempty"`
	// CreateStartedAt is set right before the plugin first runs CREATE
	// DATABASE, and kept: a database with the branch's name found afterwards
	// may be the one an interrupted create made.
	// +optional
	CreateStartedAt *metav1.Time `json:"createStartedAt,omitempty"`
	// CreatedAt is the branch point: the branch has the source's data as of then.
	// +optional
	CreatedAt *metav1.Time `json:"createdAt,omitempty"`
	// CopyMethod is the file_copy_method the primary copied the source with.
	// +optional
	CopyMethod string `json:"copyMethod,omitempty"`
	// Duration of the copy.
	// +optional
	Duration string `json:"duration,omitempty"`
	// TerminatedConnections is how many sessions of the source were terminated.
	// +optional
	TerminatedConnections int32 `json:"terminatedConnections,omitempty"`
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// Branch is a writable copy of a database of an OpenEverest instance.
//
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=br
// +kubebuilder:printcolumn:name="Instance",type=string,JSONPath=`.spec.instanceRef.name`
// +kubebuilder:printcolumn:name="Method",type=string,JSONPath=`.spec.method`
// +kubebuilder:printcolumn:name="Source",type=string,JSONPath=`.spec.source.database`
// +kubebuilder:printcolumn:name="Database",type=string,JSONPath=`.spec.database`
// +kubebuilder:printcolumn:name="Branch Instance",type=string,JSONPath=`.spec.instanceName`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Duration",type=string,JSONPath=`.status.duration`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type Branch struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   BranchSpec   `json:"spec"`
	Status BranchStatus `json:"status,omitempty"`
}

// BranchList is a list of Branches.
//
// +kubebuilder:object:root=true
type BranchList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Branch `json:"items"`
}

func init() {
	SchemeBuilder.Register(&Branch{}, &BranchList{})
}
