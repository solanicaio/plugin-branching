// Package engine defines how a branching method is implemented for a provider.
package engine

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/solanicaio/plugin-branching/backend/api/v1alpha1"
)

// Target is the instance a branch belongs to.
type Target struct {
	Namespace string
	Instance  string
}

// Hooks lets the controller act at points of an engine's work.
type Hooks struct {
	// BeforeCreate runs right before the engine changes anything. When it
	// fails, the engine stops.
	BeforeCreate func(ctx context.Context) error
	// Update persists progress in the Branch's status, for engines whose
	// branch takes several reconciles.
	Update func(ctx context.Context, mutate func(*v1alpha1.BranchStatus)) error
}

// Result describes a branch that exists.
type Result struct {
	Database              string
	DatabaseOID           int64
	Owner                 string
	Instance              string
	VolumeSnapshot        string
	SnapshotSource        string
	CreatedAt             time.Time
	CopyMethod            string
	Duration              time.Duration
	TerminatedConnections int
	// ReplicasCopyOnWrite is nil when the instance has no replicas.
	ReplicasCopyOnWrite *bool
}

// Database is a database of an instance, as offered for branching.
type Database struct {
	Name  string `json:"name"`
	Owner string `json:"owner"`
	// SizeBytes is empty when the plugin can't read it.
	SizeBytes *int64 `json:"sizeBytes,omitempty"`
	// Branchable tells whether the database can be a source; Reason says why not.
	Branchable bool   `json:"branchable"`
	Reason     string `json:"reason,omitempty"`
	// Branch is set for databases made by the plugin.
	Branch bool `json:"branch,omitempty"`
}

// MethodInfo tells whether a method can branch an instance.
type MethodInfo struct {
	Method    string `json:"method"`
	Supported bool   `json:"supported"`
	Reason    string `json:"reason,omitempty"`
	// Details are facts about how the method would branch, e.g. which
	// instance it snapshots.
	Details map[string]string `json:"details,omitempty"`
}

// InstanceInfo describes an instance for the UI.
type InstanceInfo struct {
	// ServerVersion is PostgreSQL's server_version, e.g. "18.6".
	ServerVersion string `json:"serverVersion"`
	// Supported tells whether the method works with this instance, and why not.
	Supported         bool       `json:"supported"`
	UnsupportedReason string     `json:"unsupportedReason,omitempty"`
	Databases         []Database `json:"databases"`
	Replicas          int        `json:"replicas"`
	// ReplicasCopyOnWrite tells whether standbys clone branches too.
	ReplicasCopyOnWrite bool `json:"replicasCopyOnWrite"`
	// Methods tells which methods can branch the instance.
	Methods []MethodInfo `json:"methods"`
}

// Engine implements a branching method for a provider.
type Engine interface {
	// Create makes the branch, or adopts the one an interrupted Create made.
	Create(ctx context.Context, target Target, branch *v1alpha1.Branch, hooks Hooks) (Result, error)
	// Observe returns an error when the branch made earlier is gone.
	Observe(ctx context.Context, target Target, branch *v1alpha1.Branch) error
	// Delete removes the branch; it's a no-op for a branch that doesn't exist.
	Delete(ctx context.Context, target Target, branch *v1alpha1.Branch) error
	// Info describes the instance. Engines of other methods than Clone
	// only fill Methods.
	Info(ctx context.Context, target Target) (InstanceInfo, error)
}

// Key identifies the engine of a provider and a method.
type Key struct {
	Provider string
	Method   string
}

// Reasons of pending and failed branches.
const (
	ReasonNotReady           = "NotReady"
	ReasonRoleNotApplied     = "RoleNotApplied"
	ReasonSourceBusy         = "SourceBusy"
	ReasonUnsupportedVersion = "UnsupportedVersion"
	ReasonInvalidSource      = "InvalidSource"
	ReasonDatabaseExists     = "DatabaseExists"
	ReasonDatabaseMissing    = "DatabaseMissing"
	ReasonUnsupported        = "Unsupported"
	// ReasonInProgress is a branch being made over several reconciles.
	ReasonInProgress        = "InProgress"
	ReasonInstanceExists    = "InstanceExists"
	ReasonInstanceMissing   = "InstanceMissing"
	ReasonUnsupportedSource = "UnsupportedSource"
	// ReasonInsufficientCapacity is a node that can't run what an
	// operation would put on it: node-local storage pins a volume made from
	// a snapshot to the snapshot's node.
	ReasonInsufficientCapacity = "InsufficientCapacity"
)

// PendingError means the branch can't be made yet; the controller retries.
type PendingError struct {
	Reason  string
	Message string
}

func (e *PendingError) Error() string { return e.Message }

// Pending returns a PendingError.
func Pending(reason, format string, args ...any) error {
	return &PendingError{Reason: reason, Message: fmt.Sprintf(format, args...)}
}

// FailedError means the branch can't be made as declared.
type FailedError struct {
	Reason  string
	Message string
}

func (e *FailedError) Error() string { return e.Message }

// Failed returns a FailedError.
func Failed(reason, format string, args ...any) error {
	return &FailedError{Reason: reason, Message: fmt.Sprintf(format, args...)}
}

// IsPending reports whether err is a PendingError and returns it.
func IsPending(err error) (*PendingError, bool) {
	var p *PendingError
	ok := errors.As(err, &p)
	return p, ok
}

// IsFailed reports whether err is a FailedError and returns it.
func IsFailed(err error) (*FailedError, bool) {
	var f *FailedError
	ok := errors.As(err, &f)
	return f, ok
}
