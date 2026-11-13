package engine

import (
	"context"
	"time"

	"github.com/solanicaio/plugin-branching/backend/api/v1alpha1"
)

// Progress is a multi-step operation's state, kept in its resource's status
// between reconciles. Engines record each step once done, so a step that was
// interrupted is resumed and a done one isn't repeated.
type Progress struct {
	Values map[string]string
	// Persist saves Values; it's called by Set.
	Persist func(ctx context.Context) error
}

// Get returns the value of key.
func (p *Progress) Get(key string) string {
	return p.Values[key]
}

// Set records key=value pairs and saves them.
func (p *Progress) Set(ctx context.Context, kv ...string) error {
	if p.Values == nil {
		p.Values = map[string]string{}
	}
	changed := false
	for i := 0; i+1 < len(kv); i += 2 {
		if p.Values[kv[i]] != kv[i+1] {
			p.Values[kv[i]] = kv[i+1]
			changed = true
		}
	}
	if !changed || p.Persist == nil {
		return nil
	}
	return p.Persist(ctx)
}

// Done reports whether step was recorded as done.
func (p *Progress) Done(step string) bool {
	return p.Values[step] == "done"
}

// Finish records step as done.
func (p *Progress) Finish(ctx context.Context, step string) error {
	return p.Set(ctx, step, "done")
}

// Progress keys a Clone rollback records: the OID of the database it
// replaced and of the one it restored. A branch whose database was rolled
// back is moved to the restored one, or it would no longer recognize it.
const (
	ProgressReplacedOID = "replaced.oid"
	ProgressRestoredOID = "restored.oid"
)

// RestorePointResult describes a restore point that was taken.
type RestorePointResult struct {
	CreatedAt   time.Time
	Snapshots   []v1alpha1.RestorePointSnapshot
	Database    string
	DatabaseOID int64
	Duration    time.Duration
}

// Operations are the operations an engine runs on branches and restore
// points. Each returns a PendingError while it's in progress; it's called
// again, with the same Progress, until it returns nil.
type Operations interface {
	// Reset brings a branch back to its source's current state.
	Reset(ctx context.Context, target Target, branch *v1alpha1.Branch, p *Progress) (Result, error)
	// Promote makes a branch's data its source's.
	Promote(ctx context.Context, target Target, branch *v1alpha1.Branch, p *Progress) error
	// CreateRestorePoint takes a restore point.
	CreateRestorePoint(ctx context.Context, target Target, rp *v1alpha1.RestorePoint, p *Progress) (RestorePointResult, error)
	// DeleteRestorePoint deletes what the restore point keeps.
	DeleteRestorePoint(ctx context.Context, target Target, rp *v1alpha1.RestorePoint) error
	// Rollback brings the instance, or database, back to the restore point.
	Rollback(ctx context.Context, target Target, rp *v1alpha1.RestorePoint, p *Progress) error
}

// PromoteChecker is implemented by engines that can't promote every branch.
// The controller asks before it takes the restore point that comes first, so
// a promotion that can't happen leaves nothing behind.
type PromoteChecker interface {
	// CanPromote returns a FailedError when the branch can't be promoted.
	CanPromote(ctx context.Context, target Target, branch *v1alpha1.Branch) error
}
