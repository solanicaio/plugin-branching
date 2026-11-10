package cnpg

import (
	"context"
	"fmt"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/solanicaio/plugin-branching/backend/api/v1alpha1"
	"github.com/solanicaio/plugin-branching/backend/internal/engine"
)

var _ engine.Operations = (*Engine)(nil)

// Clone engine operations: branches and restore points are databases of
// the same instance, so reset, rollback and promote drop, clone and rename
// databases. Each is instant on copy-on-write storage; the sessions of the
// databases renamed are terminated.

// Reset drops the branch database and clones its source again under the
// same name and owner.
func (e *Engine) Reset(ctx context.Context, target engine.Target, branch *v1alpha1.Branch, p *engine.Progress) (engine.Result, error) {
	if !p.Done("dropped") {
		s, err := e.session(ctx, target)
		if err != nil {
			return engine.Result{}, err
		}
		defer s.close(ctx)
		d, err := database(ctx, s, branch.Spec.Database)
		if err != nil {
			return engine.Result{}, err
		}
		if d != nil {
			if d.oid != branch.Status.DatabaseOID && d.comment != marker(branch) {
				return engine.Result{}, engine.Failed(engine.ReasonDatabaseExists, "database %q isn't the branch's", d.name)
			}
			if err := s.dropDatabase(ctx, d.name); err != nil {
				return engine.Result{}, err
			}
		}
		if err := p.Finish(ctx, "dropped"); err != nil {
			return engine.Result{}, err
		}
	}
	// A new clone; one made by an interrupted attempt has the branch's comment.
	fresh := branch.DeepCopy()
	fresh.Status = v1alpha1.BranchStatus{}
	return e.Create(ctx, target, fresh, engine.Hooks{})
}

// Promote renames the source database aside, renames the branch database to
// the source's name, and drops the old one: the restore point taken before
// keeps it. Applications reconnect to the same database name.
func (e *Engine) Promote(ctx context.Context, target engine.Target, branch *v1alpha1.Branch, p *engine.Progress) error {
	src, name := branch.Spec.Source.Database, branch.Status.Database
	aside := asideName(src, "pre", p.Get(ProgressID))
	s, err := e.session(ctx, target)
	if err != nil {
		return err
	}
	defer s.close(ctx)

	if !p.Done("source-aside") {
		if err := e.renameIfPresent(ctx, s, src, aside); err != nil {
			return err
		}
		if err := p.Finish(ctx, "source-aside"); err != nil {
			return err
		}
	}
	if !p.Done("branch-renamed") {
		d, err := database(ctx, s, name)
		if err != nil {
			return err
		}
		if d != nil {
			if d.oid != branch.Status.DatabaseOID {
				return engine.Failed(engine.ReasonDatabaseExists, "database %q isn't the branch's", name)
			}
			if err := e.renameIfPresent(ctx, s, name, src); err != nil {
				return err
			}
		}
		// The database is the source now: deleting the branch must not drop it.
		if err := s.clearComment(ctx, src); err != nil {
			return err
		}
		if err := p.Finish(ctx, "branch-renamed"); err != nil {
			return err
		}
	}
	if !p.Done("aside-dropped") {
		if err := s.dropDatabase(ctx, aside); err != nil {
			return err
		}
		if err := p.Finish(ctx, "aside-dropped"); err != nil {
			return err
		}
	}
	return nil
}

// CreateRestorePoint clones the database into a database of its own, which
// a rollback clones back.
func (e *Engine) CreateRestorePoint(ctx context.Context, target engine.Target, rp *v1alpha1.RestorePoint, p *engine.Progress) (engine.RestorePointResult, error) {
	if p.Get("started") == "" {
		if err := p.Set(ctx, "started", e.now().UTC().Format(time.RFC3339)); err != nil {
			return engine.RestorePointResult{}, err
		}
	}
	started, _ := time.Parse(time.RFC3339, p.Get("started"))
	b := restorePointBranch(rp)
	b.Status.CreateStartedAt = &metav1.Time{Time: started}
	res, err := e.Create(ctx, target, b, engine.Hooks{})
	if err != nil {
		return engine.RestorePointResult{}, err
	}
	return engine.RestorePointResult{
		CreatedAt:   res.CreatedAt,
		Database:    res.Database,
		DatabaseOID: res.DatabaseOID,
		Duration:    res.Duration,
	}, nil
}

// DeleteRestorePoint drops the restore point's database.
func (e *Engine) DeleteRestorePoint(ctx context.Context, target engine.Target, rp *v1alpha1.RestorePoint) error {
	if rp.Status.DatabaseOID == 0 && rp.Status.Phase != v1alpha1.PhaseCreating {
		return nil
	}
	b := restorePointBranch(rp)
	b.Status.Database = rp.Status.Database
	b.Status.DatabaseOID = rp.Status.DatabaseOID
	return e.Delete(ctx, target, b)
}

// Rollback renames the database aside, clones the restore point back under
// its name, and drops the old one. The restore point stays, for another
// rollback.
func (e *Engine) Rollback(ctx context.Context, target engine.Target, rp *v1alpha1.RestorePoint, p *engine.Progress) error {
	name, copyName := rp.Spec.Database, rp.Status.Database
	aside := asideName(name, "rb", p.Get(ProgressID))
	s, err := e.session(ctx, target)
	if err != nil {
		return err
	}
	defer s.close(ctx)
	saved, err := database(ctx, s, copyName)
	if err != nil {
		return err
	}
	if saved == nil || saved.oid != rp.Status.DatabaseOID {
		return engine.Failed(engine.ReasonDatabaseMissing, "the restore point's database %q no longer exists", copyName)
	}

	if !p.Done("aside") {
		if err := e.renameIfPresent(ctx, s, name, aside); err != nil {
			return err
		}
		if err := p.Finish(ctx, "aside"); err != nil {
			return err
		}
	}
	if !p.Done("restored") {
		if d, err := database(ctx, s, name); err != nil {
			return err
		} else if d == nil {
			if err := s.cloneDatabase(ctx, name, copyName, saved.owner); err != nil {
				return fmt.Errorf("clone database %q: %w", copyName, err)
			}
		}
		if err := p.Finish(ctx, "restored"); err != nil {
			return err
		}
	}
	if !p.Done("aside-dropped") {
		if err := s.dropDatabase(ctx, aside); err != nil {
			return err
		}
		if err := p.Finish(ctx, "aside-dropped"); err != nil {
			return err
		}
	}
	return nil
}

// session connects to the instance as the branching role.
func (e *Engine) session(ctx context.Context, target engine.Target) (session, error) {
	c, err := e.readyCluster(ctx, target)
	if err != nil {
		return nil, err
	}
	if _, err := e.declareRole(ctx, c); err != nil {
		return nil, err
	}
	return e.dialBranching(ctx, c)
}

// renameIfPresent renames a database, terminating its sessions, unless it's
// gone already: an interrupted attempt renamed it.
func (e *Engine) renameIfPresent(ctx context.Context, s session, from, to string) error {
	d, err := database(ctx, s, from)
	if err != nil || d == nil {
		return err
	}
	for attempt := 1; ; attempt++ {
		if _, err := s.terminateOtherSessions(ctx, from); err != nil {
			return err
		}
		err := s.renameDatabase(ctx, from, to)
		if err == nil {
			return nil
		}
		if !isObjectInUse(err) {
			return fmt.Errorf("rename database %q: %w", from, err)
		}
		if attempt >= e.cloneAttempts {
			return engine.Pending(engine.ReasonSourceBusy, "database %q is in use by other sessions: %v", from, err)
		}
		e.sleep(e.retryDelay)
	}
}

// restorePointBranch describes a Clone restore point as a branch of the
// database, to make and drop it like one.
func restorePointBranch(rp *v1alpha1.RestorePoint) *v1alpha1.Branch {
	return &v1alpha1.Branch{
		ObjectMeta: metav1.ObjectMeta{Namespace: rp.Namespace, Name: rp.Name, UID: rp.UID},
		Spec: v1alpha1.BranchSpec{
			InstanceRef:       rp.Spec.InstanceRef,
			Method:            v1alpha1.MethodClone,
			Source:            v1alpha1.BranchSource{Database: rp.Spec.Database},
			Database:          derivedName(rp.Spec.Database, "rp", string(rp.UID)),
			SourceConnections: v1alpha1.SourceConnectionsTerminate,
		},
	}
}

// asideName names a database set aside during an operation.
func asideName(name, kind, id string) string {
	return derivedName(name, kind, id)
}

// derivedName is <name>_<kind>_<hash of id>, within PostgreSQL's 63 bytes.
func derivedName(name, kind, id string) string {
	suffix := "_" + kind + "_" + shortHash(id)
	if len(name)+len(suffix) > 63 {
		name = name[:63-len(suffix)]
	}
	return name + suffix
}
