// Package cnpg implements the Clone method for CloudNativePG instances:
// a branch is a new database copied with PostgreSQL 18's
// file_copy_method = clone.
package cnpg

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/solanicaio/plugin-branching/backend/api/v1alpha1"
	"github.com/solanicaio/plugin-branching/backend/internal/engine"
	"github.com/solanicaio/plugin-branching/backend/internal/engine/volume"
)

// ProviderName is the Instance providerRef name the engine serves.
const ProviderName = "cloudnative-pg"

// LegacyProviderName is the name the provider registered before it dropped
// the "provider-" prefix (openeverest/openeverest#4189). The engine serves
// Instances of either name; this one can be dropped after GA.
const LegacyProviderName = "provider-cloudnative-pg"

const (
	// minVersionNum is PostgreSQL 18, which has file_copy_method.
	minVersionNum = 180000
	copyMethod    = "clone"
	// CommentPrefix marks a branch database with its Branch's UID.
	CommentPrefix = "openeverest-branch:"
	// CREATE DATABASE fails when a client reconnects to the source between
	// terminating its sessions and copying it; then the engine tries again.
	defaultCloneAttempts = 5
	defaultRetryDelay    = 500 * time.Millisecond
)

var errClusterNotFound = errors.New("PostgreSQL cluster not found")

// systemDatabases can't be branched.
var systemDatabases = map[string]bool{"postgres": true, "template0": true, "template1": true, maintenanceDatabase: true}

// Engine makes branches of CloudNativePG databases.
type Engine struct {
	// reader reads directly from the API server: Clusters and their Secrets
	// aren't cached.
	reader client.Reader
	writer client.Writer
	dial   dialer
	now    func() time.Time
	sleep  func(time.Duration)

	cloneAttempts int
	retryDelay    time.Duration
}

var _ engine.Engine = (*Engine)(nil)

// New returns the engine.
func New(reader client.Reader, writer client.Writer) *Engine {
	return &Engine{
		reader:        reader,
		writer:        writer,
		dial:          pgxDialer(reader),
		now:           time.Now,
		sleep:         time.Sleep,
		cloneAttempts: defaultCloneAttempts,
		retryDelay:    defaultRetryDelay,
	}
}

// marker is the comment that identifies the branch's database.
func marker(branch *v1alpha1.Branch) string {
	return CommentPrefix + string(branch.UID)
}

// branchable tells why a database can't be a source, if it can't.
func branchable(d dbInfo) string {
	switch {
	case systemDatabases[d.name]:
		return "system database"
	case d.ownerSuper:
		return fmt.Sprintf("owned by the superuser %q", d.owner)
	case isOperatorRole(d.owner):
		return fmt.Sprintf("owned by the operator role %q", d.owner)
	}
	return ""
}

// dialBranching connects to the primary as the branching role, once its
// database exists.
func (e *Engine) dialBranching(ctx context.Context, c cluster) (session, error) {
	password, err := e.roleCredentials(ctx, c)
	if err != nil {
		return nil, err
	}
	if err := e.declareDatabase(ctx, c); err != nil {
		return nil, err
	}
	s, err := e.dial(ctx, c, maintenanceDatabase, roleName, password)
	if err != nil {
		return nil, engine.Pending(engine.ReasonNotReady, "%v", err)
	}
	return s, nil
}

func (e *Engine) Create(ctx context.Context, target engine.Target, branch *v1alpha1.Branch, hooks engine.Hooks) (engine.Result, error) {
	c, err := e.readyCluster(ctx, target)
	if err != nil {
		return engine.Result{}, err
	}
	role, err := e.declareRole(ctx, c)
	if err != nil {
		return engine.Result{}, err
	}
	s, err := e.dialBranching(ctx, c)
	if err != nil {
		if ok, message := roleApplied(role); !ok {
			return engine.Result{}, engine.Pending(engine.ReasonRoleNotApplied, "%s", message)
		}
		return engine.Result{}, err
	}
	defer s.close(ctx)

	info, err := s.server(ctx)
	if err != nil {
		return engine.Result{}, err
	}
	if info.versionNum < minVersionNum {
		return engine.Result{}, engine.Failed(engine.ReasonUnsupportedVersion,
			"branching by cloning requires PostgreSQL 18 or later; the instance runs %s", info.version)
	}
	name, sourceName := branch.Spec.Database, branch.Spec.Source.Database
	if name == sourceName {
		return engine.Result{}, engine.Failed(engine.ReasonInvalidSource, "the branch database can't be its source")
	}
	source, err := database(ctx, s, sourceName)
	if err != nil {
		return engine.Result{}, err
	}
	if source == nil {
		// Retried: applied together with what makes it, such as a branch of
		// a branch or a restore point of one, the source may not exist yet.
		return engine.Result{}, engine.Pending(engine.ReasonInvalidSource, "source database %q doesn't exist (yet)", sourceName)
	}
	if reason := branchable(*source); reason != "" {
		return engine.Result{}, engine.Failed(engine.ReasonInvalidSource, "source database %q can't be branched: %s", sourceName, reason)
	}

	result := engine.Result{Database: name, Owner: source.owner, CopyMethod: copyMethod}
	if c.instances > 1 {
		replicasClone := info.configCopyMethod == copyMethod
		result.ReplicasCopyOnWrite = &replicasClone
	}

	existing, err := database(ctx, s, name)
	if err != nil {
		return engine.Result{}, err
	}
	if existing != nil {
		return e.adopt(ctx, s, branch, *existing, result)
	}

	// Membership in the source's owner lets the role copy the source and
	// make the copy owned by the same owner.
	if err := e.syncMemberships(ctx, s, role, source.owner); err != nil {
		return engine.Result{}, err
	}
	if ok, message := roleApplied(role); !ok {
		return engine.Result{}, engine.Pending(engine.ReasonRoleNotApplied, "%s", message)
	}
	if ok, err := s.canActAs(ctx, source.owner); err != nil {
		return engine.Result{}, err
	} else if !ok {
		return engine.Result{}, engine.Pending(engine.ReasonRoleNotApplied, "waiting for the branching role to become a member of %q", source.owner)
	}

	if hooks.BeforeCreate != nil {
		if err := hooks.BeforeCreate(ctx); err != nil {
			return engine.Result{}, err
		}
	}
	terminated, duration, err := e.clone(ctx, s, branch, source.owner)
	result.TerminatedConnections = terminated
	if err != nil {
		return result, err
	}
	if err := s.commentDatabase(ctx, name, marker(branch)); err != nil {
		return result, err
	}
	created, err := database(ctx, s, name)
	if err != nil {
		return result, err
	}
	if created == nil {
		return result, fmt.Errorf("database %q disappeared right after it was created", name)
	}
	result.DatabaseOID = created.oid
	result.Duration = duration
	result.CreatedAt = e.now().Add(-duration)
	return result, nil
}

// clone copies the source, terminating its sessions first if the branch
// says so, and returns how many it terminated and how long the copy took.
func (e *Engine) clone(ctx context.Context, s session, branch *v1alpha1.Branch, owner string) (int, time.Duration, error) {
	name, source := branch.Spec.Database, branch.Spec.Source.Database
	terminate := branch.Spec.SourceConnections != v1alpha1.SourceConnectionsFail
	attempts := e.cloneAttempts
	if !terminate {
		attempts = 1
	}
	terminated := 0
	// FILE_COPY starts with a checkpoint, while the source's sessions are
	// kept out; flushing first leaves it little to write on a busy source.
	if err := s.checkpoint(ctx); err != nil {
		return 0, 0, err
	}
	for attempt := 1; ; attempt++ {
		if terminate {
			n, err := s.terminateOtherSessions(ctx, source)
			if err != nil {
				return terminated, 0, err
			}
			terminated += n
		} else if n, err := s.otherSessions(ctx, source); err != nil {
			return terminated, 0, err
		} else if n > 0 {
			return terminated, 0, engine.Pending(engine.ReasonSourceBusy,
				"source database %q has %d other session(s); it's copied once they disconnect (sourceConnections: Fail)", source, n)
		}
		start := e.now()
		err := s.cloneDatabase(ctx, name, source, owner)
		duration := e.now().Sub(start)
		if err == nil {
			return terminated, duration, nil
		}
		if !isObjectInUse(err) {
			return terminated, 0, fmt.Errorf("create database %q: %w", name, err)
		}
		if attempt >= attempts {
			return terminated, 0, engine.Pending(engine.ReasonSourceBusy,
				"source database %q is in use by other sessions: %v", source, err)
		}
		e.sleep(e.retryDelay)
	}
}

// adopt takes over a database with the branch's name, when it's the one
// this branch made: it has the branch's comment, or the branch had started
// creating it and was interrupted before commenting it.
func (e *Engine) adopt(ctx context.Context, s session, branch *v1alpha1.Branch, existing dbInfo, result engine.Result) (engine.Result, error) {
	switch {
	case existing.comment == marker(branch):
	case existing.comment == "" && branch.Status.CreateStartedAt != nil && existing.owner == result.Owner:
		if err := s.commentDatabase(ctx, existing.name, marker(branch)); err != nil {
			return engine.Result{}, err
		}
	default:
		return engine.Result{}, engine.Failed(engine.ReasonDatabaseExists, "database %q already exists", existing.name)
	}
	result.DatabaseOID = existing.oid
	result.CreatedAt = e.now()
	if branch.Status.CreatedAt != nil {
		result.CreatedAt = branch.Status.CreatedAt.Time
	}
	return result, nil
}

func (e *Engine) Observe(ctx context.Context, target engine.Target, branch *v1alpha1.Branch) error {
	c, err := e.readyCluster(ctx, target)
	if err != nil {
		return err
	}
	s, err := e.dialBranching(ctx, c)
	if err != nil {
		return err
	}
	defer s.close(ctx)
	d, err := database(ctx, s, branch.Status.Database)
	if err != nil {
		return err
	}
	if d == nil || d.oid != branch.Status.DatabaseOID {
		return engine.Failed(engine.ReasonDatabaseMissing, "branch database %q no longer exists", branch.Status.Database)
	}
	return nil
}

func (e *Engine) Delete(ctx context.Context, target engine.Target, branch *v1alpha1.Branch) error {
	c, err := e.cluster(ctx, target)
	if err == errClusterNotFound {
		return nil
	}
	if err != nil {
		return err
	}
	if !c.ready {
		return engine.Pending(engine.ReasonNotReady, "PostgreSQL cluster is not ready")
	}
	s, err := e.dialBranching(ctx, c)
	if err != nil {
		return err
	}
	defer s.close(ctx)
	name := branch.Status.Database
	if name == "" {
		name = branch.Spec.Database
	}
	d, err := database(ctx, s, name)
	if err != nil || d == nil {
		return err
	}
	// Only drop the database this branch made.
	ours := d.comment == marker(branch)
	if branch.Status.DatabaseOID != 0 {
		ours = d.oid == branch.Status.DatabaseOID
	}
	if !ours {
		return nil
	}
	return s.dropDatabase(ctx, name)
}

// volumeDetails describes the primary's volume, for the UI's warnings. It is
// empty when the volume can't be read.
func (e *Engine) volumeDetails(ctx context.Context, c cluster) map[string]string {
	var pvc corev1.PersistentVolumeClaim
	if c.primary == "" || e.reader.Get(ctx, client.ObjectKey{Namespace: c.namespace, Name: c.primary}, &pvc) != nil ||
		pvc.Spec.StorageClassName == nil {
		return nil
	}
	var sc storagev1.StorageClass
	if e.reader.Get(ctx, client.ObjectKey{Name: *pvc.Spec.StorageClassName}, &sc) != nil {
		return nil
	}
	details := map[string]string{"driver": sc.Provisioner}
	if volume.QuotaCountsClonesDrivers[sc.Provisioner] {
		details["quotaCountsClones"] = "true"
	}
	if size, ok := pvc.Status.Capacity[corev1.ResourceStorage]; ok {
		details["volumeSize"] = size.String()
	}
	return details
}

func (e *Engine) Info(ctx context.Context, target engine.Target) (engine.InstanceInfo, error) {
	c, err := e.cluster(ctx, target)
	if err != nil {
		return engine.InstanceInfo{}, err
	}
	if !c.ready {
		return engine.InstanceInfo{}, errors.New("PostgreSQL cluster is not ready")
	}
	user, password, err := loginCredentials(ctx, e.reader, c)
	if err != nil {
		return engine.InstanceInfo{}, err
	}
	s, err := e.dial(ctx, c, c.appDatabase, user, password)
	if err != nil {
		return engine.InstanceInfo{}, err
	}
	defer s.close(ctx)
	server, err := s.server(ctx)
	if err != nil {
		return engine.InstanceInfo{}, err
	}
	dbs, err := s.databases(ctx, "", true)
	if err != nil {
		return engine.InstanceInfo{}, err
	}
	info := engine.InstanceInfo{
		ServerVersion:       server.version,
		Supported:           server.versionNum >= minVersionNum,
		Replicas:            c.instances - 1,
		ReplicasCopyOnWrite: server.configCopyMethod == copyMethod,
		Databases:           []engine.Database{},
	}
	if !info.Supported {
		info.UnsupportedReason = fmt.Sprintf("branching by cloning requires PostgreSQL 18 or later; the instance runs %s", server.version)
	}
	info.Methods = []engine.MethodInfo{{Method: v1alpha1.MethodClone, Supported: info.Supported, Reason: info.UnsupportedReason, Details: e.volumeDetails(ctx, c)}}
	for _, d := range dbs {
		if d.name == "template0" || d.name == "template1" {
			continue
		}
		reason := branchable(d)
		info.Databases = append(info.Databases, engine.Database{
			Name:       d.name,
			Owner:      d.owner,
			SizeBytes:  d.sizeBytes,
			Branchable: reason == "",
			Reason:     reason,
			Branch:     strings.HasPrefix(d.comment, CommentPrefix),
		})
	}
	return info, nil
}
