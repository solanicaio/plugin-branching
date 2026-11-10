package cnpg

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/solanicaio/plugin-branching/backend/api/v1alpha1"
	"github.com/solanicaio/plugin-branching/backend/internal/engine"
)

const (
	// RestorePointUIDLabel marks the snapshots of a restore point.
	RestorePointUIDLabel = "plugin-branching.plugins.openeverest.io/restore-point-uid"
	// OperationUIDLabel marks the snapshots an operation takes.
	OperationUIDLabel = "plugin-branching.plugins.openeverest.io/operation-uid"
	// ProgressID is the Progress key of the operation's or restore point's
	// UID, which names what it creates.
	ProgressID = "id"
)

var _ engine.Operations = (*SnapshotEngine)(nil)

func shortHash(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])[:8]
}

// Reset takes a new snapshot of the source and swaps it in as the branch
// instance's volume: the branch keeps its Instance, endpoint and credentials
// (CloudNativePG sets the application owner's password from the branch's
// Secret when it starts). The old snapshot is deleted once its clone is.
func (e *SnapshotEngine) Reset(ctx context.Context, target engine.Target, branch *v1alpha1.Branch, p *engine.Progress) (engine.Result, error) {
	name := branch.Status.Instance
	if name == "" {
		return engine.Result{}, engine.Failed(engine.ReasonInstanceMissing, "branch %s has no instance yet", branch.Name)
	}
	if p.Get("reset") == "" {
		if err := p.Set(ctx, "reset", strconv.Itoa(int(branch.Status.Resets)+1)); err != nil {
			return engine.Result{}, err
		}
	}
	snapName := SnapshotName(branch) + "-r" + p.Get("reset")

	if !p.Done("snapshot") {
		snap, err := e.object(ctx, VolumeSnapshotGVK, branch.Namespace, snapName)
		if err != nil {
			return engine.Result{}, err
		}
		if snap == nil {
			plan := sourceSnapshot{
				name:   snapName,
				labels: branchLabels(branch.Name, string(branch.UID)),
				lsn:    p.Get("lsn"),
				source: p.Get("source"),
				record: func(ctx context.Context, lsn, source string) error {
					return p.Set(ctx, "lsn", lsn, "source", source)
				},
			}
			if err := e.snapshotSource(ctx, target, &plan); err != nil {
				return engine.Result{}, err
			}
		}
		at, err := e.snapshotReady(ctx, branch.Namespace, snapName)
		if err != nil {
			return engine.Result{}, err
		}
		if err := p.Set(ctx, "snapshotAt", at.Format(time.RFC3339)); err != nil {
			return engine.Result{}, err
		}
		if err := p.Finish(ctx, "snapshot"); err != nil {
			return engine.Result{}, err
		}
	}

	bc, err := e.swapTarget(ctx, engine.Target{Namespace: branch.Namespace, Instance: name}, p)
	if err != nil {
		return engine.Result{}, err
	}
	if err := e.swapVolumes(ctx, bc, primarySwaps(bc, snapName), p, "swap"); err != nil {
		return engine.Result{}, err
	}

	// The branch's old volume is gone: its snapshot can go too.
	if old := branch.Status.VolumeSnapshot; old != "" && old != snapName {
		if err := e.deleteSnapshot(ctx, branch.Namespace, old, BranchUIDLabel, string(branch.UID)); err != nil {
			return engine.Result{}, err
		}
	}
	if err := e.collectRetainedVolumes(ctx); err != nil {
		return engine.Result{}, err
	}
	at, _ := time.Parse(time.RFC3339, p.Get("snapshotAt"))
	return engine.Result{
		Instance:       name,
		VolumeSnapshot: snapName,
		SnapshotSource: p.Get("source"),
		CreatedAt:      at,
	}, nil
}

// Promote snapshots the branch instance and swaps that in as the source's
// primary volume; the source's standbys are rebuilt from it. The source
// keeps its Instance, endpoint and credentials. Its old volumes are retained
// while the restore point taken before keeps snapshots of them.
func (e *SnapshotEngine) Promote(ctx context.Context, target engine.Target, branch *v1alpha1.Branch, p *engine.Progress) error {
	name := branch.Status.Instance
	if name == "" {
		return engine.Failed(engine.ReasonInstanceMissing, "branch %s has no instance", branch.Name)
	}
	snapName := name + "-promote-" + shortHash(p.Get(ProgressID))
	if !p.Done("snapshot") {
		snap, err := e.object(ctx, VolumeSnapshotGVK, branch.Namespace, snapName)
		if err != nil {
			return err
		}
		if snap == nil {
			bc, err := e.readyCluster(ctx, engine.Target{Namespace: branch.Namespace, Instance: name})
			if err != nil {
				return err
			}
			class, err := e.snapshotClass(ctx, bc.namespace, bc.primary)
			if err != nil {
				return err
			}
			labels := map[string]string{ManagedByLabel: managedBy, OperationUIDLabel: p.Get(ProgressID)}
			if err := e.createSnapshot(ctx, branch.Namespace, snapName, bc.primary, class, labels, nil); err != nil {
				return err
			}
		}
		if _, err := e.snapshotReady(ctx, branch.Namespace, snapName); err != nil {
			return err
		}
		if err := p.Finish(ctx, "snapshot"); err != nil {
			return err
		}
	}
	c, err := e.swapTarget(ctx, target, p)
	if err != nil {
		return err
	}
	if err := e.swapVolumes(ctx, c, primarySwaps(c, snapName), p, "swap"); err != nil {
		return err
	}
	return e.collectRetainedVolumes(ctx)
}

// CreateRestorePoint checkpoints and snapshots every instance, standbys
// first: once all snapshots exist, each standby's is no further ahead than
// the primary's, so after a rollback the standbys resume streaming from it.
func (e *SnapshotEngine) CreateRestorePoint(ctx context.Context, target engine.Target, rp *v1alpha1.RestorePoint, p *engine.Progress) (engine.RestorePointResult, error) {
	if p.Get("primary") == "" {
		c, err := e.readyCluster(ctx, target)
		if err != nil {
			return engine.RestorePointResult{}, err
		}
		if c.walStorage {
			return engine.RestorePointResult{}, engine.Failed(engine.ReasonUnsupportedSource, "the instance keeps WAL on a separate volume: one snapshot can't capture it consistently")
		}
		if err := p.Set(ctx, "primary", c.primary, "standbys", strings.Join(c.standbys(), ",")); err != nil {
			return engine.RestorePointResult{}, err
		}
	}
	primary := p.Get("primary")
	standbys := splitList(p.Get("standbys"))
	labels := map[string]string{ManagedByLabel: managedBy, RestorePointUIDLabel: string(rp.UID)}

	result := engine.RestorePointResult{}
	for _, group := range [][]string{standbys, {primary}} {
		for _, inst := range group {
			snapName := rpSnapshotName(rp, inst)
			if !p.Done("snapshot." + inst) {
				if err := e.checkpointAndSnapshot(ctx, target, inst, snapName, labels); err != nil {
					return engine.RestorePointResult{}, err
				}
				if err := p.Finish(ctx, "snapshot."+inst); err != nil {
					return engine.RestorePointResult{}, err
				}
			}
		}
		// The primary's snapshot waits for the standbys'.
		for _, inst := range group {
			at, err := e.snapshotReady(ctx, rp.Namespace, rpSnapshotName(rp, inst))
			if err != nil {
				return engine.RestorePointResult{}, err
			}
			result.Snapshots = append(result.Snapshots, v1alpha1.RestorePointSnapshot{
				Instance: inst, VolumeSnapshot: rpSnapshotName(rp, inst), Primary: inst == primary,
			})
			if inst == primary {
				result.CreatedAt = at
			}
		}
	}
	return result, nil
}

// checkpointAndSnapshot checkpoints an instance and snapshots its volume.
func (e *SnapshotEngine) checkpointAndSnapshot(ctx context.Context, target engine.Target, inst, snapName string, labels map[string]string) error {
	if snap, err := e.object(ctx, VolumeSnapshotGVK, target.Namespace, snapName); err != nil || snap != nil {
		return err
	}
	c, err := e.readyCluster(ctx, target)
	if err != nil {
		return err
	}
	if !slices.Contains(c.healthy, inst) {
		return engine.Pending(engine.ReasonNotReady, "instance %s isn't healthy", inst)
	}
	class, err := e.snapshotClass(ctx, c.namespace, inst)
	if err != nil {
		return err
	}
	primary, err := e.checkpointer(ctx, c)
	if err != nil {
		return err
	}
	defer primary.close(ctx)
	s := primary
	if inst != c.primary {
		standby, err := e.dialInstance(ctx, c, inst)
		if err != nil {
			return err
		}
		defer standby.close(ctx)
		s = standby
	}
	if err := s.checkpoint(ctx); err != nil {
		return err
	}
	return e.createSnapshot(ctx, c.namespace, snapName, inst, class, labels, nil)
}

// DeleteRestorePoint deletes the restore point's snapshots, and lets the
// storage delete the volumes they kept retained.
func (e *SnapshotEngine) DeleteRestorePoint(ctx context.Context, _ engine.Target, rp *v1alpha1.RestorePoint) error {
	if err := e.deleteSnapshots(ctx, rp.Namespace, RestorePointUIDLabel, string(rp.UID)); err != nil {
		return err
	}
	// The volumes retained for the snapshots are released once the storage
	// has deleted them.
	if n, err := e.countSnapshots(ctx, rp.Namespace, RestorePointUIDLabel, string(rp.UID)); err != nil || n > 0 {
		if err != nil {
			return err
		}
		return engine.Pending(engine.ReasonInProgress, "deleting %d volume snapshots", n)
	}
	names := map[string]bool{}
	for _, snap := range rp.Status.Snapshots {
		names[snap.VolumeSnapshot] = true
	}
	if n, err := e.countContents(ctx, rp.Namespace, names); err != nil || n > 0 {
		if err != nil {
			return err
		}
		return engine.Pending(engine.ReasonInProgress, "deleting %d volume snapshot contents", n)
	}
	return e.collectRetainedVolumes(ctx)
}

// countContents counts the VolumeSnapshotContents of the named snapshots.
func (e *Engine) countContents(ctx context.Context, namespace string, names map[string]bool) (int, error) {
	contents := &unstructured.UnstructuredList{}
	contents.SetGroupVersionKind(VolumeSnapshotContentGVK.GroupVersion().WithKind("VolumeSnapshotContentList"))
	if err := e.reader.List(ctx, contents); err != nil {
		if isNoMatch(err) {
			return 0, nil
		}
		return 0, fmt.Errorf("list volume snapshot contents: %w", err)
	}
	n := 0
	for _, c := range contents.Items {
		ns, _, _ := unstructured.NestedString(c.Object, "spec", "volumeSnapshotRef", "namespace")
		name, _, _ := unstructured.NestedString(c.Object, "spec", "volumeSnapshotRef", "name")
		if ns == namespace && names[name] {
			n++
		}
	}
	return n, nil
}

// Rollback swaps the restore point's snapshots in as the instance's volumes.
// Instances without one, added since, are rebuilt from the primary.
func (e *SnapshotEngine) Rollback(ctx context.Context, target engine.Target, rp *v1alpha1.RestorePoint, p *engine.Progress) error {
	var primary string
	byInstance := map[string]string{}
	for _, snap := range rp.Status.Snapshots {
		byInstance[snap.Instance] = snap.VolumeSnapshot
		if snap.Primary {
			primary = snap.Instance
		}
	}
	c, err := e.swapTarget(ctx, target, p)
	if err != nil {
		return err
	}
	if !p.Done("checked") {
		// CloudNativePG starts the current primary as the primary: it has to
		// get the primary's snapshot, which lives on that instance's node.
		if c.primary != primary {
			return engine.Failed(engine.ReasonUnsupportedSource, "the primary changed since the restore point (it was %s, it's %s): switch over to %s first", primary, c.primary, primary)
		}
		if err := p.Finish(ctx, "checked"); err != nil {
			return err
		}
	}
	swaps := make([]volumeSwap, 0, len(c.instanceNames))
	for _, inst := range c.instanceNames {
		swaps = append(swaps, volumeSwap{instance: inst, snapshot: byInstance[inst]})
	}
	if err := e.swapVolumes(ctx, c, swaps, p, "swap"); err != nil {
		return err
	}
	return e.collectRetainedVolumes(ctx)
}

// swapTarget returns the cluster whose volumes are swapped, with the
// primary and instances it had when the swap started: they're recorded,
// since a hibernated cluster has no pods to report them.
func (e *SnapshotEngine) swapTarget(ctx context.Context, target engine.Target, p *engine.Progress) (cluster, error) {
	if p.Get("target.primary") == "" {
		c, err := e.readyCluster(ctx, target)
		if err != nil {
			return c, err
		}
		if err := p.Set(ctx, "target.primary", c.primary, "target.instances", strings.Join(c.instanceNames, ",")); err != nil {
			return c, err
		}
	}
	c, err := e.cluster(ctx, target)
	if err == errClusterNotFound {
		return c, engine.Failed(engine.ReasonNotReady, "PostgreSQL cluster %s not found", target.Instance)
	}
	if err != nil {
		return c, err
	}
	c.primary = p.Get("target.primary")
	c.instanceNames = splitList(p.Get("target.instances"))
	return c, nil
}

// primarySwaps swaps snapshot in as the primary's volume and rebuilds the
// other instances from it.
func primarySwaps(c cluster, snapshot string) []volumeSwap {
	swaps := []volumeSwap{{instance: c.primary, snapshot: snapshot}}
	for _, inst := range c.instanceNames {
		if inst != c.primary {
			swaps = append(swaps, volumeSwap{instance: inst})
		}
	}
	return swaps
}

func rpSnapshotName(rp *v1alpha1.RestorePoint, inst string) string {
	return "rp-" + shortHash(string(rp.UID)) + "-" + inst
}

func splitList(s string) []string {
	if s == "" {
		return nil
	}
	return strings.Split(s, ",")
}

// deleteSnapshot deletes a VolumeSnapshot the plugin made, as told by label.
func (e *Engine) deleteSnapshot(ctx context.Context, namespace, name, label, value string) error {
	snap := &unstructured.Unstructured{}
	snap.SetGroupVersionKind(VolumeSnapshotGVK)
	err := e.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, snap)
	if err != nil {
		return client.IgnoreNotFound(err)
	}
	if snap.GetLabels()[label] != value || snap.GetDeletionTimestamp() != nil {
		return nil
	}
	if err := e.writer.Delete(ctx, snap); client.IgnoreNotFound(err) != nil {
		return fmt.Errorf("delete volume snapshot %q: %w", name, err)
	}
	return nil
}

// deleteSnapshots deletes the VolumeSnapshots with the label.
func (e *Engine) deleteSnapshots(ctx context.Context, namespace, label, value string) error {
	snaps := &unstructured.UnstructuredList{}
	snaps.SetGroupVersionKind(VolumeSnapshotGVK.GroupVersion().WithKind("VolumeSnapshotList"))
	if err := e.reader.List(ctx, snaps, client.InNamespace(namespace), client.MatchingLabels{label: value}); err != nil {
		if isNoMatch(err) {
			return nil
		}
		return fmt.Errorf("list volume snapshots: %w", err)
	}
	for i := range snaps.Items {
		if snaps.Items[i].GetDeletionTimestamp() != nil {
			continue
		}
		if err := e.writer.Delete(ctx, &snaps.Items[i]); client.IgnoreNotFound(err) != nil {
			return fmt.Errorf("delete volume snapshot %q: %w", snaps.Items[i].GetName(), err)
		}
	}
	return nil
}

// countSnapshots counts the VolumeSnapshots with the label.
func (e *Engine) countSnapshots(ctx context.Context, namespace, label, value string) (int, error) {
	snaps := &unstructured.UnstructuredList{}
	snaps.SetGroupVersionKind(VolumeSnapshotGVK.GroupVersion().WithKind("VolumeSnapshotList"))
	if err := e.reader.List(ctx, snaps, client.InNamespace(namespace), client.MatchingLabels{label: value}); err != nil {
		if isNoMatch(err) {
			return 0, nil
		}
		return 0, fmt.Errorf("list volume snapshots: %w", err)
	}
	return len(snaps.Items), nil
}
