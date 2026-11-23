package mariadb

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/solanicaio/plugin-branching/backend/api/v1alpha1"
	"github.com/solanicaio/plugin-branching/backend/internal/engine"
	"github.com/solanicaio/plugin-branching/backend/internal/engine/volume"
)

// suspended stops a MariaDB by pausing the operator (spec.suspend) and
// scaling its StatefulSet to 0, keeping the PVCs, Services and Secrets.
// mariadb-operator has no hibernation yet
// (mariadb-operator/mariadb-operator#2028).
type suspended struct {
	e *Engine
	c cluster
	// root is the root password the swapped-in data holds; rotate asks
	// provider-mariadb to replace it, when the data is another instance's.
	root   string
	rotate bool
	// bootstrap is the Galera node the cluster starts from; the others are
	// given empty volumes and copy its data (SST) when they join.
	bootstrap string
}

func (s *suspended) Name() string      { return s.c.name }
func (s *suspended) Namespace() string { return s.c.namespace }

// Stop pauses the operator and scales the StatefulSet to 0. For Galera, it
// also has the operator bootstrap the cluster from one node once it runs
// again: swapped-in volumes look like a crash of every node, after which
// Galera can't tell their positions, and re-forming the cluster on its own
// (pc.recovery) loses them, so the operator's recovery can't pick a node.
func (s *suspended) Stop(ctx context.Context) error {
	patch := `{"spec":{"suspend":true}}`
	if s.c.galera && s.bootstrap != "" {
		patch = fmt.Sprintf(`{"spec":{"suspend":true,"galera":{"recovery":{"forceClusterBootstrapInPod":%q}}}}`, s.bootstrap)
	}
	if err := s.e.patch(ctx, MariaDBGVK, s.c.namespace, s.c.name, patch); err != nil {
		return err
	}
	return s.e.patch(ctx, StatefulSetGVK, s.c.namespace, s.c.name, `{"spec":{"replicas":0}}`)
}

func (s *suspended) Pods(ctx context.Context) ([]string, error) {
	pods, err := s.e.instancePods(ctx, s.c.namespace, s.c.name)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(pods))
	for _, pod := range pods {
		names = append(names, pod.Name)
	}
	return names, nil
}

// Start gives the instance the root password its data holds before its
// pods start: the probes and the operator log in as root. Only while the
// operator is paused: once resumed, provider-mariadb may have replaced it,
// and a retry mustn't put it back.
func (s *suspended) Start(ctx context.Context) error {
	if s.root != "" {
		mdb, err := s.e.kit().Object(ctx, MariaDBGVK, s.c.namespace, s.c.name)
		if err != nil {
			return err
		}
		if mdb == nil {
			return engine.Failed(engine.ReasonNotReady, "MariaDB %s not found", s.c.name)
		}
		if paused, _, _ := unstructured.NestedBool(mdb.Object, "spec", "suspend"); paused {
			if err := s.e.setRoot(ctx, s.c.namespace, s.c.name, s.root, s.rotate); err != nil {
				return err
			}
		}
	}
	if err := s.e.patch(ctx, StatefulSetGVK, s.c.namespace, s.c.name, fmt.Sprintf(`{"spec":{"replicas":%d}}`, s.c.replicas)); err != nil {
		return err
	}
	return s.e.patch(ctx, MariaDBGVK, s.c.namespace, s.c.name, `{"spec":{"suspend":false}}`)
}

// Ready is when every node serves: the MariaDB's own status is stale while
// the operator is paused. A Galera cluster bootstrapped from one node is
// ready once the operator's recovery is over; the forced bootstrap is
// cleared then, for later recoveries to pick the most advanced node.
func (s *suspended) Ready(ctx context.Context) (bool, error) {
	ready, err := s.e.readyPods(ctx, s.c.namespace, s.c.name)
	if err != nil {
		return false, err
	}
	for _, pod := range s.c.pods() {
		if !ready[pod] {
			why, err := s.e.unschedulable(ctx, s.c.namespace, pod)
			if err != nil || why == "" {
				return false, err
			}
			return false, engine.Pending(engine.ReasonInsufficientCapacity, "%s can't be scheduled: %s", pod, why)
		}
	}
	if !s.c.galera || s.bootstrap == "" {
		return true, nil
	}
	mdb, err := s.e.kit().Object(ctx, MariaDBGVK, s.c.namespace, s.c.name)
	if err != nil || mdb == nil {
		return false, err
	}
	if !galeraRecovered(mdb) {
		return false, nil
	}
	if _, forced, _ := unstructured.NestedString(mdb.Object, "spec", "galera", "recovery", "forceClusterBootstrapInPod"); forced {
		if err := s.e.patch(ctx, MariaDBGVK, s.c.namespace, s.c.name, `{"spec":{"galera":{"recovery":{"forceClusterBootstrapInPod":null}}}}`); err != nil {
			return false, err
		}
	}
	return true, nil
}

// galeraRecovered tells whether the operator reports the Galera cluster
// ready, with any recovery over: the operator keeps the last recovery's
// status, with podsRestarted once its bootstrap is done.
func galeraRecovered(mdb *unstructured.Unstructured) bool {
	if recovery, found, _ := unstructured.NestedMap(mdb.Object, "status", "galeraRecovery"); found {
		if restarted, _ := recovery["podsRestarted"].(bool); !restarted {
			return false
		}
	}
	conditions, _, _ := unstructured.NestedSlice(mdb.Object, "status", "conditions")
	for _, cond := range conditions {
		if m, _ := cond.(map[string]any); m["type"] == "GaleraReady" {
			return m["status"] == "True"
		}
	}
	return false
}

// galeraSwaps gives the bootstrap node the snapshot and the other nodes
// empty volumes: they copy the bootstrap node's data when they join, so
// every node has the same data.
func galeraSwaps(c cluster, bootstrap, snapshot string) []volume.Swap {
	swaps := make([]volume.Swap, 0, c.replicas)
	for _, pod := range c.pods() {
		sw := volume.Swap{PVC: pvcName(pod)}
		if pod == bootstrap {
			sw.Snapshot = snapshot
		}
		swaps = append(swaps, sw)
	}
	return swaps
}

func (s *suspended) KeepAnnotation(key string) bool {
	return strings.HasPrefix(key, "k8s.mariadb.com/")
}

func (e *Engine) patch(ctx context.Context, gvk schema.GroupVersionKind, namespace, name, patch string) error {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(gvk)
	obj.SetNamespace(namespace)
	obj.SetName(name)
	if err := e.writer.Patch(ctx, obj, client.RawPatch("application/merge-patch+json", []byte(patch))); err != nil {
		return fmt.Errorf("patch %s %s: %w", gvk.Kind, name, err)
	}
	return nil
}

// setRoot sets an instance's root password, and the operator's copy of it
// that it connects with, to the one its data holds.
func (e *Engine) setRoot(ctx context.Context, namespace, inst, password string, rotate bool) error {
	for _, name := range []string{rootSecretName(inst), internalSecretName(inst)} {
		var secret corev1.Secret
		if err := e.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &secret); err != nil {
			if apierrors.IsNotFound(err) && name == internalSecretName(inst) {
				continue
			}
			return fmt.Errorf("get Secret %q: %w", name, err)
		}
		changed := string(secret.Data[rootPasswordKey]) != password
		if secret.Data == nil {
			secret.Data = map[string][]byte{}
		}
		secret.Data[rootPasswordKey] = []byte(password)
		if name == rootSecretName(inst) && rotate {
			if secret.Annotations == nil {
				secret.Annotations = map[string]string{}
			}
			changed = changed || secret.Annotations[rotateRootAnnotation] == ""
			secret.Annotations[rotateRootAnnotation] = "true"
			delete(secret.Annotations, rootRotatedAtAnnotation)
		}
		if !changed {
			continue
		}
		if err := e.writer.Update(ctx, &secret); err != nil {
			return fmt.Errorf("set the root password in Secret %q: %w", name, err)
		}
	}
	return nil
}

// settled tells whether provider-mariadb has replaced the root password of
// an instance that got another instance's data, and the instance runs with
// the new one.
func (e *Engine) settled(ctx context.Context, namespace, inst string) error {
	var secret corev1.Secret
	if err := e.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: rootSecretName(inst)}, &secret); err != nil {
		return fmt.Errorf("get Secret %q: %w", rootSecretName(inst), err)
	}
	if secret.Annotations[rotateRootAnnotation] != "" || secret.Annotations[rootRotatedAtAnnotation] != "" {
		return engine.Pending(engine.ReasonInProgress, "replacing the root password of %s", inst)
	}
	obj, err := e.kit().Object(ctx, engine.InstanceGVK, namespace, inst)
	if err != nil {
		return err
	}
	if obj == nil {
		return engine.Failed(engine.ReasonInstanceMissing, "instance %s not found", inst)
	}
	// The swap is done and a failed operation stays failed: a stalled
	// instance is waited for, as a person may still fix it.
	err = engine.InstanceReady(obj)
	if f, ok := engine.IsFailed(err); ok {
		return engine.Pending(engine.ReasonNotReady, "%s", f.Message)
	}
	return err
}

// sqlResourceKinds are the operator's resources it applies with SQL.
var sqlResourceKinds = []string{"User", "Grant", "Database"}

// resyncedAtAnnotation, changed on an operator's SQL resources, has the
// operator apply them again.
const resyncedAtAnnotation = "plugin-branching.plugins.openeverest.io/resynced-for"

// resync has the operator apply the users, grants and databases it manages
// for a MariaDB to the data swapped in: the data holds another instance's,
// or older, ones, and the operator only applies them again every 10 hours
// otherwise. Users get their passwords from the instance's Secrets again.
func (e *Engine) resync(ctx context.Context, namespace, inst, id string) error {
	for _, kind := range sqlResourceKinds {
		list := &unstructured.UnstructuredList{}
		list.SetGroupVersionKind(MariaDBGVK.GroupVersion().WithKind(kind + "List"))
		if err := e.reader.List(ctx, list, client.InNamespace(namespace)); err != nil {
			if volume.IsNoMatch(err) {
				continue
			}
			return fmt.Errorf("list %ss: %w", kind, err)
		}
		for i := range list.Items {
			item := &list.Items[i]
			if ref, _, _ := unstructured.NestedString(item.Object, "spec", "mariaDbRef", "name"); ref != inst {
				continue
			}
			if item.GetAnnotations()[resyncedAtAnnotation] == id {
				continue
			}
			patch := fmt.Sprintf(`{"metadata":{"annotations":{%q:%q}}}`, resyncedAtAnnotation, id)
			if err := e.writer.Patch(ctx, item, client.RawPatch("application/merge-patch+json", []byte(patch))); client.IgnoreNotFound(err) != nil {
				return fmt.Errorf("resync %s %s: %w", kind, item.GetName(), err)
			}
		}
	}
	return nil
}

// swapTarget returns the cluster whose volumes are swapped, with the
// primary and node count it had when the swap started: a stopped cluster
// has no pods to tell. The cluster needn't be ready: rolling back is often
// what fixes it.
func (e *Engine) swapTarget(ctx context.Context, target engine.Target, p *engine.Progress) (cluster, error) {
	if p.Get("target.replicas") == "" {
		c, err := e.cluster(ctx, target)
		if err == errClusterNotFound {
			return c, engine.Failed(engine.ReasonNotReady, "MariaDB %s not found", target.Instance)
		}
		if err != nil {
			return c, err
		}
		if err := p.Set(ctx, "target.primary", c.primary, "target.replicas", strconv.Itoa(c.replicas)); err != nil {
			return c, err
		}
	}
	c, err := e.cluster(ctx, target)
	if err == errClusterNotFound {
		return c, engine.Failed(engine.ReasonNotReady, "MariaDB %s not found", target.Instance)
	}
	if err != nil {
		return c, err
	}
	c.primary = p.Get("target.primary")
	c.replicas, _ = strconv.Atoi(p.Get("target.replicas"))
	return c, nil
}

// Reset takes a new snapshot of the source and swaps it in as the branch
// instance's volume: the branch keeps its Instance, endpoint and user
// password; its root password is replaced again.
func (e *Engine) Reset(ctx context.Context, target engine.Target, branch *v1alpha1.Branch, p *engine.Progress) (engine.Result, error) {
	name := branch.Status.Instance
	if name == "" {
		return engine.Result{}, engine.Failed(engine.ReasonInstanceMissing, "branch %s has no instance yet", branch.Name)
	}
	if p.Get("reset") == "" {
		if err := p.Set(ctx, "reset", strconv.Itoa(int(branch.Status.Resets)+1)); err != nil {
			return engine.Result{}, err
		}
	}
	snapName := engine.SnapshotName(branch) + "-r" + p.Get("reset")
	k := e.kit()

	if !p.Done("snapshot") {
		snap, err := k.Object(ctx, volume.SnapshotGVK, branch.Namespace, snapName)
		if err != nil {
			return engine.Result{}, err
		}
		if snap == nil {
			need, err := e.branchRequests(ctx, branch.Namespace, name)
			if err != nil {
				return engine.Result{}, err
			}
			plan := snapshotPlan{
				name:      snapName,
				labels:    engine.BranchLabels(branch.Name, string(branch.UID)),
				gtid:      p.Get("gtid"),
				source:    p.Get("source"),
				placement: branchPlacement(branch.Name, name, need),
				record: func(ctx context.Context, gtid, source string) error {
					return p.Set(ctx, "gtid", gtid, "source", source)
				},
			}
			if err := e.snapshot(ctx, target, &plan); err != nil {
				return engine.Result{}, err
			}
		}
		if err := e.ownSnapshotRoot(ctx, branch.Namespace, snapName); err != nil {
			return engine.Result{}, err
		}
		at, err := k.SnapshotReady(ctx, branch.Namespace, snapName)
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

	root, err := e.snapshotRoot(ctx, branch.Namespace, snapName)
	if err != nil {
		return engine.Result{}, err
	}
	bc, err := e.swapTarget(ctx, engine.Target{Namespace: branch.Namespace, Instance: name}, p)
	if err != nil {
		return engine.Result{}, err
	}
	w := &suspended{e: e, c: bc, root: root, rotate: true}
	if err := k.SwapVolumes(ctx, w, []volume.Swap{{PVC: pvcName(podName(name, 0)), Snapshot: snapName}}, p, "swap"); err != nil {
		return engine.Result{}, err
	}
	if err := e.settled(ctx, branch.Namespace, name); err != nil {
		return engine.Result{}, err
	}
	if err := e.detach(ctx, branch.Namespace, name); err != nil {
		return engine.Result{}, err
	}
	if err := e.resync(ctx, branch.Namespace, name, p.Get(engine.ProgressID)); err != nil {
		return engine.Result{}, err
	}

	// The branch's old volume is gone: its snapshot can go too.
	if old := branch.Status.VolumeSnapshot; old != "" && old != snapName {
		if err := k.DeleteSnapshot(ctx, branch.Namespace, old, engine.BranchUIDLabel, string(branch.UID)); err != nil {
			return engine.Result{}, err
		}
	}
	if err := k.CollectLeftovers(ctx); err != nil {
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

// Promote snapshots the branch and swaps that in as every node's volume of
// the source (for Galera, one node's; the others copy it when they join):
// the source keeps its Instance, endpoint and user password; its root
// password is replaced. Its old volumes are retained while the restore
// point taken before keeps snapshots of them. On storage that clones a
// snapshot on its node, such as ZFS LocalPV, the source's nodes all run on
// the branch's node until rebuilt.
func (e *Engine) Promote(ctx context.Context, target engine.Target, branch *v1alpha1.Branch, p *engine.Progress) error {
	name := branch.Status.Instance
	if name == "" {
		return engine.Failed(engine.ReasonInstanceMissing, "branch %s has no instance", branch.Name)
	}
	snapName := name + "-promote-" + engine.ShortHash(p.Get(engine.ProgressID))
	k := e.kit()
	if !p.Done("capacity") {
		// Checked again before anything changes: the node may have filled
		// up since the controller checked.
		bootstrap, err := e.promotePlan(ctx, target, branch)
		if err != nil {
			return err
		}
		if err := p.Set(ctx, "bootstrap", bootstrap); err != nil {
			return err
		}
		if err := p.Finish(ctx, "capacity"); err != nil {
			return err
		}
	}
	if !p.Done("snapshot") {
		snap, err := k.Object(ctx, volume.SnapshotGVK, branch.Namespace, snapName)
		if err != nil {
			return err
		}
		if snap == nil {
			bc, err := e.readyCluster(ctx, engine.Target{Namespace: branch.Namespace, Instance: name})
			if err != nil {
				return err
			}
			pod := podName(name, 0)
			class, err := k.SnapshotClass(ctx, bc.namespace, pvcName(pod))
			if err != nil {
				return err
			}
			labels := map[string]string{engine.ManagedByLabel: engine.ManagedBy, engine.OperationUIDLabel: p.Get(engine.ProgressID)}
			if err := e.takeSnapshot(ctx, bc, pod, class, snapName, labels, nil); err != nil {
				return err
			}
		}
		if err := e.ownSnapshotRoot(ctx, branch.Namespace, snapName); err != nil {
			return err
		}
		if _, err := k.SnapshotReady(ctx, branch.Namespace, snapName); err != nil {
			return err
		}
		if err := p.Finish(ctx, "snapshot"); err != nil {
			return err
		}
	}
	root, err := e.snapshotRoot(ctx, branch.Namespace, snapName)
	if err != nil {
		return err
	}
	c, err := e.swapTarget(ctx, target, p)
	if err != nil {
		return err
	}
	w := &suspended{e: e, c: c, root: root, rotate: true}
	var swaps []volume.Swap
	if c.galera {
		w.bootstrap = p.Get("bootstrap")
		if w.bootstrap == "" {
			w.bootstrap = c.primary
		}
		swaps = galeraSwaps(c, w.bootstrap, snapName)
	} else {
		for _, pod := range c.pods() {
			swaps = append(swaps, volume.Swap{PVC: pvcName(pod), Snapshot: snapName})
		}
	}
	if err := k.SwapVolumes(ctx, w, swaps, p, "swap"); err != nil {
		return err
	}
	if err := e.settled(ctx, target.Namespace, target.Instance); err != nil {
		return err
	}
	if err := e.resync(ctx, target.Namespace, target.Instance, p.Get(engine.ProgressID)); err != nil {
		return err
	}
	return k.CollectLeftovers(ctx)
}

// CreateRestorePoint snapshots every node, replicas first: once all
// snapshots exist, each replica's is no further ahead than the primary's,
// so after a rollback the replicas resume replicating from it.
func (e *Engine) CreateRestorePoint(ctx context.Context, target engine.Target, rp *v1alpha1.RestorePoint, p *engine.Progress) (engine.RestorePointResult, error) {
	if p.Get("primary") == "" {
		c, err := e.readyCluster(ctx, target)
		if err != nil {
			return engine.RestorePointResult{}, err
		}
		var others []string
		for _, pod := range c.pods() {
			if pod != c.primary {
				others = append(others, pod)
			}
		}
		if err := p.Set(ctx, "primary", c.primary, "others", strings.Join(others, ",")); err != nil {
			return engine.RestorePointResult{}, err
		}
	}
	primary := p.Get("primary")
	var others []string
	if s := p.Get("others"); s != "" {
		others = strings.Split(s, ",")
	}
	labels := map[string]string{engine.ManagedByLabel: engine.ManagedBy, engine.RestorePointUIDLabel: string(rp.UID)}
	k := e.kit()

	result := engine.RestorePointResult{}
	for _, group := range [][]string{others, {primary}} {
		for _, pod := range group {
			if p.Done("snapshot." + pod) {
				continue
			}
			snapName := engine.RestorePointSnapshotName(rp, pod)
			if snap, err := k.Object(ctx, volume.SnapshotGVK, target.Namespace, snapName); err != nil {
				return engine.RestorePointResult{}, err
			} else if snap == nil {
				c, err := e.readyCluster(ctx, target)
				if err != nil {
					return engine.RestorePointResult{}, err
				}
				if !slices.Contains(c.readyPods, pod) {
					return engine.RestorePointResult{}, engine.Pending(engine.ReasonNotReady, "node %s isn't ready", pod)
				}
				class, err := k.SnapshotClass(ctx, c.namespace, pvcName(pod))
				if err != nil {
					return engine.RestorePointResult{}, err
				}
				if err := e.takeSnapshot(ctx, c, pod, class, snapName, labels, nil); err != nil {
					return engine.RestorePointResult{}, err
				}
			}
			if err := e.ownSnapshotRoot(ctx, target.Namespace, snapName); err != nil {
				return engine.RestorePointResult{}, err
			}
			if err := p.Finish(ctx, "snapshot."+pod); err != nil {
				return engine.RestorePointResult{}, err
			}
		}
		// The primary's snapshot waits for the replicas'.
		for _, pod := range group {
			snapName := engine.RestorePointSnapshotName(rp, pod)
			at, err := k.SnapshotReady(ctx, rp.Namespace, snapName)
			if err != nil {
				return engine.RestorePointResult{}, err
			}
			result.Snapshots = append(result.Snapshots, v1alpha1.RestorePointSnapshot{Instance: pod, VolumeSnapshot: snapName, Primary: pod == primary})
			if pod == primary {
				result.CreatedAt = at
			}
		}
	}
	return result, nil
}

// DeleteRestorePoint deletes the restore point's snapshots, and lets the
// storage delete the volumes they kept retained.
func (e *Engine) DeleteRestorePoint(ctx context.Context, _ engine.Target, rp *v1alpha1.RestorePoint) error {
	k := e.kit()
	if err := k.DeleteSnapshots(ctx, rp.Namespace, engine.RestorePointUIDLabel, string(rp.UID)); err != nil {
		return err
	}
	if n, err := k.CountSnapshots(ctx, rp.Namespace, engine.RestorePointUIDLabel, string(rp.UID)); err != nil || n > 0 {
		if err != nil {
			return err
		}
		return engine.Pending(engine.ReasonInProgress, "deleting %d volume snapshots", n)
	}
	names := map[string]bool{}
	for _, snap := range rp.Status.Snapshots {
		names[snap.VolumeSnapshot] = true
	}
	if n, err := k.CountContents(ctx, rp.Namespace, names); err != nil || n > 0 {
		if err != nil {
			return err
		}
		return engine.Pending(engine.ReasonInProgress, "deleting %d volume snapshot contents", n)
	}
	return k.CollectLeftovers(ctx)
}

// Rollback swaps the restore point's snapshots in as the nodes' volumes,
// with the root password they hold. A Galera cluster restarts from the
// snapshot of the node that was the primary; the others copy it.
func (e *Engine) Rollback(ctx context.Context, target engine.Target, rp *v1alpha1.RestorePoint, p *engine.Progress) error {
	var primary string
	byPod := map[string]string{}
	for _, snap := range rp.Status.Snapshots {
		byPod[snap.Instance] = snap.VolumeSnapshot
		if snap.Primary {
			primary = snap.Instance
		}
	}
	c, err := e.swapTarget(ctx, target, p)
	if err != nil {
		return err
	}
	if !p.Done("checked") {
		// The operator starts the current primary as the primary: it has to
		// get the primary's snapshot, which lives on that node.
		if c.replication && c.primary != primary {
			return engine.Failed(engine.ReasonUnsupportedSource, "the primary changed since the restore point (it was %s, it's %s): switch over to %s first", primary, c.primary, primary)
		}
		for _, pod := range c.pods() {
			if byPod[pod] == "" && (!c.galera || pod == primary) {
				return engine.Failed(engine.ReasonUnsupportedSource, "node %s was added since the restore point", pod)
			}
		}
		if err := p.Finish(ctx, "checked"); err != nil {
			return err
		}
	}
	root, err := e.snapshotRoot(ctx, target.Namespace, byPod[primary])
	if err != nil {
		return err
	}
	w := &suspended{e: e, c: c, root: root}
	var swaps []volume.Swap
	if c.galera {
		// Galera nodes' snapshots are taken one after another while the
		// cluster runs: one node's is the restore point, the others copy it.
		w.bootstrap = primary
		swaps = galeraSwaps(c, primary, byPod[primary])
	} else {
		for _, pod := range c.pods() {
			swaps = append(swaps, volume.Swap{PVC: pvcName(pod), Snapshot: byPod[pod]})
		}
	}
	k := e.kit()
	if err := k.SwapVolumes(ctx, w, swaps, p, "swap"); err != nil {
		return err
	}
	if err := e.resync(ctx, target.Namespace, target.Instance, p.Get(engine.ProgressID)); err != nil {
		return err
	}
	return k.CollectLeftovers(ctx)
}
