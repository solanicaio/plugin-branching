# Architecture

plugin-branching lets OpenEverest users branch a database: get a writable
copy of it, as of now, in seconds, to develop against, test a migration,
debug with production-like data or give a preview environment its own
database. Branches are declared as Kubernetes resources, `Branch`, created
from the **Branches** tab on the instance page or with `kubectl`/GitOps.

This document describes the architecture, the branching methods, and the
first one implemented: **PostgreSQL 18 clone** (`method: Clone`).

## Goals

- **Fast and cheap.** A branch takes seconds and, where the storage allows
  it, no extra space until it diverges from its source.
- **Declarative.** A branch is a Kubernetes resource with a status; deleting
  it removes the branch. The UI is a client of the same resources.
- **Least privilege.** The plugin needs neither superuser access to the
  database nor the instance's admin credentials.
- **Several methods behind one resource.** Methods differ in isolation, cost
  and requirements; the `Branch` resource and the UI stay the same.

Non-goals for now: merging branches back, schema diffs, compute isolation
for `Clone` branches (use another method, see [Methods](#methods)).

## Methods

| Method | A branch is | Speed | Extra space | Isolation | Requirements | Status |
|---|---|---|---|---|---|---|
| `Clone` | a new database in the **same instance** | milliseconds to seconds on copy-on-write storage, whatever the size | none until the data diverges, on copy-on-write storage | shares the instance's CPU, memory, connections and roles | PostgreSQL 18; a copy-on-write file system for the speed | **implemented** |
| `Snapshot` | a new single-node **Instance** started from a ZFS snapshot of the source's volume | ~20–25 s, whatever the size (measured, see [Instance branches on ZFS](#instance-branches-on-zfs)) | none until the data diverges | own pods, CPU, memory and configuration; same node as the snapshotted volume | a VolumeSnapshotClass for the instance's storage (copy-on-write, such as OpenEBS ZFS LocalPV, for the speed); provider-cloudnative-pg with `bootstrap.volumeSnapshot` | **implemented** |
| `Backup` | a new **Instance** restored from a backup (`Instance.spec.dataSource`), optionally to a point in time | minutes to hours, proportional to the size | a full copy | full | backup storage and a backup of the source | planned |

`Clone` is the lightest: for a developer or a CI job, a branch is just
another database name on the same server. `Snapshot` makes a separate
Instance, for branches that need their own resources or mustn't affect the
source's performance, as fast as `Clone` on storage with snapshots and clones
that are copy-on-write. `Backup` works on any storage, at the price of a
full copy.

Volume-level clones that copy the data, such as Linode Block Storage's
(up to 15 minutes), don't qualify as branching: `Snapshot` needs the
storage to clone without copying.

## Components

```mermaid
flowchart LR
  UI["Branches tab"] -->|user token| ES[everest-server<br/>plugin proxy]
  ES --> API[plugin API]
  API -->|authorize as the user| EV[Everest API]
  API -->|Branch| K8S[(Kubernetes)]
  CLI[kubectl / GitOps] --> K8S
  K8S --> CTRL[plugin controller]
  CTRL -->|"DatabaseRole oe_branching"| CNPG[CloudNativePG operator]
  CNPG -->|CREATE ROLE, GRANT| DB[(PostgreSQL 18)]
  CTRL -->|"CREATE DATABASE … TEMPLATE … STRATEGY FILE_COPY<br/>DROP DATABASE … WITH (FORCE)"| DB
```

One Go binary in one Deployment, like plugin-user-management:

- **API** for the UI, mounted by everest-server under
  `/v1/clusters/{cluster}/plugins/plugin-branching`. It authorizes every
  request against the Everest API **with the caller's token**, then creates,
  lists or deletes `Branch` resources. It doesn't create or drop databases
  itself: that's the controller's job, so the UI and GitOps behave the same.
  It reads the instance's database list, as the application owner, to offer
  sources.
- **Controller** (controller-runtime, leader-elected) reconciling `Branch`es.
  It picks the **engine** for the instance's provider and the branch's
  method, and hands the branch to it.
- **Frontend bundle** (`main.js`), embedded in the binary and served at
  `/main.js`: a `clusterDetailTab` for the supported providers.

### Engines

An engine implements one method for one provider
([backend/internal/engine/engine.go](../backend/internal/engine/engine.go)):

```go
type Engine interface {
    // Create makes the branch. It calls hooks.BeforeCreate right before it
    // changes anything, so the controller can persist that it's creating.
    Create(ctx, Target, *v1alpha1.Branch, Hooks) (Result, error)
    // Observe reports whether the branch made earlier still exists.
    Observe(ctx, Target, *v1alpha1.Branch) error
    // Delete removes the branch.
    Delete(ctx, Target, *v1alpha1.Branch) error
    // Info describes the instance for the UI: version, databases, hints.
    Info(ctx, Target) (InstanceInfo, error)
}
```

Errors are either `*engine.PendingError` (retried: the cluster isn't ready,
the role isn't applied yet, the source is busy) or `*engine.FailedError`
(the branch can't be made as declared). Engines are keyed by provider and
method: `cloudnative-pg` (and, until GA, its old name
`provider-cloudnative-pg`) × `Clone` and `Snapshot`,
`provider-mariadb` × `Snapshot`, `provider-mssql` × `Snapshot`, and
`provider-peat` × `Snapshot`. PEAT's method uses native timelines and a
separate OpenEverest Instance, not volume snapshots. `Clone` can be implemented for other
PostgreSQL providers (Percona PostgreSQL) the same way, and
`Snapshot`/`Backup` by creating an `Instance`.

What `Snapshot` engines share is in `internal/engine/volume`: VolumeSnapshots
of PVCs, their classes, and swapping a set of PVCs for ones made from
snapshots while the database is stopped (`SwapVolumes`), retaining the old
volumes snapshots still need. An engine only says how its operator stops,
starts and reports readiness (`volume.Workload`): CloudNativePG hibernates
the Cluster, mariadb-operator is paused and its StatefulSet scaled to 0.

## The Branch resource

```yaml
apiVersion: plugin-branching.plugins.openeverest.io/v1alpha1
kind: Branch
metadata:
  name: feature-x
  namespace: team-a                 # the instance's namespace
spec:
  instanceRef:
    name: orders-db                 # immutable
  method: Clone                     # immutable; the default
  source:
    database: app                   # immutable
  database: app_feature_x           # immutable
  sourceConnections: Terminate      # Terminate (default) | Fail
  deletionPolicy: Delete            # Delete (default) | Retain
status:
  phase: Ready                      # Pending | Creating | Ready | Failed | Deleting
  database: app_feature_x
  databaseOID: 16455
  owner: app
  createStartedAt: "2026-11-10T11:59:59Z"
  createdAt: "2026-11-10T12:00:00Z" # the branch point
  copyMethod: clone                 # file_copy_method on the primary
  duration: 412ms
  terminatedConnections: 1
  conditions:
    - {type: Ready, status: "True", reason: Created}
    - {type: ReplicasCopyOnWrite, status: "False", reason: StandbysCopy}
```

- A `Branch` is owned by its Instance, so deleting the instance deletes its
  branches.
- Deleting a `Branch` drops its database (`deletionPolicy: Delete`, finalizer
  `plugin-branching.plugins.openeverest.io/drop-database`) or leaves it
  (`Retain`).
- A branch can be the source of another branch.
- The branch database has the **same owner as its source**, so whoever uses
  the source uses the branch with the same credentials: only the database
  name changes.

A `Snapshot` branch names the Instance it makes instead of a database:

```yaml
spec:
  instanceRef:
    name: orders-db
  method: Snapshot
  instanceName: orders-db-pr-42     # immutable; the branch Instance and its VolumeSnapshot
  resources:                        # immutable, optional: the branch engine's, instead of the source's
    requests: {cpu: 250m, memory: 1Gi}
status:
  phase: Ready                      # Creating while it waits for the standby, snapshot and instance
  instance: orders-db-pr-42
  volumeSnapshot: orders-db-pr-42
  snapshotSource: orders-db-2       # the PVC snapshotted: a standby's
  targetLSN: 1/53E25F88             # what the standby replayed before its snapshot
  createdAt: "2026-11-10T18:50:50Z" # the snapshot's time: the branch point
  duration: 38.876s
```

The branch Instance and its VolumeSnapshot are labeled with the Branch's
UID; the plugin never deletes an Instance or snapshot without that label.
They have no owner reference: the finalizer deletes the Instance, then the
snapshot (storage that clones can't drop a snapshot with clones), and keeps
both with `deletionPolicy: Retain`. A Snapshot branch is deleted with its
source Instance too, since its volume is a clone of the source's.

The snapshot is named `<instanceName>-<hash of the Branch's UID>` and
annotated `cloudnative-pg.providers.openeverest.io/bootstrap-instance:
<instanceName>`, and until GA also with the
`provider-cloudnative-pg.openeverest.io/bootstrap-instance` key that provider
releases before openeverest/openeverest#4189 read. Everest authorizes an Instance's `spec.dataSource`, not its
engine parameters, so the provider only starts an Instance from a snapshot
annotated for it: users of the Everest API can't annotate snapshots, and
can't guess the name of one to race the plugin for it.

## The PostgreSQL 18 clone method

PostgreSQL has long been able to create a database from another one
(`CREATE DATABASE … TEMPLATE src`). PostgreSQL 18 adds `file_copy_method =
clone`: with `STRATEGY FILE_COPY`, the server copies the source's files with
`copy_file_range()` on Linux, which lets copy-on-write file systems share
the blocks instead of copying them.

Measured on PostgreSQL 18.6 with a 985 MB database on XFS:

| Statement | Time | Extra space |
|---|---|---|
| `STRATEGY FILE_COPY`, `file_copy_method = copy` | 7.5 s | +984 MB |
| `STRATEGY FILE_COPY`, `file_copy_method = clone` | **55 ms** | **+0 MB** |
| `STRATEGY WAL_LOG` (the default) | 15 s | +984 MB, and as much WAL |

`file_copy_method` is a user-level setting, so the plugin sets it in its own
session: the instance needs no restart and no configuration change.

### What the controller does

1. **Preflight.** The CloudNativePG `Cluster` (named after the Instance) is
   ready, the server is PostgreSQL 18 or later, the source database exists,
   isn't `postgres`, `template0` or `template1` and isn't owned by a superuser
   or an operator role, and the branch's database name is free.
2. **Ensure the branching role** (see [Privileges](#privileges)) is a member
   of the source's owner, and wait until the operator has applied it.
3. Mark the branch `Creating` and record `status.createStartedAt`,
   persisted before changing anything and never cleared, so that a retry
   after a crash or a timeout recognizes its own database.
4. Connect to the primary (`<cluster>-rw`, TLS verified against the
   cluster's CA) as the branching role, to its own `oe_branching` database,
   and run:

   ```sql
   SET file_copy_method = clone;
   SELECT pg_terminate_backend(pid)               -- sourceConnections: Terminate
     FROM pg_stat_activity WHERE datname = 'app' AND pid <> pg_backend_pid();
   CREATE DATABASE "app_feature_x" TEMPLATE "app" STRATEGY FILE_COPY OWNER "app";
   COMMENT ON DATABASE "app_feature_x" IS 'openeverest-branch:<Branch UID>';
   ```

   `CREATE DATABASE` waits up to 5 seconds for terminated sessions to exit.
   If a client reconnects in between, it fails with *source database is
   being accessed by other users*; the controller terminates and retries a
   few times, then reports `SourceBusy` and retries later.
5. Record the database's OID, the branch point, the duration and the copy
   method in the status, and set `Ready`.

Deleting runs `DROP DATABASE … WITH (FORCE)`, only when the database with
the branch's name still has the OID recorded in the status: the controller
never drops a database it didn't create.

### Branching a live database

`CREATE DATABASE … TEMPLATE` requires that **no other session is connected
to the source**, and locks new connections out while it copies. So branching
a database applications use disconnects them for the duration of the clone:
milliseconds on copy-on-write storage, as long as a full copy otherwise.
Connection pools reconnect; open transactions are rolled back.

- `sourceConnections: Terminate` (default) terminates the source's sessions
  first.
- `sourceConnections: Fail` never disconnects anyone: the branch stays
  `Pending` with `SourceBusy` while the source is in use. Use it when clients
  must not be interrupted, and branch when the source is idle or use another
  method.

The branching role can't terminate superusers' sessions. The CloudNativePG
instance manager doesn't keep connections to application databases, so in
practice they don't block branching.

### Checkpoints

`STRATEGY FILE_COPY` forces a checkpoint before and after the copy, so the
files on disk are consistent. On a server with many dirty buffers that first
checkpoint is the slowest part of a branch, and it adds I/O to the instance.
The plugin runs a `CHECKPOINT` before terminating the source's sessions, so
the forced one has little left to write while they're kept out: under 2,300
TPS of pgbench-like writes on ZFS, the clients' longest pause went from
0.62–0.84 s to 0.37 s.

### Storage

`file_copy_method = clone` shares blocks only on file systems with reflinks:
**XFS** (formatted with `reflink=1`, the default of modern `mkfs.xfs`),
**Btrfs**, **ZFS** 2.2+ (with block cloning) and bcachefs. On ext4 the
kernel copies the data: faster than a copy through PostgreSQL, but
proportional to the size, and taking the space.

Most CSI drivers format volumes as ext4 unless the StorageClass asks for
another file system (`csi.storage.k8s.io/fstype: xfs`). For instant
branches, give PostgreSQL instances an XFS StorageClass.

On **ZFS**, block cloning shares the blocks in the pool, but the volume's
dataset is charged for every clone as for a copy, and ZFS LocalPV sets the
volume's size as the dataset's `quota`. Measured on LKE (OpenEBS ZFS
LocalPV, lz4, 10 GiB volume, a 1.5 GB pgbench database that is 277 MB on
disk): each database branch added 277 MB to the volume's `used` and to
`df` inside the pod, while the pool's free space changed by 2.5 MB per
branch. Standbys replay the branches with clones too, so their volumes
fill at the same rate. Filling the 10 GiB volume with 39 branches put both
the primary and the standby in CrashLoopBackOff ("disk quota exceeded"); with
PostgreSQL down, the plugin can't drop branches either. Raising the
Instance's storage size to 20Gi (ZFS LocalPV expands online) brought both
back in 53 s, with all branches Ready and the data intact.

The plugin doesn't watch disk space; it reports `quotaCountsClones` and
`volumeSize` in the Clone method's details for such storage, and the create
dialog warns. ZFS volumes are thin-provisioned (`thinprovision: "yes"`), so
the remedy is a storage size that covers the databases and all their
branches; it costs no disk. On XFS, 180 branches of a 1.5 GB database took
14 MB, and `df` counts them once.

### Replicas

`STRATEGY FILE_COPY` writes one WAL record per tablespace, and standbys
replay it by copying the directory themselves **with their own
`file_copy_method`**, from their configuration, not the setting of the
session that made the branch. Unless the instance sets `file_copy_method:
clone` in its PostgreSQL parameters, every standby makes a full copy and
replication lags while it does. The controller reports it in the
`ReplicasCopyOnWrite` condition.

### Privileges

The plugin uses neither the superuser (CloudNativePG disables superuser
access by default) nor the application owner to make branches. It declares
one role per instance, with a CloudNativePG `DatabaseRole` named
`<cluster>-oe-branching`:

```yaml
apiVersion: postgresql.cnpg.io/v1
kind: DatabaseRole
spec:
  cluster: {name: orders-db}
  name: oe_branching
  login: true
  createdb: true                 # CREATE DATABASE
  inRoles:
    - pg_signal_backend          # terminate the source's sessions
    - app                        # owners of the branched databases
  passwordSecret: {name: orders-db-oe-branching}
  databaseRoleReclaimPolicy: delete
```

- `CREATEDB` lets it create databases. Copying a database that isn't a
  template requires owning it, and `OWNER app` requires being able to `SET
  ROLE app`: membership in the source's owner gives both. The controller
  adds the owner of each database it branches to `inRoles`, never a
  superuser or an operator role.
- `pg_signal_backend` lets it terminate other sessions, except superusers'.
- The plugin generates the password into a Secret labeled `cnpg.io/reload`.
  The `DatabaseRole` and the Secret are owned by the `Cluster`, so they go
  away with it.
- The role connects to an empty database it owns, `oe_branching`, declared by
  a CloudNativePG `Database` also named `<cluster>-oe-branching`. It can't use
  the source, which `CREATE DATABASE` needs free of sessions, nor `postgres`:
  CloudNativePG 1.31 and later revoke `PUBLIC`'s `CONNECT` on it.

Being a member of a database's owner is owning that database: the plugin's
access is limited to the databases users branched, and creating databases.
Memberships aren't revoked when branches are deleted, but memberships in
roles that no longer exist are dropped from `inRoles`: the operator grants
them all in one transaction, so a dropped role would block the others.

### Interplay with the provider and other plugins

- Branch databases aren't declared as CloudNativePG `Database` resources:
  the operator runs `CREATE DATABASE` without `STRATEGY` and couldn't clone.
- plugin-user-management lists branch databases as unmanaged databases. Its
  grants inside the database are copied with the data; database-level
  `CONNECT` grants aren't (PostgreSQL doesn't copy a database's ACL).
- `oe_branching` is declared by a `DatabaseRole`, so plugin-user-management
  lists it as a system user and never declares a user with that name.

## Instance branches on ZFS

A `Snapshot` branch is a new Instance whose volume is a ZFS clone of the
source's: created in about a second whatever the size, sharing every block
with the source until either side writes. Measured on LKE (3 ×
`g8-dedicated-8-4`, Debian 13, ZFS 2.3.9, OpenEBS ZFS LocalPV 2.11.2,
CloudNativePG 1.30.1, PostgreSQL 18.6) with a 12 GB pgbench database
(5.2 GB on disk with lz4), on the lab setup in [dev/zfs](../dev/zfs).

### How a branch is made

```mermaid
sequenceDiagram
  participant C as plugin controller
  participant S as source standby (or primary)
  participant K as Kubernetes / ZFS LocalPV
  participant P as provider + CloudNativePG
  C->>S: wait until replay_lsn ≥ primary's LSN at request time
  C->>S: CHECKPOINT (a restartpoint on a standby)
  C->>K: VolumeSnapshot of the instance's PVC (zfs snapshot, atomic)
  C->>P: Instance, 1 node, same size and storage class, bootstrapped from the snapshot
  P->>K: PVC from the snapshot (zfs clone, same node)
  P->>P: PostgreSQL starts: crash recovery from the snapshot's pg_wal
```

1. **Snapshot the standby when there is one.** Its restartpoint costs the
   primary nothing, the snapshot pins blocks on the standby's node, and the
   branch runs there, away from the primary. The plugin first waits until
   the standby has replayed the primary's WAL as of the request, so the
   branch has everything committed before it. Without a standby, it
   snapshots the primary.
2. **Checkpoint first.** A ZFS snapshot is crash-consistent, and
   CloudNativePG starts an instance from a snapshot that has no
   `backup_label` by running crash recovery from the snapshot's `pg_wal`,
   with no WAL archive. What the branch replays is the WAL since the last
   checkpoint, so a `CHECKPOINT` right before the snapshot keeps it short.
   The branching role needs `pg_checkpoint`, so PostgreSQL 15 or later.
3. **One volume.** The atomicity comes from one ZFS snapshot of one
   dataset: instances with a separate WAL volume (`walStorage`) need
   `pg_backup_start`/`pg_backup_stop` and a WAL archive instead, and are
   not supported by this method.
4. **The branch Instance** has 1 node and the source's provider, version,
   topology, engine resources, configuration and storage class and size
   (ZFS LocalPV clones can't be resized); backups, the proxy, synchronous
   replication and the data source are left out. It starts from the
   snapshot with the provider's `bootstrap.volumeSnapshot.name` engine
   parameter, which renders CloudNativePG's
   `bootstrap.recovery.volumeSnapshots.storage` with no `source`.
5. **Deleting** the branch deletes its Instance, then the VolumeSnapshot.
   ZFS can't destroy a snapshot that has clones; ZFS LocalPV retries until
   the clone is gone, but the VolumeSnapshot disappears from Kubernetes
   right away, so the order matters for accounting.

### Measured

| Case | Checkpoint | Snapshot | Branch ready¹ | Branch's own space |
|---|---|---|---|---|
| Standby of an idle source | 1.2 s (restartpoint) | 3.1 s | **21 s** | ~5 MB |
| Primary of an idle source | 13.8 s² | 3.2 s | **20 s** (PostgreSQL accepting connections after 10 s) | 5 MB of 5.2 GB |
| Primary under 1,700 tps, no checkpoint | — | 3.7 s | 131 s: 102 s replaying 3.9 GB of WAL, 10 s end-of-recovery checkpoint | 1.6 GB |
| Primary under 1,700 tps, checkpoint first | 30 s | 3.2 s | 41 s: 13 s replay, 12 s checkpoint | 330 MB |

¹ From creating the `Cluster` to its `Ready` condition. Of the ~20 s, the
volume clone takes about 1 s, CloudNativePG's snapshot-recovery job about
8 s, starting PostgreSQL 1–2 s; the rest is the operator noticing readiness.
² Buffers dirtied by a pgbench run that had just ended; on a source idle
for longer it's instant.

Through OpenEverest with the plugin (`POST /api/branches` to the branch
Instance `Ready`), a 3 GB source with a standby under 1,900 tps of pgbench:
**35–39 s**. The first branch of an instance also waits ~4 s for the
operator to create the branching role. Deleting the branch (Instance,
snapshot, ZFS clone) takes ~5 s. The Clone method on the same instance:
1.4 s, with standbys cloning too.

- Branch contents match the source at the snapshot exactly, writes to the
  branch don't reach the source, and the source keeps replicating.
- CloudNativePG gives the branch its own `app` credentials: the source's
  password doesn't work on it, so a branch has its own connection Secret.
- The branch has the source's system identifier. Its backups must not go
  to the source's backup path (CloudNativePG names it after the cluster,
  so they don't by default).
- Under heavy writes the cost is the disk, not ZFS: the checkpoint before
  the snapshot and the branch's end-of-recovery checkpoint write what's
  dirty. Snapshotting a standby keeps that off the primary.
- **Space** is shared both ways: the branch owns only what it writes, and
  the source's blocks that change after the snapshot stay allocated while
  the branch exists (6.6 GB here after 600,000 pgbench transactions), so
  branches need a lifetime.
- **Replicas** of a branch can't be clones: a ZFS clone lives on its
  source's node, and CloudNativePG creates a branch's replica with
  `pg_basebackup` on another node (4 minutes and a full copy of the 12 GB
  here). Branches are single-node.
- **Placement**: the branch runs on the snapshotted volume's node and
  needs room there. With `WaitForFirstConsumer` the scheduler's first pick
  can be another node; the volume binding fails once and the pod is
  rescheduled on the right one, a few seconds.
- `Clone` works on ZFS too: with `file_copy_method: clone`, the 12 GB
  database was cloned in 5.1 s (mostly the two checkpoints), sharing 3.4 GB
  through ZFS block cloning (`zfs_bclone_enabled=1`, the default in 2.3),
  on the standby as well.

### Requirements

- ZFS on the nodes. On LKE the lab installs `zfs-dkms` from Debian contrib
  with a privileged DaemonSet (about 2.5 minutes per node) and backs the
  pool with a file on the node's disk; production nodes need an image with
  ZFS and a dedicated disk, and lose their volumes when recycled.
- OpenEBS ZFS LocalPV with a thin-provisioned StorageClass
  (`thinprovision: "yes"`, otherwise every clone reserves its full size) and
  a VolumeSnapshotClass.
- Instances on that StorageClass, PGDATA and WAL on one volume.
- Provider support for bootstrapping from a VolumeSnapshot.

## Reset, restore points, rollback and promote

What makes branches useful beyond a copy, as in Neon: throw a branch's work
away (**reset**), mark a point to come back to (**restore point**), go back
to it (**rollback**), and keep a branch's work (**promote**). Both methods
implement them, behind an `Operations` interface next to `Engine`.

### Resources

- **`RestorePoint`**: `spec.instanceRef`, `spec.method` (`Snapshot`, the
  whole instance; `Clone`, one `spec.database`). The status lists the
  VolumeSnapshot of each instance, which was the primary, or the hidden
  database and its OID. Deleting it deletes what it keeps (finalizer).
- **`Operation`**: `spec.type` `Reset` | `Promote` (`branchRef`) |
  `Rollback` (`restorePointRef`), immutable. The controller runs the
  operations of an instance one at a time, in creation order, and records
  each step done in `status.progress`, so a restarted or re-queued
  reconcile resumes where it stopped and never repeats a step. A swap
  records the PVC it replaces by UID, so rolling back to the same restore
  point twice replaces the volumes twice. Branches and restore points that
  an unfinished operation uses can't be deleted through the API, and their
  finalizers wait for it; once begun, an operation finishes even if they
  are being deleted. Operations
  and restore points are read past the controller's cache: a stale read ran
  a finished promotion again during testing.
- The API creates them (`POST /api/branches/{name}/reset` and so on), after
  checking the caller may change the instance whose data is replaced, with
  a dry-run `PATCH` through the Everest API as the caller.

### PEAT: native history requests

The PEAT engine creates a child `Instance` with `spec.parameters.parent`.
Reset patches that child with a unique `parameters.reset` token. Rollback
patches the target Instance with `parameters.restore.id`, its own name as
`source`, and the restore point's RFC 3339 timestamp as `at`. Both operations
poll the OpenEverest connection Secret for provider-published
`repoint.request`, `repoint.state` and `repoint.message`; they do not call
PEAT's control API directly.

A PEAT restore point is deliberately metadata-only: its `createdAt` timestamp
selects the retained native timeline. Creation and deletion do not copy or
remove data, so their cost is independent of database size. PEAT still owns
history retention and refuses points outside its available window. The
engine implements `PromoteChecker` because PEAT refuses an arbitrary branch
as an in-place restore source.

### Snapshot: swapping volumes

All three operations of the Snapshot method replace an instance's volume
with one made from a VolumeSnapshot, the same way:

```mermaid
sequenceDiagram
  participant C as plugin controller
  participant P as CloudNativePG
  participant K as Kubernetes / ZFS LocalPV
  C->>P: smartShutdownTimeout=0 (kept in an annotation), then cnpg.io/hibernation=on
  P->>P: stop the instances (fast shutdown, checkpoint), keep the PVCs
  C->>K: keep the old PV (Retain) if a snapshot of it is still needed
  C->>K: delete the PVC, create one with the same name, labels and annotations from the snapshot
  C->>P: cnpg.io/hibernation=off, smartShutdownTimeout put back
  P->>P: start the instances on the new volumes (same names: same endpoint, Secrets, roles)
```

- **Fast shutdown.** CloudNativePG stops an instance with a smart shutdown,
  which waits up to `smartShutdownTimeout` (180 s by default) for clients to
  disconnect; pooled clients don't, and kept writing to data the swap
  discards. The plugin sets it to 0 before hibernating (keeping the value in
  the `plugin-branching.plugins.openeverest.io/smart-shutdown-timeout`
  annotation) and puts it back on wake-up: a rollback with 16 connected
  clients went from 3m23s to 23 s, the same ~20 s of downtime.
- **Hibernation** is CloudNativePG's: the provider leaves the annotation
  alone (server-side apply). It is the one way to stop every instance
  while keeping the Cluster, its Services and Secrets. The Instance shows
  `Provisioning` meanwhile and `Ready` about 25 s after waking.
- **Credentials**: CloudNativePG sets the owner's password from the
  Cluster's Secret on every start, so a branch keeps its credentials when
  its data comes from the source, and the source keeps its own after a
  promotion.
- **Retaining volumes**: ZFS LocalPV destroys a volume with
  `zfs destroy -r`, its snapshots included. Before deleting a PVC whose
  volume a VolumeSnapshotContent refers to, the plugin sets its PV to
  `Retain` and labels it `retained-from: <cluster>`; it switches such PVs
  back to `Delete` once released and no snapshot refers to them. In ZFS
  lineage terms, a clone pins its origin snapshot and the snapshot its
  volume: space is freed only once clones and snapshots are gone, so
  restore points cost space as the instance diverges from them.
- **Collecting leftovers**: after each swap, and once a deleted restore
  point's or branch's snapshots are gone from the storage, the plugin
  deletes the snapshots finished operations took (a promoted branch's,
  labeled `operation-uid`) that no PVC was made from any more, then
  releases the retained volumes no snapshot refers to.

**Reset** checkpoints a caught-up standby of the source (as for creating a
branch), snapshots it, swaps the branch instance's volume, and deletes the
branch's previous snapshot.

**Restore point** snapshots the standbys, after a checkpoint, and waits for
those snapshots before the primary's: every standby's snapshot is then at
or behind the primary's, so after a rollback they resume streaming from it
rather than being ahead of it.

**Rollback** swaps every instance's volume for its snapshot in the restore
point. It refuses when the primary changed since (switch over first): the
old primary's data would come back as a standby. Instances without a
snapshot (added since) get an empty volume and are rebuilt by
CloudNativePG with `pg_basebackup`.

**Promote** takes a restore point of the source first, then snapshots the
branch's primary, swaps the source primary's volume for it and drops the
standbys' volumes, which CloudNativePG rebuilds from the new primary: a
full copy, about 40 s for 3 GB on LKE. The branch's snapshots are kept
(the promoted volume is a clone of them). The branch is marked `Promoted`;
deleting it deletes its Instance but never the source.

### Clone: renaming databases

**Reset** drops the branch database (after checking its OID or comment)
and clones the source again. **Restore point** clones the database into
`<db>_rp_<hash>`. **Rollback** renames the database aside, clones the
restore point back under its name, and drops the aside one. **Promote**
renames the source aside, renames the branch database to the source's
name, clears the branch's comment so deleting the Branch doesn't drop it,
and drops the aside one (the restore point taken first keeps it). Renames
terminate the database's sessions and retry while clients reconnect.

Both record the OID of the database they set aside and drop the aside
database only if it still has it. Promote checks the branch database (its
OID) before renaming anything, and if the branch database changed after
the source was set aside, it puts the source back and fails: a failed
promotion leaves the source under its name. A rollback of a branch's own
database keeps the branch's comment on the restored database and records
the replaced and restored OIDs (`replaced.oid`, `restored.oid` in the
Operation's progress); the operation controller moves the Branch with the
replaced OID to the restored one, so it can still be reset, promoted and
dropped. A Clone Branch being deleted waits for unfinished rollbacks on its
instance, which may be moving it.

### Measured

On the LKE lab, `orders` with a primary and a standby, 3 GB:

| | Snapshot | Clone |
|---|---|---|
| Reset | 21–22 s | 3–4 s |
| Restore point | 6–8 s | 1.6 s |
| Rollback | 19–24 s | 1.9 s |
| Promote | 30–33 s, standbys rebuilt about 40 s later | 2.8 s |
| Undo a promotion (rollback) | about 35 s | 1.8 s |

The Snapshot timings are mostly CloudNativePG stopping and starting the
instances; the snapshots and clones themselves take a second or two.

### Caveats

- Snapshot operations restart the instance: every client is disconnected.
- Roles created on the source after the branch point aren't on a promoted
  branch.
- With backups and WAL archiving enabled, a rollback or promote rewinds the
  instance under its archive (same timeline, older data). Not handled yet:
  take a new full backup after; the provider would need to start a new
  timeline or archive path.
- Restore points are plugin-side for now. OpenEverest's backups could keep
  them once a backup storage can be a VolumeSnapshotClass
  (openeverest/openeverest#3509) and the provider can restore in place and
  into another instance.

## MariaDB instance branches

`provider-mariadb` × `Snapshot`
([backend/internal/engine/mariadb](../backend/internal/engine/mariadb)), on
the provider's `bootstrap.volumeSnapshot.name` parameter, which renders the
operator's `bootstrapFrom.volumeSnapshotRef` and requires the snapshot to be
annotated `provider-mariadb.openeverest.io/bootstrap-instance`.

- **What to snapshot.** Replication: a ready replica, once
  `MASTER_GTID_WAIT` says it applied the primary's `gtid_binlog_pos` as of
  the request (recorded in the Branch's `targetLSN`). Galera: the last ready
  node, after a read with `wsrep_sync_wait = 1`. Standalone: the node. The
  snapshot is crash-consistent: InnoDB recovers it as after a crash, with no
  lock on the source.
- **The branch** is a standalone Instance with the source's engine
  configuration (`tls.galeraSSTEnabled` dropped); proxies and monitoring
  are left out. Once it runs, the plugin runs `RESET SLAVE ALL` on it: a
  replica's data holds the source's replication settings and `repl` user,
  and `START SLAVE` would otherwise connect the branch to production.
- **Root's password travels with the data** (`mysql.global_priv`), and
  mariadb-operator's probes and SQL connect as root. The plugin records the
  root password with each snapshot (`<snapshot>-root`, a Secret the
  VolumeSnapshot owns). provider-mariadb starts a branch with the source's
  root password, then replaces it once the MariaDB is ready and keeps the
  Instance `Provisioning` until the pods run with the new one. For a swap,
  the plugin sets the snapshot's root password on the instance's Secret and
  the operator's copy (`internal-<name>`) while it's stopped, and asks
  provider-mariadb to replace it when the data is another instance's
  (reset, promote). The plugin connects as root for its SQL: a
  least-privilege user would itself travel with the data, and the plugin
  manages root's password anyway.
- **Users, grants, databases.** The operator applies its `User`, `Grant`
  and `Database` resources every 10 hours; after a swap the plugin
  annotates them so it applies them to the new data at once: the instance's
  user keeps its password, and a rolled-back instance gets back users made
  since the restore point.
- **Stopping.** mariadb-operator has no hibernation
  (mariadb-operator/mariadb-operator#2028 asks for one, with
  CloudNativePG's annotation as the model). The plugin sets the MariaDB's
  `spec.suspend` (the provider doesn't own it) and scales the StatefulSet to
  0, then scales it back and resumes. The MariaDB's status is stale while
  the operator is paused: the swap is done once every pod is ready.
- **Promote** puts a clone of the branch on every node of the source (the
  operator can't rebuild replicas without backup storage); the operator
  reconfigures replication on start. On node-local copy-on-write storage
  they all run on the branch's node: it needs room for them. Rolling back to
  the restore point taken first puts each node back on its own volume.
- **Node capacity.** A volume made from a snapshot on node-local storage
  lives on the snapshot's node, and so must its pod. The volume's node is
  read from the PV's required node affinity, not the PVC's
  `volume.kubernetes.io/selected-node`: for a clone, ZFS LocalPV ignores the
  scheduler's pick, which the annotation records. Before snapshotting for a
  branch or reset, the plugin picks a candidate (replicas, then the
  primary; Galera nodes from the last) whose node's allocatable CPU and
  memory, less the requests of its pods, fit the branch's requests, and
  waits with `InsufficientCapacity` when none does. Promote adds up the
  requests of the source's pods that will run on the branch's node (all of
  them, or the bootstrap node's for Galera) and fails before the restore
  point if they don't fit, and again before the source stops: a promotion
  whose pods can't be scheduled leaves the source down, its primary serving
  the branch's data with the branch's credentials. During a swap,
  `Unschedulable` pods are reported in the operation's message. Measured on
  LKE before the check: a 51.5 GB promote waited 9m53s with the instance
  down until another instance was deleted.
- **Galera** rollback and promote restart the cluster from one node: the
  restore point's primary, or for promote the node already on the branch's
  node (the primary if none is), so that only that node moves. The others
  get empty volumes, made on the node of the volume each replaces, and copy
  its data (SST) when they join. Swapped-in volumes
  look like a crash of every node (`seqno: -1`, no node safe to bootstrap),
  and with every node's `gvwstate.dat` Galera re-forms the cluster on its
  own (`pc.recovery`) with an unknown state: the nodes record position
  `00000000-…:0`, the operator's recovery finds no node to bootstrap from
  (its agent refuses a zero UUID), and the instance stays `Provisioning`.
  Nodes snapshotted one after another could also hold different data. So
  the plugin sets `spec.galera.recovery.forceClusterBootstrapInPod` while
  the cluster is stopped, waits for `GaleraReady` (with the recovery's
  `podsRestarted`), then removes it, for later recoveries to pick the most
  advanced node. The other nodes lose copy-on-write until rebuilt another
  way, like CloudNativePG standbys after a promote.

Measured on LKE (ZFS LocalPV, mariadb-operator 26.10.2, MariaDB 12.3), a
2-node replication instance with 4.5 GB:

| | Took |
|---|---|
| Branch | 67–72 s, of which about 30 s replacing the root password |
| Reset | 55–60 s |
| Restore point | 6 s |
| Rollback | 50–80 s |
| Promote | about 80 s once the branch's node had room |
| Undo a promotion (rollback) | 52 s |

Rolling back a Galera cluster (lab, by hand, before the forced bootstrap)
took 175 s, and on a local k3d cluster it left the cluster unable to
recover (see **Galera** above). With the forced bootstrap, on k3d with the
CSI hostpath driver: rollback 2m12s, promote 2m45s, undoing the promotion
2m54s, for a 3-node cluster with little data.

## SQL Server instance branches

`provider-mssql` × `Snapshot`
([backend/internal/engine/mssql](../backend/internal/engine/mssql)), on the
provider's `bootstrap.volumeSnapshot.name` parameter, which renders the
mssql-operator's `spec.bootstrap.volumeSnapshot` and requires the snapshot to
be annotated `provider-mssql.openeverest.io/bootstrap-instance`.

- **What to snapshot.** An Availability Group: a SYNCHRONIZED, connected
  secondary, once the `last_hardened_lsn` of each of its databases reaches
  the primary's as of the request (recorded in the Branch's `targetLSN` as
  `db=lsn,…`); SQL Server redoes the hardened log when the copy starts. A
  standalone instance, or a group without such a secondary: the instance,
  after a `CHECKPOINT` of every database to keep that redo short. The
  snapshot is crash-consistent; no freeze, as long as data and log are on
  one volume (instances with separate volumes are refused).
- **The copied `master`.** It holds the source's Availability Groups,
  endpoints and certificates, the operator's S3 backup credentials, Agent
  jobs and server name. Measured on LKE: a copy of an AG secondary started
  as is rejoined the source's group as that replica, and the production
  primary's session to its real secondary dropped every 10–20 s. The
  mssql-operator therefore starts every copy fenced (a NetworkPolicy
  denying egress and all ingress but its own, no DNS, HADR on, Agent off),
  force-promotes and drops the copy's groups locally, drops endpoints, the
  AG certificate and the S3 credentials, disables Agent jobs, renames the
  server to its pod name, then restarts it unfenced. The Instance is
  `Provisioning` until then, so the plugin's wait for `Ready` covers it. It
  does the same after every swap of a branch's volume.
- **SA password.** It travels with the data. The plugin records the
  operator's `<instance>-sa-applied` password with each snapshot
  (`<snapshot>-sa`, a Secret the VolumeSnapshot owns), gives it to a
  branch as provider-mssql's `everest-secrets-<branch>-bootstrap`, and, for
  a swap, sets it in `<instance>-sa-applied` while the instance is paused.
  The operator logs in with it and switches SA to the instance's own.
- **The branch** is a standalone Instance in the Developer edition with the
  source's version, image, configuration and storage; AG settings and
  backups are left out.
- **Stopping** uses the operator's `spec.paused`: it checkpoints, stops the
  pods and keeps everything else. Ready means the operator reports `Ready`
  with no pause and no clean-up in progress.
- **Not yet:** restore points and rollback of Availability Groups (their
  replicas' volumes would have to be swapped together), and promote: the
  branch's data was cleaned up as a copy (another server name, disabled
  jobs, no backup credentials), which the source must not inherit. The
  engine implements `engine.PromoteChecker`, so the controller refuses a
  promotion before taking the restore point that would come first.

Measured on LKE (ZFS LocalPV, mssql-operator with bootstrap, SQL Server
2025), sources with 2 million rows under write load:

| | Took |
|---|---|
| Branch of a standalone instance | 36–39 s |
| Branch of an AG secondary | 37 s; no disconnection in the source's group |
| Restore point | 3 s |
| Rollback | 24 s |
| Reset | 29 s |
| Delete a branch | 9–14 s |

## API

Served under `/v1/clusters/{cluster}/plugins/plugin-branching`. Every
endpoint takes `?namespace=&instance=`.

| Endpoint | Body | Returns |
|---|---|---|
| `GET /api/branches` | | `{branches, canManage, instance?, instanceError?, restorePoints, operations}`; `instance.methods` tells which methods can branch the instance, and why not |
| `POST /api/branches` | Clone: `{name, sourceDatabase, database?, sourceConnections?}`; Snapshot: `{name, method: "Snapshot", instanceName?}` | `201` branch |
| `DELETE /api/branches/{name}` | | `204` |
| `POST /api/branches/{name}/reset`, `/promote` | | `201` operation |
| `POST /api/restore-points` | `{name?, method?, database?}` | `201` restore point |
| `DELETE /api/restore-points/{name}` | | `204` |
| `POST /api/restore-points/{name}/rollback` | | `201` operation |

| Action | Requires (Everest RBAC) |
|---|---|
| See the tab | access to the plugin (`plugins`, `*`, `<cluster>/plugin-branching`) |
| List branches | `read` on the instance |
| Create and delete branches | `read-connection` on the instance: a branch copies the source's data, which whoever can read the instance's credentials can already do |
| Create a Snapshot branch | also the right to create that Instance: the API dry-runs its creation through the Everest API as the caller, which also runs the provider's admission checks |
| Delete a Snapshot branch | also the right to delete its Instance: the API deletes it through the Everest API as the caller, then the Branch |
| Reset a branch, create a restore point | `read-connection` on the instance; resetting a Snapshot branch also the right to update the branch Instance |
| Promote a branch, roll back, delete a restore point | also the right to update the instance, whose data is replaced, or the copy of its data from before (dry-run `PATCH` as the caller) |

Snapshot branches are Instances created by the plugin's service account.
With `kubectl`, Kubernetes RBAC on `branches`, `restorepoints` and
`operations` applies instead: whoever may create a `Branch` may have an
Instance made, and an `Operation` replaces an instance's data, so grant
them like `instances`.

The plugin acts on the cluster it runs in, so requests for another
`k8sCluster` are refused (chart value `k8sCluster`, default `main`).

## Failure handling

| Situation | Result |
|---|---|
| Not PostgreSQL 18 | `Failed`, `UnsupportedVersion` |
| Source missing: it may be made by something applied along with the branch, such as a branch of a branch or a restore point of one | `Pending`, `InvalidSource`, retried every 10 s |
| Source a system database, or owned by a superuser or operator role | `Failed`, `InvalidSource` |
| The branch's database name is taken | `Failed`, `DatabaseExists` |
| Source in use with `sourceConnections: Fail`, or clients reconnect faster than the retries | `Pending`, `SourceBusy`, retried with backoff |
| Cluster not ready, role not applied yet | `Pending`, retried |
| Crash or timeout between `CREATE DATABASE` and the status update | the next reconcile finds the database with the branch's comment, or without a comment once `createStartedAt` is set, and adopts it; deleting the Branch drops a database that has its comment |
| Branch database dropped by hand | `Failed`, `DatabaseMissing`; deleting the `Branch` then succeeds |
| Snapshot branch Instance not converged (its `Ready` condition isn't `True`, or `status.observedGeneration` is behind) | `Pending`, `InProgress`, with the `Ready` condition's message and reason |
| Node-local storage and no snapshot candidate's node has room for the branch (MariaDB) | `Pending`, `InsufficientCapacity`, before anything is changed; retried |
| Promote whose pods wouldn't fit on the branch's node (MariaDB) | Operation `Failed`, `InsufficientCapacity`, before the restore point, or before the source stops; nothing changed |
| Snapshot branch Instance `Stalled` (OpenEverest says only a person can fix it) | `Failed`, `InstanceStalled`, retried: the branch becomes `Ready` if the Instance recovers. During an operation (MariaDB's root password rotation after a swap) it stays pending instead, because a failed operation is final and the swap is already done |

## Roadmap

1. `Clone` for CloudNativePG: resource, controller, API, tab (done).
2. `Snapshot` on ZFS LocalPV (done): the provider accepts a VolumeSnapshot
   as an Instance's data source; the plugin snapshots the standby (or
   primary) after a checkpoint, creates the branch Instance, and deletes
   both in order, and resource overrides for branch instances
   (`spec.resources`). Next: branch expiry, since branches pin the
   source's space.
3. Preflight hints: copy-on-write storage (the volume's file system or
   storage class).
4. `Clone` for Percona PostgreSQL.
5. `Backup`: a new Instance from `Instance.spec.dataSource`, with
   point-in-time recovery, for storage without copy-on-write snapshots.
6. Reset, restore points, rollback and promote (done, both methods).
7. Restore points as OpenEverest backups, once backup storage can be a
   VolumeSnapshotClass and the provider restores in place.
8. `Snapshot` for provider-mariadb (done), with reset, restore points,
   rollback and promote. Next: the operator's hibernation once it exists,
   and rebuilding a promoted instance's replicas on their own nodes when it
   has backup storage.
9. Swaps through `Instance.spec.suspend` (openeverest/openeverest#3591)
   once providers implement it, instead of operator-specific stops.
10. `Snapshot` for provider-mssql (done), with reset, and restore points
    and rollback of standalone instances. Next: promote, once the operator
    can hand a cleaned-up copy back to its source (server name, jobs,
    credentials), and restore points of Availability Groups.
