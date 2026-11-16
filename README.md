# plugin-branching

OpenEverest plugin to branch databases on the fly: a writable copy of a
database, as of now, made in seconds, to develop against, test a migration,
debug with production-like data or give a preview environment its own
database.

Branches are declared as Kubernetes resources, `Branch`, created from the
**Branches** tab on the instance page or with `kubectl`/GitOps. The plugin
makes the branch, reports how it went in the status, and drops the branch
database when the resource is deleted.

Two methods, both copy-on-write when the storage allows it:

- **`Clone`**: a new database in the same instance, with PostgreSQL 18's
  `file_copy_method = clone`. On XFS, Btrfs or ZFS it takes milliseconds to
  seconds and no extra space, whatever the size of the source.
- **`Snapshot`**: a new single-node instance of its own, started from a
  volume snapshot of the source (a standby's when there is one). On OpenEBS
  ZFS LocalPV it's ready in about 20–40 seconds, whatever the size, and
  shares the data with the source until either writes.

See [docs/architecture.md](docs/architecture.md) for the design, the
measurements and the trade-offs.

| Provider | Methods |
|---|---|
| `provider-cloudnative-pg` | `Clone` (PostgreSQL 18+, CloudNativePG 1.30+); `Snapshot` (storage with a VolumeSnapshotClass, the provider's `bootstrap.volumeSnapshot`) |
| `provider-mariadb` (`mariadb`) | `Snapshot` (storage with a VolumeSnapshotClass, the provider's `bootstrap.volumeSnapshot`); MariaDB has no in-instance database copy, so no `Clone`. See [MariaDB](#mariadb) |
| `provider-mssql` (`mssql`) | `Snapshot` (storage with a VolumeSnapshotClass, provider-mssql v0.1.17+, which bundles mssql-operator v0.1.17); reset, restore points and rollback on standalone instances; no promote yet. See [SQL Server](#sql-server) |
| `provider-percona-xtradb-cluster` (`percona-xtradb-cluster`) | `Snapshot` (storage with a VolumeSnapshotClass, the provider's `bootstrap.volumeSnapshot`, Percona Operator for MySQL based on PXC 1.20+); create, delete, reset, restore points and rollback; no promote yet. See [Percona XtraDB Cluster](#percona-xtradb-cluster) |

## Branch

```yaml
apiVersion: plugin-branching.plugins.openeverest.io/v1alpha1
kind: Branch
metadata:
  name: feature-x
  namespace: team-a            # the instance's namespace
spec:
  instanceRef:
    name: orders-db            # immutable
  source:
    database: app              # immutable
  database: app_feature_x      # immutable
  # method: Clone              # the default
  # sourceConnections: Terminate   # or Fail
  # deletionPolicy: Delete         # or Retain
status:
  phase: Ready                 # Pending | Creating | Ready | Resetting | Promoted | Failed | Deleting
  database: app_feature_x
  owner: app
  createdAt: "2026-11-10T13:20:01Z"
  duration: 412ms
  terminatedConnections: 1
```

- The branch database has the same owner as its source: connect to it with
  the source's credentials, only the database name changes.
- PostgreSQL copies a database only while nobody else is connected to it.
  `sourceConnections: Terminate` (the default) disconnects the source's
  clients for the duration of the copy; `Fail` waits until the source is
  idle.
- Deleting the Branch drops its database (`deletionPolicy: Delete`) or
  keeps it (`Retain`). Branches are owned by their Instance.
- A branch can be the source of another branch.

A `Snapshot` branch is an Instance:

```yaml
spec:
  instanceRef:
    name: orders-db
  method: Snapshot
  instanceName: orders-db-pr-42    # the branch Instance, in the same namespace
```

- The plugin waits for a standby to replay what the primary had when the
  branch was requested, checkpoints it, snapshots its volume, and creates
  the Instance from the snapshot: one node, with the source's version,
  configuration, resources and storage, and credentials of its own. Without
  a standby it snapshots the primary.
- The branch Instance appears in OpenEverest like any other, and the tab
  links to it. Deleting the Branch deletes the Instance, then the snapshot.
- PGDATA and WAL must be on one volume (no `walStorage`), and the
  PostgreSQL version 15 or later (to checkpoint without a superuser).
- The snapshot is named `<instanceName>-<hash of the Branch's UID>` and
  annotated for the branch Instance only: provider-cloudnative-pg starts an
  Instance from a snapshot only when it's annotated for it, which users of
  the Everest API can't do. Deleting a Branch with `deletionPolicy: Retain`
  keeps the Instance and its snapshot. Snapshot branches are deleted with
  their source, Instance first, then snapshot.

See [examples/branch.yaml](examples/branch.yaml) and
[examples/branch-snapshot.yaml](examples/branch-snapshot.yaml).

## Storage and replicas

- `Clone` shares the source's blocks only on file systems with reflinks:
  XFS (`reflink=1`, the default of modern `mkfs.xfs`), Btrfs, ZFS 2.2+.
  Most CSI drivers format volumes as ext4 unless the StorageClass sets
  `csi.storage.k8s.io/fstype: xfs`; on ext4 a branch is a full copy, made by
  the kernel.
- On ZFS, a `Clone` branch takes no space in the pool, but it counts in full
  against the instance's volume size, the ZFS quota: a 1.5 GB database
  (277 MB with lz4) adds 277 MB to the volume's usage per branch, on the
  primary and on each standby. When the volume is full PostgreSQL stops on
  all of them, though the pool has room, and branches can't be deleted until
  it runs again. ZFS volumes are thin-provisioned, so size them for the
  databases and all their branches: a larger size costs no disk. The create
  dialog warns about it. To recover, raise the instance's storage size; the
  pods start again within a minute. XFS and Btrfs count shared blocks once.
- Standbys replay a branch with their own `file_copy_method`. Set it in the
  instance's PostgreSQL parameters so they clone too, otherwise they copy
  every branch in full; the tab and the `ReplicasCopyOnWrite` condition
  warn about it:

  ```yaml
  spec:
    components:
      engine:
        parameters:
          postgresql:
            parameters:
              file_copy_method: clone
  ```

## Reset, restore points, rollback and promote

The usual loop, for a developer or an agent: branch, work on the branch,
throw the work away or keep it.

| | What it does | Snapshot (instance) | Clone (database) |
|---|---|---|---|
| **Reset** a branch | the branch gets a fresh copy of its source, as of now | the branch Instance restarts on a new snapshot of the source: same Instance, endpoint and credentials | the branch database is dropped and cloned again |
| **Restore point** | a point to come back to, before a risky change | a snapshot of every instance's volume (standbys first) | a hidden clone of one database, `<db>_rp_<hash>` |
| **Rollback** | the instance, or database, goes back to a restore point | every instance restarts on its volume from the restore point | the database is replaced with a clone of the restore point |
| **Promote** a branch | the source gets the branch's data | the source's primary restarts on a snapshot of the branch; its standbys are rebuilt from it | the branch database is renamed to the source's name, which is set aside and dropped |

Promoting takes a restore point of the source first,
`<instance>-before-<branch>-<hash>`: rolling back to it undoes the
promotion. The source keeps its endpoint and credentials either way, and
the promoted branch stays, marked `Promoted`, until deleted (deleting it
never touches the source).

From the tab: the branch menu (**Reset**, **Promote**, **Delete**), the
**Restore points** section (**Create restore point**, then **Roll back** or
**Delete**), and **Recent operations**. With `kubectl`, a `RestorePoint`,
and an `Operation` for the rest:

```yaml
apiVersion: plugin-branching.plugins.openeverest.io/v1alpha1
kind: Operation
metadata:
  generateName: promote-feature-x-
  namespace: team-a
spec:
  instanceRef:
    name: orders-db
  type: Promote        # Reset | Promote (branchRef) | Rollback (restorePointRef)
  branchRef:
    name: feature-x
status:
  phase: Succeeded     # Pending | Running | Succeeded | Failed
  restorePoint: orders-db-before-feature-x-1a2b3c
  duration: 29.534s
```

Operations on an instance run one at a time, in creation order. See
[examples/restore-point.yaml](examples/restore-point.yaml) and
[examples/operations.yaml](examples/operations.yaml).

Measured on LKE with ZFS LocalPV (a 2-node `orders` instance, 3 GB):

| | Snapshot | Clone |
|---|---|---|
| Reset | 21–22 s | 3–4 s |
| Restore point | 6–8 s | 1.6 s |
| Rollback | 19–24 s | 1.9 s |
| Promote | 30–33 s, plus the standbys' rebuild in the background | 2.8 s |

Things to know:

- Snapshot operations restart the instance (CloudNativePG hibernation):
  its clients are disconnected for the duration. The plugin hibernates with
  a fast shutdown (`smartShutdownTimeout` is set to 0 for the swap, then put
  back), so it doesn't wait up to 3 minutes for pooled clients to
  disconnect. Clone operations disconnect the database's sessions only.
- A rollback needs the instance's primary to be the one the restore point
  was taken on: switch over first otherwise. Instances added since are
  rebuilt from the primary.
- Promote rebuilds the source's standbys with a full copy (pg_basebackup).
- Roles created on the source after the branch was made aren't on the
  branch, so not on the source after promoting it.
- With backups enabled, a rollback or promote rewinds the instance under
  its WAL archive; take a new full backup after.
- On ZFS, a volume made from a snapshot keeps it, and the snapshot keeps
  the volume it was taken of: the plugin retains replaced volumes that
  restore points still need (label
  `plugin-branching.plugins.openeverest.io/retained-from`) and releases them
  once their snapshots are deleted. Delete restore points you don't need.

## MariaDB

The `Snapshot` method, and reset, restore points, rollback and promote,
work the same for `provider-mariadb` instances (standalone, replication or
Galera), with these differences:

- A branch is snapshotted from a replica once it has applied the primary's
  transactions as of the request (`MASTER_GTID_WAIT`), or from a Galera node
  after a `wsrep_sync_wait` read. The branch is a standalone instance; the
  plugin clears the replication settings a replica's snapshot carries
  (`RESET SLAVE ALL`).
- Root's password is in the data. The plugin records it with every
  snapshot and gives it to the instance the snapshot's volume goes to;
  when that's another instance's data (branch, reset, promote),
  provider-mariadb replaces it once the instance runs (one restart of a
  standalone node). Branches never share their source's root password; the
  user password (`everest`) stays the instance's own.
- mariadb-operator has no hibernation yet
  (mariadb-operator/mariadb-operator#2028): to replace volumes the plugin
  pauses the operator (`spec.suspend`) and scales the StatefulSet to 0.
  Afterwards it has the operator apply the instance's users, grants and
  databases again.
- Promote gives every node of the source a clone of the branch: on storage
  that clones on the snapshot's node, such as ZFS LocalPV, they all run on
  the branch's node, which needs room for them, until rolled back or
  rebuilt.
- Galera: rollback and promote restart the cluster from one node, the
  restore point's primary or the one given the branch; the other nodes get
  empty volumes and copy its data (SST) as they join, so every node has the
  same data. The plugin has the operator bootstrap from that node
  (`spec.galera.recovery.forceClusterBootstrapInPod`) and clears it once the
  operator reports Galera ready.
- The Branches tab shows on MariaDB instances, with instance branches only.
- Instance deletion must delete its volumes for a deleted branch to free
  its snapshot (openeverest/provider-mariadb#126); the plugin deletes a
  branch's leftover PVCs otherwise.

Measured on LKE with ZFS LocalPV (a 2-node replication instance, 4.5 GB):
branch 67–72 s (including the root password rotation), reset 55–60 s,
restore point 6 s, rollback 50–80 s, promote about 80 s. On a local k3d
cluster with the CSI hostpath driver (small data), a 3-node Galera
rollback took 2m12s and a promote 2m45s.

## SQL Server

The `Snapshot` method works for `provider-mssql` instances, standalone or
Availability Groups, with these differences:

- A branch of an Availability Group is snapshotted from a synchronized
  secondary once it has hardened the primary's log as of the request (the
  databases' `last_hardened_lsn`, recorded in the Branch's `targetLSN`), or
  from the primary when no secondary qualifies; a standalone instance after
  a `CHECKPOINT`. The branch is a standalone instance in the Developer
  edition, free for development and testing, whatever the source's.
- The copied `master` database describes the source: its Availability
  Groups, endpoints and certificates, backup credentials, Agent jobs and
  server name. The mssql-operator starts the branch fenced (no network but
  the operator's, no DNS) and cleans it up before it serves: started as is,
  a copy of an Availability Group secondary rejoins the source's group and
  disrupts it. It does so again after every reset or rollback of a branch.
  Agent jobs are disabled on branches.
- The SA password is in the data. The plugin records it with every
  snapshot and gives it to the instance the snapshot's volume goes to; the
  operator logs in with it and switches SA to the instance's own password,
  so branches never share their source's.
- To replace volumes the plugin pauses the instance with the operator's
  `spec.paused` (a checkpoint, then the pods stop).
- Reset works for every branch; restore points and rollback for standalone
  instances, sources and branches. Restore points and rollback of
  Availability Groups, and promote, aren't supported yet: a promoted branch
  would bring its cleaned-up copy (another server name, disabled jobs, no
  backup credentials) into the source. The plugin refuses them before
  taking any snapshot.
- Separate data and log volumes can't be branched: their snapshots aren't
  taken at the same instant.

Measured on LKE with ZFS LocalPV, with the sources under write load
(2 million rows, SQL Server 2025): a branch of a standalone instance Ready in
36–39 s, of an Availability Group's secondary 37 s with no disconnection in
the source's group, a restore point 3 s, a rollback 24 s and a reset 29 s.

## Percona XtraDB Cluster

The `Snapshot` method works for `provider-percona-xtradb-cluster` instances
(the Percona Operator for MySQL based on Percona XtraDB Cluster), with
these differences:

- Promote isn't supported yet: the plugin refuses it before taking any
  snapshot.
- A branch is snapshotted from a Synced Galera node
  (`wsrep_local_state_comment`) after a `wsrep_sync_wait` read, so it has
  applied what the cluster committed before the request. The plugin prefers
  the highest ordinal: HAProxy sends writes to `<instance>-pxc-0`.
- The branch is a one-node cluster with one proxy (same type), started from
  the snapshot (`spec.components.engine.parameters.bootstrap.volumeSnapshot.name`).
  The snapshot's node had been running, so the branch starts as after a
  crash: the plugin relies on the operator's automatic full-crash recovery
  (`spec.pxc.autoRecovery`, on by default) to bootstrap it. It's its own
  Galera cluster and can't join the source's.
- The system users' passwords (root, operator, monitor, xtrabackup,
  replication, proxyadmin) are in the data. The plugin records them with
  every snapshot (Secret `<snapshot>-users`) and gives them to the instance
  the snapshot's volume goes to as the operator's `internal-<instance>`
  Secret; the operator logs in with them and changes them to the instance's
  own (`everest-secrets-<instance>`, which it generates for a branch), so
  branches never share their source's passwords (except proxyadmin with
  HAProxy: the operator changes it only with ProxySQL, which uses it). A
  branch is Ready once they're changed.
- The branch keeps the source's `server_uuid` and Galera state UUID.
- Reset works for one-node branches only. To replace the volume, the plugin
  pauses the cluster (`spec.pause`), swaps the PVC, sets the new data's
  passwords, clears the operator's record of its last recovery
  (`status.recovery`: the new data's Galera position is unrelated to it, and
  the operator refuses to recover a position that went back), and resumes
  it. The Instance isn't changed.
- A restore point is one snapshot, of `<instance>-pxc-0`, taken once it's
  Synced and after a `wsrep_sync_wait` read, with its passwords. A rollback
  swaps it in as pxc-0's volume and gives the other nodes empty ones, which
  copy pxc-0's data (SST) when they join: pxc-0 has to be the one with the
  data, as the operator starts the nodes in order and an empty pxc-0 would
  start a new cluster. The data's passwords are changed to the instance's
  current ones, as after a reset.
- The operator recovers a cluster only once every node waits for it, which
  nodes with empty volumes never do. When a rollback restarts several
  nodes, the plugin starts the cluster from pxc-0 itself, as the operator's
  recovery would (`kill -s USR1 1` in its `pxc` container, so it needs
  `pods/exec`), once pxc-0 waits for a recovery; one node is left to the
  operator.
- Rolling back a branch of several nodes isn't supported yet: the operator
  would make the other nodes' volumes from the branch's snapshot.
- If the operator's recovery of a one-node cluster doesn't start
  (auto-recovery disabled, or a node that never reaches the point where it
  waits for it), the branch, reset or rollback stays pending.
- The Branches tab shows on Percona XtraDB Cluster instances, with instance
  branches only.

## Permissions

| Action (UI/API) | Requires (Everest RBAC) |
|---|---|
| See the Branches tab | access to the plugin: `p, <role>, plugins, *, <cluster>/plugin-branching` (OpenEverest's proxy also accepts `use` on `plugin/plugin-branching`, which its policy validator rejects as of 2026-11) |
| List branches | `read` on the instance |
| Create and delete branches | `read-connection` on the instance |
| Create a Snapshot branch | also the right to create its Instance, which in OpenEverest is `create` on instances and `read` on the provider (checked with a dry run as the caller) |
| Delete a Snapshot branch | also the right to delete its Instance (the plugin deletes it through the Everest API as the caller) |
| Reset a branch, create a restore point | `read-connection` on the instance; resetting a Snapshot branch also the right to update its Instance |
| Promote a branch, roll back, delete a restore point | also the right to update the instance (checked with a dry run as the caller): its data is replaced, or the copy of its data from before is |

With `kubectl`, Kubernetes RBAC on `branches`, `restorepoints` and
`operations` applies: a `Snapshot` Branch has the plugin create an
Instance, and an `Operation` replaces an instance's data, so grant them
like `instances`.

The plugin branches the instances of the cluster it runs in, which Everest
calls `main` unless the chart's `k8sCluster` value says otherwise.

In the database the plugin uses neither the superuser nor the application
owner: it declares a role, `oe_branching`, with a CloudNativePG
`DatabaseRole` (`<cluster>-oe-branching`), with `CREATEDB`, membership in
`pg_signal_backend` and in the owners of the databases it branches. Its
password is generated into the Secret `<cluster>-oe-branching`. Databases
owned by superusers or operator roles, and `postgres`, `template0` and
`template1`, can't be branched.

The controller connects to the instance from the plugin's namespace, so
NetworkPolicies must allow that.

## Installation

```bash
helm install plugin-branching charts/plugin-branching --namespace everest-system
```

Helm installs the CRDs from `crds/` but never upgrades them; on upgrades
apply them first:

```bash
kubectl apply --server-side --force-conflicts -f charts/plugin-branching/crds
```

## API

Served under `/v1/clusters/{cluster}/plugins/plugin-branching` by
everest-server. Every endpoint takes `?namespace=&instance=`.

| Endpoint | Body | Returns |
|---|---|---|
| `GET /api/branches` | | `{branches, canManage, instance?, instanceError?, restorePoints, operations}` |
| `POST /api/branches` | Clone: `{name, sourceDatabase, database?, sourceConnections?}`; Snapshot: `{name, method: "Snapshot", instanceName?}` | `201` branch |
| `DELETE /api/branches/{name}` | | `204` |
| `POST /api/branches/{name}/reset` | | `201` operation |
| `POST /api/branches/{name}/promote` | | `201` operation |
| `POST /api/restore-points` | `{name?, method?, database?}`: Snapshot (the default) keeps the instance, Clone one `database` | `201` restore point |
| `DELETE /api/restore-points/{name}` | | `204` |
| `POST /api/restore-points/{name}/rollback` | | `201` operation |

`instance` is `{serverVersion, supported, unsupportedReason?, databases,
replicas, replicasCopyOnWrite, methods}`; `databases` are `{name, owner,
sizeBytes?, branchable, reason?, branch?}`; `methods` are `{method,
supported, reason?, details?}`. `database` defaults to
`<sourceDatabase>_<name>`, `instanceName` to `<instance>-<name>`. Errors are
`{"error": "..."}`.

## Development

```bash
npm install
make test             # backend + frontend tests
make generate         # DeepCopy code and the CRD from backend/api
make build-frontend   # dist/main.js
make lint
```

### Testing on a local k3d cluster

With OpenEverest's dev cluster (`make dev-up` in the openeverest repository,
cluster `everest-dev`) and provider-cloudnative-pg installed:

```bash
make k3d-deploy       # build, import into k3d, apply the CRD, helm upgrade --install
kubectl create namespace branching-test
kubectl label namespace branching-test app.kubernetes.io/managed-by=everest
kubectl apply -f dev/demo-instance.yaml
kubectl apply -f examples/branch.yaml
kubectl -n branching-test get branches
```

For a remote cluster, `make dev-registry` and `make dev-deploy` push the
image to a throwaway in-cluster registry instead.

### Copy-on-write lab on ZFS

[dev/zfs](dev/zfs) sets up what the `Snapshot` method needs on a cluster
with Debian nodes, such as LKE (see [Instance branches on
ZFS](docs/architecture.md#instance-branches-on-zfs)). Lab only: it installs
ZFS on the nodes' host OS and backs the pool with a file on their disk.

```bash
kubectl apply -f dev/zfs/zfs-host-setup.yaml      # zfs-dkms + pool on every node
kubectl -n zfs-system rollout status ds/zfs-host-setup --timeout=20m
helm repo add openebs-zfslocalpv https://openebs.github.io/zfs-localpv
helm install zfs-localpv openebs-zfslocalpv/zfs-localpv -n openebs --create-namespace
kubectl apply -f dev/zfs/storageclass.yaml        # StorageClass + VolumeSnapshotClass
helm install cnpg cnpg/cloudnative-pg -n cnpg-system --create-namespace
kubectl apply -f dev/zfs/source-cluster.yaml      # PG 18, primary + standby on ZFS
kubectl -n branch-lab exec src-2 -c postgres -- psql -c checkpoint
kubectl apply -f dev/zfs/branch-cluster.yaml      # snapshot + branch cluster
```
