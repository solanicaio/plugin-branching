# plugin-branching — Agent Instructions

OpenEverest plugin that gives databases Neon-like branching: a writable copy
of a database or instance, as of now, in seconds, plus **reset**, **restore
points**, **rollback** and **promote**. Branches are Kubernetes resources
(`Branch`, `RestorePoint`, `Operation`), created from the **Branches** tab on
the instance page or with `kubectl`/GitOps.

[README.md](README.md) (user-facing) and
[docs/architecture.md](docs/architecture.md) (design, measurements,
trade-offs) are the source of truth. Read the relevant section before
changing behavior, and update both when behavior changes.

## Methods and engines

| Provider (`Instance.spec.provider`) | Method | A branch is | Package |
|---|---|---|---|
| `provider-cloudnative-pg` | `Clone` (default) | a new database in the same instance: `CREATE DATABASE … TEMPLATE … STRATEGY FILE_COPY` with `file_copy_method = clone` (PostgreSQL 18+) | `backend/internal/engine/cnpg` (`cnpg.go`, `clone_ops.go`, `role.go`, `session.go`) |
| `provider-cloudnative-pg` | `Snapshot` | a new 1-node Instance bootstrapped from a VolumeSnapshot of a caught-up standby (or the primary) | `cnpg/snapshot.go`, `snapshot_ops.go`, `volumes.go` |
| `mariadb` (provider-mariadb) | `Snapshot` | same as above; replica picked via `MASTER_GTID_WAIT`, Galera via `wsrep_sync_wait` | `backend/internal/engine/mariadb` |
| `mssql` (provider-mssql) | `Snapshot` | same as above; AG secondary picked once its `last_hardened_lsn` reaches the primary's; the mssql-operator fences and cleans up the copy. No promote, no AG restore points yet | `backend/internal/engine/mssql` |
| `peat` (provider-peat) | `Snapshot` | a child OpenEverest Instance on a copy-on-write PEAT timeline, with native reset, restore-point and rollback requests; no promote | `backend/internal/engine/peat` |
| — | `Backup` | planned: new Instance from `spec.dataSource` | — |

- `engine.Engine` (create/observe/delete/info) and `engine.Operations`
  (reset, restore point, rollback, promote) are in
  `backend/internal/engine/{engine,operations}.go`. Engines are registered
  by `{Provider, Method}` in `backend/main.go`.
- Shared Snapshot plumbing is in `backend/internal/engine/volume`:
  VolumeSnapshots, and `SwapVolumes`, which stops the workload, replaces PVCs
  with ones made from snapshots, retains PVs that snapshots still need, then
  restarts. An engine only implements `volume.Workload`: CloudNativePG uses
  `cnpg.io/hibernation`, MariaDB uses `spec.suspend` and scales the
  StatefulSet to 0, and SQL Server uses the mssql-operator's `spec.paused`.
- `volume/capacity.go` finds a node-local volume's node (from the PV's node
  affinity, never the PVC's `selected-node`, which ZFS LocalPV ignores for
  clones) and a node's free CPU and memory. The MariaDB engine snapshots a
  node with room for the branch and refuses promotions that wouldn't fit
  (`InsufficientCapacity`); `Branch.spec.resources` sizes branch Instances.
- Engines that can't promote every branch implement `engine.PromoteChecker` (SQL Server: none; MariaDB: not without room on the branch's node): the
  controller asks before taking the restore point that comes first.
- When adding a provider, keep three lists in sync: the engine map in
  `backend/main.go`, `SUPPORTED_PROVIDERS` in `src/main.tsx`, and
  `plugin.extensionPoints[].providers` in
  `charts/plugin-branching/values.yaml` (all list `cloudnative-pg` and its
  old name `provider-cloudnative-pg`, `mariadb`, `mssql` and `peat`). The
  old CloudNativePG name, and its old bootstrap annotation, can be dropped
  after GA (openeverest/openeverest#4189).
- Galera rollback and promote swap one node's volume and give the others
  empty ones, with `forceClusterBootstrapInPod` set while stopped and
  cleared once `GaleraReady` (see `docs/architecture.md`, MariaDB): swapping
  every node leaves the operator unable to recover the cluster.
- Local testing without LKE: k3d (`make dev-up` in openeverest), the CSI
  hostpath driver (`deploy/kubernetes-latest`, plus a StorageClass with
  `allowedTopologies` on the driver's node), provider-mariadb via its
  `dev/Tiltfile` with `INSTALL_OPENEVEREST=false`. hostpath snapshots `tar`
  the live volume and fail while it's written to ("file changed as we read
  it"); the snapshotter retries.

## Layout

- `backend/` is one Go binary (module
  `github.com/solanicaio/plugin-branching/backend`, Go 1.26,
  controller-runtime). It contains:
  - `main.go`: wiring, engines map, leader-elected manager.
  - `handlers.go`, `operations.go`: HTTP API for the UI.
  - `everest.go`: Everest API client. It authorizes **as the caller**
    (bearer token) and dry-runs Instance create and patch.
  - `api/v1alpha1/`: CRD types; `zz_generated.deepcopy.go` is generated.
  - `internal/controller/`: Branch, Operation and RestorePoint
    reconcilers.
  - `internal/engine/`: engines (see above).
- `src/` is the React 18 + MUI + TanStack Query frontend, built by Vite into
  `dist/main.js`. That file is embedded in the binary and served at
  `/main.js`. Imports are rooted at `src/` (`components/...`).
- `charts/plugin-branching/` is the Helm chart; the CRDs in `crds/` are
  generated.
- `examples/` has sample `Branch`, `RestorePoint` and `Operation`
  manifests.
- `dev/` holds the lab: `demo-instance.yaml` (k3d), `registry.yaml` (a
  throwaway in-cluster registry), and `zfs/` (ZFS on LKE nodes, OpenEBS ZFS
  LocalPV StorageClass + VolumeSnapshotClass, raw CNPG clusters).

## Commands

```bash
npm install
make test             # cd backend && go test ./... ; npm test (vitest)
make lint             # go vet + helm lint
make generate         # controller-gen: DeepCopy + CRDs into charts/plugin-branching/crds
make build-frontend   # tsc --noEmit && vite build -> dist/main.js (needed before docker builds)
make k3d-deploy       # local k3d cluster "everest-dev"
make dev-registry     # once per remote cluster
make dev-deploy       # remote cluster (current kubeconfig context), image via dev registry
```

- CI (`.github/workflows/ci.yml`) runs `npm ci`, `npm test`,
  `npm run build`, then `go vet`, `go test` and `go build` in `backend/`.
- Releases come from a `vX.Y.Z` tag: `.github/workflows/release.yml` tests,
  pushes `ghcr.io/solanicaio/plugin-branching:<version>`, sets the chart's
  `version`/`appVersion` from the tag, pushes it to
  `oci://ghcr.io/solanicaio/charts`, and creates the GitHub release. Don't
  bump `Chart.yaml` by hand for a release.
- After changing `api/v1alpha1`, run `make generate` and commit both the
  generated code and the CRDs.
- Helm installs CRDs but never upgrades them. On upgrade, run
  `kubectl apply --server-side --force-conflicts -f charts/plugin-branching/crds`
  first (`dev-deploy` and `k3d-deploy` do this).
- `node_modules/` and `/dist/` are git-ignored. `backend/dist/main.js` is
  a committed placeholder so `go build` works without a frontend build.

## Invariants (don't break these)

- **Never destroy what the plugin didn't make.**
  - Branch Instances, VolumeSnapshots and PVCs are labeled
    `plugin-branching.plugins.openeverest.io/branch-uid`. Check it with
    `engine.MadeFor` before deleting.
  - Clone databases are dropped only if their OID matches
    `status.databaseOID`, or their comment is
    `openeverest-branch:<Branch UID>`.
- **Crash-safe creation.** `status.createStartedAt` is persisted (via
  `Hooks.BeforeCreate`) before any change and never cleared, so a retry
  adopts its own half-made database or instance.
- **Resumable operations.** `Operation`s run one at a time per instance,
  in creation order. Each step is recorded in `status.progress` via
  `engine.Progress` (`Done`/`Finish`) and must be idempotent. A swap
  records the replaced PVC's UID.
- **Read operations and restore points past the cache**: the
  reconcilers' `Reader` is the manager's API reader. A stale cached read
  once re-ran a finished promotion.
- **Snapshots for bootstrap are annotated** for their target only:
  `cloudnative-pg.providers.openeverest.io/bootstrap-instance` (and, until
  GA, `provider-cloudnative-pg.openeverest.io/bootstrap-instance`, which
  provider releases before openeverest/openeverest#4189 read),
  `provider-mariadb.openeverest.io/bootstrap-instance` or
  `mssql.providers.openeverest.io/bootstrap-instance`. Providers refuse
  unannotated ones, so Everest API users can't bootstrap from arbitrary
  snapshots. Snapshot name: `<instanceName>-<ShortHash(Branch UID)>`.
- **Least privilege in PostgreSQL.** The plugin uses the `oe_branching`
  role, declared by a CNPG `DatabaseRole` `<cluster>-oe-branching`, with
  `CREATEDB`, `pg_signal_backend`, `pg_checkpoint` and membership in the
  owners of branched databases. It connects to its own empty database,
  `oe_branching` (a CNPG `Database` with the same resource name), because
  CNPG 1.31+ revokes `PUBLIC`'s `CONNECT` on `postgres`.
  - It never uses the superuser or the app owner, and never branches
    `postgres`, `template*`, or databases owned by superusers or operator
    roles.
  - Branch databases are **not** CNPG `Database` resources, because the
    operator can't clone.
- **API authorization is the caller's.**
  - Listing needs `read` on the instance; creating or deleting needs
    `read-connection`.
  - Snapshot branches also need create/delete on the Instance (dry-run or
    real call through the Everest API as the caller).
  - Promote, rollback and deleting a restore point need update on the
    instance (dry-run `PATCH`).
  - The API only creates CRs; the controller does the work, so the UI and
    GitOps behave the same.
- **Delete order for Snapshot branches** is the Instance first, then the
  VolumeSnapshot, because ZFS can't destroy a snapshot with clones.
  `deletionPolicy: Retain` keeps both.
- **ZFS volume retention.** Before deleting a PVC whose volume a snapshot
  still needs, set the PV to `Retain` and label it
  `plugin-branching.plugins.openeverest.io/retained-from`. Release it once
  no snapshot refers to it.
- **Only the local cluster.** The plugin acts on the cluster it runs in;
  requests for any `k8sCluster` other than the chart value (default `main`)
  are refused.
- **Gate on Instance conditions, never the phase.** Since OpenEverest
  2.0.0-alpha.1, `Instance.status.phase` is only `Pending`, `Provisioned`
  or `Terminating`, and `status.message` is gone. Use
  `engine.InstanceReady`: `Ready` is `True` and `status.observedGeneration`
  has caught up, and `Stalled` means `Failed`.

## Dependencies on unmerged work in sibling repos

The Snapshot method and swaps need provider and core changes. As of
2026-11-20, these are still on pushed feature branches, not `main`:

| Repo (`../openeverest/<repo>`) | Branch | Provides |
|---|---|---|
| `provider-cloudnative-pg` | `feat/suspend` (openeverest/provider-cloudnative-pg#131) | Instance suspend via CNPG hibernation; leaves `cnpg.io/hibernation` to others (SSA) |
| `provider-mariadb` | `fix/96-pvc-retention` (openeverest/provider-mariadb#126) | delete data PVCs with the Instance; without it the plugin deletes a branch's leftover PVCs |
| `openeverest` | `feat/instance-suspend` | `Instance.spec.suspend` (openeverest/openeverest#3591); swaps should move to it once providers implement it |

provider-mariadb's `bootstrap.volumeSnapshot.name` (`bootstrapFrom.volumeSnapshotRef`,
root password rotation for branches) is merged in `main`
(openeverest/provider-mariadb#139); the plugin needs v0.5.0+, which renamed the
root password Secret to `<instance>-credentials-root`.

provider-cloudnative-pg's `bootstrap.volumeSnapshot.name` (→ CNPG
`bootstrap.recovery.volumeSnapshots`, gated by the bootstrap-instance
annotation; openeverest/provider-cloudnative-pg#130) is released in v0.4.0.

SQL Server is released for OpenEverest 2.0.0-rc.1: provider-mssql v0.6.0
(engine param `bootstrap.volumeSnapshot.name` → the operator's `spec.bootstrap`,
gated by the bootstrap-instance annotation) bundles mssql-operator v0.5.0
(`MSSQLInstance.spec.bootstrap.volumeSnapshot`, fenced clean-up of copied
data, also after a swap). Earlier provider-mssql releases use another
annotation and Secret name for the bootstrap, so this plugin can't branch theirs.

Related upstream asks: openeverest/openeverest#3509 (VolumeSnapshotClass as
backup storage, for restore points as backups) and
mariadb-operator/mariadb-operator#2028 (hibernation for MariaDB).

## LKE lab

The Snapshot method was developed and measured on Linode LKE. The cluster,
`lke702496-ctx` (3 × `g8-dedicated-8-4`, Debian 13, kernel 6.12), was wiped
and **deleted on 2026-11-11**: all instances, branches, snapshots and Linode
volumes are gone. Rebuild a lab with `dev/zfs` and `make dev-registry
dev-deploy`. The notes below describe how it was set up.

- **ZFS.** `dev/zfs/zfs-host-setup.yaml` installs `zfs-dkms` (ZFS 2.3.x)
  on the host through a privileged DaemonSet in `zfs-system`, about 2.5
  minutes per node. The pool `zfspv-pool` is backed by a 40G sparse file
  in `/var/lib/openebs-zfs`; it's lost when LKE recycles a node.
- **Storage.** OpenEBS ZFS LocalPV runs in `openebs`. StorageClass
  `openebs-zfspv` is thin-provisioned, lz4, `WaitForFirstConsumer`, and
  VolumeSnapshotClass `openebs-zfspv` is the default.
  - Linode Block Storage clones copy data (up to 15 min), so they don't
    qualify for branching.
- **Images.**
  - Everything in `everest-system` runs from `localhost:5000/...` images
    pushed to the `dev-registry` (see `dev/registry.yaml`). OpenEverest
    runs there, so deploy with `make dev-deploy
    OPENEVEREST_NAMESPACE=everest-system`.
  - Deployed tags: `plugin-branching:mdb-5`,
    `provider-cloudnative-pg:suspend-1`, `provider-mariadb:snap-6` and
    `openeverest:dev-1`.
  - The plugin's Helm values: `image.repository=localhost:5000/plugin-branching`,
    `pullPolicy=Always`.
- **Test data.** Namespace `team-a` holds the MariaDB instance `shop`
  (12.3), with restore points and reset/rollback/promote operations from
  testing. Earlier PostgreSQL runs used a 3 GB `orders` instance (primary +
  standby, pgbench) and the raw CNPG `branch-lab` setup from `dev/zfs`.
  Namespace `pg-lab` holds the PostgreSQL 18.6 experiment instances, each
  with a primary and a standby on separate nodes and pgbench data (`app`
  10 GB, `small` 1 GB):
  - `orders` runs on ZFS with 18 Gi volumes.
  - `orders-xfs` runs on StorageClass `linode-block-storage-xfs` (Linode
    Block Storage formatted XFS, reflink) with 40 Gi volumes.
  - A `bench` pod runs pgbench.
- **Measured.** These are the expectations to compare against; details
  are in `docs/architecture.md`.

  | Case | Time |
  |---|---|
  | PG Snapshot branch | 20–40 s, whatever the size |
  | PG Clone branch | ms to ~1.5 s |
  | PG Snapshot reset / restore point / rollback / promote | ~21 s / 6–8 s / 19–24 s / 30–33 s |
  | MariaDB branch | 67–72 s |
  | MariaDB promote | ~80 s with room on the node |

  The MariaDB promote on LKE took 11.5 min when the branch's node was short
  of room.

## Known issues (found on LKE, 2026-11-11)

- **Clone `Promote` can lose the source database.**
  - It renames the source aside before checking the branch database's
    OID.
  - If that check fails, the operation ends `Failed` without renaming the
    source back.
- **Clone `Rollback` of a branch's own database orphans it.**
  - The database is replaced (new OID, no `openeverest-branch:` comment)
    but `Branch.status.databaseOID` isn't updated.
  - Reset and promote then fail, and deleting the Branch leaves the
    database behind.
- **ZFS quota and Clone.** On ZFS, cloned databases count in full against
  the volume's quota (the PVC size), even though the pool shares the
  blocks. Too many Clone branches fill the volume and crash the instance;
  XFS reflinks don't have this problem.
- **Clone stall is the checkpoint.** The client stall during a Clone
  branch is mostly `FILE_COPY`'s forced checkpoint. Checkpointing before
  terminating the source's sessions cut it from 6–8 s to 0.5–1.6 s.
- **Snapshot swaps wait for clients.** Swaps hibernate through
  CloudNativePG's smart shutdown, which waits up to 180 s
  (`smartShutdownTimeout`) for connected clients before stopping.
- **ZFS lineage grows with each swap.** After swaps, old datasets stay as
  `ZFSVolume`s with no PV, because the live volume is a clone of them.

## Conventions

- Commit messages are short and imperative ("Add …", "Fix …").
- Prose in docs is plain and concrete, backed by measured numbers.
  Comments explain *why*.
- Frontend uses kebab-case files, per-concern files (`.messages.ts`,
  `.utils.ts`, `.types.ts`, `.test.tsx`), and MUI with `sx`, as in the
  OpenEverest UI. UI strings live in `branches-tab.messages.ts`.
- Errors from engines are `*engine.PendingError` (retry: not ready, role not
  applied, `SourceBusy`) or `*engine.FailedError` (can't be made as
  declared). Map new failure modes onto one of them with a clear reason.
