export const Messages = {
  tabLabel: 'Branches',
  title: 'Branches',
  subtitle: (databaseBranches: boolean) =>
    databaseBranches
      ? 'Writable copies made in seconds: a new database in this instance, or a new instance of its own.'
      : 'Writable copies of this instance, each a new instance of its own.',
  createBranch: 'Create branch',
  readOnly: 'Creating and deleting branches requires the permission to read the instance’s connection details.',
  loadFailed: (message: string) => `Couldn't load branches: ${message}`,
  instanceError: (message: string) => `Couldn't read the instance's databases: ${message}`,
  noBranches: 'No branches yet.',
  unsupported: (reason: string) => `Branching isn't available on this instance. ${reason}`,
  methodLabel: 'What to branch',
  methods: {
    Clone: 'A database, into a new database in this instance',
    Snapshot: 'The whole instance, into a new instance',
  },
  methodHelp: {
    Clone: 'Shares this instance’s CPU, memory and connections. Same credentials as the source.',
    Snapshot:
      'A single-node instance with its own resources and credentials, started from a snapshot of this instance’s volume.',
  },
  snapshotDetails: (details: Record<string, string>) =>
    details.timeline === 'true'
      ? 'Creates a PEAT timeline branch: a separate writable instance in seconds, sharing stored pages until it diverges.'
      : [
          details.standby === 'true'
            ? `Snapshots the replica ${details.snapshotSource}, after it has caught up, so the primary isn't touched.`
            : details.galera === 'true'
              ? `Snapshots the node ${details.snapshotSource}, after it has applied the cluster's writes.`
              : `Snapshots the primary ${details.snapshotSource}${details.checkpoint === 'true' ? ' after a checkpoint' : ''}.`,
          details.copyOnWrite === 'true'
            ? 'The storage clones it without copying: ready in seconds, sharing the data until it diverges.'
            : `The storage (${details.driver}) may copy the data: the branch takes as long as a copy.`,
        ].join(' '),
  quotaCountsClones: (volumeSize?: string) =>
    `ZFS stores the branch's data once, but counts it against this instance's volume${volumeSize ? ` (${volumeSize})` : ''} as if it were copied, on the primary and its standbys. When the volume is full, PostgreSQL stops on all of them. ZFS volumes are thin, so a larger storage size costs no disk: size it for the databases and all their branches.`,
  instanceName: 'Branch instance name',
  instanceNameHelp: 'Lowercase letters, digits and hyphens.',
  instanceNameInvalid: 'Use up to 50 lowercase letters, digits and hyphens, starting with a letter.',
  instanceTarget: (instance: string) => `instance ${instance}`,
  wholeInstance: (source?: string) => (source ? `whole instance (snapshot of ${source})` : 'whole instance'),
  openInstance: (instance: string) => `Open instance ${instance}`,
  replicasCopy:
    'This instance’s standbys copy every branch in full, which takes space and makes replication lag. Set file_copy_method: clone in the instance’s PostgreSQL parameters so they clone branches too.',
  columns: {
    name: 'Name',
    database: 'Branch',
    source: 'Source',
    status: 'Status',
    created: 'Branched at',
    duration: 'Took',
    actions: 'Actions',
  },
  phases: {
    Pending: 'Pending',
    Creating: 'Creating',
    Ready: 'Ready',
    Failed: 'Failed',
    Deleting: 'Deleting',
    Resetting: 'Resetting',
    Promoted: 'Promoted',
    Running: 'Running',
    Succeeded: 'Succeeded',
  } as Record<string, string>,
  actions: { reset: 'Reset', promote: 'Promote', delete: 'Delete', rollback: 'Roll back' },
  reset: {
    title: (name: string) => `Reset branch ${name}?`,
    Snapshot: (instance: string, source: string) =>
      `Instance ${instance} gets a fresh copy of ${source} as of now; everything written to it is lost. It restarts (usually within a minute or two) and keeps its endpoint and credentials.`,
    Timeline: (instance: string, source: string) =>
      `Instance ${instance} is repointed to ${source}'s current PEAT timeline head; everything written on the branch since it was made is lost. Its endpoint and credentials stay the same.`,
    Clone: (database: string, source: string) =>
      `Database ${database} is copied again from ${source} as of now; everything written to it is lost. Its sessions are disconnected.`,
  },
  promote: {
    title: (name: string, instance: string) => `Promote branch ${name} into ${instance}?`,
    Snapshot: (instance: string, branchInstance: string) =>
      `The data of instance ${instance} is replaced with that of ${branchInstance}. A restore point of ${instance} is taken first, to undo it. ${instance} restarts (usually within a minute or two) and keeps its endpoint and user credentials; its replicas get the new data too.`,
    Clone: (database: string, branchDatabase: string) =>
      `Database ${database} is replaced with ${branchDatabase}. A restore point of ${database} is taken first, to undo it. Its sessions are disconnected.`,
  },
  rollback: {
    title: (name: string) => `Roll back to ${name}?`,
    Snapshot: (instance: string, at: string) =>
      `${instance} goes back to ${at}; everything written since is lost. It restarts (usually within a minute or two) and keeps its endpoint and credentials.`,
    Timeline: (instance: string, at: string) =>
      `${instance} is repointed within PEAT history to ${at}; everything written since is replaced. Its endpoint and credentials stay the same.`,
    Clone: (database: string, at: string) =>
      `Database ${database} goes back to ${at}; everything written to it since is lost. Its sessions are disconnected. The restore point stays, for another rollback.`,
  },
  deleteRestorePoint: {
    title: (name: string) => `Delete restore point ${name}?`,
    body: 'You will no longer be able to roll back to it.',
  },
  confirm: 'Confirm',
  restorePoints: {
    title: 'Restore points',
    subtitle: 'Points to roll back to, after a risky change or an agent’s work.',
    create: 'Create restore point',
    none: 'No restore points yet.',
    columns: { name: 'Name', of: 'Of', created: 'Taken at', status: 'Status', took: 'Took', actions: 'Actions' },
    wholeInstance: 'whole instance',
    database: (name: string) => `database ${name}`,
    methodLabel: 'What to keep',
    methods: {
      Snapshot: 'The whole instance (volume snapshots)',
      Clone: 'One database (PostgreSQL 18 clone)',
    },
    databaseLabel: 'Database',
    nameLabel: 'Name',
    nameHelp: 'Optional: lowercase letters, digits and hyphens.',
  },
  operations: {
    title: 'Recent operations',
    columns: { type: 'Operation', target: 'On', status: 'Status', started: 'Started', took: 'Took' },
    safety: (rp: string) => `restore point ${rp} taken first`,
  },
  branchActions: (name: string) => `Actions for ${name}`,
  restorePointActions: (name: string) => `Actions for restore point ${name}`,
  delete: 'Delete',
  cancel: 'Cancel',
  create: 'Create',
  name: 'Branch name',
  nameHelp: 'Lowercase letters, digits and hyphens.',
  nameInvalid: 'Use up to 63 lowercase letters, digits and hyphens, starting and ending with a letter or digit.',
  source: 'Source database',
  sourceRequired: 'Choose a database to branch.',
  sourceOption: (name: string, owner: string, size?: string) =>
    size ? `${name} — owner ${owner}, ${size}` : `${name} — owner ${owner}`,
  database: 'Branch database',
  databaseHelp: (owner?: string) =>
    owner ? `Owned by ${owner}, like its source.` : 'Lowercase letters, digits and underscores.',
  databaseInvalid: 'Use up to 63 lowercase letters, digits and underscores, starting with a letter or an underscore.',
  terminate: 'Disconnect the source’s clients while copying',
  terminateHelp:
    'PostgreSQL copies a database only while nobody else is connected to it. Clients of the source are disconnected for the duration of the copy (a fraction of a second when idle, seconds when busy) and reconnect. Without this, the branch waits until the source is idle.',
  deleteTitle: (name: string) => `Delete branch ${name}?`,
  deleteBody: (target: string) => `The ${target} and everything written to it are deleted. Its source isn't affected.`,
  connectHint: (database: string, owner?: string) =>
    owner ? `Connect as ${owner} to the database ${database}.` : `Database ${database}.`,
  terminated: (n: number) =>
    n === 1 ? '1 client session of the source was disconnected.' : `${n} client sessions of the source were disconnected.`,
  standbysCopy: 'Standbys copied this branch in full.',
};
