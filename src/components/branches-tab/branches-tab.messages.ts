export const Messages = {
  tabLabel: 'Branches',
  title: 'Branches',
  subtitle:
    'Writable copies made in seconds: a new database in this instance, or a new instance of its own.',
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
    [
      details.standby === 'true'
        ? `Snapshots the standby ${details.snapshotSource}, after it has caught up, so the primary isn't touched.`
        : `Snapshots the primary ${details.snapshotSource} after a checkpoint.`,
      details.copyOnWrite === 'true'
        ? 'The storage clones it without copying: ready in seconds, sharing the data until it diverges.'
        : `The storage (${details.driver}) may copy the data: the branch takes as long as a copy.`,
    ].join(' '),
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
  },
  branchActions: (name: string) => `Actions for ${name}`,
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
    'PostgreSQL copies a database only while nobody else is connected to it. Clients of the source are disconnected for the duration of the copy — usually well under a second — and reconnect. Without this, the branch waits until the source is idle.',
  deleteTitle: (name: string) => `Delete branch ${name}?`,
  deleteBody: (target: string) => `The ${target} and everything written to it are deleted. Its source isn't affected.`,
  connectHint: (database: string, owner?: string) =>
    owner ? `Connect as ${owner} to the database ${database}.` : `Database ${database}.`,
  terminated: (n: number) =>
    n === 1 ? '1 client session of the source was disconnected.' : `${n} client sessions of the source were disconnected.`,
  standbysCopy: 'Standbys copied this branch in full.',
};
