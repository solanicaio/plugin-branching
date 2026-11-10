export interface InstanceTarget {
  namespace: string;
  instanceName: string;
}

export type BranchPhase = 'Pending' | 'Creating' | 'Ready' | 'Failed' | 'Deleting';

export type SourceConnections = 'Terminate' | 'Fail';

export type BranchMethod = 'Clone' | 'Snapshot';

export interface Branch {
  name: string;
  method: BranchMethod;
  // Clone branches are databases; Snapshot branches are instances.
  sourceDatabase?: string;
  database?: string;
  instanceName?: string;
  // The source instance's volume that was snapshotted.
  snapshotSource?: string;
  sourceConnections?: SourceConnections;
  deletionPolicy: 'Delete' | 'Retain';
  phase: BranchPhase;
  message?: string;
  owner?: string;
  createdAt?: string;
  copyMethod?: string;
  duration?: string;
  terminatedConnections?: number;
  // Unset when the instance has no replicas.
  replicasCopyOnWrite?: boolean;
  creationTimestamp: string;
  deleting?: boolean;
}

export interface SourceDatabase {
  name: string;
  owner: string;
  sizeBytes?: number;
  branchable: boolean;
  reason?: string;
  // Set for databases made by the plugin.
  branch?: boolean;
}

export interface MethodInfo {
  method: BranchMethod;
  supported: boolean;
  reason?: string;
  details?: Record<string, string>;
}

export interface InstanceInfo {
  serverVersion: string;
  supported: boolean;
  unsupportedReason?: string;
  databases: SourceDatabase[];
  replicas: number;
  replicasCopyOnWrite: boolean;
  methods: MethodInfo[];
}

export interface BranchesResponse {
  branches: Branch[];
  canManage: boolean;
  instance?: InstanceInfo;
  instanceError?: string;
}

export interface NewBranch {
  name: string;
  method: BranchMethod;
  sourceDatabase?: string;
  database?: string;
  sourceConnections?: SourceConnections;
  instanceName?: string;
}
