import type { PluginApi } from '@openeverest/plugin-sdk';
import { BranchesResponse, InstanceTarget, NewBranch, NewRestorePoint } from 'types/branches.types';

export type PluginFetch = PluginApi['fetch'];

const instanceParams = ({ namespace, instanceName }: InstanceTarget) =>
  new URLSearchParams({ namespace, instance: instanceName });

const errorFromResponse = async (response: Response) => {
  const body = await response.json().catch(() => null);
  const message = body && typeof body.error === 'string' ? body.error : `HTTP ${response.status}`;
  return new Error(message);
};

// Calls the plugin's backend and turns error responses into Errors.
const request = async (pluginFetch: PluginFetch, path: string, init?: RequestInit) => {
  const response = await pluginFetch(path, {
    ...init,
    headers: init?.body ? { 'Content-Type': 'application/json' } : undefined,
  });
  if (!response.ok) {
    throw await errorFromResponse(response);
  }
  return response;
};

export const getBranches = async (pluginFetch: PluginFetch, target: InstanceTarget): Promise<BranchesResponse> => {
  const response = await request(pluginFetch, `/api/branches?${instanceParams(target)}`);
  return response.json();
};

export const createBranch = async (pluginFetch: PluginFetch, target: InstanceTarget, branch: NewBranch) => {
  await request(pluginFetch, `/api/branches?${instanceParams(target)}`, {
    method: 'POST',
    body: JSON.stringify(branch),
  });
};

export const deleteBranch = async (pluginFetch: PluginFetch, target: InstanceTarget, name: string) => {
  await request(pluginFetch, `/api/branches/${encodeURIComponent(name)}?${instanceParams(target)}`, {
    method: 'DELETE',
  });
};

const instancePath = (path: string, target: InstanceTarget) => `${path}?${instanceParams(target)}`;

export const resetBranch = async (pluginFetch: PluginFetch, target: InstanceTarget, name: string) => {
  await request(pluginFetch, instancePath(`/api/branches/${encodeURIComponent(name)}/reset`, target), { method: 'POST' });
};

export const promoteBranch = async (pluginFetch: PluginFetch, target: InstanceTarget, name: string) => {
  await request(pluginFetch, instancePath(`/api/branches/${encodeURIComponent(name)}/promote`, target), {
    method: 'POST',
  });
};

export const createRestorePoint = async (pluginFetch: PluginFetch, target: InstanceTarget, rp: NewRestorePoint) => {
  await request(pluginFetch, instancePath('/api/restore-points', target), {
    method: 'POST',
    body: JSON.stringify(rp),
  });
};

export const deleteRestorePoint = async (pluginFetch: PluginFetch, target: InstanceTarget, name: string) => {
  await request(pluginFetch, instancePath(`/api/restore-points/${encodeURIComponent(name)}`, target), {
    method: 'DELETE',
  });
};

export const rollback = async (pluginFetch: PluginFetch, target: InstanceTarget, restorePoint: string) => {
  await request(pluginFetch, instancePath(`/api/restore-points/${encodeURIComponent(restorePoint)}/rollback`, target), {
    method: 'POST',
  });
};
