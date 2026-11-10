import type { PluginApi } from '@openeverest/plugin-sdk';
import { BranchesResponse, InstanceTarget, NewBranch } from 'types/branches.types';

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
