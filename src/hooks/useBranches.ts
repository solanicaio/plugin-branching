import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { createBranch, deleteBranch, getBranches } from 'api/branches-api';
import { usePluginApi } from 'components/plugin-api-context/plugin-api.context';
import { BranchesResponse, InstanceTarget, NewBranch } from 'types/branches.types';

// Branches settle within seconds on copy-on-write storage.
const SETTLING_REFETCH_MS = 2_000;

export const branchesQueryKey = (target: InstanceTarget) => ['branches', target.namespace, target.instanceName];

const isSettling = (data?: BranchesResponse) =>
  !!data?.branches.some((b) => b.deleting || b.phase === 'Pending' || b.phase === 'Creating');

export const useBranches = (target: InstanceTarget) => {
  const api = usePluginApi();
  return useQuery({
    queryKey: branchesQueryKey(target),
    queryFn: () => getBranches(api.fetch, target),
    refetchInterval: (query) => (isSettling(query.state.data) ? SETTLING_REFETCH_MS : false),
    // A branch settles in seconds; show it even if the user switched tabs meanwhile.
    refetchIntervalInBackground: true,
  });
};

const useBranchesMutation = <TVariables>(target: InstanceTarget, mutate: (variables: TVariables) => Promise<void>) => {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: mutate,
    onSuccess: () => queryClient.invalidateQueries({ queryKey: branchesQueryKey(target) }),
  });
};

export const useCreateBranch = (target: InstanceTarget) => {
  const api = usePluginApi();
  return useBranchesMutation(target, (branch: NewBranch) => createBranch(api.fetch, target, branch));
};

export const useDeleteBranch = (target: InstanceTarget) => {
  const api = usePluginApi();
  return useBranchesMutation(target, (name: string) => deleteBranch(api.fetch, target, name));
};
