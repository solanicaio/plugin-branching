import { useMemo, useState } from 'react';
import { Alert, Box, Button, CircularProgress, Stack, Tooltip, Typography } from '@mui/material';
import AddIcon from '@mui/icons-material/Add';
import { useBranches, useCreateBranch, useDeleteBranch } from 'hooks/useBranches';
import { Branch } from 'types/branches.types';
import { BranchesTable } from './branches-table/branches-table';
import { CreateBranchDialog } from './create-branch-dialog/create-branch-dialog';
import { DeleteBranchDialog } from './delete-branch-dialog/delete-branch-dialog';
import { Messages } from './branches-tab.messages';

interface BranchesTabProps {
  namespace: string;
  instanceName: string;
}

type DialogState = { kind: 'create' } | { kind: 'delete'; branch: Branch } | null;

export const BranchesTab = ({ namespace, instanceName }: BranchesTabProps) => {
  const target = useMemo(() => ({ namespace, instanceName }), [namespace, instanceName]);
  const [dialog, setDialog] = useState<DialogState>(null);
  const { data, isLoading, error } = useBranches(target);
  const createBranch = useCreateBranch(target);
  const deleteBranch = useDeleteBranch(target);

  if (isLoading) {
    return (
      <Box sx={{ display: 'flex', justifyContent: 'center', p: 4 }}>
        <CircularProgress />
      </Box>
    );
  }
  if (error || !data) {
    return (
      <Alert severity="error" sx={{ mt: 2 }}>
        {Messages.loadFailed(error?.message ?? '')}
      </Alert>
    );
  }

  const { branches, canManage, instance, instanceError } = data;
  const methods = instance?.methods ?? [];
  const anySupported = methods.some((m) => m.supported);
  const cloneSupported = methods.some((m) => m.method === 'Clone' && m.supported);
  const canCreate = canManage && anySupported;
  const close = () => {
    createBranch.reset();
    deleteBranch.reset();
    setDialog(null);
  };

  return (
    <Stack sx={{ gap: 2, mt: 2 }}>
      <Stack direction="row" sx={{ alignItems: 'center', justifyContent: 'space-between', gap: 2 }}>
        <Box>
          <Typography variant="h6">{Messages.title}</Typography>
          <Typography variant="body2" color="text.secondary">
            {Messages.subtitle}
          </Typography>
        </Box>
        <Tooltip title={canManage ? '' : Messages.readOnly}>
          <span>
            <Button
              variant="contained"
              startIcon={<AddIcon />}
              disabled={!canCreate}
              onClick={() => setDialog({ kind: 'create' })}
            >
              {Messages.createBranch}
            </Button>
          </span>
        </Tooltip>
      </Stack>
      {!canManage && <Alert severity="info">{Messages.readOnly}</Alert>}
      {instanceError && <Alert severity="warning">{Messages.instanceError(instanceError)}</Alert>}
      {instance && !anySupported && (
        <Alert severity="info">{Messages.unsupported(methods.map((m) => m.reason).filter(Boolean).join(' '))}</Alert>
      )}
      {instance && cloneSupported && instance.replicas > 0 && !instance.replicasCopyOnWrite && (
        <Alert severity="warning">{Messages.replicasCopy}</Alert>
      )}
      {branches.length === 0 ? (
        <Typography variant="body2" color="text.secondary">
          {Messages.noBranches}
        </Typography>
      ) : (
        <BranchesTable
          namespace={namespace}
          branches={branches}
          canManage={canManage}
          onDelete={(branch) => setDialog({ kind: 'delete', branch })}
        />
      )}
      {dialog?.kind === 'create' && instance && (
        <CreateBranchDialog
          instanceName={instanceName}
          databases={instance.databases}
          methods={methods}
          isSubmitting={createBranch.isPending}
          error={createBranch.error?.message}
          onClose={close}
          onSubmit={(branch) => createBranch.mutate(branch, { onSuccess: close })}
        />
      )}
      {dialog?.kind === 'delete' && (
        <DeleteBranchDialog
          branch={dialog.branch}
          isSubmitting={deleteBranch.isPending}
          error={deleteBranch.error?.message}
          onClose={close}
          onConfirm={() => deleteBranch.mutate(dialog.branch.name, { onSuccess: close })}
        />
      )}
    </Stack>
  );
};
