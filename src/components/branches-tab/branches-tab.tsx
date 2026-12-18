import { useMemo, useState } from 'react';
import { Alert, Box, Button, CircularProgress, Divider, Stack, Tooltip, Typography } from '@mui/material';
import AddIcon from '@mui/icons-material/Add';
import {
  useBranches,
  useCreateBranch,
  useCreateRestorePoint,
  useDeleteBranch,
  useDeleteRestorePoint,
  usePromoteBranch,
  useResetBranch,
  useRollback,
} from 'hooks/useBranches';
import { Branch, RestorePoint } from 'types/branches.types';
import { BranchesTable } from './branches-table/branches-table';
import { CreateBranchDialog } from './create-branch-dialog/create-branch-dialog';
import { DeleteBranchDialog } from './delete-branch-dialog/delete-branch-dialog';
import { ConfirmDialog } from './confirm-dialog/confirm-dialog';
import { CreateRestorePointDialog, RestorePointsSection } from './restore-points/restore-points-section';
import { OperationsList } from './operations/operations-list';
import { formatTime } from './branches-tab.utils';
import { Messages } from './branches-tab.messages';

interface BranchesTabProps {
  namespace: string;
  instanceName: string;
}

type DialogState =
  | { kind: 'create' }
  | { kind: 'delete' | 'reset' | 'promote'; branch: Branch }
  | { kind: 'createRestorePoint' }
  | { kind: 'rollback' | 'deleteRestorePoint'; restorePoint: RestorePoint }
  | null;

export const BranchesTab = ({ namespace, instanceName }: BranchesTabProps) => {
  const target = useMemo(() => ({ namespace, instanceName }), [namespace, instanceName]);
  const [dialog, setDialog] = useState<DialogState>(null);
  const { data, isLoading, error } = useBranches(target);
  const createBranch = useCreateBranch(target);
  const deleteBranch = useDeleteBranch(target);
  const resetBranch = useResetBranch(target);
  const promoteBranch = usePromoteBranch(target);
  const createRestorePoint = useCreateRestorePoint(target);
  const deleteRestorePoint = useDeleteRestorePoint(target);
  const rollback = useRollback(target);
  const mutations = [createBranch, deleteBranch, resetBranch, promoteBranch, createRestorePoint, deleteRestorePoint, rollback];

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
  const restorePoints = data.restorePoints ?? [];
  const operations = data.operations ?? [];
  const methods = instance?.methods ?? [];
  const anySupported = methods.some((m) => m.supported);
  const cloneSupported = methods.some((m) => m.method === 'Clone' && m.supported);
  const canReset = methods.some(
    (m) => m.supported && m.details?.operations !== 'false' && m.details?.reset !== 'false'
  );
  const canPromote = methods.some(
    (m) => m.supported && m.details?.operations !== 'false' && m.details?.promote !== 'false'
  );
  const canUseRestorePoints = methods.some((m) => m.supported && m.details?.restorePoints !== 'false');
  const nativeTimeline = methods.some((m) => m.supported && m.details?.timeline === 'true');
  const canCreate = canManage && anySupported;
  const close = () => {
    mutations.forEach((m) => m.reset());
    setDialog(null);
  };

  const confirm = () => {
    if (!dialog) {
      return null;
    }
    switch (dialog.kind) {
      case 'reset': {
        const b = dialog.branch;
        return (
          <ConfirmDialog
            title={Messages.reset.title(b.name)}
            body={
              nativeTimeline
                ? Messages.reset.Timeline(b.instanceName ?? '', instanceName)
                : b.method === 'Snapshot'
                ? Messages.reset.Snapshot(b.instanceName ?? '', instanceName)
                : Messages.reset.Clone(b.database ?? '', b.sourceDatabase ?? '')
            }
            confirmLabel={Messages.actions.reset}
            destructive
            isSubmitting={resetBranch.isPending}
            error={resetBranch.error?.message}
            onClose={close}
            onConfirm={() => resetBranch.mutate(b.name, { onSuccess: close })}
          />
        );
      }
      case 'promote': {
        const b = dialog.branch;
        return (
          <ConfirmDialog
            title={Messages.promote.title(b.name, b.method === 'Snapshot' ? instanceName : b.sourceDatabase ?? '')}
            body={
              b.method === 'Snapshot'
                ? Messages.promote.Snapshot(instanceName, b.instanceName ?? '')
                : Messages.promote.Clone(b.sourceDatabase ?? '', b.database ?? '')
            }
            confirmLabel={Messages.actions.promote}
            destructive
            isSubmitting={promoteBranch.isPending}
            error={promoteBranch.error?.message}
            onClose={close}
            onConfirm={() => promoteBranch.mutate(b.name, { onSuccess: close })}
          />
        );
      }
      case 'rollback': {
        const rp = dialog.restorePoint;
        const at = formatTime(rp.createdAt);
        return (
          <ConfirmDialog
            title={Messages.rollback.title(rp.name)}
            body={
              nativeTimeline
                ? Messages.rollback.Timeline(instanceName, at)
                : rp.method === 'Clone'
                  ? Messages.rollback.Clone(rp.database ?? '', at)
                  : Messages.rollback.Snapshot(instanceName, at)
            }
            confirmLabel={Messages.actions.rollback}
            destructive
            isSubmitting={rollback.isPending}
            error={rollback.error?.message}
            onClose={close}
            onConfirm={() => rollback.mutate(rp.name, { onSuccess: close })}
          />
        );
      }
      case 'deleteRestorePoint':
        return (
          <ConfirmDialog
            title={Messages.deleteRestorePoint.title(dialog.restorePoint.name)}
            body={Messages.deleteRestorePoint.body}
            confirmLabel={Messages.delete}
            destructive
            isSubmitting={deleteRestorePoint.isPending}
            error={deleteRestorePoint.error?.message}
            onClose={close}
            onConfirm={() => deleteRestorePoint.mutate(dialog.restorePoint.name, { onSuccess: close })}
          />
        );
      case 'delete':
        return (
          <DeleteBranchDialog
            branch={dialog.branch}
            isSubmitting={deleteBranch.isPending}
            error={deleteBranch.error?.message}
            onClose={close}
            onConfirm={() => deleteBranch.mutate(dialog.branch.name, { onSuccess: close })}
          />
        );
      case 'create':
        return instance ? (
          <CreateBranchDialog
            instanceName={instanceName}
            databases={instance.databases}
            methods={methods}
            isSubmitting={createBranch.isPending}
            error={createBranch.error?.message}
            onClose={close}
            onSubmit={(branch) => createBranch.mutate(branch, { onSuccess: close })}
          />
        ) : null;
      case 'createRestorePoint':
        return instance ? (
          <CreateRestorePointDialog
            methods={methods}
            databases={instance.databases}
            isSubmitting={createRestorePoint.isPending}
            error={createRestorePoint.error?.message}
            onClose={close}
            onSubmit={(rp) => createRestorePoint.mutate(rp, { onSuccess: close })}
          />
        ) : null;
    }
  };

  return (
    <Stack sx={{ gap: 2, mt: 2 }}>
      <Stack direction="row" sx={{ alignItems: 'center', justifyContent: 'space-between', gap: 2 }}>
        <Box>
          <Typography variant="h6">{Messages.title}</Typography>
          <Typography variant="body2" color="text.secondary">
            {Messages.subtitle(cloneSupported)}
          </Typography>
        </Box>
        <Tooltip title={canManage ? '' : Messages.readOnly}>
          <span>
            <Button variant="contained" startIcon={<AddIcon />} disabled={!canCreate} onClick={() => setDialog({ kind: 'create' })}>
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
          canReset={canReset}
          canPromote={canPromote}
          onAction={(kind, branch) => setDialog({ kind, branch })}
        />
      )}
      {canUseRestorePoints && (
        <>
          <Divider />
          <RestorePointsSection
            restorePoints={restorePoints}
            canManage={canManage}
            canCreate={canCreate}
            onCreate={() => setDialog({ kind: 'createRestorePoint' })}
            onAction={(action, restorePoint) =>
              setDialog({ kind: action === 'rollback' ? 'rollback' : 'deleteRestorePoint', restorePoint })
            }
          />
        </>
      )}
      <OperationsList operations={operations} />
      {confirm()}
    </Stack>
  );
};
