import { afterEach, describe, expect, it, vi } from 'vitest';
import { cleanup, fireEvent, render, screen } from '@testing-library/react';
import { availableActions } from './branch-actions/branch-actions-menu';
import { CreateRestorePointDialog } from './restore-points/restore-points-section';
import { OperationsList } from './operations/operations-list';
import { Messages } from './branches-tab.messages';
import { Branch, MethodInfo, SourceDatabase } from 'types/branches.types';

const branch: Branch = {
  name: 'dev',
  method: 'Snapshot',
  instanceName: 'orders-dev',
  deletionPolicy: 'Delete',
  phase: 'Ready',
  creationTimestamp: '2026-11-10T12:00:00Z',
};

describe('availableActions', () => {
  it('resets and promotes ready branches only', () => {
    expect(availableActions(branch, true)).toEqual(['reset', 'promote', 'delete']);
    expect(availableActions({ ...branch, phase: 'Promoted' }, true)).toEqual(['delete']);
    expect(availableActions({ ...branch, phase: 'Resetting' }, true)).toEqual(['delete']);
    expect(availableActions(branch, false)).toEqual([]);
    expect(availableActions(branch, true, false, false)).toEqual(['delete']);
    expect(availableActions(branch, true, true, false)).toEqual(['reset', 'delete']);
  });
});

describe('CreateRestorePointDialog', () => {
  afterEach(cleanup);
  const methods: MethodInfo[] = [
    { method: 'Clone', supported: true },
    { method: 'Snapshot', supported: true },
  ];
  const databases: SourceDatabase[] = [
    { name: 'app', owner: 'app', branchable: true },
    { name: 'app_dev', owner: 'app', branchable: true, branch: true },
  ];

  it('keeps the whole instance by default', () => {
    const onSubmit = vi.fn();
    render(<CreateRestorePointDialog methods={methods} databases={databases} isSubmitting={false} onSubmit={onSubmit} onClose={vi.fn()} />);
    fireEvent.click(screen.getByRole('button', { name: Messages.create }));
    expect(onSubmit).toHaveBeenCalledWith({ method: 'Snapshot' });
  });

  it('keeps one database with the Clone method', () => {
    const onSubmit = vi.fn();
    render(<CreateRestorePointDialog methods={methods} databases={databases} isSubmitting={false} onSubmit={onSubmit} onClose={vi.fn()} />);
    fireEvent.click(screen.getByLabelText(Messages.restorePoints.methods.Clone));
    fireEvent.change(screen.getByLabelText(Messages.restorePoints.nameLabel), { target: { value: 'before-migration' } });
    fireEvent.click(screen.getByRole('button', { name: Messages.create }));
    expect(onSubmit).toHaveBeenCalledWith({ method: 'Clone', name: 'before-migration', database: 'app' });
  });

  it('names a PEAT timeline restore point honestly', () => {
    render(
      <CreateRestorePointDialog
        methods={[{ method: 'Snapshot', supported: true, details: { timeline: 'true' } }]}
        databases={databases}
        isSubmitting={false}
        onSubmit={vi.fn()}
        onClose={vi.fn()}
      />
    );
    expect(screen.getByLabelText('The whole instance (PEAT retained history)')).toBeTruthy();
  });
});

describe('OperationsList', () => {
  afterEach(cleanup);

  it('shows the restore point a promotion took first', () => {
    render(
      <OperationsList
        operations={[
          {
            name: 'promote-x',
            type: 'Promote',
            branch: 'dev',
            phase: 'Succeeded',
            duration: '32s',
            safetyRestorePoint: 'orders-before-dev-1a2b3c',
            creationTimestamp: '2026-11-10T12:00:00Z',
          },
        ]}
      />
    );
    expect(screen.getByText('dev (restore point orders-before-dev-1a2b3c taken first)')).toBeTruthy();
    expect(screen.getByText('Succeeded')).toBeTruthy();
  });
});
