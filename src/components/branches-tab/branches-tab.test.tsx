import { afterEach, describe, expect, it, vi } from 'vitest';
import { cleanup, fireEvent, render, screen, within } from '@testing-library/react';
import { CreateBranchDialog } from './create-branch-dialog/create-branch-dialog';
import { BranchesTable } from './branches-table/branches-table';
import { defaultDatabase, defaultInstanceName, formatBytes } from './branches-tab.utils';
import { Messages } from './branches-tab.messages';
import { Branch, MethodInfo, SourceDatabase } from 'types/branches.types';

const cloneOnly: MethodInfo[] = [{ method: 'Clone', supported: true }];
const bothMethods: MethodInfo[] = [
  { method: 'Clone', supported: true },
  {
    method: 'Snapshot',
    supported: true,
    details: { snapshotSource: 'orders-2', standby: 'true', driver: 'zfs.csi.openebs.io', copyOnWrite: 'true' },
  },
];

const databases: SourceDatabase[] = [
  { name: 'postgres', owner: 'postgres', branchable: false, reason: 'system database' },
  { name: 'app', owner: 'app', sizeBytes: 8 * 1024 * 1024, branchable: true },
];

describe('defaultDatabase', () => {
  it('mirrors the backend default', () => {
    expect(defaultDatabase('app', 'feature-x')).toBe('app_feature_x');
    expect(defaultDatabase('Orders.DB', 'pr-12')).toBe('orders_db_pr_12');
    expect(defaultDatabase('1st', 'x')).toBe('_1st_x');
    expect(defaultDatabase('app', 'a'.repeat(80))).toHaveLength(63);
  });
});

describe('formatBytes', () => {
  it('formats sizes', () => {
    expect(formatBytes(undefined)).toBeUndefined();
    expect(formatBytes(512)).toBe('512 B');
    expect(formatBytes(8 * 1024 * 1024)).toBe('8.0 MB');
    expect(formatBytes(985 * 1024 * 1024)).toBe('985 MB');
  });
});

describe('CreateBranchDialog', () => {
  afterEach(cleanup);

  it('preselects the only branchable source and derives the database name', () => {
    const onSubmit = vi.fn();
    render(<CreateBranchDialog instanceName="orders" databases={databases} methods={cloneOnly} isSubmitting={false} onSubmit={onSubmit} onClose={vi.fn()} />);
    fireEvent.change(screen.getByLabelText(Messages.name), { target: { value: 'feature-x' } });
    expect((screen.getByLabelText(Messages.database) as HTMLInputElement).value).toBe('app_feature_x');
    fireEvent.click(screen.getByRole('button', { name: Messages.create }));
    expect(onSubmit).toHaveBeenCalledWith({
      name: 'feature-x',
      method: 'Clone',
      sourceDatabase: 'app',
      database: 'app_feature_x',
      sourceConnections: 'Terminate',
    });
  });

  it('can wait for the source to be idle instead of disconnecting clients', () => {
    const onSubmit = vi.fn();
    render(<CreateBranchDialog instanceName="orders" databases={databases} methods={cloneOnly} isSubmitting={false} onSubmit={onSubmit} onClose={vi.fn()} />);
    fireEvent.change(screen.getByLabelText(Messages.name), { target: { value: 'pr-1' } });
    fireEvent.change(screen.getByLabelText(Messages.database), { target: { value: 'custom_db' } });
    fireEvent.click(screen.getByLabelText(Messages.terminate));
    fireEvent.click(screen.getByRole('button', { name: Messages.create }));
    expect(onSubmit).toHaveBeenCalledWith({
      name: 'pr-1',
      method: 'Clone',
      sourceDatabase: 'app',
      database: 'custom_db',
      sourceConnections: 'Fail',
    });
  });

  it('validates the name and database', () => {
    const onSubmit = vi.fn();
    render(<CreateBranchDialog instanceName="orders" databases={databases} methods={cloneOnly} isSubmitting={false} onSubmit={onSubmit} onClose={vi.fn()} />);
    fireEvent.change(screen.getByLabelText(Messages.name), { target: { value: 'Bad_Name' } });
    fireEvent.click(screen.getByRole('button', { name: Messages.create }));
    expect(screen.getByText(Messages.nameInvalid)).toBeTruthy();
    fireEvent.change(screen.getByLabelText(Messages.name), { target: { value: 'ok' } });
    fireEvent.change(screen.getByLabelText(Messages.database), { target: { value: 'Bad-DB' } });
    fireEvent.click(screen.getByRole('button', { name: Messages.create }));
    expect(screen.getByText(Messages.databaseInvalid)).toBeTruthy();
    expect(onSubmit).not.toHaveBeenCalled();
  });

  it('warns that ZFS counts database branches against the volume', () => {
    const zfs: MethodInfo[] = [
      { method: 'Clone', supported: true, details: { driver: 'zfs.csi.openebs.io', quotaCountsClones: 'true', volumeSize: '10Gi' } },
    ];
    render(<CreateBranchDialog instanceName="orders" databases={databases} methods={zfs} isSubmitting={false} onSubmit={vi.fn()} onClose={vi.fn()} />);
    expect(screen.getByText(Messages.quotaCountsClones('10Gi'))).toBeTruthy();
    cleanup();
    render(<CreateBranchDialog instanceName="orders" databases={databases} methods={cloneOnly} isSubmitting={false} onSubmit={vi.fn()} onClose={vi.fn()} />);
    expect(screen.queryByText(/counts it against this instance's volume/)).toBeNull();
  });

  it('lists sources that cannot be branched as disabled', () => {
    render(
      <CreateBranchDialog
        instanceName="orders"
        methods={cloneOnly}
        databases={[...databases, { name: 'other', owner: 'other', branchable: true }]}
        isSubmitting={false}
        onSubmit={vi.fn()}
        onClose={vi.fn()}
      />
    );
    fireEvent.mouseDown(screen.getByRole('combobox'));
    const option = within(screen.getByRole('listbox')).getByText('postgres — system database');
    expect(option.closest('li')?.getAttribute('aria-disabled')).toBe('true');
  });
});

describe('CreateBranchDialog with the Snapshot method', () => {
  afterEach(cleanup);

  it('branches the whole instance into a new instance', () => {
    const onSubmit = vi.fn();
    render(
      <CreateBranchDialog
        instanceName="orders"
        databases={databases}
        methods={bothMethods}
        isSubmitting={false}
        onSubmit={onSubmit}
        onClose={vi.fn()}
      />
    );
    fireEvent.click(screen.getByLabelText(Messages.methods.Snapshot));
    expect(screen.queryByLabelText(Messages.source)).toBeNull();
    expect(screen.getByText(/Snapshots the replica orders-2/)).toBeTruthy();
    fireEvent.change(screen.getByLabelText(Messages.name), { target: { value: 'pr-7' } });
    expect((screen.getByLabelText(Messages.instanceName) as HTMLInputElement).value).toBe('orders-pr-7');
    fireEvent.click(screen.getByRole('button', { name: Messages.create }));
    expect(onSubmit).toHaveBeenCalledWith({ name: 'pr-7', method: 'Snapshot', instanceName: 'orders-pr-7' });
  });

  it('describes a PEAT timeline branch as copy-on-write', () => {
    const methods: MethodInfo[] = [
      { method: 'Snapshot', supported: true, details: { timeline: 'true', copyOnWrite: 'true' } },
    ];
    render(
      <CreateBranchDialog
        instanceName="orders"
        databases={[]}
        methods={methods}
        isSubmitting={false}
        onSubmit={vi.fn()}
        onClose={vi.fn()}
      />
    );
    expect(screen.getByText(/Creates a PEAT timeline branch/)).toBeTruthy();
  });

  it('disables methods the instance does not support', () => {
    render(
      <CreateBranchDialog
        instanceName="orders"
        databases={databases}
        methods={[cloneOnly[0], { method: 'Snapshot', supported: false, reason: 'no snapshots here' }]}
        isSubmitting={false}
        onSubmit={vi.fn()}
        onClose={vi.fn()}
      />
    );
    expect((screen.getByLabelText(Messages.methods.Snapshot) as HTMLInputElement).disabled).toBe(true);
    expect(screen.getByText('no snapshots here')).toBeTruthy();
  });

  it('offers only instance branches when the instance has no Clone method, as MariaDB', () => {
    const onSubmit = vi.fn();
    render(
      <CreateBranchDialog
        instanceName="shop"
        databases={[]}
        methods={[
          {
            method: 'Snapshot',
            supported: true,
            details: { snapshotSource: 'shop-2', standby: 'false', galera: 'true', driver: 'zfs.csi.openebs.io', copyOnWrite: 'true' },
          },
        ]}
        isSubmitting={false}
        onSubmit={onSubmit}
        onClose={vi.fn()}
      />
    );
    expect(screen.queryByLabelText(Messages.methods.Snapshot)).toBeNull();
    expect(screen.queryByLabelText(Messages.source)).toBeNull();
    expect(screen.getByText(/Snapshots the node shop-2, after it has applied the cluster's writes/)).toBeTruthy();
    fireEvent.change(screen.getByLabelText(Messages.name), { target: { value: 'pr-1' } });
    fireEvent.click(screen.getByRole('button', { name: Messages.create }));
    expect(onSubmit).toHaveBeenCalledWith({ name: 'pr-1', method: 'Snapshot', instanceName: 'shop-pr-1' });
  });
});

describe('snapshotDetails', () => {
  it('says what the engine snapshots', () => {
    const base = { snapshotSource: 'db-0', standby: 'false', driver: 'zfs.csi.openebs.io', copyOnWrite: 'true' };
    expect(Messages.snapshotDetails({ ...base, checkpoint: 'true' })).toMatch(/^Snapshots the primary db-0 after a checkpoint\./);
    expect(Messages.snapshotDetails(base)).toMatch(/^Snapshots the primary db-0\./);
    expect(Messages.snapshotDetails({ ...base, galera: 'true' })).toMatch(/^Snapshots the node db-0, after/);
  });
});

describe('defaultInstanceName', () => {
  it('mirrors the backend default', () => {
    expect(defaultInstanceName('orders', 'feature-x')).toBe('orders-feature-x');
    expect(defaultInstanceName('orders', 'a'.repeat(60)).length).toBeLessThanOrEqual(50);
  });
});

describe('BranchesTable', () => {
  afterEach(cleanup);

  const branch: Branch = {
    name: 'feature-x',
    method: 'Clone',
    sourceDatabase: 'app',
    database: 'app_feature_x',
    sourceConnections: 'Terminate',
    deletionPolicy: 'Delete',
    phase: 'Ready',
    duration: '412ms',
    creationTimestamp: '2026-11-10T12:00:00Z',
  };

  it('deletes branches only when the user may manage them', () => {
    const onAction = vi.fn();
    const { rerender } = render(<BranchesTable namespace="team-a" branches={[branch]} canManage={false} onAction={onAction} />);
    const button = screen.getByRole('button', { name: Messages.branchActions('feature-x') }) as HTMLButtonElement;
    expect(button.disabled).toBe(true);
    rerender(<BranchesTable namespace="team-a" branches={[branch]} canManage onAction={onAction} />);
    fireEvent.click(screen.getByRole('button', { name: Messages.branchActions('feature-x') }));
    expect(screen.getAllByRole('menuitem').map((m) => m.textContent)).toEqual(['Reset', 'Promote', 'Delete']);
    fireEvent.click(screen.getByRole('menuitem', { name: 'Promote' }));
    expect(onAction).toHaveBeenCalledWith('promote', branch);
    expect(screen.getByText('Ready')).toBeTruthy();
    expect(screen.getByText('412ms')).toBeTruthy();
  });

  it('links Snapshot branches to their instance', () => {
    const snap: Branch = {
      ...branch,
      name: 'pr-7',
      method: 'Snapshot',
      database: undefined,
      sourceDatabase: undefined,
      instanceName: 'orders-pr-7',
      snapshotSource: 'orders-2',
    };
    render(<BranchesTable namespace="team-a" branches={[snap]} canManage onAction={vi.fn()} />);
    const link = screen.getByRole('link', { name: Messages.openInstance('orders-pr-7') });
    expect(link.getAttribute('href')).toBe('/databases/team-a/orders-pr-7');
    expect(screen.getByText('whole instance (snapshot of orders-2)')).toBeTruthy();
  });
});
