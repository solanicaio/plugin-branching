import {
  Chip,
  ChipProps,
  IconButton,
  Link,
  Paper,
  Table,
  TableBody,
  TableCell,
  TableContainer,
  TableHead,
  TableRow,
  Tooltip,
  Typography,
} from '@mui/material';
import DeleteOutlineIcon from '@mui/icons-material/DeleteOutline';
import { Branch, BranchPhase } from 'types/branches.types';
import { formatTime } from '../branches-tab.utils';
import { Messages } from '../branches-tab.messages';

const PHASE_COLORS: Record<BranchPhase, ChipProps['color']> = {
  Pending: 'info',
  Creating: 'info',
  Ready: 'success',
  Failed: 'error',
  Deleting: 'default',
};

const BranchStatus = ({ branch }: { branch: Branch }) => {
  const phase: BranchPhase = branch.deleting ? 'Deleting' : branch.phase;
  return (
    <Tooltip title={branch.message ?? ''}>
      <Chip size="small" variant="outlined" color={PHASE_COLORS[phase]} label={Messages.phases[phase]} />
    </Tooltip>
  );
};

const durationHint = (branch: Branch) =>
  [
    branch.terminatedConnections ? Messages.terminated(branch.terminatedConnections) : '',
    branch.replicasCopyOnWrite === false ? Messages.standbysCopy : '',
  ]
    .filter(Boolean)
    .join(' ');

// The branch: a database of the source, or an instance of its own.
const BranchTarget = ({ branch, namespace }: { branch: Branch; namespace: string }) => {
  if (branch.method === 'Snapshot' && branch.instanceName) {
    return (
      <Tooltip title={Messages.openInstance(branch.instanceName)}>
        <Link href={`/databases/${namespace}/${branch.instanceName}`} variant="body2" sx={{ fontFamily: 'monospace' }}>
          {Messages.instanceTarget(branch.instanceName)}
        </Link>
      </Tooltip>
    );
  }
  return (
    <Tooltip title={Messages.connectHint(branch.database ?? '', branch.owner)}>
      <Typography variant="body2" sx={{ fontFamily: 'monospace' }}>
        {branch.database}
      </Typography>
    </Tooltip>
  );
};

interface BranchesTableProps {
  namespace: string;
  branches: Branch[];
  canManage: boolean;
  onDelete: (branch: Branch) => void;
}

export const BranchesTable = ({ namespace, branches, canManage, onDelete }: BranchesTableProps) => (
  <TableContainer component={Paper} variant="outlined">
    <Table size="small">
      <TableHead>
        <TableRow>
          <TableCell>{Messages.columns.name}</TableCell>
          <TableCell>{Messages.columns.database}</TableCell>
          <TableCell>{Messages.columns.source}</TableCell>
          <TableCell>{Messages.columns.status}</TableCell>
          <TableCell>{Messages.columns.created}</TableCell>
          <TableCell>{Messages.columns.duration}</TableCell>
          <TableCell align="right">{Messages.columns.actions}</TableCell>
        </TableRow>
      </TableHead>
      <TableBody>
        {branches.map((b) => (
          <TableRow key={b.name} hover>
            <TableCell>
              <Typography variant="body2" sx={{ fontWeight: 500 }}>
                {b.name}
              </Typography>
            </TableCell>
            <TableCell>
              <BranchTarget branch={b} namespace={namespace} />
            </TableCell>
            <TableCell>
              <Typography variant="body2" sx={{ fontFamily: b.method === 'Snapshot' ? undefined : 'monospace' }}>
                {b.method === 'Snapshot' ? Messages.wholeInstance(b.snapshotSource) : b.sourceDatabase}
              </Typography>
            </TableCell>
            <TableCell>
              <BranchStatus branch={b} />
            </TableCell>
            <TableCell>{formatTime(b.createdAt)}</TableCell>
            <TableCell>
              <Tooltip title={durationHint(b)}>
                <span>{b.duration}</span>
              </Tooltip>
            </TableCell>
            <TableCell align="right">
              <IconButton
                aria-label={`${Messages.delete} ${b.name}`}
                disabled={!canManage || b.deleting}
                onClick={() => onDelete(b)}
              >
                <DeleteOutlineIcon />
              </IconButton>
            </TableCell>
          </TableRow>
        ))}
      </TableBody>
    </Table>
  </TableContainer>
);
