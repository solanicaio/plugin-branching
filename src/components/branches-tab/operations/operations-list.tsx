import { Paper, Stack, Table, TableBody, TableCell, TableContainer, TableHead, TableRow, Typography } from '@mui/material';
import { Operation } from 'types/branches.types';
import { formatTime } from '../branches-tab.utils';
import { PhaseChip } from '../branches-table/branches-table';
import { Messages } from '../branches-tab.messages';

const M = Messages.operations;

const target = (op: Operation) =>
  [op.branch ?? op.restorePoint, op.safetyRestorePoint ? `(${M.safety(op.safetyRestorePoint)})` : '']
    .filter(Boolean)
    .join(' ');

export const OperationsList = ({ operations }: { operations: Operation[] }) =>
  operations.length === 0 ? null : (
    <Stack sx={{ gap: 1 }}>
      <Typography variant="h6">{M.title}</Typography>
      <TableContainer component={Paper} variant="outlined">
        <Table size="small">
          <TableHead>
            <TableRow>
              <TableCell>{M.columns.type}</TableCell>
              <TableCell>{M.columns.target}</TableCell>
              <TableCell>{M.columns.status}</TableCell>
              <TableCell>{M.columns.started}</TableCell>
              <TableCell>{M.columns.took}</TableCell>
            </TableRow>
          </TableHead>
          <TableBody>
            {operations.map((op) => (
              <TableRow key={op.name}>
                <TableCell>{op.type}</TableCell>
                <TableCell>{target(op)}</TableCell>
                <TableCell>
                  <PhaseChip phase={op.phase} message={op.message} />
                </TableCell>
                <TableCell>{formatTime(op.startedAt)}</TableCell>
                <TableCell>{op.duration}</TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      </TableContainer>
    </Stack>
  );
