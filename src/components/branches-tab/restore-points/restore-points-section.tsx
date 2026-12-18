import { useState } from 'react';
import {
  Alert,
  Box,
  Button,
  Dialog,
  DialogActions,
  DialogContent,
  DialogTitle,
  FormControlLabel,
  FormLabel,
  IconButton,
  Menu,
  MenuItem,
  Paper,
  Radio,
  RadioGroup,
  Stack,
  Table,
  TableBody,
  TableCell,
  TableContainer,
  TableHead,
  TableRow,
  TextField,
  Typography,
} from '@mui/material';
import AddIcon from '@mui/icons-material/Add';
import MoreVertIcon from '@mui/icons-material/MoreVert';
import { BranchMethod, MethodInfo, NewRestorePoint, RestorePoint, SourceDatabase } from 'types/branches.types';
import { BRANCH_NAME_PATTERN, formatTime } from '../branches-tab.utils';
import { PhaseChip } from '../branches-table/branches-table';
import { Messages } from '../branches-tab.messages';

const M = Messages.restorePoints;

export type RestorePointAction = 'rollback' | 'delete';

interface CreateRestorePointDialogProps {
  methods: MethodInfo[];
  databases: SourceDatabase[];
  isSubmitting: boolean;
  error?: string;
  onSubmit: (rp: NewRestorePoint) => void;
  onClose: () => void;
}

export const CreateRestorePointDialog = ({
  methods,
  databases,
  isSubmitting,
  error,
  onSubmit,
  onClose,
}: CreateRestorePointDialogProps) => {
  const supported = methods.filter((m) => m.supported);
  const [method, setMethod] = useState<BranchMethod>(
    supported.find((m) => m.method === 'Snapshot')?.method ?? supported[0]?.method ?? 'Snapshot'
  );
  const sources = databases.filter((d) => d.branchable && !d.branch);
  const [database, setDatabase] = useState(sources.length === 1 ? sources[0].name : '');
  const [name, setName] = useState('');
  const nameError = name !== '' && !BRANCH_NAME_PATTERN.test(name);
  const canSubmit = !nameError && (method !== 'Clone' || database !== '');

  return (
    <Dialog open onClose={onClose} fullWidth maxWidth="sm">
      <DialogTitle>{M.create}</DialogTitle>
      <DialogContent>
        <Stack sx={{ gap: 2, pt: 1 }}>
          {error && <Alert severity="error">{error}</Alert>}
          <div>
            <FormLabel>{M.methodLabel}</FormLabel>
            <RadioGroup value={method} onChange={(e) => setMethod(e.target.value as BranchMethod)}>
              {methods.map((m) => (
                <FormControlLabel
                  key={m.method}
                  value={m.method}
                  control={<Radio />}
                  disabled={!m.supported}
                  label={
                    m.details?.timeline === 'true'
                      ? 'The whole instance (PEAT retained history)'
                      : M.methods[m.method]
                  }
                />
              ))}
            </RadioGroup>
          </div>
          {method === 'Clone' && (
            <TextField select label={M.databaseLabel} value={database} onChange={(e) => setDatabase(e.target.value)}>
              {sources.map((d) => (
                <MenuItem key={d.name} value={d.name}>
                  {d.name}
                </MenuItem>
              ))}
            </TextField>
          )}
          <TextField
            label={M.nameLabel}
            value={name}
            onChange={(e) => setName(e.target.value.trim())}
            error={nameError}
            helperText={nameError ? Messages.nameInvalid : M.nameHelp}
          />
        </Stack>
      </DialogContent>
      <DialogActions>
        <Button onClick={onClose}>{Messages.cancel}</Button>
        <Button
          variant="contained"
          disabled={isSubmitting || !canSubmit}
          onClick={() =>
            onSubmit({ method, ...(name ? { name } : {}), ...(method === 'Clone' ? { database } : {}) })
          }
        >
          {Messages.create}
        </Button>
      </DialogActions>
    </Dialog>
  );
};

const RestorePointMenu = ({
  rp,
  canManage,
  onAction,
}: {
  rp: RestorePoint;
  canManage: boolean;
  onAction: (action: RestorePointAction, rp: RestorePoint) => void;
}) => {
  const [anchor, setAnchor] = useState<HTMLElement | null>(null);
  const actions: RestorePointAction[] = !canManage || rp.deleting ? [] : rp.phase === 'Ready' ? ['rollback', 'delete'] : ['delete'];
  return (
    <>
      <IconButton
        aria-label={Messages.restorePointActions(rp.name)}
        disabled={actions.length === 0}
        onClick={(e) => setAnchor(e.currentTarget)}
      >
        <MoreVertIcon />
      </IconButton>
      <Menu anchorEl={anchor} open={!!anchor} onClose={() => setAnchor(null)}>
        {actions.map((action) => (
          <MenuItem
            key={action}
            onClick={() => {
              setAnchor(null);
              onAction(action, rp);
            }}
            sx={action === 'delete' ? { color: 'error.main' } : undefined}
          >
            {Messages.actions[action]}
          </MenuItem>
        ))}
      </Menu>
    </>
  );
};

interface RestorePointsSectionProps {
  restorePoints: RestorePoint[];
  canManage: boolean;
  canCreate: boolean;
  onCreate: () => void;
  onAction: (action: RestorePointAction, rp: RestorePoint) => void;
}

export const RestorePointsSection = ({ restorePoints, canManage, canCreate, onCreate, onAction }: RestorePointsSectionProps) => (
  <Stack sx={{ gap: 1 }}>
    <Stack direction="row" sx={{ alignItems: 'center', justifyContent: 'space-between', gap: 2 }}>
      <Box>
        <Typography variant="h6">{M.title}</Typography>
        <Typography variant="body2" color="text.secondary">
          {M.subtitle}
        </Typography>
      </Box>
      <Button variant="outlined" startIcon={<AddIcon />} disabled={!canCreate} onClick={onCreate}>
        {M.create}
      </Button>
    </Stack>
    {restorePoints.length === 0 ? (
      <Typography variant="body2" color="text.secondary">
        {M.none}
      </Typography>
    ) : (
      <TableContainer component={Paper} variant="outlined">
        <Table size="small">
          <TableHead>
            <TableRow>
              <TableCell>{M.columns.name}</TableCell>
              <TableCell>{M.columns.of}</TableCell>
              <TableCell>{M.columns.status}</TableCell>
              <TableCell>{M.columns.created}</TableCell>
              <TableCell>{M.columns.took}</TableCell>
              <TableCell align="right">{M.columns.actions}</TableCell>
            </TableRow>
          </TableHead>
          <TableBody>
            {restorePoints.map((rp) => (
              <TableRow key={rp.name} hover>
                <TableCell>
                  <Typography variant="body2" sx={{ fontWeight: 500 }}>
                    {rp.name}
                  </Typography>
                </TableCell>
                <TableCell>{rp.method === 'Clone' && rp.database ? M.database(rp.database) : M.wholeInstance}</TableCell>
                <TableCell>
                  <PhaseChip phase={rp.deleting ? 'Deleting' : rp.phase} message={rp.message} />
                </TableCell>
                <TableCell>{formatTime(rp.createdAt)}</TableCell>
                <TableCell>{rp.duration}</TableCell>
                <TableCell align="right">
                  <RestorePointMenu rp={rp} canManage={canManage} onAction={onAction} />
                </TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      </TableContainer>
    )}
  </Stack>
);
