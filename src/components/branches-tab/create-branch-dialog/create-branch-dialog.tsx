import { useMemo, useState } from 'react';
import {
  Alert,
  Button,
  Checkbox,
  Dialog,
  DialogActions,
  DialogContent,
  DialogTitle,
  FormControlLabel,
  FormHelperText,
  FormLabel,
  MenuItem,
  Radio,
  RadioGroup,
  Stack,
  TextField,
} from '@mui/material';
import { BranchMethod, MethodInfo, NewBranch, SourceDatabase } from 'types/branches.types';
import {
  BRANCH_NAME_PATTERN,
  DATABASE_PATTERN,
  INSTANCE_NAME_PATTERN,
  defaultDatabase,
  defaultInstanceName,
  formatBytes,
} from '../branches-tab.utils';
import { Messages } from '../branches-tab.messages';

interface CreateBranchDialogProps {
  // The source instance's name.
  instanceName: string;
  databases: SourceDatabase[];
  methods: MethodInfo[];
  isSubmitting: boolean;
  error?: string;
  onSubmit: (branch: NewBranch) => void;
  onClose: () => void;
}

export const CreateBranchDialog = ({
  instanceName,
  databases,
  methods,
  isSubmitting,
  error,
  onSubmit,
  onClose,
}: CreateBranchDialogProps) => {
  const sources = useMemo(() => databases.filter((d) => d.branchable), [databases]);
  const [method, setMethod] = useState<BranchMethod>(methods.find((m) => m.supported)?.method ?? 'Clone');
  const [name, setName] = useState('');
  const [source, setSource] = useState(sources.length === 1 ? sources[0].name : '');
  // Follow the name and source until the user edits them.
  const [database, setDatabase] = useState<string | null>(null);
  const [instance, setInstance] = useState<string | null>(null);
  const [terminate, setTerminate] = useState(true);
  const [submitted, setSubmitted] = useState(false);

  const isClone = method === 'Clone';
  const trimmedName = name.trim();
  const effectiveDatabase = database ?? (trimmedName && source ? defaultDatabase(source, trimmedName) : '');
  const effectiveInstance = instance ?? (trimmedName ? defaultInstanceName(instanceName, trimmedName) : '');
  const nameError = submitted && !BRANCH_NAME_PATTERN.test(trimmedName);
  const sourceError = submitted && isClone && !source;
  const databaseError = isClone && !!effectiveDatabase && !DATABASE_PATTERN.test(effectiveDatabase);
  const instanceError = !isClone && !!effectiveInstance && !INSTANCE_NAME_PATTERN.test(effectiveInstance);
  const owner = sources.find((d) => d.name === source)?.owner;
  const snapshot = methods.find((m) => m.method === 'Snapshot');
  const clone = methods.find((m) => m.method === 'Clone');

  const submit = () => {
    setSubmitted(true);
    if (!BRANCH_NAME_PATTERN.test(trimmedName)) {
      return;
    }
    if (isClone) {
      if (!source || databaseError) {
        return;
      }
      onSubmit({
        name: trimmedName,
        method,
        sourceDatabase: source,
        database: effectiveDatabase,
        sourceConnections: terminate ? 'Terminate' : 'Fail',
      });
      return;
    }
    if (instanceError || !effectiveInstance) {
      return;
    }
    onSubmit({ name: trimmedName, method, instanceName: effectiveInstance });
  };

  return (
    <Dialog open onClose={onClose} fullWidth maxWidth="sm">
      <DialogTitle>{Messages.createBranch}</DialogTitle>
      <DialogContent>
        <Stack sx={{ gap: 2, pt: 1 }}>
          {error && <Alert severity="error">{error}</Alert>}
          {methods.length > 1 && (
            <div>
              <FormLabel>{Messages.methodLabel}</FormLabel>
              <RadioGroup value={method} onChange={(e) => setMethod(e.target.value as BranchMethod)}>
                {methods.map((m) => (
                  <div key={m.method}>
                    <FormControlLabel
                      value={m.method}
                      control={<Radio />}
                      disabled={!m.supported}
                      label={Messages.methods[m.method] ?? m.method}
                    />
                    <FormHelperText sx={{ mt: -0.5, ml: 4 }}>
                      {m.supported ? Messages.methodHelp[m.method] : m.reason}
                    </FormHelperText>
                  </div>
                ))}
              </RadioGroup>
            </div>
          )}
          {isClone && (
            <TextField
              select
              label={Messages.source}
              value={source}
              onChange={(e) => setSource(e.target.value)}
              error={sourceError}
              helperText={sourceError ? Messages.sourceRequired : ' '}
            >
              {databases.map((d) => (
                <MenuItem key={d.name} value={d.name} disabled={!d.branchable}>
                  {d.branchable
                    ? Messages.sourceOption(d.name, d.owner, formatBytes(d.sizeBytes))
                    : `${d.name} — ${d.reason}`}
                </MenuItem>
              ))}
            </TextField>
          )}
          <TextField
            label={Messages.name}
            value={name}
            onChange={(e) => setName(e.target.value)}
            error={nameError}
            helperText={nameError ? Messages.nameInvalid : Messages.nameHelp}
            autoFocus
          />
          {isClone ? (
            <>
              <TextField
                label={Messages.database}
                value={effectiveDatabase}
                onChange={(e) => setDatabase(e.target.value)}
                error={databaseError}
                helperText={databaseError ? Messages.databaseInvalid : Messages.databaseHelp(owner)}
              />
              <div>
                <FormControlLabel
                  control={<Checkbox checked={terminate} onChange={(e) => setTerminate(e.target.checked)} />}
                  label={Messages.terminate}
                />
                <FormHelperText>{Messages.terminateHelp}</FormHelperText>
              </div>
              {clone?.details?.quotaCountsClones === 'true' && (
                <Alert severity="warning">{Messages.quotaCountsClones(clone.details.volumeSize)}</Alert>
              )}
            </>
          ) : (
            <>
              <TextField
                label={Messages.instanceName}
                value={effectiveInstance}
                onChange={(e) => setInstance(e.target.value)}
                error={instanceError}
                helperText={instanceError ? Messages.instanceNameInvalid : Messages.instanceNameHelp}
              />
              {snapshot?.details && <Alert severity="info">{Messages.snapshotDetails(snapshot.details)}</Alert>}
            </>
          )}
        </Stack>
      </DialogContent>
      <DialogActions>
        <Button onClick={onClose}>{Messages.cancel}</Button>
        <Button variant="contained" onClick={submit} disabled={isSubmitting}>
          {Messages.create}
        </Button>
      </DialogActions>
    </Dialog>
  );
};
