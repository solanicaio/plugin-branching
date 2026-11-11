import { Alert, Button, Dialog, DialogActions, DialogContent, DialogContentText, DialogTitle } from '@mui/material';
import { Branch } from 'types/branches.types';
import { Messages } from '../branches-tab.messages';

interface DeleteBranchDialogProps {
  branch: Branch;
  isSubmitting: boolean;
  error?: string;
  onConfirm: () => void;
  onClose: () => void;
}

export const DeleteBranchDialog = ({ branch, isSubmitting, error, onConfirm, onClose }: DeleteBranchDialogProps) => (
  <Dialog open onClose={onClose} fullWidth maxWidth="xs">
    <DialogTitle>{Messages.deleteTitle(branch.name)}</DialogTitle>
    <DialogContent>
      {error && (
        <Alert severity="error" sx={{ mb: 2 }}>
          {error}
        </Alert>
      )}
      <DialogContentText>
        {Messages.deleteBody(
          branch.method === 'Snapshot' ? `instance ${branch.instanceName}` : `database ${branch.database}`
        )}
      </DialogContentText>
    </DialogContent>
    <DialogActions>
      <Button onClick={onClose}>{Messages.cancel}</Button>
      <Button color="error" variant="contained" onClick={onConfirm} disabled={isSubmitting}>
        {Messages.delete}
      </Button>
    </DialogActions>
  </Dialog>
);
