import { Alert, Button, Dialog, DialogActions, DialogContent, DialogContentText, DialogTitle } from '@mui/material';
import { Messages } from '../branches-tab.messages';

interface ConfirmDialogProps {
  title: string;
  body: string;
  confirmLabel: string;
  destructive?: boolean;
  isSubmitting: boolean;
  error?: string;
  onConfirm: () => void;
  onClose: () => void;
}

export const ConfirmDialog = ({
  title,
  body,
  confirmLabel,
  destructive,
  isSubmitting,
  error,
  onConfirm,
  onClose,
}: ConfirmDialogProps) => (
  <Dialog open onClose={onClose} fullWidth maxWidth="sm">
    <DialogTitle>{title}</DialogTitle>
    <DialogContent>
      {error && (
        <Alert severity="error" sx={{ mb: 2 }}>
          {error}
        </Alert>
      )}
      <DialogContentText>{body}</DialogContentText>
    </DialogContent>
    <DialogActions>
      <Button onClick={onClose}>{Messages.cancel}</Button>
      <Button color={destructive ? 'error' : 'primary'} variant="contained" onClick={onConfirm} disabled={isSubmitting}>
        {confirmLabel}
      </Button>
    </DialogActions>
  </Dialog>
);
