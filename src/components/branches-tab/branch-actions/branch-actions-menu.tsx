import { useState } from 'react';
import { IconButton, Menu, MenuItem } from '@mui/material';
import MoreVertIcon from '@mui/icons-material/MoreVert';
import { Branch } from 'types/branches.types';
import { Messages } from '../branches-tab.messages';

export type BranchAction = 'reset' | 'promote' | 'delete';

interface BranchActionsMenuProps {
  branch: Branch;
  canManage: boolean;
  onAction: (action: BranchAction, branch: Branch) => void;
}

// Reset and promote need a ready branch; a promoted branch can only be deleted.
export const availableActions = (branch: Branch, canManage: boolean): BranchAction[] => {
  if (!canManage || branch.deleting) {
    return [];
  }
  if (branch.phase === 'Ready') {
    return ['reset', 'promote', 'delete'];
  }
  return ['delete'];
};

export const BranchActionsMenu = ({ branch, canManage, onAction }: BranchActionsMenuProps) => {
  const [anchor, setAnchor] = useState<HTMLElement | null>(null);
  const actions = availableActions(branch, canManage);
  return (
    <>
      <IconButton
        aria-label={Messages.branchActions(branch.name)}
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
              onAction(action, branch);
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
