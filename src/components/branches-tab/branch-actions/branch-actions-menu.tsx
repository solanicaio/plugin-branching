import { useState } from 'react';
import { IconButton, Menu, MenuItem } from '@mui/material';
import MoreVertIcon from '@mui/icons-material/MoreVert';
import { Branch } from 'types/branches.types';
import { Messages } from '../branches-tab.messages';

export type BranchAction = 'reset' | 'promote' | 'delete';

interface BranchActionsMenuProps {
  branch: Branch;
  canManage: boolean;
  canReset?: boolean;
  canPromote?: boolean;
  onAction: (action: BranchAction, branch: Branch) => void;
}

// Reset and promote need a ready branch; a promoted branch can only be deleted.
export const availableActions = (
  branch: Branch,
  canManage: boolean,
  canReset = true,
  canPromote = true
): BranchAction[] => {
  if (!canManage || branch.deleting) {
    return [];
  }
  if (branch.phase === 'Ready') {
    return [...(canReset ? (['reset'] as const) : []), ...(canPromote ? (['promote'] as const) : []), 'delete'];
  }
  return ['delete'];
};

export const BranchActionsMenu = ({
  branch,
  canManage,
  canReset = true,
  canPromote = true,
  onAction,
}: BranchActionsMenuProps) => {
  const [anchor, setAnchor] = useState<HTMLElement | null>(null);
  const actions = availableActions(branch, canManage, canReset, canPromote);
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
