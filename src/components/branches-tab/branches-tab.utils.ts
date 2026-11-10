const MAX_DATABASE_LENGTH = 63;
const MAX_INSTANCE_NAME_LENGTH = 50;

export const BRANCH_NAME_PATTERN = /^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$/;
export const DATABASE_PATTERN = /^[a-z_][a-z0-9_]{0,62}$/;
export const INSTANCE_NAME_PATTERN = /^[a-z]([a-z0-9-]{0,48}[a-z0-9])?$/;

// Mirrors the backend's default: <instance>-<branch name>.
export const defaultInstanceName = (instance: string, name: string) =>
  `${instance}-${name}`.replace(/^-+|-+$/g, '').slice(0, MAX_INSTANCE_NAME_LENGTH).replace(/-+$/, '');

// Mirrors the backend's default: <source>_<branch name>, as a valid identifier.
export const defaultDatabase = (source: string, name: string) => {
  let db = `${source}_${name}`.toLowerCase().replace(/[^a-z0-9_]+/g, '_');
  if (db === '' || /^[0-9]/.test(db)) {
    db = `_${db}`;
  }
  return db.slice(0, MAX_DATABASE_LENGTH);
};

const UNITS = ['B', 'kB', 'MB', 'GB', 'TB'];

export const formatBytes = (bytes?: number) => {
  if (bytes === undefined || bytes === null) {
    return undefined;
  }
  let value = bytes;
  let unit = 0;
  while (value >= 1024 && unit < UNITS.length - 1) {
    value /= 1024;
    unit++;
  }
  return `${value < 10 && unit > 0 ? value.toFixed(1) : Math.round(value)} ${UNITS[unit]}`;
};

export const formatTime = (iso?: string) => (iso ? new Date(iso).toLocaleString() : '');
