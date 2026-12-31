import { QueryClient } from '@tanstack/react-query';
import type { ClusterDetailTabProps, PluginRegisterFn } from '@openeverest/plugin-sdk';
import { PluginRoot } from 'components/plugin-root/plugin-root';
import { BranchesTab } from 'components/branches-tab/branches-tab';
import { Messages } from 'components/branches-tab/branches-tab.messages';

const TAB_PATH = 'branches';
// Providers the backend has a branching engine for; keep in sync with the
// engines in backend/main.go and the chart's extensionPoints.
// provider-cloudnative-pg is the name cloudnative-pg registered before it
// dropped the "provider-" prefix (openeverest/openeverest#4189); it can be
// dropped after GA.
const SUPPORTED_PROVIDERS = ['cloudnative-pg', 'provider-cloudnative-pg', 'mariadb', 'mssql', 'peat'];

const register: PluginRegisterFn = (api) => {
  const queryClient = new QueryClient();

  const BranchesTabExtension = ({ namespace, instanceName }: ClusterDetailTabProps) => (
    <PluginRoot api={api} queryClient={queryClient}>
      <BranchesTab namespace={namespace} instanceName={instanceName} />
    </PluginRoot>
  );

  api.registerExtension({
    type: 'clusterDetailTab',
    label: Messages.tabLabel,
    path: TAB_PATH,
    component: BranchesTabExtension,
    providers: SUPPORTED_PROVIDERS,
  });
};

export default register;
