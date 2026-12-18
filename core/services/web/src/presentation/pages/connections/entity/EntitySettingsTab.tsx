import React from 'react';
import type { ConnectionEntityConfig } from '../../../../domain';
import type { CockpitNavigateFn } from '../../../shared';
import { EntityMaintenanceSection } from './EntityMaintenanceSection';
import { EntitySyncConfigForm } from './EntitySyncConfigForm';

export interface EntitySettingsTabProps {
  readonly connectionId: string;
  readonly entity: ConnectionEntityConfig;
  readonly canOperate: boolean;
  readonly canAdmin: boolean;
  readonly hasActiveRun: boolean;
  readonly isSyncPending: boolean;
  readonly onSyncFullRefresh: () => Promise<void>;
  readonly onDetailMutated: () => void;
  readonly onNavigate: CockpitNavigateFn;
}

export function EntitySettingsTab({
  connectionId,
  entity,
  canOperate,
  canAdmin,
  hasActiveRun,
  isSyncPending,
  onSyncFullRefresh,
  onDetailMutated,
  onNavigate,
}: EntitySettingsTabProps): React.JSX.Element {
  return (
    <div className="space-y-6">
      <EntitySyncConfigForm
        connectionId={connectionId}
        entity={entity}
        canOperate={canOperate}
        onDetailMutated={onDetailMutated}
      />
      <EntityMaintenanceSection
        connectionId={connectionId}
        entity={entity}
        canOperate={canOperate}
        canAdmin={canAdmin}
        hasActiveRun={hasActiveRun}
        isSyncPending={isSyncPending}
        onSyncFullRefresh={onSyncFullRefresh}
        onDetailMutated={onDetailMutated}
        onNavigate={onNavigate}
      />
    </div>
  );
}
