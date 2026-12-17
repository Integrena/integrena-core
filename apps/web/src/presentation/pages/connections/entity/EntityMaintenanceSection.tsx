import {
  Button,
  FormSection,
  formatLocalTimestamp,
  formatUtcTimestamp,
} from '@integrena/ui';
import { RefreshCw, RotateCcw, Trash2 } from 'lucide-react';
import React, { useState } from 'react';
import type { ConnectionEntityConfig } from '../../../../domain';
import { type CockpitNavigateFn, formatInteger, ReadOnlyFieldGrid } from '../../../shared';
import { RemoveEntityDialog } from '../RemoveEntityDialog';
import { ResetEntityCheckpointDialog } from '../ResetEntityCheckpointDialog';

export interface EntityMaintenanceSectionProps {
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

export function EntityMaintenanceSection({
  connectionId,
  entity,
  canOperate,
  canAdmin,
  hasActiveRun,
  isSyncPending,
  onSyncFullRefresh,
  onDetailMutated,
  onNavigate,
}: EntityMaintenanceSectionProps): React.JSX.Element {
  const [resetDialogOpen, setResetDialogOpen] = useState(false);
  const [removeDialogOpen, setRemoveDialogOpen] = useState(false);

  return (
    <>
      <FormSection title="Sync Watermark">
        <ReadOnlyFieldGrid
          items={[
            {
              key: 'cursor',
              label: 'Checkpoint Cursor',
              value: <span className="font-mono text-sm">{entity.checkpointCursor ?? 'None'}</span>,
            },
            {
              key: 'lastSynced',
              label: 'Last Synced',
              value: (
                <span
                  title={
                    entity.lastSyncedAtUtc ? formatUtcTimestamp(entity.lastSyncedAtUtc) : undefined
                  }
                  className="font-mono text-sm tabular-nums"
                >
                  {entity.lastSyncedAtUtc ? formatLocalTimestamp(entity.lastSyncedAtUtc) : 'Never'}
                </span>
              ),
            },
            {
              key: 'records',
              label: 'Total Records Synced',
              value: (
                <span className="font-mono text-sm tabular-nums">
                  {formatInteger(entity.totalRecordsSynced)}
                </span>
              ),
            },
          ]}
        />
      </FormSection>

      {canOperate ? (
        <FormSection title="Maintenance Actions">
          <div className="flex flex-wrap items-center gap-3">
            <Button
              type="button"
              variant="outline"
              size="sm"
              disabled={isSyncPending || hasActiveRun || !entity.isEnabled}
              onClick={() => void onSyncFullRefresh()}
              className="gap-1.5"
            >
              <RefreshCw aria-hidden="true" className="h-3.5 w-3.5" />
              <span>Run Full Refresh Once</span>
            </Button>
            {canAdmin ? (
              <Button
                type="button"
                variant="outline"
                size="sm"
                onClick={() => setResetDialogOpen(true)}
                className="gap-1.5"
              >
                <RotateCcw aria-hidden="true" className="h-3.5 w-3.5" />
                <span>Reset &amp; Re-backfill</span>
              </Button>
            ) : null}
            <Button
              type="button"
              variant="destructiveGhost"
              size="sm"
              onClick={() => setRemoveDialogOpen(true)}
              className="gap-1.5"
            >
              <Trash2 aria-hidden="true" className="h-3.5 w-3.5" />
              <span>Remove Entity</span>
            </Button>
          </div>
        </FormSection>
      ) : null}

      <ResetEntityCheckpointDialog
        connectionId={connectionId}
        entity={resetDialogOpen ? entity : null}
        onClose={() => setResetDialogOpen(false)}
        onResetSuccess={onDetailMutated}
      />

      <RemoveEntityDialog
        connectionId={connectionId}
        entity={removeDialogOpen ? entity : null}
        onClose={() => setRemoveDialogOpen(false)}
        onRemoveSuccess={() =>
          onNavigate({ to: '/connections/$connectionId', connectionId, tab: 'entities' })
        }
      />
    </>
  );
}
