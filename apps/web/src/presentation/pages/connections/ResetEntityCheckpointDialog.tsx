import React, { useEffect } from 'react';
import { useResetEntityCheckpoint } from '../../../application';
import type { ConnectionEntityConfig } from '../../../domain';
import { AuditedActionDialog } from '../../shared';

export interface ResetEntityCheckpointDialogProps {
  readonly connectionId: string;
  readonly entity: ConnectionEntityConfig | null;
  readonly onClose: () => void;
  readonly onResetSuccess?: () => void;
}

export function ResetEntityCheckpointDialog({
  connectionId,
  entity,
  onClose,
  onResetSuccess,
}: ResetEntityCheckpointDialogProps): React.JSX.Element {
  const { mutateAsync, reset, isPending, data } = useResetEntityCheckpoint();

  useEffect(() => {
    if (entity) reset();
  }, [entity, reset]);

  return (
    <AuditedActionDialog
      open={entity !== null}
      onOpenChange={(open) => {
        if (!open) {
          reset();
          onClose();
        }
      }}
      title="Reset & Re-backfill"
      description={
        entity
          ? `Clearing the watermark for ${entity.sourceEntityName} resets it to unsynced so you can run a fresh Initial Sync.`
          : ''
      }
      targetLabel="Entity"
      targetId={entity?.sourceEntityName ?? ''}
      confirmLabel="Reset Checkpoint"
      confirmVariant="destructive"
      isPending={isPending}
      problem={data && !data.ok ? data.error : null}
      onConfirm={async ({ reason }) => {
        if (!entity) return false;
        reset();
        const res = await mutateAsync({ connectionId, entityId: entity.id, reason });
        if (res.ok) {
          onClose();
          onResetSuccess?.();
          return true;
        }
        return false;
      }}
    />
  );
}
