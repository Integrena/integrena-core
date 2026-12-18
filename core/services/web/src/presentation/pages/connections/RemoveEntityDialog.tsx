import { ConfirmActionDialog } from '@integrena/ui';
import React, { useEffect, useState } from 'react';
import { useRemoveConnectionEntity } from '../../../application';
import type { ConnectionEntityConfig } from '../../../domain';

export interface RemoveEntityDialogProps {
  readonly connectionId: string;
  readonly entity: ConnectionEntityConfig | null;
  readonly onClose: () => void;
  readonly onRemoveSuccess?: () => void;
}

export function RemoveEntityDialog({
  connectionId,
  entity,
  onClose,
  onRemoveSuccess,
}: RemoveEntityDialogProps): React.JSX.Element {
  const { mutateAsync, reset, isPending } = useRemoveConnectionEntity();
  const [errorMessage, setErrorMessage] = useState<string | null>(null);

  useEffect(() => {
    if (entity) {
      reset();
      setErrorMessage(null);
    }
  }, [entity, reset]);

  return (
    <ConfirmActionDialog
      open={entity !== null}
      onOpenChange={(open) => {
        if (!open && !isPending) {
          reset();
          setErrorMessage(null);
          onClose();
        }
      }}
      title="Remove Entity"
      description={
        <>
          Remove <span className="font-semibold text-foreground">{entity?.sourceEntityName}</span>{' '}
          from this connection? Historical synced records remain preserved.
        </>
      }
      confirmLabel="Remove Entity"
      pendingLabel="Removing..."
      isPending={isPending}
      errorMessage={errorMessage}
      onConfirm={() => {
        if (!entity) return;
        void (async () => {
          reset();
          setErrorMessage(null);
          const res = await mutateAsync({ connectionId, entityId: entity.id });
          if (res.ok) {
            onClose();
            onRemoveSuccess?.();
          } else {
            setErrorMessage(res.error.message || 'Failed to remove entity.');
          }
        })();
      }}
    />
  );
}
