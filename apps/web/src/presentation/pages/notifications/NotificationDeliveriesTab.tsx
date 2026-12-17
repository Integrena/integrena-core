import {
  type ApiProblem,
  DataTable,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@integrena/ui';
import { Send } from 'lucide-react';
import React, { useCallback, useMemo, useState } from 'react';
import {
  useNotificationDeliveries,
  useOperatorSession,
  useRetryNotificationDelivery,
} from '../../../application';
import { type NotificationDeliveryItem, NotificationDeliveryStatus } from '../../../domain';
import { ApiProblemBanner, AuditedActionDialog, OffsetPaginationBar } from '../../shared';
import {
  ALL_NOTIFICATION_FILTER,
  CHANNEL_VALUES,
  DELIVERY_STATUS_VALUES,
} from './notification-constants';
import { buildNotificationDeliveryColumns } from './notification-delivery-columns';

const PAGE_SIZE = 25;

export interface NotificationDeliveriesTabProps {
  readonly canOperate: boolean;
}

export function NotificationDeliveriesTab({
  canOperate,
}: NotificationDeliveriesTabProps): React.JSX.Element {
  const { orgUnitId, subject } = useOperatorSession();
  const [statusFilter, setStatusFilter] = useState<string>(ALL_NOTIFICATION_FILTER);
  const [channelFilter, setChannelFilter] = useState<string>(ALL_NOTIFICATION_FILTER);
  const scopeKey = `${orgUnitId}::${subject}::${statusFilter}::${channelFilter}`;
  const [pagination, setPagination] = useState<{
    readonly scopeKey: string;
    readonly offset: number;
  }>({ scopeKey, offset: 0 });
  const offset = pagination.scopeKey === scopeKey ? pagination.offset : 0;

  const deliveriesQuery = useNotificationDeliveries({
    status:
      statusFilter === ALL_NOTIFICATION_FILTER
        ? undefined
        : DELIVERY_STATUS_VALUES.find((v) => v === statusFilter),
    channel:
      channelFilter === ALL_NOTIFICATION_FILTER
        ? undefined
        : CHANNEL_VALUES.find((v) => v === channelFilter),
    limit: PAGE_SIZE,
    offset,
  });

  const {
    reset: resetRetry,
    mutateAsync: mutateRetryAsync,
    isPending: isRetryPending,
    data: retryData,
  } = useRetryNotificationDelivery();
  const [retryTarget, setRetryTarget] = useState<NotificationDeliveryItem | null>(null);
  const [retryDialogError, setRetryDialogError] = useState<ApiProblem | null>(null);

  const retryProblem =
    retryDialogError ?? (retryData && !retryData.ok ? retryData.error : null);

  const handleRequestRetry = useCallback(
    (delivery: NotificationDeliveryItem) => {
      resetRetry();
      setRetryDialogError(null);
      setRetryTarget(delivery);
    },
    [resetRetry],
  );

  const handleConfirmRetry = async ({ reason }: { readonly reason: string }): Promise<boolean> => {
    if (!retryTarget) return false;
    setRetryDialogError(null);
    try {
      const res = await mutateRetryAsync({ deliveryId: retryTarget.id, reason });
      return res.ok;
    } catch (error) {
      setRetryDialogError({
        code: 'NETWORK_FAILURE',
        status: 0,
        message: error instanceof Error ? error.message : 'Unable to retry channel delivery.',
      });
      return false;
    }
  };

  const columns = useMemo(
    () => buildNotificationDeliveryColumns({ canOperate, onRequestRetry: handleRequestRetry }),
    [canOperate, handleRequestRetry],
  );

  const deliveries = deliveriesQuery.data?.items ?? [];
  const total = deliveriesQuery.data?.total ?? 0;

  return (
    <div className="space-y-4">
      <ApiProblemBanner
        problem={deliveriesQuery.problem}
        titlePrefix="Unable to Load Delivery Log"
        onRetry={() => void deliveriesQuery.refetch()}
      />

      <DataTable
        variant="grid"
        columns={columns}
        data={deliveries}
        getRowId={(d) => d.id}
        isLoading={deliveriesQuery.isLoading}
        ariaLabel="Notification channel delivery log"
        hasActiveFilters={
          statusFilter !== ALL_NOTIFICATION_FILTER || channelFilter !== ALL_NOTIFICATION_FILTER
        }
        onClearFilters={() => {
          setStatusFilter(ALL_NOTIFICATION_FILTER);
          setChannelFilter(ALL_NOTIFICATION_FILTER);
        }}
        filterSlot={
          <div className="flex flex-wrap items-center gap-2">
            <Select value={statusFilter} onValueChange={setStatusFilter}>
              <SelectTrigger
                className="h-9 w-36 text-xs"
                aria-label="Filter deliveries by status"
              >
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value={ALL_NOTIFICATION_FILTER}>All Statuses</SelectItem>
                <SelectItem value={NotificationDeliveryStatus.DELIVERED}>Delivered</SelectItem>
                <SelectItem value={NotificationDeliveryStatus.FAILED}>Failed</SelectItem>
                <SelectItem value={NotificationDeliveryStatus.PENDING}>Pending</SelectItem>
              </SelectContent>
            </Select>
            <Select value={channelFilter} onValueChange={setChannelFilter}>
              <SelectTrigger
                className="h-9 w-40 text-xs"
                aria-label="Filter deliveries by channel"
              >
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value={ALL_NOTIFICATION_FILTER}>All Channels</SelectItem>
                {CHANNEL_VALUES.map((ch) => (
                  <SelectItem key={ch} value={ch}>
                    {ch}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </div>
        }
        emptyIcon={<Send aria-hidden="true" className="h-6 w-6" />}
        emptyTitle="No channel deliveries recorded"
        noMatchesTitle="No channel deliveries match your current filter."
      />

      {total > PAGE_SIZE ? (
        <OffsetPaginationBar
          offset={offset}
          pageSize={PAGE_SIZE}
          itemCount={deliveries.length}
          totalCount={total}
          isFetching={deliveriesQuery.isFetching}
          onPrevious={() => setPagination({ scopeKey, offset: Math.max(0, offset - PAGE_SIZE) })}
          onNext={() => setPagination({ scopeKey, offset: offset + PAGE_SIZE })}
        />
      ) : null}

      <AuditedActionDialog
        open={retryTarget !== null}
        onOpenChange={(open) => {
          if (!open) {
            setRetryDialogError(null);
            setRetryTarget(null);
          }
        }}
        title="Retry Failed Channel Delivery"
        description={`Re-dispatch ${retryTarget?.channel ?? ''} delivery for "${retryTarget?.routeName ?? ''}".`}
        targetLabel="Delivery ID"
        targetId={retryTarget?.id ?? ''}
        confirmLabel="Confirm Retry"
        isPending={isRetryPending}
        problem={retryProblem}
        onConfirm={handleConfirmRetry}
      />
    </div>
  );
}
