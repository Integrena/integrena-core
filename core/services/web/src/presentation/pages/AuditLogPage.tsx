import {
  Button,
  CopyableIdPill,
  DataTable,
  formatLocalTimestamp,
  formatUtcTimestamp,
  PageHeader,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  StatusBadge,
  StatusTone,
} from '@integrena/ui';
import type { ColumnDef, PaginationState } from '@tanstack/react-table';
import { RefreshCw, ShieldCheck } from 'lucide-react';
import React, { useMemo, useState } from 'react';
import { useAuditLog, useDebouncedValue, useOperatorSession } from '../../application';
import {
  type AuditLogItem,
  canViewAuditLog,
  OperatorAuditAction,
  PlatformCapability,
} from '../../domain';
import { AccessRestrictedCard, ApiProblemBanner } from '../shared';

const ALL_ACTIONS = '__ALL__';

export function AuditLogPage(): React.JSX.Element {
  const { capabilities, orgUnitId } = useOperatorSession();
  const canAudit = canViewAuditLog(capabilities);

  const [actionFilter, setActionFilter] = useState<string>(ALL_ACTIONS);
  const [actorSearch, setActorSearch] = useState<string>('');
  const [pagination, setPagination] = useState<PaginationState>({ pageIndex: 0, pageSize: 25 });

  const debouncedActor = useDebouncedValue(actorSearch.trim(), 300);

  const auditQuery = useAuditLog(
    {
      action: actionFilter === ALL_ACTIONS ? undefined : actionFilter,
      actorSubject: debouncedActor || undefined,
      limit: pagination.pageSize,
      offset: pagination.pageIndex * pagination.pageSize,
    },
    { enabled: canAudit },
  );

  const columns = useMemo<readonly ColumnDef<AuditLogItem, unknown>[]>(
    () => [
      {
        accessorKey: 'createdAtUtc',
        header: 'Timestamp',
        cell: ({ row }) => (
          <span
            title={formatUtcTimestamp(row.original.createdAtUtc)}
            className="font-mono text-xs tabular-nums text-foreground"
          >
            {formatLocalTimestamp(row.original.createdAtUtc)}
          </span>
        ),
      },
      {
        accessorKey: 'actorSubject',
        header: 'Actor Subject',
        cell: ({ row }) => (
          <span className="font-mono text-xs font-medium">{row.original.actorSubject}</span>
        ),
      },
      {
        accessorKey: 'action',
        header: 'Action',
        cell: ({ row }) => {
          const action = row.original.action;
          const tone =
            action.includes('DELETE') || action.includes('TERMINATE')
              ? StatusTone.CRITICAL
              : action.includes('CANCEL') || action.includes('RESET') || action.includes('PAUSE')
                ? StatusTone.WARNING
                : StatusTone.REPLAY;
          return <StatusBadge label={action} tone={tone} />;
        },
      },
      {
        id: 'resource',
        header: 'Target Resource',
        cell: ({ row }) => (
          <div className="flex flex-wrap items-center gap-1.5">
            <span className="rounded border border-border bg-muted px-1.5 py-0.5 font-mono text-xs">
              {row.original.resourceType}
            </span>
            <CopyableIdPill value={row.original.resourceId} truncateLength={18} />
          </div>
        ),
      },
      {
        accessorKey: 'reason',
        header: 'Audit Reason & Context',
        cell: ({ row }) => {
          const metaEntries = Object.entries(row.original.metadata);
          return (
            <div className="max-w-md space-y-1">
              <p className="text-xs text-foreground">{row.original.reason}</p>
              {metaEntries.length > 0 ? (
                <div className="flex flex-wrap gap-1">
                  {metaEntries.slice(0, 4).map(([k, v]) => (
                    <span
                      key={k}
                      className="rounded border border-border bg-muted/50 px-1.5 py-0.5 font-mono text-xs text-muted-foreground"
                    >
                      {k}={v}
                    </span>
                  ))}
                </div>
              ) : null}
            </div>
          );
        },
      },
      {
        accessorKey: 'id',
        header: 'Audit ID',
        cell: ({ row }) => <CopyableIdPill value={row.original.id} truncateLength={16} />,
      },
    ],
    [],
  );

  if (!canAudit) {
    return (
      <div className="space-y-6">
        <PageHeader title="Audit Log" />
        <AccessRestrictedCard requiredCapability={PlatformCapability.SECURITY_AUDITOR} />
      </div>
    );
  }

  return (
    <div className="space-y-6">
      <PageHeader
        title="Audit Log"
        actions={
          <Button
            type="button"
            variant="outline"
            size="sm"
            disabled={auditQuery.isFetching}
            onClick={() => void auditQuery.refetch()}
            className="gap-1.5"
          >
            <RefreshCw
              aria-hidden="true"
              className={`h-3.5 w-3.5 ${auditQuery.isFetching ? 'animate-spin' : ''}`}
            />
            <span>Refresh</span>
          </Button>
        }
      />

      <ApiProblemBanner
        problem={auditQuery.problem}
        onRetry={() => void auditQuery.refetch()}
        titlePrefix="Audit Log Query Failed"
      />

      <DataTable
        ariaLabel="Immutable operator audit log"
        data={auditQuery.data?.items ?? []}
        columns={columns}
        getRowId={(row) => row.id}
        isLoading={auditQuery.isLoading}
        manualPagination
        pagination={pagination}
        onPaginationChange={setPagination}
        totalRowCount={auditQuery.data?.totalCount ?? 0}
        filterResetKey={`${orgUnitId}|${actionFilter}|${debouncedActor}`}
        searchValue={actorSearch}
        onSearchChange={setActorSearch}
        searchPlaceholder="Filter by OIDC actor subject..."
        searchAriaLabel="Filter by actor subject"
        hasActiveFilters={actionFilter !== ALL_ACTIONS || actorSearch.trim().length > 0}
        onClearFilters={() => {
          setActionFilter(ALL_ACTIONS);
          setActorSearch('');
        }}
        filterSlot={
          <Select value={actionFilter} onValueChange={setActionFilter}>
            <SelectTrigger aria-label="Filter audit action" className="h-9 w-56">
              <SelectValue placeholder="All Actions" />
            </SelectTrigger>
            <SelectContent>
              <SelectItem value={ALL_ACTIONS}>All Actions</SelectItem>
              {Object.values(OperatorAuditAction).map((action) => (
                <SelectItem key={action} value={action}>
                  {action}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        }
        emptyIcon={<ShieldCheck aria-hidden="true" className="h-6 w-6" />}
        emptyTitle="No operator audit records yet"
      />
    </div>
  );
}
