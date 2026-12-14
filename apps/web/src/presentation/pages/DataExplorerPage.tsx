import {
  Alert,
  AlertDescription,
  AlertTitle,
  Badge,
  Button,
  PageHeader,
  SearchableSelect,
  type SearchableSelectOption,
} from '@integrena/ui';
import type { PaginationState } from '@tanstack/react-table';
import { AlertTriangle, ChevronDown, ChevronUp, Lock, RefreshCw } from 'lucide-react';
import React, { useEffect, useMemo, useState } from 'react';
import {
  useDataEntities,
  useDataEntityRecords,
  useDebouncedValue,
  useOperatorSession,
  useOrphanQualityReport,
} from '../../application';
import {
  canViewUnmaskedPii,
  DataEntityStorageTier,
  KnownDataEntityKey,
} from '../../domain';
import {
  ApiProblemBanner,
  type CockpitNavigateFn,
  EntityRecordsGrid,
  formatInteger,
} from '../shared';

export interface DataExplorerPageProps {
  readonly initialEntityKey?: string;
  readonly initialQuery?: string;
  readonly initialBatchId?: string;
  readonly onNavigate: CockpitNavigateFn;
}

const DEFAULT_PAGE_SIZE = 50;

export function DataExplorerPage({
  initialEntityKey = KnownDataEntityKey.METER_ASSETS,
  initialQuery = '',
  initialBatchId = '',
  onNavigate,
}: DataExplorerPageProps): React.JSX.Element {
  const { orgUnitId, capabilities } = useOperatorSession();
  const hasPiiViewer = canViewUnmaskedPii(capabilities);

  const [entityKey, setEntityKey] = useState<string>(initialEntityKey);
  const [searchInput, setSearchInput] = useState<string>(initialQuery);
  const [batchIdFilter, setBatchIdFilter] = useState<string>(initialBatchId);
  const [orphansExpanded, setOrphansExpanded] = useState(false);
  const [pagination, setPagination] = useState<PaginationState>({
    pageIndex: 0,
    pageSize: DEFAULT_PAGE_SIZE,
  });

  useEffect(() => {
    setEntityKey(initialEntityKey);
    setSearchInput(initialQuery);
    setBatchIdFilter(initialBatchId);
    setPagination((prev) => (prev.pageIndex === 0 ? prev : { ...prev, pageIndex: 0 }));
  }, [initialEntityKey, initialQuery, initialBatchId]);

  const entitiesQuery = useDataEntities();
  const orphanQuery = useOrphanQualityReport();

  const catalog = entitiesQuery.data ?? [];
  const activeSpec = useMemo(() => {
    const exact = catalog.find((item) => item.entityKey === entityKey);
    return exact ?? catalog[0] ?? null;
  }, [catalog, entityKey]);

  const effectiveEntityKey = activeSpec?.entityKey ?? entityKey;
  const debouncedQuery = useDebouncedValue(searchInput.trim(), 250);

  const recordsQuery = useDataEntityRecords({
    entityKey: effectiveEntityKey,
    query: debouncedQuery || undefined,
    batchId:
      effectiveEntityKey === KnownDataEntityKey.INTERVAL_READINGS &&
      batchIdFilter.trim().length > 0
        ? batchIdFilter.trim()
        : undefined,
    limit: pagination.pageSize,
    offset: pagination.pageIndex * pagination.pageSize,
  });

  const rows = recordsQuery.data?.rows ?? [];
  const columns = recordsQuery.data?.columns ?? activeSpec?.columns ?? [];
  const totalCount = recordsQuery.data?.totalCount ?? activeSpec?.totalCount ?? 0;
  const activeEntityLabel = recordsQuery.data?.label ?? activeSpec?.label ?? 'Meter Assets';
  const activePrimaryKey = activeSpec?.primaryKey ?? 'id';
  const activeStorageTier = activeSpec?.storageTier ?? DataEntityStorageTier.POSTGRES;
  const isPiiMasked = Boolean(recordsQuery.data?.piiMasked);

  const selectOptions = useMemo<readonly SearchableSelectOption[]>(
    () =>
      catalog.map((item) => ({
        value: item.entityKey,
        label: (
          <span className="flex w-full items-center justify-between gap-3 py-0.5">
            <span className="flex min-w-0 items-center gap-2">
              <span className="truncate font-medium text-foreground">{item.label}</span>
              {item.piiProtected && !hasPiiViewer ? (
                <Lock
                  role="img"
                  aria-label="Protected entity"
                  className="h-3 w-3 shrink-0 text-status-warning-fg"
                />
              ) : null}
            </span>
            <span className="rounded-full bg-muted px-1.5 py-0.5 font-mono text-xs tabular-nums text-muted-foreground">
              {formatInteger(
                item.entityKey === effectiveEntityKey && recordsQuery.data
                  ? recordsQuery.data.totalCount
                  : item.totalCount,
              )}
            </span>
          </span>
        ),
        searchString: `${item.label} ${item.entityKey} ${item.canonicalEntityType}`,
      })),
    [catalog, effectiveEntityKey, hasPiiViewer, recordsQuery.data],
  );

  const orphanReport = orphanQuery.data;
  const nonZeroOrphans = useMemo(
    () => (orphanReport?.checks ?? []).filter((c) => c.orphanCount > 0),
    [orphanReport?.checks],
  );

  return (
    <div className="space-y-6">
      <PageHeader
        title="Data Explorer"
        actions={
          <Button
            type="button"
            variant="outline"
            size="sm"
            disabled={entitiesQuery.isFetching || recordsQuery.isFetching || orphanQuery.isFetching}
            onClick={() => {
              void entitiesQuery.refetch();
              void recordsQuery.refetch();
              void orphanQuery.refetch();
            }}
            className="gap-1.5"
          >
            <RefreshCw
              aria-hidden="true"
              className={`h-3.5 w-3.5 ${
                entitiesQuery.isFetching || recordsQuery.isFetching ? 'animate-spin' : ''
              }`}
            />
            <span>Refresh</span>
          </Button>
        }
      />

      <ApiProblemBanner
        problem={entitiesQuery.problem ?? recordsQuery.problem}
        onRetry={() => {
          void entitiesQuery.refetch();
          void recordsQuery.refetch();
        }}
      />

      {orphanReport && orphanReport.totalOrphanCount > 0 ? (
        <Alert className="border-status-warning-border bg-status-warning-bg/40">
          <AlertTriangle aria-hidden="true" className="h-4 w-4 text-status-warning-fg" />
          <div className="flex w-full flex-col gap-2">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <AlertTitle className="text-sm font-medium text-foreground">
                {formatInteger(orphanReport.totalOrphanCount)} cross-entity business-key references
                pending upstream sync
              </AlertTitle>
              <Button
                type="button"
                variant="ghost"
                size="xs"
                aria-expanded={orphansExpanded}
                onClick={() => setOrphansExpanded((prev) => !prev)}
                className="gap-1 text-xs"
              >
                <span>{orphansExpanded ? 'Hide checks' : 'View checks'}</span>
                {orphansExpanded ? (
                  <ChevronUp aria-hidden="true" className="h-3.5 w-3.5" />
                ) : (
                  <ChevronDown aria-hidden="true" className="h-3.5 w-3.5" />
                )}
              </Button>
            </div>
            {orphansExpanded ? (
              <AlertDescription className="grid grid-cols-1 gap-2 pt-1 sm:grid-cols-2 lg:grid-cols-3">
                {nonZeroOrphans.map((check) => (
                  <button
                    key={check.checkKey}
                    type="button"
                    onClick={() => {
                      setEntityKey(check.sourceEntityKey);
                      setPagination((prev) => ({ ...prev, pageIndex: 0 }));
                    }}
                    className="flex cursor-pointer items-center justify-between gap-2 rounded-md border border-border bg-card px-3 py-2 text-left text-xs transition-colors hover:border-primary/40 hover:bg-muted/40"
                  >
                    <span className="min-w-0 truncate text-foreground">{check.label}</span>
                    <Badge variant="outline" className="shrink-0 font-mono tabular-nums">
                      {formatInteger(check.orphanCount)}
                    </Badge>
                  </button>
                ))}
              </AlertDescription>
            ) : null}
          </div>
        </Alert>
      ) : null}

      <div className="flex flex-col justify-between gap-4 border-b border-border pb-4 sm:flex-row sm:items-center">
        <div className="w-full sm:max-w-sm">
          <SearchableSelect
            ariaLabel="Select data entity"
            options={selectOptions}
            value={effectiveEntityKey}
            onChange={(next) => {
              setEntityKey(next);
              if (next !== KnownDataEntityKey.INTERVAL_READINGS) {
                setBatchIdFilter('');
              }
              setPagination((prev) => ({ ...prev, pageIndex: 0 }));
            }}
            placeholder="Select an entity..."
            searchPlaceholder="Search entities..."
            emptyText="No entities found."
          />
        </div>

        <div className="flex flex-wrap items-center gap-3">
          {isPiiMasked ? (
            <Badge
              variant="outline"
              className="gap-1 border-status-warning-border bg-status-warning-bg text-xs font-medium text-status-warning-fg"
            >
              <Lock aria-hidden="true" className="h-3 w-3" />
              <span>Sensitive fields masked</span>
            </Badge>
          ) : null}
          <span className="font-mono text-xs text-muted-foreground">
            Viewing <span className="font-semibold text-foreground">{activeEntityLabel}</span> ·{' '}
            <span className="font-semibold text-foreground">{formatInteger(totalCount)}</span>{' '}
            {totalCount === 1 ? 'record' : 'records'}
          </span>
        </div>
      </div>

      <EntityRecordsGrid
        entityKey={effectiveEntityKey}
        entityLabel={activeEntityLabel}
        primaryKey={activePrimaryKey}
        storageTier={activeStorageTier}
        columns={columns}
        piiMasked={isPiiMasked}
        rows={rows}
        totalCount={totalCount}
        isLoading={entitiesQuery.isLoading || recordsQuery.isLoading}
        pagination={pagination}
        onPaginationChange={setPagination}
        searchValue={searchInput}
        onSearchChange={setSearchInput}
        batchIdFilter={
          effectiveEntityKey === KnownDataEntityKey.INTERVAL_READINGS ? batchIdFilter : undefined
        }
        onClearBatchFilter={
          effectiveEntityKey === KnownDataEntityKey.INTERVAL_READINGS && batchIdFilter
            ? () => setBatchIdFilter('')
            : undefined
        }
        filterResetKey={`${orgUnitId}|${effectiveEntityKey}|${debouncedQuery}|${batchIdFilter}`}
        ariaLabel="Data Explorer records table"
        onNavigate={onNavigate}
      />
    </div>
  );
}
