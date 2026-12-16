import {
  type ApiProblem,
  Badge,
  Button,
  DataTable,
  DataTableColumnHeader,
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
  formatLocalTimestamp,
  formatRelativeTime,
  formatUtcTimestamp,
  PageHeader,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  StatusBadge,
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import {
  ArrowRight,
  CalendarClock,
  ChevronLeft,
  ChevronRight,
  Layers,
  Pause,
  Play,
  RefreshCw,
  ShieldCheck,
  Workflow,
  Zap,
} from 'lucide-react';
import React, { useId, useMemo, useState } from 'react';
import {
  useDebouncedValue,
  useOperatorSession,
  usePauseSchedule,
  useTriggerSchedule,
  useUnpauseSchedule,
  useWorkflowCatalog,
  useWorkflows,
  useWorkflowSchedules,
} from '../../application';
import {
  canExecuteReplay,
  canOperateCockpit,
  type WorkflowCatalogItem,
  WorkflowCategory,
  type WorkflowCategoryValue,
  WorkflowExecutionStatus,
  type WorkflowExecutionStatusValue,
  type WorkflowExecutionSummary,
  type WorkflowScheduleSummary,
  WorkflowTriggerKind,
  type WorkflowTriggerKindValue,
} from '../../domain';
import {
  ApiProblemBanner,
  AuditedActionDialog,
  type CockpitNavigateFn,
  formatDurationCompact,
  mapOpsStatusTone,
} from '../shared';
import { PoliciesRegistryTab } from '../components/workflows/PoliciesRegistryTab';

export interface WorkflowsPageProps {
  readonly onNavigate: CockpitNavigateFn;
}

const ALL_VALUE = '__ALL__';

const WORKFLOW_STATUS_VALUES: readonly WorkflowExecutionStatusValue[] = [
  WorkflowExecutionStatus.RUNNING,
  WorkflowExecutionStatus.COMPLETED,
  WorkflowExecutionStatus.FAILED,
  WorkflowExecutionStatus.CANCELED,
  WorkflowExecutionStatus.TERMINATED,
  WorkflowExecutionStatus.CONTINUED_AS_NEW,
  WorkflowExecutionStatus.TIMED_OUT,
  WorkflowExecutionStatus.UNKNOWN,
];

const CATEGORY_FILTER_OPTIONS: readonly {
  readonly value: string;
  readonly label: string;
}[] = [
  { value: ALL_VALUE, label: 'All' },
  { value: WorkflowCategory.BUSINESS, label: 'Business Workflows' },
  { value: WorkflowCategory.CONNECTION_SYNC, label: 'Connection Syncs' },
  { value: WorkflowCategory.SYSTEM, label: 'System & Replay' },
];

function parseWorkflowStatusFilter(value: string): WorkflowExecutionStatusValue | undefined {
  if (value === ALL_VALUE) return undefined;
  return WORKFLOW_STATUS_VALUES.find((status) => status === value);
}

function parseWorkflowCategoryFilter(value: string): WorkflowCategoryValue | undefined {
  if (value === ALL_VALUE) return undefined;
  return Object.values(WorkflowCategory).find((cat) => cat === value);
}

function formatCategoryLabel(category: WorkflowCategoryValue | undefined): string {
  switch (category) {
    case WorkflowCategory.BUSINESS:
      return 'Business';
    case WorkflowCategory.CONNECTION_SYNC:
      return 'Connection Sync';
    case WorkflowCategory.SYSTEM:
      return 'System';
    default:
      return 'Workflow';
  }
}

function formatTriggerKindLabel(kind: WorkflowTriggerKindValue): string {
  switch (kind) {
    case WorkflowTriggerKind.STREAM:
      return 'Stream';
    case WorkflowTriggerKind.SCHEDULED:
      return 'Scheduled';
    case WorkflowTriggerKind.MANUAL:
      return 'On-Demand';
    case WorkflowTriggerKind.WEBHOOK:
      return 'Webhook';
    case WorkflowTriggerKind.EVENT:
      return 'Event';
  }
}

export function WorkflowsPage({ onNavigate }: WorkflowsPageProps): React.JSX.Element {
  const { capabilities, orgUnitId, subject } = useOperatorSession();
  const canOperate = canOperateCockpit(capabilities);
  const canAdmin = canExecuteReplay(capabilities);
  const statusSelectId = useId();
  const queueSelectId = useId();
  const workflowSelectId = useId();

  const [mainTab, setMainTab] = useState<'runs' | 'catalog' | 'schedules' | 'policies'>('runs');
  const [categoryFilter, setCategoryFilter] = useState<string>(ALL_VALUE);
  const [statusFilter, setStatusFilter] = useState<string>(ALL_VALUE);
  const [queueFilter, setQueueFilter] = useState<string>(ALL_VALUE);
  const [workflowTypeFilter, setWorkflowTypeFilter] = useState<string>(ALL_VALUE);
  const [searchPrefix, setSearchPrefix] = useState<string>('');
  const [autoRefresh, setAutoRefresh] = useState<boolean>(false);

  const debouncedPrefix = useDebouncedValue(searchPrefix.trim(), 300);

  const runScopeKey = `${orgUnitId}::${subject}::${categoryFilter}::${statusFilter}::${queueFilter}::${workflowTypeFilter}::${debouncedPrefix}`;
  const schedScopeKey = `${orgUnitId}::${subject}`;

  const [runPagination, setRunPagination] = useState<{
    readonly scopeKey: string;
    readonly stack: readonly (string | undefined)[];
  }>({ scopeKey: runScopeKey, stack: [undefined] });
  const [schedPagination, setSchedPagination] = useState<{
    readonly scopeKey: string;
    readonly stack: readonly (string | undefined)[];
  }>({ scopeKey: schedScopeKey, stack: [undefined] });

  const runTokenStack =
    runPagination.scopeKey === runScopeKey ? runPagination.stack : [undefined];
  const schedTokenStack =
    schedPagination.scopeKey === schedScopeKey ? schedPagination.stack : [undefined];

  const currentRunToken = runTokenStack[runTokenStack.length - 1];
  const currentSchedToken = schedTokenStack[schedTokenStack.length - 1];

  const [scheduleModal, setScheduleModal] = useState<{
    readonly mode: 'pause' | 'unpause';
    readonly schedule: WorkflowScheduleSummary;
  } | null>(null);
  const [triggerModalSchedule, setTriggerModalSchedule] = useState<WorkflowScheduleSummary | null>(
    null,
  );
  const [triggerProblem, setTriggerProblem] = useState<ApiProblem | null>(null);

  const catalogQuery = useWorkflowCatalog();
  const workflowsQuery = useWorkflows(
    {
      status: parseWorkflowStatusFilter(statusFilter),
      category: parseWorkflowCategoryFilter(categoryFilter),
      taskQueue: queueFilter === ALL_VALUE ? undefined : queueFilter,
      workflowType: workflowTypeFilter === ALL_VALUE ? undefined : workflowTypeFilter,
      workflowIdPrefix: debouncedPrefix || undefined,
      pageSize: 25,
      nextPageToken: currentRunToken,
    },
    { autoRefresh },
  );
  const schedulesQuery = useWorkflowSchedules({
    pageSize: 25,
    nextPageToken: currentSchedToken,
  });

  const pauseSchedule = usePauseSchedule();
  const unpauseSchedule = useUnpauseSchedule();
  const triggerSchedule = useTriggerSchedule();

  const catalogItems = catalogQuery.data ?? [];
  const filteredCatalogItems = useMemo(() => {
    const activeCat = parseWorkflowCategoryFilter(categoryFilter);
    if (!activeCat) return catalogItems;
    return catalogItems.filter((item) => item.category === activeCat);
  }, [catalogItems, categoryFilter]);
  const runs = workflowsQuery.data?.items ?? [];
  const nextRunToken = workflowsQuery.data?.nextPageToken ?? null;
  const schedules = schedulesQuery.data?.items ?? [];
  const nextSchedToken = schedulesQuery.data?.nextPageToken ?? null;

  const hasRunFilters =
    categoryFilter !== ALL_VALUE ||
    statusFilter !== ALL_VALUE ||
    queueFilter !== ALL_VALUE ||
    workflowTypeFilter !== ALL_VALUE ||
    searchPrefix.trim().length > 0;

  const clearRunFilters = (): void => {
    setCategoryFilter(ALL_VALUE);
    setStatusFilter(ALL_VALUE);
    setQueueFilter(ALL_VALUE);
    setWorkflowTypeFilter(ALL_VALUE);
    setSearchPrefix('');
  };

  const activeScheduleMutation =
    scheduleModal?.mode === 'pause' ? pauseSchedule : unpauseSchedule;
  const activeScheduleProblem =
    activeScheduleMutation.data && !activeScheduleMutation.data.ok
      ? activeScheduleMutation.data.error
      : null;

  const handleScheduleDialogConfirm = async ({
    reason,
  }: {
    readonly reason: string;
  }): Promise<boolean> => {
    if (!scheduleModal) return false;
    try {
      const res =
        scheduleModal.mode === 'pause'
          ? await pauseSchedule.mutateAsync({
              scheduleId: scheduleModal.schedule.scheduleId,
              reason,
            })
          : await unpauseSchedule.mutateAsync({
              scheduleId: scheduleModal.schedule.scheduleId,
              reason,
            });
      return res.ok;
    } catch {
      return false;
    }
  };

  const handleConfirmTrigger = async () => {
    if (!triggerModalSchedule) return;
    setTriggerProblem(null);
    try {
      const res = await triggerSchedule.mutateAsync(triggerModalSchedule.scheduleId);
      if (res.ok) {
        setTriggerModalSchedule(null);
      } else {
        setTriggerProblem(res.error);
      }
    } catch (error) {
      setTriggerProblem({
        code: 'NETWORK_FAILURE',
        status: 0,
        message: error instanceof Error ? error.message : 'Unable to trigger schedule.',
      });
    }
  };

  const catalogColumns = useMemo<ColumnDef<WorkflowCatalogItem>[]>(
    () => [
      {
        accessorKey: 'displayName',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Workflow" />,
        cell: ({ row }) => (
          <div className="max-w-md space-y-0.5">
            <div
              title={row.original.workflowType}
              className="text-xs font-semibold text-foreground"
            >
              {row.original.displayName}
            </div>
            <p className="line-clamp-1 text-xs text-muted-foreground">
              {row.original.description}
            </p>
          </div>
        ),
      },
      {
        accessorKey: 'category',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Category" />,
        cell: ({ row }) => (
          <Badge variant="outline" className="text-xs">
            {formatCategoryLabel(row.original.category)}
          </Badge>
        ),
      },
      {
        accessorKey: 'triggerKind',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Trigger" />,
        cell: ({ row }) => (
          <Badge variant="secondary" className="text-xs font-normal">
            {formatTriggerKindLabel(row.original.triggerKind)}
          </Badge>
        ),
      },
      {
        accessorKey: 'taskQueue',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Queue" />,
        cell: ({ row }) => (
          <Badge variant="outline" className="font-mono text-xs">
            {row.original.taskQueue}
          </Badge>
        ),
      },
      {
        id: 'latestRun',
        header: 'Latest Run',
        cell: ({ row }) => {
          const item = row.original;
          if (!item.latestRunStatus) {
            return <span className="text-xs text-muted-foreground">No runs yet</span>;
          }
          return (
            <div className="flex flex-col gap-0.5">
              <StatusBadge
                label={item.latestRunStatus}
                tone={mapOpsStatusTone(item.latestRunStatus)}
              />
              {item.latestRunStartedAtUtc ? (
                <span
                  title={formatUtcTimestamp(item.latestRunStartedAtUtc)}
                  className="font-mono text-[11px] tabular-nums text-muted-foreground"
                >
                  {formatLocalTimestamp(item.latestRunStartedAtUtc)}
                </span>
              ) : null}
            </div>
          );
        },
      },
      {
        id: 'viewRuns',
        header: () => <span className="sr-only">View Runs</span>,
        meta: { stopRowClick: true, cellClassName: 'text-right' },
        cell: ({ row }) => (
          <Button
            type="button"
            variant="ghost"
            size="xs"
            className="gap-1"
            onClick={() => {
              setCategoryFilter(ALL_VALUE);
              setWorkflowTypeFilter(row.original.workflowType);
              setMainTab('runs');
            }}
          >
            <span>View Runs</span>
            <ArrowRight aria-hidden="true" className="h-3 w-3" />
          </Button>
        ),
      },
    ],
    [],
  );

  const runColumns = useMemo<ColumnDef<WorkflowExecutionSummary>[]>(
    () => [
      {
        accessorKey: 'workflowType',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Workflow" />,
        cell: ({ row }) => {
          const run = row.original;
          const primaryName = run.displayName ?? run.workflowType;
          return (
            <div className="min-w-0 max-w-[320px] space-y-0.5">
              <div
                title={`${primaryName} (${run.workflowType})`}
                className="truncate text-xs font-semibold text-foreground"
              >
                {primaryName}
              </div>
              {run.targetSummary ? (
                <div
                  title={run.workflowId}
                  className="truncate text-xs text-muted-foreground"
                >
                  {run.targetSummary}
                </div>
              ) : null}
            </div>
          );
        },
      },
      {
        accessorKey: 'category',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Category" />,
        cell: ({ row }) => (
          <Badge variant="outline" className="text-xs">
            {formatCategoryLabel(row.original.category)}
          </Badge>
        ),
      },
      {
        accessorKey: 'triggerLabel',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Trigger" />,
        cell: ({ row }) => (
          <Badge variant="secondary" className="text-xs font-normal">
            {row.original.triggerLabel ?? 'Event'}
          </Badge>
        ),
      },
      {
        accessorKey: 'status',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Status" />,
        cell: ({ row }) => (
          <StatusBadge label={row.original.status} tone={mapOpsStatusTone(row.original.status)} />
        ),
      },
      {
        accessorKey: 'taskQueue',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Queue" />,
        cell: ({ row }) => (
          <Badge variant="outline" className="font-mono text-xs">
            {row.original.taskQueue}
          </Badge>
        ),
      },
      {
        accessorKey: 'startTimeUtc',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Started" />,
        cell: ({ row }) => (
          <div title={formatUtcTimestamp(row.original.startTimeUtc)} className="flex flex-col">
            <span className="font-mono text-xs tabular-nums text-foreground">
              {formatLocalTimestamp(row.original.startTimeUtc)}
            </span>
            <span className="text-[11px] text-muted-foreground">
              {formatRelativeTime(row.original.startTimeUtc)}
            </span>
          </div>
        ),
      },
      {
        accessorKey: 'executionDurationMs',
        header: ({ column }) => (
          <DataTableColumnHeader column={column} title="Duration" align="right" />
        ),
        meta: { cellClassName: 'text-right font-mono text-xs tabular-nums' },
        cell: ({ row }) => formatDurationCompact(row.original.executionDurationMs),
      },
    ],
    [],
  );

  const scheduleColumns = useMemo<ColumnDef<WorkflowScheduleSummary>[]>(
    () => [
      {
        accessorKey: 'displayName',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Schedule" />,
        cell: ({ row }) => {
          const sched = row.original;
          const primaryName = sched.displayName ?? sched.workflowType;
          return (
            <div className="min-w-0 max-w-[320px] space-y-0.5">
              <div
                title={`${primaryName} (${sched.scheduleId})`}
                className="truncate text-xs font-semibold text-foreground"
              >
                {primaryName}
              </div>
              {sched.targetSummary ? (
                <div className="truncate text-xs text-muted-foreground">
                  {sched.targetSummary}
                </div>
              ) : null}
            </div>
          );
        },
      },
      {
        accessorKey: 'category',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Category" />,
        cell: ({ row }) => (
          <Badge variant="outline" className="text-xs">
            {formatCategoryLabel(row.original.category)}
          </Badge>
        ),
      },
      {
        accessorKey: 'cadenceLabel',
        header: 'Cadence',
        cell: ({ row }) => (
          <Badge variant="outline" className="font-mono text-xs">
            {row.original.cadenceLabel}
          </Badge>
        ),
      },
      {
        accessorKey: 'paused',
        header: ({ column }) => <DataTableColumnHeader column={column} title="State" />,
        cell: ({ row }) => (
          <StatusBadge
            label={row.original.paused ? 'PAUSED' : 'ACTIVE'}
            tone={mapOpsStatusTone(row.original.paused ? 'PAUSED' : 'ACTIVE')}
          />
        ),
      },
      {
        accessorKey: 'nextActionUtc',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Next Run" />,
        cell: ({ row }) => (
          <span
            title={
              row.original.nextActionUtc
                ? formatUtcTimestamp(row.original.nextActionUtc)
                : undefined
            }
            className="font-mono text-xs tabular-nums text-foreground"
          >
            {row.original.nextActionUtc
              ? formatLocalTimestamp(row.original.nextActionUtc)
              : 'Paused'}
          </span>
        ),
      },
      {
        id: 'controls',
        header: () => <span className="sr-only">Controls</span>,
        meta: { stopRowClick: true, cellClassName: 'text-right' },
        cell: ({ row }) => {
          const sched = row.original;
          return (
            <div className="inline-flex items-center justify-end gap-1.5">
              <Button
                type="button"
                variant="outline"
                size="xs"
                className="gap-1"
                disabled={
                  !canOperate ||
                  (triggerSchedule.isPending && triggerSchedule.variables === sched.scheduleId)
                }
                onClick={() => {
                  setTriggerProblem(null);
                  setTriggerModalSchedule(sched);
                }}
              >
                <Zap aria-hidden="true" className="h-3 w-3" />
                <span>Trigger Now</span>
              </Button>
              {sched.paused ? (
                <Button
                  type="button"
                  variant="secondary"
                  size="xs"
                  className="gap-1"
                  disabled={!canOperate}
                  onClick={() => {
                    unpauseSchedule.reset();
                    setScheduleModal({ mode: 'unpause', schedule: sched });
                  }}
                >
                  <Play aria-hidden="true" className="h-3 w-3" />
                  <span>Resume</span>
                </Button>
              ) : (
                <Button
                  type="button"
                  variant="ghost"
                  size="xs"
                  className="gap-1"
                  disabled={!canOperate}
                  onClick={() => {
                    pauseSchedule.reset();
                    setScheduleModal({ mode: 'pause', schedule: sched });
                  }}
                >
                  <Pause aria-hidden="true" className="h-3 w-3" />
                  <span>Pause</span>
                </Button>
              )}
            </div>
          );
        },
      },
    ],
    [canOperate, pauseSchedule, triggerSchedule.isPending, triggerSchedule.variables, unpauseSchedule],
  );

  const isFetchingAny =
    workflowsQuery.isFetching || schedulesQuery.isFetching || catalogQuery.isFetching;

  return (
    <div className="space-y-6">
      <PageHeader
        title="Workflows"
        actions={
          <>
            <Button
              type="button"
              variant="outline"
              size="sm"
              aria-pressed={autoRefresh}
              onClick={() => setAutoRefresh((prev) => !prev)}
              className="h-8 gap-1.5 text-xs"
            >
              <span
                className={`h-2 w-2 rounded-full ${
                  autoRefresh ? 'bg-status-healthy-fg' : 'bg-muted-foreground/40'
                }`}
              />
              <span>{autoRefresh ? 'Live' : 'Paused'}</span>
            </Button>
            <Button
              type="button"
              variant="outline"
              size="sm"
              disabled={isFetchingAny}
              className="h-8 gap-1.5 text-xs"
              onClick={() => {
                void catalogQuery.refetch();
                void workflowsQuery.refetch();
                void schedulesQuery.refetch();
              }}
            >
              <RefreshCw
                aria-hidden="true"
                className={`h-3.5 w-3.5 ${isFetchingAny ? 'animate-spin' : ''}`}
              />
              <span>Refresh</span>
            </Button>
          </>
        }
      />

      <Tabs
        value={mainTab}
        onValueChange={(val) =>
          setMainTab(
            val === 'catalog'
              ? 'catalog'
              : val === 'schedules'
                ? 'schedules'
                : val === 'policies'
                  ? 'policies'
                  : 'runs',
          )
        }
        className="space-y-4"
      >
        <TabsList variant="underline">
          <TabsTrigger value="runs" variant="underline" className="gap-1.5">
            <Workflow aria-hidden="true" className="h-4 w-4" />
            <span>Runs</span>
          </TabsTrigger>
          <TabsTrigger value="catalog" variant="underline" className="gap-1.5">
            <Layers aria-hidden="true" className="h-4 w-4" />
            <span>Workflow Catalog ({catalogItems.length})</span>
          </TabsTrigger>
          <TabsTrigger value="schedules" variant="underline" className="gap-1.5">
            <CalendarClock aria-hidden="true" className="h-4 w-4" />
            <span>Schedules ({schedules.length})</span>
          </TabsTrigger>
          <TabsTrigger value="policies" variant="underline" className="gap-1.5">
            <ShieldCheck aria-hidden="true" className="h-4 w-4" />
            <span>Policies</span>
          </TabsTrigger>
        </TabsList>

        <TabsContent value="runs" className="mt-0 space-y-4">
          <ApiProblemBanner
            problem={workflowsQuery.problem}
            onRetry={() => void workflowsQuery.refetch()}
          />

          <div className="flex flex-wrap items-center gap-1.5" role="group" aria-label="Filter by workflow category">
            {CATEGORY_FILTER_OPTIONS.map((opt) => {
              const isActive = categoryFilter === opt.value;
              return (
                <Button
                  key={opt.value}
                  type="button"
                  size="xs"
                  variant={isActive ? 'default' : 'outline'}
                  aria-pressed={isActive}
                  onClick={() => {
                    setCategoryFilter(opt.value);
                    if (opt.value !== ALL_VALUE) {
                      const nextCat = parseWorkflowCategoryFilter(opt.value);
                      const matchesCurrent = catalogItems.some(
                        (item) =>
                          item.workflowType === workflowTypeFilter && item.category === nextCat,
                      );
                      if (!matchesCurrent) {
                        setWorkflowTypeFilter(ALL_VALUE);
                      }
                    }
                  }}
                >
                  {opt.label}
                </Button>
              );
            })}
          </div>

          <DataTable
            variant="grid"
            columns={runColumns}
            data={runs}
            getRowId={(r) => `${r.workflowId}-${r.runId}`}
            isLoading={workflowsQuery.isLoading}
            ariaLabel="Workflow execution runs"
            searchValue={searchPrefix}
            onSearchChange={setSearchPrefix}
            searchPlaceholder="Search runs..."
            searchAriaLabel="Search workflow runs"
            hasActiveFilters={hasRunFilters}
            onClearFilters={clearRunFilters}
            onRowClick={(run) =>
              onNavigate({
                to: '/workflows/$workflowId',
                workflowId: run.workflowId,
              })
            }
            filterSlot={
              <div className="flex flex-wrap items-center gap-2">
                <Select value={workflowTypeFilter} onValueChange={setWorkflowTypeFilter}>
                  <SelectTrigger
                    id={workflowSelectId}
                    aria-label="Filter by workflow"
                    className="h-9 w-56 text-xs"
                  >
                    <SelectValue placeholder="All Workflows" />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value={ALL_VALUE}>All Workflows</SelectItem>
                    {filteredCatalogItems.map((item) => (
                      <SelectItem key={item.workflowType} value={item.workflowType}>
                        {item.displayName}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
                <Select value={statusFilter} onValueChange={setStatusFilter}>
                  <SelectTrigger
                    id={statusSelectId}
                    aria-label="Filter workflows by status"
                    className="h-9 w-36 text-xs"
                  >
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value={ALL_VALUE}>All Statuses</SelectItem>
                    <SelectItem value={WorkflowExecutionStatus.RUNNING}>Running</SelectItem>
                    <SelectItem value={WorkflowExecutionStatus.COMPLETED}>Completed</SelectItem>
                    <SelectItem value={WorkflowExecutionStatus.FAILED}>Failed</SelectItem>
                    <SelectItem value={WorkflowExecutionStatus.CANCELED}>Canceled</SelectItem>
                    <SelectItem value={WorkflowExecutionStatus.TERMINATED}>Terminated</SelectItem>
                    <SelectItem value={WorkflowExecutionStatus.TIMED_OUT}>Timed Out</SelectItem>
                  </SelectContent>
                </Select>
                <Select value={queueFilter} onValueChange={setQueueFilter}>
                  <SelectTrigger
                    id={queueSelectId}
                    aria-label="Filter workflows by queue"
                    className="h-9 w-32 text-xs"
                  >
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value={ALL_VALUE}>All Queues</SelectItem>
                    <SelectItem value="critical">critical</SelectItem>
                    <SelectItem value="default">default</SelectItem>
                    <SelectItem value="batch">batch</SelectItem>
                  </SelectContent>
                </Select>
              </div>
            }
            emptyIcon={<Workflow aria-hidden="true" className="h-6 w-6" />}
            emptyTitle="No workflow runs"
            noMatchesTitle="No workflow runs matched."
          />

          {runTokenStack.length > 1 || nextRunToken ? (
            <div className="flex items-center justify-between text-xs text-muted-foreground">
              <span>Page {runTokenStack.length}</span>
              <div className="flex items-center gap-2">
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  className="h-8 gap-1 text-xs"
                  disabled={runTokenStack.length <= 1 || workflowsQuery.isFetching}
                  onClick={() =>
                    setRunPagination({
                      scopeKey: runScopeKey,
                      stack: runTokenStack.slice(0, -1),
                    })
                  }
                >
                  <ChevronLeft aria-hidden="true" className="h-3.5 w-3.5" />
                  Previous
                </Button>
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  className="h-8 gap-1 text-xs"
                  disabled={!nextRunToken || workflowsQuery.isFetching}
                  onClick={() => {
                    if (nextRunToken) {
                      setRunPagination({
                        scopeKey: runScopeKey,
                        stack: [...runTokenStack, nextRunToken],
                      });
                    }
                  }}
                >
                  Next
                  <ChevronRight aria-hidden="true" className="h-3.5 w-3.5" />
                </Button>
              </div>
            </div>
          ) : null}
        </TabsContent>

        <TabsContent value="catalog" className="mt-0 space-y-4">
          <ApiProblemBanner
            problem={catalogQuery.problem}
            onRetry={() => void catalogQuery.refetch()}
          />

          <DataTable
            variant="grid"
            columns={catalogColumns}
            data={catalogItems}
            getRowId={(item) => item.workflowType}
            isLoading={catalogQuery.isLoading}
            ariaLabel="Registered workflows catalog"
            onRowClick={(item) => {
              setCategoryFilter(ALL_VALUE);
              setWorkflowTypeFilter(item.workflowType);
              setMainTab('runs');
            }}
            emptyIcon={<Layers aria-hidden="true" className="h-6 w-6" />}
            emptyTitle="No workflows registered"
          />
        </TabsContent>

        <TabsContent value="schedules" className="mt-0 space-y-4">
          <ApiProblemBanner
            problem={schedulesQuery.problem}
            onRetry={() => void schedulesQuery.refetch()}
          />

          <DataTable
            variant="grid"
            columns={scheduleColumns}
            data={schedules}
            getRowId={(s) => s.scheduleId}
            isLoading={schedulesQuery.isLoading}
            ariaLabel="Recurring workflow schedules"
            emptyIcon={<CalendarClock aria-hidden="true" className="h-6 w-6" />}
            emptyTitle="No schedules registered"
          />

          {schedTokenStack.length > 1 || nextSchedToken ? (
            <div className="flex items-center justify-between text-xs text-muted-foreground">
              <span>Page {schedTokenStack.length}</span>
              <div className="flex items-center gap-2">
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  className="h-8 gap-1 text-xs"
                  disabled={schedTokenStack.length <= 1 || schedulesQuery.isFetching}
                  onClick={() =>
                    setSchedPagination({
                      scopeKey: schedScopeKey,
                      stack: schedTokenStack.slice(0, -1),
                    })
                  }
                >
                  <ChevronLeft aria-hidden="true" className="h-3.5 w-3.5" />
                  Previous
                </Button>
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  className="h-8 gap-1 text-xs"
                  disabled={!nextSchedToken || schedulesQuery.isFetching}
                  onClick={() => {
                    if (nextSchedToken) {
                      setSchedPagination({
                        scopeKey: schedScopeKey,
                        stack: [...schedTokenStack, nextSchedToken],
                      });
                    }
                  }}
                >
                  Next
                  <ChevronRight aria-hidden="true" className="h-3.5 w-3.5" />
                </Button>
              </div>
            </div>
          ) : null}
        </TabsContent>

        <TabsContent value="policies" className="mt-0 space-y-4">
          <PoliciesRegistryTab canOperate={canOperate} canAdmin={canAdmin} />
        </TabsContent>
      </Tabs>

      <AuditedActionDialog
        open={scheduleModal !== null}
        onOpenChange={(open) => {
          if (!open) setScheduleModal(null);
        }}
        title={scheduleModal?.mode === 'pause' ? 'Pause Schedule' : 'Resume Schedule'}
        description={
          scheduleModal?.mode === 'pause'
            ? 'Pausing halts future automated runs until resumed.'
            : 'Resuming restores automatic cadence execution.'
        }
        targetLabel="Schedule"
        targetId={scheduleModal?.schedule.displayName ?? scheduleModal?.schedule.scheduleId ?? ''}
        confirmLabel={scheduleModal?.mode === 'pause' ? 'Confirm Pause' : 'Confirm Resume'}
        isPending={activeScheduleMutation.isPending}
        problem={activeScheduleProblem}
        onConfirm={handleScheduleDialogConfirm}
      />

      <Dialog
        open={triggerModalSchedule !== null}
        onOpenChange={(open) => {
          if (!open && !triggerSchedule.isPending) {
            setTriggerProblem(null);
            setTriggerModalSchedule(null);
          }
        }}
      >
        <DialogContent className="sm:max-w-md">
          <DialogHeader>
            <DialogTitle>Trigger Schedule Immediately</DialogTitle>
            <DialogDescription>
              Start an immediate workflow run for{' '}
              <span className="font-semibold text-foreground">
                {triggerModalSchedule?.displayName ?? triggerModalSchedule?.scheduleId}
              </span>
              .
            </DialogDescription>
          </DialogHeader>
          <ApiProblemBanner problem={triggerProblem} />
          <DialogFooter>
            <Button
              type="button"
              variant="outline"
              disabled={triggerSchedule.isPending}
              onClick={() => setTriggerModalSchedule(null)}
            >
              Cancel
            </Button>
            <Button
              type="button"
              disabled={triggerSchedule.isPending}
              onClick={() => void handleConfirmTrigger()}
            >
              {triggerSchedule.isPending ? 'Triggering...' : 'Confirm Trigger'}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </div>
  );
}
