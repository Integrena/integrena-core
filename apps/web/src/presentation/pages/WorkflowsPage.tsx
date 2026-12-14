import {
  type ApiProblem,
  Badge,
  Button,
  CopyableCodeCell,
  DataTable,
  DataTableColumnHeader,
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
  formatRelativeTime,
  formatUtcTimestamp,
  Input,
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
  CalendarClock,
  ChevronLeft,
  ChevronRight,
  Pause,
  Play,
  RefreshCw,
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
  useWorkflows,
  useWorkflowSchedules,
} from '../../application';
import {
  canOperateCockpit,
  WorkflowExecutionStatus,
  type WorkflowExecutionStatusValue,
  type WorkflowExecutionSummary,
  type WorkflowScheduleSummary,
} from '../../domain';
import {
  ApiProblemBanner,
  AuditedActionDialog,
  type CockpitNavigateFn,
  mapOpsStatusTone,
} from '../shared';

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

function parseWorkflowStatusFilter(value: string): WorkflowExecutionStatusValue | undefined {
  if (value === ALL_VALUE) return undefined;
  return WORKFLOW_STATUS_VALUES.find((status) => status === value);
}

export function workflowStatusBadgeVariant(
  status: WorkflowExecutionStatusValue,
): 'default' | 'secondary' | 'destructive' | 'outline' {
  switch (status) {
    case WorkflowExecutionStatus.COMPLETED:
      return 'default';
    case WorkflowExecutionStatus.RUNNING:
      return 'secondary';
    case WorkflowExecutionStatus.FAILED:
    case WorkflowExecutionStatus.TIMED_OUT:
    case WorkflowExecutionStatus.TERMINATED:
      return 'destructive';
    default:
      return 'outline';
  }
}

function formatDuration(ms: number | null): string {
  if (ms === null) return '—';
  if (ms < 1000) return `${ms}ms`;
  return `${(ms / 1000).toFixed(1)}s`;
}

export function WorkflowsPage({ onNavigate }: WorkflowsPageProps): React.JSX.Element {
  const { capabilities, orgUnitId, subject } = useOperatorSession();
  const canOperate = canOperateCockpit(capabilities);
  const statusSelectId = useId();
  const queueSelectId = useId();

  const [mainTab, setMainTab] = useState<'runs' | 'schedules'>('runs');
  const [statusFilter, setStatusFilter] = useState<string>(ALL_VALUE);
  const [queueFilter, setQueueFilter] = useState<string>(ALL_VALUE);
  const [workflowTypeInput, setWorkflowTypeInput] = useState<string>('');
  const [searchPrefix, setSearchPrefix] = useState<string>('');
  const [autoRefresh, setAutoRefresh] = useState<boolean>(false);

  const debouncedWorkflowType = useDebouncedValue(workflowTypeInput.trim(), 300);
  const debouncedPrefix = useDebouncedValue(searchPrefix.trim(), 300);

  const runScopeKey = `${orgUnitId}::${subject}::${statusFilter}::${queueFilter}::${debouncedWorkflowType}::${debouncedPrefix}`;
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

  const workflowsQuery = useWorkflows(
    {
      status: parseWorkflowStatusFilter(statusFilter),
      taskQueue: queueFilter === ALL_VALUE ? undefined : queueFilter,
      workflowType: debouncedWorkflowType || undefined,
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

  const runs = workflowsQuery.data?.items ?? [];
  const nextRunToken = workflowsQuery.data?.nextPageToken ?? null;
  const schedules = schedulesQuery.data?.items ?? [];
  const nextSchedToken = schedulesQuery.data?.nextPageToken ?? null;

  const hasRunFilters =
    statusFilter !== ALL_VALUE ||
    queueFilter !== ALL_VALUE ||
    workflowTypeInput.trim().length > 0 ||
    searchPrefix.trim().length > 0;

  const clearRunFilters = (): void => {
    setStatusFilter(ALL_VALUE);
    setQueueFilter(ALL_VALUE);
    setWorkflowTypeInput('');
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

  const runColumns = useMemo<ColumnDef<WorkflowExecutionSummary>[]>(
    () => [
      {
        accessorKey: 'workflowType',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Workflow" />,
        cell: ({ row }) => (
          <span
            title={row.original.workflowType}
            className="block max-w-[210px] truncate text-xs font-semibold text-foreground"
          >
            {row.original.workflowType}
          </span>
        ),
      },
      {
        accessorKey: 'workflowId',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Workflow ID" />,
        meta: { stopRowClick: true },
        cell: ({ row }) => (
          <button
            type="button"
            title={row.original.workflowId}
            className="block max-w-[200px] cursor-pointer truncate font-mono text-xs text-brand-ink underline-offset-2 hover:underline"
            onClick={() =>
              onNavigate({
                to: '/workflows/$workflowId',
                workflowId: row.original.workflowId,
              })
            }
          >
            {row.original.workflowId}
          </button>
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
          <span
            title={formatUtcTimestamp(row.original.startTimeUtc)}
            className="text-xs text-muted-foreground"
          >
            {formatRelativeTime(row.original.startTimeUtc)}
          </span>
        ),
      },
      {
        accessorKey: 'executionDurationMs',
        header: ({ column }) => (
          <DataTableColumnHeader column={column} title="Duration" align="right" />
        ),
        meta: { cellClassName: 'text-right font-mono text-xs tabular-nums' },
        cell: ({ row }) => formatDuration(row.original.executionDurationMs),
      },
      {
        id: 'action',
        header: () => <span className="sr-only">Open</span>,
        meta: { stopRowClick: true, cellClassName: 'text-right' },
        cell: ({ row }) => (
          <Button
            type="button"
            variant="ghost"
            size="xs"
            onClick={() =>
              onNavigate({
                to: '/workflows/$workflowId',
                workflowId: row.original.workflowId,
              })
            }
          >
            Open
          </Button>
        ),
      },
    ],
    [onNavigate],
  );

  const scheduleColumns = useMemo<ColumnDef<WorkflowScheduleSummary>[]>(
    () => [
      {
        accessorKey: 'scheduleId',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Schedule ID" />,
        meta: { stopRowClick: true },
        cell: ({ row }) => <CopyableCodeCell value={row.original.scheduleId} label="Schedule ID" />,
      },
      {
        accessorKey: 'workflowType',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Workflow" />,
        cell: ({ row }) => (
          <span className="text-xs font-medium text-foreground">{row.original.workflowType}</span>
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
          <span className="text-xs text-muted-foreground">
            {row.original.nextActionUtc
              ? formatUtcTimestamp(row.original.nextActionUtc)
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

  const isFetchingAny = workflowsQuery.isFetching || schedulesQuery.isFetching;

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
        onValueChange={(val) => setMainTab(val === 'schedules' ? 'schedules' : 'runs')}
        className="space-y-4"
      >
        <TabsList variant="underline">
          <TabsTrigger value="runs" variant="underline" className="gap-1.5">
            <Workflow aria-hidden="true" className="h-4 w-4" />
            <span>Workflow Runs</span>
          </TabsTrigger>
          <TabsTrigger value="schedules" variant="underline" className="gap-1.5">
            <CalendarClock aria-hidden="true" className="h-4 w-4" />
            <span>Schedules ({schedules.length})</span>
          </TabsTrigger>
        </TabsList>

        <TabsContent value="runs" className="mt-0 space-y-4">
          <ApiProblemBanner
            problem={workflowsQuery.problem}
            onRetry={() => void workflowsQuery.refetch()}
          />

          <DataTable
            variant="grid"
            columns={runColumns}
            data={runs}
            getRowId={(r) => `${r.workflowId}-${r.runId}`}
            isLoading={workflowsQuery.isLoading}
            ariaLabel="Workflow execution runs"
            searchValue={searchPrefix}
            onSearchChange={setSearchPrefix}
            searchPlaceholder="Search by workflow ID..."
            searchAriaLabel="Workflow ID prefix"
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
                <Input
                  value={workflowTypeInput}
                  onChange={(e) => setWorkflowTypeInput(e.target.value)}
                  placeholder="Workflow type..."
                  aria-label="Filter by workflow type"
                  className="h-9 w-48 text-xs"
                />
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
        targetLabel="Schedule ID"
        targetId={scheduleModal?.schedule.scheduleId ?? ''}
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
              <span className="font-mono text-foreground">{triggerModalSchedule?.scheduleId}</span>.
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
