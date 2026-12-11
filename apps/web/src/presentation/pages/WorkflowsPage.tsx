import {
  type ApiProblem,
  Badge,
  Button,
  Card,
  CardContent,
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
  Input,
  Label,
  PageHeader,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  Skeleton,
  StatCard,
  Switch,
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
} from '@integrena/ui';
import {
  AlertCircle,
  CalendarClock,
  CheckCircle2,
  ChevronLeft,
  ChevronRight,
  Clock,
  Pause,
  Play,
  RefreshCw,
  Workflow,
  Zap,
} from 'lucide-react';
import React, { useId, useState } from 'react';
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
  type WorkflowScheduleSummary,
} from '../../domain';
import {
  ApiProblemBanner,
  AuditedActionDialog,
  type CockpitNavigateFn,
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
  const sec = (ms / 1000).toFixed(1);
  return `${sec}s`;
}

function formatTimestamp(iso: string | null): string {
  if (!iso) return '—';
  const parsed = new Date(iso);
  return Number.isNaN(parsed.getTime()) ? iso : parsed.toLocaleString();
}

export function WorkflowsPage({ onNavigate }: WorkflowsPageProps): React.JSX.Element {
  const { capabilities, orgUnitId, subject } = useOperatorSession();
  const canOperate = canOperateCockpit(capabilities);
  const autoRefreshId = useId();
  const statusSelectId = useId();
  const queueSelectId = useId();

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

  const runningCount = runs.filter((r) => r.status === WorkflowExecutionStatus.RUNNING).length;
  const completedCount = runs.filter((r) => r.status === WorkflowExecutionStatus.COMPLETED).length;
  const failedCount = runs.filter(
    (r) =>
      r.status === WorkflowExecutionStatus.FAILED ||
      r.status === WorkflowExecutionStatus.TIMED_OUT ||
      r.status === WorkflowExecutionStatus.TERMINATED,
  ).length;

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

  return (
    <div className="space-y-6">
      <PageHeader
        title="Workflows & Schedules"
        description="Native operational inspector for durable workflow runs, step timelines, and automated sync schedules."
        actions={
          <div className="flex items-center gap-3">
            <div className="flex items-center gap-2 text-xs text-muted-foreground">
              <Switch
                id={autoRefreshId}
                checked={autoRefresh}
                onCheckedChange={setAutoRefresh}
              />
              <Label htmlFor={autoRefreshId} className="cursor-pointer text-xs font-normal">
                Auto-refresh (10s)
              </Label>
            </div>
            <Button
              type="button"
              variant="outline"
              size="sm"
              className="gap-1.5"
              onClick={() => {
                void workflowsQuery.refetch();
                void schedulesQuery.refetch();
              }}
            >
              <RefreshCw aria-hidden="true" className="h-3.5 w-3.5" />
              Refresh
            </Button>
          </div>
        }
      />

      <div className="grid gap-4 sm:grid-cols-2 lg:grid-cols-4">
        <StatCard
          title="Running (page)"
          value={String(runningCount)}
          icon={<Clock aria-hidden="true" className="h-4 w-4 text-primary" />}
        />
        <StatCard
          title="Completed (page)"
          value={String(completedCount)}
          icon={<CheckCircle2 aria-hidden="true" className="h-4 w-4 text-emerald-500" />}
        />
        <StatCard
          title="Failed / Timed Out (page)"
          value={String(failedCount)}
          icon={<AlertCircle aria-hidden="true" className="h-4 w-4 text-destructive" />}
        />
        <StatCard
          title="Schedules (page)"
          value={String(schedules.length)}
          icon={<CalendarClock aria-hidden="true" className="h-4 w-4 text-muted-foreground" />}
        />
      </div>

      <Tabs defaultValue="runs" className="space-y-4">
        <TabsList>
          <TabsTrigger value="runs" className="gap-1.5">
            <Workflow aria-hidden="true" className="h-3.5 w-3.5" />
            Workflow Runs
          </TabsTrigger>
          <TabsTrigger value="schedules" className="gap-1.5">
            <CalendarClock aria-hidden="true" className="h-3.5 w-3.5" />
            Schedules ({schedules.length})
          </TabsTrigger>
        </TabsList>

        <TabsContent value="runs" className="space-y-4">
          <Card>
            <CardContent className="grid gap-3 pt-4 sm:grid-cols-2 lg:grid-cols-4">
              <div className="space-y-1">
                <Label htmlFor={statusSelectId} className="text-xs">
                  Status
                </Label>
                <Select value={statusFilter} onValueChange={setStatusFilter}>
                  <SelectTrigger
                    id={statusSelectId}
                    aria-label="Filter workflows by status"
                    className="h-9 text-xs"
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
              </div>
              <div className="space-y-1">
                <Label htmlFor={queueSelectId} className="text-xs">
                  Workload Tier / Queue
                </Label>
                <Select value={queueFilter} onValueChange={setQueueFilter}>
                  <SelectTrigger
                    id={queueSelectId}
                    aria-label="Filter workflows by queue"
                    className="h-9 text-xs"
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
              <div className="space-y-1">
                <Label htmlFor="workflow-type-filter" className="text-xs">
                  Workflow Type
                </Label>
                <Input
                  id="workflow-type-filter"
                  value={workflowTypeInput}
                  onChange={(e) => setWorkflowTypeInput(e.target.value)}
                  placeholder="e.g. energy.ConnectionEntitySyncWorkflow"
                  className="h-9 text-xs"
                />
              </div>
              <div className="space-y-1">
                <Label htmlFor="workflow-id-prefix-filter" className="text-xs">
                  Workflow ID Prefix
                </Label>
                <Input
                  id="workflow-id-prefix-filter"
                  value={searchPrefix}
                  onChange={(e) => setSearchPrefix(e.target.value)}
                  placeholder="e.g. conn-sync:, ntf:, ig_rpl"
                  className="h-9 text-xs"
                />
              </div>
            </CardContent>
          </Card>

          <ApiProblemBanner
            problem={workflowsQuery.problem}
            titlePrefix="Workflow Engine Unavailable"
            onRetry={() => void workflowsQuery.refetch()}
          />

          <Card>
            <CardContent className="p-0">
              {workflowsQuery.isLoading ? (
                <div className="space-y-2 p-4">
                  <Skeleton className="h-8 w-full" />
                  <Skeleton className="h-8 w-full" />
                  <Skeleton className="h-8 w-full" />
                </div>
              ) : runs.length === 0 ? (
                <div className="p-8 text-center text-sm text-muted-foreground">
                  No workflow executions matched the current filter.
                </div>
              ) : (
                <Table>
                  <TableHeader>
                    <TableRow>
                      <TableHead>Workflow Type</TableHead>
                      <TableHead>Workflow ID</TableHead>
                      <TableHead>Status</TableHead>
                      <TableHead>Queue</TableHead>
                      <TableHead>Started</TableHead>
                      <TableHead>Duration</TableHead>
                      <TableHead className="text-right">Action</TableHead>
                    </TableRow>
                  </TableHeader>
                  <TableBody>
                    {runs.map((run) => (
                      <TableRow key={`${run.workflowId}-${run.runId}`}>
                        <TableCell className="font-medium text-xs">{run.workflowType}</TableCell>
                        <TableCell
                          className="font-mono text-xs max-w-[260px] truncate"
                          title={run.workflowId}
                        >
                          <button
                            type="button"
                            className="max-w-full truncate text-left hover:underline focus-visible:underline"
                            onClick={() =>
                              onNavigate({
                                to: '/workflows/$workflowId',
                                workflowId: run.workflowId,
                              })
                            }
                          >
                            {run.workflowId}
                          </button>
                        </TableCell>
                        <TableCell>
                          <Badge variant={workflowStatusBadgeVariant(run.status)}>
                            {run.status}
                          </Badge>
                        </TableCell>
                        <TableCell>
                          <Badge variant="outline" className="font-mono text-[11px]">
                            {run.taskQueue}
                          </Badge>
                        </TableCell>
                        <TableCell className="text-xs text-muted-foreground">
                          {formatTimestamp(run.startTimeUtc)}
                        </TableCell>
                        <TableCell className="font-mono text-xs">
                          {formatDuration(run.executionDurationMs)}
                        </TableCell>
                        <TableCell className="text-right">
                          <Button
                            type="button"
                            variant="ghost"
                            size="sm"
                            className="h-7 text-xs"
                            onClick={() =>
                              onNavigate({
                                to: '/workflows/$workflowId',
                                workflowId: run.workflowId,
                              })
                            }
                          >
                            Inspect
                          </Button>
                        </TableCell>
                      </TableRow>
                    ))}
                  </TableBody>
                </Table>
              )}
            </CardContent>
          </Card>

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
        </TabsContent>

        <TabsContent value="schedules" className="space-y-4">
          <ApiProblemBanner
            problem={schedulesQuery.problem}
            titlePrefix="Schedule Engine Unavailable"
            onRetry={() => void schedulesQuery.refetch()}
          />

          <Card>
            <CardContent className="p-0">
              {schedulesQuery.isLoading ? (
                <div className="space-y-2 p-4">
                  <Skeleton className="h-8 w-full" />
                  <Skeleton className="h-8 w-full" />
                </div>
              ) : schedules.length === 0 ? (
                <div className="p-8 text-center text-sm text-muted-foreground">
                  No recurring workflow schedules registered yet. Enable scheduled sync on a
                  connection entity to create one automatically.
                </div>
              ) : (
                <Table>
                  <TableHeader>
                    <TableRow>
                      <TableHead>Schedule ID</TableHead>
                      <TableHead>Workflow Type</TableHead>
                      <TableHead>Cadence</TableHead>
                      <TableHead>State</TableHead>
                      <TableHead>Next Run</TableHead>
                      <TableHead className="text-right">Controls</TableHead>
                    </TableRow>
                  </TableHeader>
                  <TableBody>
                    {schedules.map((sched) => (
                      <TableRow key={sched.scheduleId}>
                        <TableCell className="font-mono text-xs">{sched.scheduleId}</TableCell>
                        <TableCell className="text-xs font-medium">{sched.workflowType}</TableCell>
                        <TableCell className="font-mono text-xs">{sched.cadenceLabel}</TableCell>
                        <TableCell>
                          <Badge variant={sched.paused ? 'outline' : 'default'}>
                            {sched.paused ? 'PAUSED' : 'ACTIVE'}
                          </Badge>
                        </TableCell>
                        <TableCell className="text-xs text-muted-foreground">
                          {formatTimestamp(sched.nextActionUtc)}
                        </TableCell>
                        <TableCell className="text-right">
                          <div className="flex items-center justify-end gap-1.5">
                            <Button
                              type="button"
                              variant="outline"
                              size="sm"
                              className="h-7 gap-1 text-xs"
                              disabled={
                                !canOperate ||
                                (triggerSchedule.isPending &&
                                  triggerSchedule.variables === sched.scheduleId)
                              }
                              onClick={() => {
                                setTriggerProblem(null);
                                setTriggerModalSchedule(sched);
                              }}
                            >
                              <Zap aria-hidden="true" className="h-3 w-3" />
                              Trigger Now
                            </Button>
                            {sched.paused ? (
                              <Button
                                type="button"
                                variant="secondary"
                                size="sm"
                                className="h-7 gap-1 text-xs"
                                disabled={!canOperate}
                                onClick={() => {
                                  unpauseSchedule.reset();
                                  setScheduleModal({ mode: 'unpause', schedule: sched });
                                }}
                              >
                                <Play aria-hidden="true" className="h-3 w-3" />
                                Resume
                              </Button>
                            ) : (
                              <Button
                                type="button"
                                variant="ghost"
                                size="sm"
                                className="h-7 gap-1 text-xs"
                                disabled={!canOperate}
                                onClick={() => {
                                  pauseSchedule.reset();
                                  setScheduleModal({ mode: 'pause', schedule: sched });
                                }}
                              >
                                <Pause aria-hidden="true" className="h-3 w-3" />
                                Pause
                              </Button>
                            )}
                          </div>
                        </TableCell>
                      </TableRow>
                    ))}
                  </TableBody>
                </Table>
              )}
            </CardContent>
          </Card>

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
            ? 'Pausing halts future automated runs until explicitly resumed.'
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
              This immediately starts an out-of-band workflow run for schedule{' '}
              <span className="font-mono text-foreground">
                {triggerModalSchedule?.scheduleId}
              </span>{' '}
              ({triggerModalSchedule?.workflowType}) and records an immutable audit entry.
            </DialogDescription>
          </DialogHeader>
          <ApiProblemBanner problem={triggerProblem} titlePrefix="Unable to Trigger Schedule" />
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
              {triggerSchedule.isPending ? 'Triggering…' : 'Confirm Trigger'}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </div>
  );
}
