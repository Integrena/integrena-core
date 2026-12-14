import {
  Alert,
  AlertDescription,
  AlertTitle,
  Badge,
  Button,
  CopyableIdPill,
  formatRelativeTime,
  formatUtcTimestamp,
  FormSection,
  PageHeader,
  Skeleton,
  StatusBadge,
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
} from '@integrena/ui';
import {
  AlertTriangle,
  CheckCircle2,
  Clock,
  OctagonX,
  RefreshCw,
  StopCircle,
  XCircle,
} from 'lucide-react';
import React, { useState } from 'react';
import {
  useCancelWorkflow,
  useOperatorSession,
  useTerminateWorkflow,
  useWorkflowDetail,
} from '../../application';
import {
  canExecuteReplay,
  canOperateCockpit,
  WorkflowExecutionStatus,
} from '../../domain';
import {
  ApiProblemBanner,
  AuditedActionDialog,
  type CockpitNavigateFn,
  mapOpsStatusTone,
  ReadOnlyFieldGrid,
} from '../shared';

export interface WorkflowDetailPageProps {
  readonly workflowId: string;
  readonly onNavigate: CockpitNavigateFn;
}

function stepMarker(status: string): React.JSX.Element {
  if (status === WorkflowExecutionStatus.COMPLETED || status === 'STARTED') {
    return (
      <span className="flex h-6 w-6 shrink-0 items-center justify-center rounded-full border border-status-healthy-border bg-status-healthy-bg text-status-healthy-fg">
        <CheckCircle2 aria-hidden="true" className="h-3.5 w-3.5" />
      </span>
    );
  }
  if (
    status === WorkflowExecutionStatus.FAILED ||
    status === WorkflowExecutionStatus.TIMED_OUT ||
    status === WorkflowExecutionStatus.CANCELED ||
    status === WorkflowExecutionStatus.TERMINATED
  ) {
    return (
      <span className="flex h-6 w-6 shrink-0 items-center justify-center rounded-full border border-status-critical-border bg-status-critical-bg text-status-critical-fg">
        <XCircle aria-hidden="true" className="h-3.5 w-3.5" />
      </span>
    );
  }
  return (
    <span className="flex h-6 w-6 shrink-0 items-center justify-center rounded-full border border-status-warning-border bg-status-warning-bg text-status-warning-fg">
      <Clock aria-hidden="true" className="h-3.5 w-3.5" />
    </span>
  );
}

export function WorkflowDetailPage({
  workflowId,
  onNavigate,
}: WorkflowDetailPageProps): React.JSX.Element {
  const { capabilities } = useOperatorSession();
  const canOperate = canOperateCockpit(capabilities);
  const canAdmin = canExecuteReplay(capabilities);
  const trimmedWorkflowId = workflowId.trim();

  const [activeTab, setActiveTab] = useState<'timeline' | 'details'>('timeline');
  const [actionMode, setActionMode] = useState<'cancel' | 'terminate' | null>(null);

  const detailQuery = useWorkflowDetail(trimmedWorkflowId);
  const cancelWorkflow = useCancelWorkflow();
  const terminateWorkflow = useTerminateWorkflow();

  const detail = detailQuery.data;
  const isRunning = detail?.summary.status === WorkflowExecutionStatus.RUNNING;

  const activeMutation = actionMode === 'cancel' ? cancelWorkflow : terminateWorkflow;
  const activeProblem =
    activeMutation.data && !activeMutation.data.ok ? activeMutation.data.error : null;

  const handleConfirmAction = async ({
    reason,
  }: {
    readonly reason: string;
  }): Promise<boolean> => {
    if (!actionMode || !detail) return false;
    const res =
      actionMode === 'cancel'
        ? await cancelWorkflow.mutateAsync({
            workflowId: detail.summary.workflowId,
            runId: detail.summary.runId,
            reason,
          })
        : await terminateWorkflow.mutateAsync({
            workflowId: detail.summary.workflowId,
            runId: detail.summary.runId,
            reason,
          });
    return res.ok;
  };

  return (
    <div className="space-y-6">
      <PageHeader
        title={
          <span className="flex flex-wrap items-center gap-2.5">
            <span>{detail ? detail.summary.workflowType : 'Workflow Execution'}</span>
            {detail ? (
              <StatusBadge
                label={detail.summary.status}
                tone={mapOpsStatusTone(detail.summary.status)}
              />
            ) : null}
          </span>
        }
        backButton={{
          label: 'Back to Workflows',
          onClick: () => onNavigate({ to: '/workflows' }),
        }}
        actions={
          <>
            <Button
              type="button"
              variant="outline"
              size="sm"
              disabled={detailQuery.isFetching || !trimmedWorkflowId}
              onClick={() => void detailQuery.refetch()}
              className="gap-1.5"
            >
              <RefreshCw
                aria-hidden="true"
                className={`h-3.5 w-3.5 ${detailQuery.isFetching ? 'animate-spin' : ''}`}
              />
              <span>Refresh</span>
            </Button>
            {isRunning ? (
              <>
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  className="gap-1.5"
                  disabled={!canOperate}
                  onClick={() => {
                    cancelWorkflow.reset();
                    setActionMode('cancel');
                  }}
                >
                  <StopCircle aria-hidden="true" className="h-3.5 w-3.5" />
                  <span>Cancel Run</span>
                </Button>
                {canAdmin ? (
                  <Button
                    type="button"
                    variant="destructiveGhost"
                    size="sm"
                    className="gap-1.5"
                    onClick={() => {
                      terminateWorkflow.reset();
                      setActionMode('terminate');
                    }}
                  >
                    <OctagonX aria-hidden="true" className="h-3.5 w-3.5" />
                    <span>Force Terminate</span>
                  </Button>
                ) : null}
              </>
            ) : null}
          </>
        }
      />

      <ApiProblemBanner
        problem={detailQuery.problem}
        onRetry={() => void detailQuery.refetch()}
      />

      {!trimmedWorkflowId ? (
        <Alert variant="destructive">
          <AlertTriangle aria-hidden="true" className="h-4 w-4" />
          <AlertTitle>Invalid Workflow Identifier</AlertTitle>
          <AlertDescription>Return to Workflows to select a valid execution.</AlertDescription>
        </Alert>
      ) : detailQuery.isLoading ? (
        <div className="space-y-4">
          <Skeleton className="h-10 w-64 rounded-lg" />
          <Skeleton className="h-64 w-full rounded-lg" />
        </div>
      ) : detail ? (
        <Tabs
          value={activeTab}
          onValueChange={(val) => setActiveTab(val === 'details' ? 'details' : 'timeline')}
          className="space-y-5"
        >
          <TabsList variant="underline">
            <TabsTrigger value="timeline" variant="underline">
              Timeline
            </TabsTrigger>
            <TabsTrigger value="details" variant="underline">
              Details
            </TabsTrigger>
          </TabsList>

          <TabsContent value="timeline" className="mt-4 space-y-4">
            {detail.historyTruncated ? (
              <Alert>
                <AlertTriangle aria-hidden="true" className="h-4 w-4" />
                <AlertTitle>Bounded History Window</AlertTitle>
                <AlertDescription>
                  Showing {detail.steps.length} steps from {detail.totalHistoryLength} events.
                </AlertDescription>
              </Alert>
            ) : null}

            <FormSection title="Execution Timeline">
              {detail.steps.length === 0 ? (
                <p className="text-sm text-muted-foreground">No timeline steps available.</p>
              ) : (
                <ol className="relative space-y-0">
                  {detail.steps.map((step, index) => {
                    const isLast = index === detail.steps.length - 1;
                    return (
                      <li
                        key={`${step.eventId}-${step.name}-${step.status}`}
                        className="relative flex gap-3 pb-4 last:pb-0"
                      >
                        {!isLast ? (
                          <span
                            aria-hidden="true"
                            className="absolute bottom-0 left-3 top-6 w-px bg-border"
                          />
                        ) : null}
                        <div className="relative z-10 mt-0.5">{stepMarker(step.status)}</div>
                        <div className="min-w-0 flex-1 rounded-lg border border-border/80 bg-card p-3">
                          <div className="flex flex-wrap items-center justify-between gap-2">
                            <div className="flex flex-wrap items-center gap-2">
                              <span className="font-mono text-xs font-semibold text-foreground">
                                {step.name}
                              </span>
                              <Badge variant="outline" className="text-xs">
                                {step.stepKind}
                              </Badge>
                              <StatusBadge
                                label={step.status}
                                tone={mapOpsStatusTone(step.status)}
                              />
                              {step.attempt > 1 ? (
                                <Badge variant="outline" className="text-xs">
                                  Attempt #{step.attempt}
                                </Badge>
                              ) : null}
                            </div>
                            {step.durationMs !== null ? (
                              <span className="font-mono text-xs tabular-nums text-muted-foreground">
                                {step.durationMs}ms
                              </span>
                            ) : null}
                          </div>

                          {step.timestampUtc ? (
                            <p
                              title={formatUtcTimestamp(step.timestampUtc)}
                              className="mt-1 font-mono text-xs text-muted-foreground"
                            >
                              {formatRelativeTime(step.timestampUtc)} · Event #{step.eventId}
                            </p>
                          ) : null}

                          {step.errorMessage ? (
                            <p className="mt-2 rounded-md border border-status-critical-border bg-status-critical-bg px-2.5 py-1.5 font-mono text-xs text-status-critical-fg">
                              {step.errorMessage}
                            </p>
                          ) : null}
                        </div>
                      </li>
                    );
                  })}
                </ol>
              )}
            </FormSection>
          </TabsContent>

          <TabsContent value="details" className="mt-4">
            <FormSection title="Workflow Details">
              <ReadOnlyFieldGrid
                items={[
                  {
                    key: 'workflowId',
                    label: 'Workflow ID',
                    value: <CopyableIdPill value={detail.summary.workflowId} truncateLength={36} />,
                  },
                  {
                    key: 'runId',
                    label: 'Run ID',
                    value: <CopyableIdPill value={detail.summary.runId} truncateLength={36} />,
                  },
                  {
                    key: 'status',
                    label: 'Status',
                    value: (
                      <StatusBadge
                        label={detail.summary.status}
                        tone={mapOpsStatusTone(detail.summary.status)}
                      />
                    ),
                  },
                  {
                    key: 'taskQueue',
                    label: 'Queue',
                    value: <span className="font-mono text-xs">{detail.summary.taskQueue}</span>,
                  },
                  {
                    key: 'started',
                    label: 'Started',
                    value: (
                      <span className="font-mono text-xs">
                        {formatUtcTimestamp(detail.summary.startTimeUtc)}
                      </span>
                    ),
                  },
                  {
                    key: 'history',
                    label: 'Events',
                    value: (
                      <span className="font-mono text-xs tabular-nums">
                        {detail.totalHistoryLength.toLocaleString()}
                      </span>
                    ),
                  },
                ]}
              />
            </FormSection>
          </TabsContent>
        </Tabs>
      ) : null}

      <AuditedActionDialog
        open={actionMode !== null}
        onOpenChange={(open) => {
          if (!open) setActionMode(null);
        }}
        title={actionMode === 'cancel' ? 'Cancel Workflow Execution' : 'Force Terminate Workflow'}
        description={
          actionMode === 'cancel'
            ? 'Requests graceful cancellation.'
            : 'Immediately terminates this workflow execution.'
        }
        targetLabel="Workflow ID"
        targetId={detail?.summary.workflowId ?? workflowId}
        confirmLabel={actionMode === 'cancel' ? 'Confirm Cancel' : 'Confirm Force Terminate'}
        confirmVariant={actionMode === 'terminate' ? 'destructive' : 'default'}
        isPending={activeMutation.isPending}
        problem={activeProblem}
        onConfirm={handleConfirmAction}
      />
    </div>
  );
}
