import {
  Alert,
  AlertDescription,
  AlertTitle,
  Badge,
  Button,
  Card,
  CardContent,
  CardHeader,
  CardTitle,
  PageHeader,
  Skeleton,
} from '@integrena/ui';
import {
  AlertTriangle,
  ArrowLeft,
  CheckCircle2,
  Clock,
  OctagonX,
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
} from '../shared';
import { workflowStatusBadgeVariant } from './WorkflowsPage';

export interface WorkflowDetailPageProps {
  readonly workflowId: string;
  readonly onNavigate: CockpitNavigateFn;
}

function stepIcon(status: string): React.JSX.Element {
  if (status === 'COMPLETED' || status === 'STARTED') {
    return <CheckCircle2 aria-hidden="true" className="h-4 w-4 text-emerald-500" />;
  }
  if (
    status === 'FAILED' ||
    status === 'TIMED_OUT' ||
    status === 'CANCELED' ||
    status === 'TERMINATED'
  ) {
    return <XCircle aria-hidden="true" className="h-4 w-4 text-destructive" />;
  }
  return <Clock aria-hidden="true" className="h-4 w-4 text-amber-500" />;
}

function formatStepTimestamp(iso: string): string {
  const parsed = new Date(iso);
  return Number.isNaN(parsed.getTime()) ? iso : parsed.toLocaleString();
}

export function WorkflowDetailPage({
  workflowId,
  onNavigate,
}: WorkflowDetailPageProps): React.JSX.Element {
  const { capabilities } = useOperatorSession();
  const canOperate = canOperateCockpit(capabilities);
  const canAdmin = canExecuteReplay(capabilities);
  const trimmedWorkflowId = workflowId.trim();

  const detailQuery = useWorkflowDetail(trimmedWorkflowId);
  const cancelWorkflow = useCancelWorkflow();
  const terminateWorkflow = useTerminateWorkflow();

  const [actionMode, setActionMode] = useState<'cancel' | 'terminate' | null>(null);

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
      <div className="flex items-center gap-2">
        <Button
          type="button"
          variant="ghost"
          size="sm"
          className="gap-1.5"
          onClick={() => onNavigate({ to: '/workflows' })}
        >
          <ArrowLeft aria-hidden="true" className="h-4 w-4" />
          Back to Workflows
        </Button>
      </div>

      <PageHeader
        title={detail ? detail.summary.workflowType : 'Workflow Execution'}
        description={workflowId}
        actions={
          isRunning ? (
            <div className="flex items-center gap-2">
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
                Cancel Run
              </Button>
              {canAdmin ? (
                <Button
                  type="button"
                  variant="destructive"
                  size="sm"
                  className="gap-1.5"
                  onClick={() => {
                    terminateWorkflow.reset();
                    setActionMode('terminate');
                  }}
                >
                  <OctagonX aria-hidden="true" className="h-3.5 w-3.5" />
                  Force Terminate
                </Button>
              ) : null}
            </div>
          ) : undefined
        }
      />

      <ApiProblemBanner
        problem={detailQuery.problem}
        titlePrefix="Unable to Load Workflow Execution"
        onRetry={() => void detailQuery.refetch()}
      />

      {!trimmedWorkflowId ? (
        <Alert variant="destructive">
          <AlertTriangle aria-hidden="true" className="h-4 w-4" />
          <AlertTitle>Invalid Workflow Identifier</AlertTitle>
          <AlertDescription>
            No workflow ID was supplied in this URL. Return to the Workflows list to select a valid
            execution.
          </AlertDescription>
        </Alert>
      ) : detailQuery.isLoading ? (
        <div className="space-y-3">
          <Skeleton className="h-24 w-full" />
          <Skeleton className="h-48 w-full" />
        </div>
      ) : detail ? (
        <>
          <div className="grid gap-4 sm:grid-cols-2 lg:grid-cols-4">
            <Card>
              <CardHeader className="pb-2">
                <CardTitle className="text-xs font-medium text-muted-foreground">Status</CardTitle>
              </CardHeader>
              <CardContent>
                <Badge variant={workflowStatusBadgeVariant(detail.summary.status)}>
                  {detail.summary.status}
                </Badge>
              </CardContent>
            </Card>
            <Card>
              <CardHeader className="pb-2">
                <CardTitle className="text-xs font-medium text-muted-foreground">
                  Workload Queue
                </CardTitle>
              </CardHeader>
              <CardContent className="font-mono text-sm">{detail.summary.taskQueue}</CardContent>
            </Card>
            <Card>
              <CardHeader className="pb-2">
                <CardTitle className="text-xs font-medium text-muted-foreground">Run ID</CardTitle>
              </CardHeader>
              <CardContent
                className="truncate font-mono text-xs"
                title={detail.summary.runId}
              >
                {detail.summary.runId}
              </CardContent>
            </Card>
            <Card>
              <CardHeader className="pb-2">
                <CardTitle className="text-xs font-medium text-muted-foreground">
                  History Events
                </CardTitle>
              </CardHeader>
              <CardContent className="font-mono text-sm">
                {detail.totalHistoryLength}
              </CardContent>
            </Card>
          </div>

          {detail.historyTruncated ? (
            <Alert>
              <AlertTriangle aria-hidden="true" className="h-4 w-4" />
              <AlertTitle>Bounded History Window</AlertTitle>
              <AlertDescription>
                Showing {detail.steps.length} summarized steps from bounded history of{' '}
                {detail.totalHistoryLength} total events to protect API memory.
              </AlertDescription>
            </Alert>
          ) : null}

          <Card>
            <CardHeader>
              <CardTitle className="text-sm">Execution Timeline</CardTitle>
            </CardHeader>
            <CardContent>
              {detail.steps.length === 0 ? (
                <p className="text-sm text-muted-foreground">
                  No timeline steps available for this execution.
                </p>
              ) : (
                <ol className="space-y-3">
                  {detail.steps.map((step) => (
                    <li
                      key={`${step.eventId}-${step.name}-${step.status}`}
                      className="flex items-start gap-3 rounded-lg border border-border p-3"
                    >
                      <div className="mt-0.5 shrink-0">{stepIcon(step.status)}</div>
                      <div className="min-w-0 flex-1 space-y-1">
                        <div className="flex flex-wrap items-center gap-2">
                          <span className="font-mono text-xs font-semibold">{step.name}</span>
                          <Badge variant="outline" className="text-[10px]">
                            {step.stepKind}
                          </Badge>
                          <Badge
                            variant={
                              step.status === 'FAILED' ||
                              step.status === 'TIMED_OUT' ||
                              step.status === 'TERMINATED'
                                ? 'destructive'
                                : 'secondary'
                            }
                            className="text-[10px]"
                          >
                            {step.status}
                          </Badge>
                          {step.attempt > 1 ? (
                            <span className="text-[11px] text-amber-600">
                              Attempt #{step.attempt}
                            </span>
                          ) : null}
                          {step.durationMs !== null ? (
                            <span className="font-mono text-[11px] text-muted-foreground">
                              {step.durationMs}ms
                            </span>
                          ) : null}
                        </div>
                        {step.timestampUtc ? (
                          <p className="text-[11px] text-muted-foreground">
                            {formatStepTimestamp(step.timestampUtc)} · Event #{step.eventId}
                          </p>
                        ) : null}
                        {step.errorMessage ? (
                          <p className="rounded bg-destructive/10 px-2 py-1 font-mono text-xs text-destructive">
                            {step.errorMessage}
                          </p>
                        ) : null}
                      </div>
                    </li>
                  ))}
                </ol>
              )}
            </CardContent>
          </Card>
        </>
      ) : null}

      <AuditedActionDialog
        open={actionMode !== null}
        onOpenChange={(open) => {
          if (!open) setActionMode(null);
        }}
        title={actionMode === 'cancel' ? 'Cancel Workflow Execution' : 'Force Terminate Workflow'}
        description={
          actionMode === 'cancel'
            ? 'Requests graceful cancellation. Recorded in the immutable NERC CIP operator audit log.'
            : 'Immediately kills the workflow execution without cleanup. Requires Replay Admin capability and audit justification.'
        }
        targetLabel="Workflow ID"
        targetId={detail?.summary.workflowId ?? workflowId}
        confirmLabel={actionMode === 'cancel' ? 'Confirm Cancel' : 'Confirm Force Terminate'}
        isPending={activeMutation.isPending}
        problem={activeProblem}
        onConfirm={handleConfirmAction}
      />
    </div>
  );
}
