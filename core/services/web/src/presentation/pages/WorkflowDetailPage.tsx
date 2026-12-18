import {
  Alert,
  AlertDescription,
  AlertTitle,
  Button,
  CopyableIdPill,
  DataTable,
  FormSection,
  PageHeader,
  Skeleton,
  StatusBadge,
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import {
  AlertTriangle,
  ArrowUpRight,
  Database,
  OctagonX,
  RefreshCw,
  StopCircle,
} from 'lucide-react';
import React, { useMemo, useState } from 'react';
import {
  useCancelWorkflow,
  useOperatorSession,
  useTerminateWorkflow,
  useWorkflowDetail,
} from '../../application';
import {
  canExecuteReplay,
  canOperateCockpit,
  ReplayStage,
  ReplayTargetType,
  type WorkflowBatchRecord,
  WorkflowExecutionStatus,
} from '../../domain';
import {
  ApiProblemBanner,
  AuditedActionDialog,
  type CockpitNavigateFn,
  mapOpsStatusTone,
  RecordPipelinePanel,
  type ReplaySeed,
  ReplaySheet,
} from '../shared';

export interface WorkflowDetailPageProps {
  readonly workflowId: string;
  readonly onNavigate: CockpitNavigateFn;
}

export function WorkflowDetailPage({
  workflowId,
  onNavigate,
}: WorkflowDetailPageProps): React.JSX.Element {
  const { capabilities } = useOperatorSession();
  const canOperate = canOperateCockpit(capabilities);
  const canAdmin = canExecuteReplay(capabilities);
  const trimmedWorkflowId = workflowId.trim();

  const [tabSelection, setTabSelection] = useState<{
    readonly workflowId: string;
    readonly tab: 'pipeline' | 'records';
  }>({ workflowId: trimmedWorkflowId, tab: 'pipeline' });
  const activeTab =
    tabSelection.workflowId === trimmedWorkflowId ? tabSelection.tab : 'pipeline';
  const setActiveTab = (tab: 'pipeline' | 'records'): void => {
    setTabSelection({ workflowId: trimmedWorkflowId, tab });
  };
  const [actionMode, setActionMode] = useState<'cancel' | 'terminate' | null>(null);
  const [replaySeed, setReplaySeed] = useState<ReplaySeed | null>(null);

  const detailQuery = useWorkflowDetail(trimmedWorkflowId);
  const cancelWorkflow = useCancelWorkflow();
  const terminateWorkflow = useTerminateWorkflow();

  const detail = detailQuery.data;
  const isRunning = detail?.summary.status === WorkflowExecutionStatus.RUNNING;
  const batchRecords = detail?.batchRecords ?? [];
  const deliveries = detail?.deliveries ?? [];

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

  const batchRecordColumns = useMemo<readonly ColumnDef<WorkflowBatchRecord, unknown>[]>(
    () => [
      {
        accessorKey: 'displayKey',
        header: 'Record Key',
        cell: ({ row }) => <CopyableIdPill value={row.original.displayKey} truncateLength={26} />,
      },
      {
        accessorKey: 'secondaryKey',
        header: 'Secondary Key',
        cell: ({ row }) =>
          row.original.secondaryKey ? (
            <span className="font-mono text-xs">{row.original.secondaryKey}</span>
          ) : (
            <span className="text-xs text-muted-foreground">—</span>
          ),
      },
      {
        accessorKey: 'summary',
        header: 'Context',
        cell: ({ row }) => (
          <span className="text-xs text-muted-foreground">{row.original.summary ?? '—'}</span>
        ),
      },
      {
        accessorKey: 'status',
        header: 'Record Status',
        cell: ({ row }) =>
          row.original.status ? (
            <StatusBadge
              label={row.original.status}
              tone={mapOpsStatusTone(row.original.status)}
            />
          ) : (
            <span className="text-xs text-muted-foreground">—</span>
          ),
      },
      {
        accessorKey: 'deliveryStatus',
        header: 'Delivery',
        cell: ({ row }) =>
          row.original.deliveryStatus ? (
            <StatusBadge
              label={row.original.deliveryStatus}
              tone={mapOpsStatusTone(row.original.deliveryStatus)}
            />
          ) : (
            <span className="text-xs text-muted-foreground">—</span>
          ),
      },
      {
        id: 'openRecord',
        header: () => <span className="sr-only">Open Record</span>,
        meta: { stopRowClick: true, cellClassName: 'text-right' },
        cell: ({ row }) => (
          <Button
            type="button"
            variant="ghost"
            size="xs"
            className="gap-1"
            onClick={() =>
              onNavigate({
                to: '/explorer/$entityKey/$recordId',
                entityKey: row.original.entityKey,
                recordId: row.original.recordId,
              })
            }
          >
            <span>Inspect</span>
            <ArrowUpRight aria-hidden="true" className="h-3 w-3" />
          </Button>
        ),
      },
    ],
    [onNavigate],
  );

  return (
    <div className="space-y-6">
      <PageHeader
        title={
          <span className="flex flex-wrap items-center gap-2.5">
            <span>
              {detail
                ? (detail.summary.displayName ?? detail.summary.workflowType)
                : 'Workflow Execution'}
            </span>
            {detail ? (
              <StatusBadge
                label={detail.summary.status}
                tone={mapOpsStatusTone(detail.summary.status)}
              />
            ) : null}
          </span>
        }
        description={
          detail
            ? [detail.summary.triggerLabel, detail.summary.targetSummary]
                .filter(Boolean)
                .join(' · ') || undefined
            : undefined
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
          key={trimmedWorkflowId}
          value={activeTab}
          onValueChange={(val) => setActiveTab(val === 'records' ? 'records' : 'pipeline')}
          className="space-y-6"
        >
          <TabsList variant="underline">
            <TabsTrigger value="pipeline" variant="underline">
              Pipeline
            </TabsTrigger>
            <TabsTrigger value="records" variant="underline">
              {`Records (${batchRecords.length})`}
            </TabsTrigger>
          </TabsList>

          <TabsContent value="pipeline" className="m-0 space-y-6 outline-none">
            <RecordPipelinePanel
              rawEvent={detail.rawEvent ?? null}
              workflowId={detail.summary.workflowId}
              workflowDetail={detail}
              deliveries={deliveries}
              showOpenBatchButton={false}
              showOpenDeliveryLink
              canReplay={canOperate}
              initialStep="workflow"
              onReplayDelivery={(dlv) =>
                setReplaySeed({
                  targetId: dlv.id,
                  targetType: ReplayTargetType.RECORD,
                  targetStage: ReplayStage.STAGE_3_SILVER_EGRESS,
                  correlationId: dlv.correlationId ?? detail.correlationId ?? null,
                  originalTraceId: null,
                })
              }
              onNavigate={onNavigate}
            />
          </TabsContent>

          <TabsContent value="records" className="m-0 space-y-6 outline-none">
            <FormSection title={`Batch Records (${batchRecords.length})`}>
              <DataTable
                variant="grid"
                maxHeight="none"
                ariaLabel="Workflow batch records"
                columns={batchRecordColumns}
                data={batchRecords}
                getRowId={(r) => `${r.entityKey}:${r.recordId}`}
                onRowClick={(r) =>
                  onNavigate({
                    to: '/explorer/$entityKey/$recordId',
                    entityKey: r.entityKey,
                    recordId: r.recordId,
                  })
                }
                emptyIcon={<Database aria-hidden="true" className="h-6 w-6" />}
                emptyTitle="No individual records linked to this workflow run"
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

      <ReplaySheet seed={replaySeed} onClose={() => setReplaySeed(null)} />
    </div>
  );
}
