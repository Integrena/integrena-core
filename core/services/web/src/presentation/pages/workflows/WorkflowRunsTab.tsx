import {
  Button,
  DataTable,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@integrena/ui';
import { Workflow } from 'lucide-react';
import React, { useEffect, useId, useMemo, useState } from 'react';
import { useDebouncedValue, useOperatorSession, useWorkflows } from '../../../application';
import { type WorkflowCatalogItem, WorkflowExecutionStatus } from '../../../domain';
import { ApiProblemBanner, type CockpitNavigateFn, CursorPaginationBar } from '../../shared';
import {
  ALL_WORKFLOW_FILTER,
  CATEGORY_FILTER_OPTIONS,
  parseWorkflowCategoryFilter,
  parseWorkflowStatusFilter,
} from './workflow-helpers';
import { buildWorkflowRunColumns } from './workflow-run-columns';

export interface WorkflowRunsTabProps {
  readonly catalogItems: readonly WorkflowCatalogItem[];
  readonly autoRefresh: boolean;
  readonly selectedWorkflowJump: { readonly workflowType: string; readonly nonce: number } | null;
  readonly onNavigate: CockpitNavigateFn;
}

export function WorkflowRunsTab({
  catalogItems,
  autoRefresh,
  selectedWorkflowJump,
  onNavigate,
}: WorkflowRunsTabProps): React.JSX.Element {
  const { orgUnitId, subject } = useOperatorSession();
  const statusSelectId = useId();
  const queueSelectId = useId();
  const workflowSelectId = useId();

  const [categoryFilter, setCategoryFilter] = useState<string>(ALL_WORKFLOW_FILTER);
  const [statusFilter, setStatusFilter] = useState<string>(ALL_WORKFLOW_FILTER);
  const [queueFilter, setQueueFilter] = useState<string>(ALL_WORKFLOW_FILTER);
  const [workflowTypeFilter, setWorkflowTypeFilter] = useState<string>(ALL_WORKFLOW_FILTER);
  const [searchPrefix, setSearchPrefix] = useState<string>('');

  useEffect(() => {
    if (!selectedWorkflowJump) return;
    setCategoryFilter(ALL_WORKFLOW_FILTER);
    setWorkflowTypeFilter(selectedWorkflowJump.workflowType);
  }, [selectedWorkflowJump]);

  const debouncedPrefix = useDebouncedValue(searchPrefix.trim(), 300);
  const runScopeKey = `${orgUnitId}::${subject}::${categoryFilter}::${statusFilter}::${queueFilter}::${workflowTypeFilter}::${debouncedPrefix}`;
  const [runPagination, setRunPagination] = useState<{
    readonly scopeKey: string;
    readonly stack: readonly (string | undefined)[];
  }>({ scopeKey: runScopeKey, stack: [undefined] });
  const runTokenStack =
    runPagination.scopeKey === runScopeKey ? runPagination.stack : [undefined];

  const workflowsQuery = useWorkflows(
    {
      status: parseWorkflowStatusFilter(statusFilter),
      category: parseWorkflowCategoryFilter(categoryFilter),
      taskQueue: queueFilter === ALL_WORKFLOW_FILTER ? undefined : queueFilter,
      workflowType: workflowTypeFilter === ALL_WORKFLOW_FILTER ? undefined : workflowTypeFilter,
      workflowIdPrefix: debouncedPrefix || undefined,
      pageSize: 25,
      nextPageToken: runTokenStack[runTokenStack.length - 1],
    },
    { autoRefresh },
  );

  const runs = workflowsQuery.data?.items ?? [];
  const nextRunToken = workflowsQuery.data?.nextPageToken ?? null;

  const filteredCatalogItems = useMemo(() => {
    const activeCat = parseWorkflowCategoryFilter(categoryFilter);
    if (!activeCat) return catalogItems;
    return catalogItems.filter((item) => item.category === activeCat);
  }, [catalogItems, categoryFilter]);

  const hasRunFilters =
    categoryFilter !== ALL_WORKFLOW_FILTER ||
    statusFilter !== ALL_WORKFLOW_FILTER ||
    queueFilter !== ALL_WORKFLOW_FILTER ||
    workflowTypeFilter !== ALL_WORKFLOW_FILTER ||
    searchPrefix.trim().length > 0;

  const runColumns = useMemo(() => buildWorkflowRunColumns(), []);

  const clearRunFilters = (): void => {
    setCategoryFilter(ALL_WORKFLOW_FILTER);
    setStatusFilter(ALL_WORKFLOW_FILTER);
    setQueueFilter(ALL_WORKFLOW_FILTER);
    setWorkflowTypeFilter(ALL_WORKFLOW_FILTER);
    setSearchPrefix('');
  };

  return (
    <div className="space-y-4">
      <ApiProblemBanner
        problem={workflowsQuery.problem}
        onRetry={() => void workflowsQuery.refetch()}
      />

      <div
        className="flex flex-wrap items-center gap-1.5"
        role="group"
        aria-label="Filter by workflow category"
      >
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
                if (opt.value !== ALL_WORKFLOW_FILTER) {
                  const nextCat = parseWorkflowCategoryFilter(opt.value);
                  const matchesCurrent = catalogItems.some(
                    (item) =>
                      item.workflowType === workflowTypeFilter && item.category === nextCat,
                  );
                  if (!matchesCurrent) setWorkflowTypeFilter(ALL_WORKFLOW_FILTER);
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
          onNavigate({ to: '/workflows/$workflowId', workflowId: run.workflowId })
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
                <SelectItem value={ALL_WORKFLOW_FILTER}>All Workflows</SelectItem>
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
                <SelectItem value={ALL_WORKFLOW_FILTER}>All Statuses</SelectItem>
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
                <SelectItem value={ALL_WORKFLOW_FILTER}>All Queues</SelectItem>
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

      {runTokenStack.length > 1 || Boolean(nextRunToken) ? (
        <CursorPaginationBar
          itemCount={runs.length}
          pageNumber={runTokenStack.length}
          itemNoun="runs"
          hasPrevious={runTokenStack.length > 1}
          hasNext={Boolean(nextRunToken)}
          isFetching={workflowsQuery.isFetching}
          onPrevious={() =>
            setRunPagination({ scopeKey: runScopeKey, stack: runTokenStack.slice(0, -1) })
          }
          onNext={() => {
            if (nextRunToken) {
              setRunPagination({ scopeKey: runScopeKey, stack: [...runTokenStack, nextRunToken] });
            }
          }}
        />
      ) : null}
    </div>
  );
}
