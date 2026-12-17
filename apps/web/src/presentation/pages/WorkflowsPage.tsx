import { Button, PageHeader, Tabs, TabsContent, TabsList, TabsTrigger } from '@integrena/ui';
import { useIsFetching, useQueryClient } from '@tanstack/react-query';
import { CalendarClock, Layers, RefreshCw, ShieldCheck, Workflow } from 'lucide-react';
import React, { useState } from 'react';
import { opsQueryKeys, useOperatorSession, useWorkflowCatalog } from '../../application';
import { canExecuteReplay, canOperateCockpit } from '../../domain';
import { PoliciesRegistryTab } from '../components/workflows/PoliciesRegistryTab';
import type { CockpitNavigateFn } from '../shared';
import { WorkflowCatalogTab } from './workflows/WorkflowCatalogTab';
import { WorkflowRunsTab } from './workflows/WorkflowRunsTab';
import { WorkflowSchedulesTab } from './workflows/WorkflowSchedulesTab';

export interface WorkflowsPageProps {
  readonly onNavigate: CockpitNavigateFn;
}

export function WorkflowsPage({ onNavigate }: WorkflowsPageProps): React.JSX.Element {
  const queryClient = useQueryClient();
  const { capabilities, orgUnitId, subject } = useOperatorSession();
  const canOperate = canOperateCockpit(capabilities);
  const canAdmin = canExecuteReplay(capabilities);

  const [mainTab, setMainTab] = useState<'runs' | 'catalog' | 'schedules' | 'policies'>('runs');
  const [autoRefresh, setAutoRefresh] = useState<boolean>(false);
  const [selectedWorkflowJump, setSelectedWorkflowJump] = useState<{
    readonly workflowType: string;
    readonly nonce: number;
  } | null>(null);

  const catalogQuery = useWorkflowCatalog();
  const catalogItems = catalogQuery.data ?? [];
  const isFetchingWorkflows =
    useIsFetching({ queryKey: opsQueryKeys.workflowsPrefix(orgUnitId, subject) }) > 0;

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
                aria-hidden="true"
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
              disabled={isFetchingWorkflows}
              className="h-8 gap-1.5 text-xs"
              onClick={() => {
                void queryClient.invalidateQueries({
                  queryKey: opsQueryKeys.workflowsPrefix(orgUnitId, subject),
                });
                void queryClient.invalidateQueries({
                  queryKey: opsQueryKeys.policiesPrefix(orgUnitId, subject),
                });
              }}
            >
              <RefreshCw
                aria-hidden="true"
                className={`h-3.5 w-3.5 ${isFetchingWorkflows ? 'animate-spin' : ''}`}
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
            <span>Schedules</span>
          </TabsTrigger>
          <TabsTrigger value="policies" variant="underline" className="gap-1.5">
            <ShieldCheck aria-hidden="true" className="h-4 w-4" />
            <span>Policies</span>
          </TabsTrigger>
        </TabsList>

        <TabsContent value="runs" className="mt-0">
          <WorkflowRunsTab
            catalogItems={catalogItems}
            autoRefresh={autoRefresh}
            selectedWorkflowJump={selectedWorkflowJump}
            onNavigate={onNavigate}
          />
        </TabsContent>

        <TabsContent value="catalog" className="mt-0">
          <WorkflowCatalogTab
            items={catalogItems}
            isLoading={catalogQuery.isLoading}
            problem={catalogQuery.problem}
            onRetry={() => void catalogQuery.refetch()}
            onSelectWorkflowType={(workflowType) => {
              setSelectedWorkflowJump((prev) => ({ workflowType, nonce: (prev?.nonce ?? 0) + 1 }));
              setMainTab('runs');
            }}
          />
        </TabsContent>

        <TabsContent value="schedules" className="mt-0">
          <WorkflowSchedulesTab canOperate={canOperate} />
        </TabsContent>

        <TabsContent value="policies" className="mt-0 space-y-4">
          <PoliciesRegistryTab canOperate={canOperate} canAdmin={canAdmin} />
        </TabsContent>
      </Tabs>
    </div>
  );
}
