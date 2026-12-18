import { type ApiProblem, err, ok, type Result } from '@integrena/ui/network';
import {
  canonicalEntityTypeToDataKey,
  CanonicalSyncEntityType,
  type ConnectionEntityConfig,
  type DataEntityRecordDetail,
  type DataEntityRecordsPage,
  type DiscoveredEntity,
  type SaveConnectionEntityInput,
  type StopEntitySyncResult,
  SyncFromWindow,
  SyncMode,
  type SyncRun,
  SyncRunStatus,
  SyncStrategy,
  type SyncStrategyValue,
  SyncTriggerType,
} from '../../domain';
import type { ListConnectionEntityRecordsParams } from '../../ports';
import type { ConnectionsMemoryState } from './connections-store';
import type { InMemoryRepoContext } from './context';
import type { InMemoryDataExplorerStore } from './data-explorer-store';

export class InMemoryConnectionEntitiesStore {
  private readonly ctx: InMemoryRepoContext;
  private readonly state: ConnectionsMemoryState;
  private readonly dataExplorer: InMemoryDataExplorerStore;

  constructor(
    ctx: InMemoryRepoContext,
    state: ConnectionsMemoryState,
    dataExplorer: InMemoryDataExplorerStore,
  ) {
    this.ctx = ctx;
    this.state = state;
    this.dataExplorer = dataExplorer;
  }

  public async discoverConnectionEntities(
    connectionId: string,
  ): Promise<Result<readonly DiscoveredEntity[], ApiProblem>> {
    const forced = this.ctx.consumeForcedError<readonly DiscoveredEntity[]>();
    if (forced) return forced;
    const existing = new Set(
      this.state.managedEntities
        .filter((e) => e.connectionId === connectionId)
        .map((e) => e.sourceEntityName.toLowerCase()),
    );
    return ok([
      {
        name: 'MeterAssets',
        canonicalEntityType: CanonicalSyncEntityType.METER_ASSET,
        primaryKey: 'meter_serial',
        description: 'Smart meter fleet registry.',
        fields: [{ name: 'meter_serial', fieldType: 'string', nullable: false }],
        alreadySelected: existing.has('meterassets'),
      },
      {
        name: 'ServiceOrders',
        canonicalEntityType: CanonicalSyncEntityType.SERVICE_ORDER,
        primaryKey: 'external_order_id',
        description: 'CIS connect/disconnect service orders.',
        fields: [{ name: 'external_order_id', fieldType: 'string', nullable: false }],
        alreadySelected: existing.has('serviceorders'),
      },
      {
        name: 'WorkOrders',
        canonicalEntityType: CanonicalSyncEntityType.WORK_ORDER,
        primaryKey: 'external_work_order_id',
        description: 'Field crew work orders.',
        fields: [{ name: 'external_work_order_id', fieldType: 'string', nullable: false }],
        alreadySelected: existing.has('workorders'),
      },
      {
        name: 'LegacyCustomRates',
        canonicalEntityType: null,
        primaryKey: 'rate_code',
        description: 'Unmapped vendor rate schedule table.',
        fields: [{ name: 'rate_code', fieldType: 'string', nullable: false }],
        alreadySelected: false,
      },
    ]);
  }

  public async saveConnectionEntities(
    connectionId: string,
    entities: readonly SaveConnectionEntityInput[],
  ): Promise<Result<readonly ConnectionEntityConfig[], ApiProblem>> {
    const forced = this.ctx.consumeForcedError<readonly ConnectionEntityConfig[]>();
    if (forced) return forced;
    for (const item of entities) {
      const idx = this.state.managedEntities.findIndex(
        (e) =>
          e.connectionId === connectionId &&
          e.sourceEntityName.toLowerCase() === item.sourceEntityName.toLowerCase(),
      );
      if (idx >= 0) {
        const prev = this.state.managedEntities[idx];
        if (prev) {
          this.state.managedEntities[idx] = {
            ...prev,
            canonicalEntityType: item.canonicalEntityType,
            isEnabled: item.isEnabled,
            syncMode: item.syncMode,
            syncStrategy: item.syncStrategy ?? prev.syncStrategy,
            syncFrom: item.syncFrom ?? prev.syncFrom,
            syncFromAtUtc:
              item.syncFromAtUtc !== undefined ? item.syncFromAtUtc : prev.syncFromAtUtc,
            scheduleInterval: item.scheduleInterval ?? null,
            temporalScheduleId:
              item.isEnabled && item.syncMode === SyncMode.SCHEDULED
                ? `sync-sched-${connectionId}-${prev.id}`
                : null,
            entitySchema: item.entitySchema ?? prev.entitySchema,
          };
        }
      } else {
        const id = `ig_ent_test_${this.state.managedEntities.length + 1}`;
        this.state.managedEntities.push({
          id,
          connectionId,
          sourceEntityName: item.sourceEntityName,
          canonicalEntityType: item.canonicalEntityType,
          isEnabled: item.isEnabled,
          syncMode: item.syncMode,
          syncStrategy: item.syncStrategy ?? SyncStrategy.INCREMENTAL,
          syncFrom: item.syncFrom ?? SyncFromWindow.ALL,
          syncFromAtUtc: item.syncFromAtUtc ?? null,
          scheduleInterval: item.scheduleInterval ?? null,
          temporalScheduleId:
            item.isEnabled && item.syncMode === SyncMode.SCHEDULED
              ? `sync-sched-${connectionId}-${id}`
              : null,
          entitySchema: item.entitySchema ?? {},
          checkpointCursor: null,
          totalRecordsSynced: 0,
          lastSyncedAtUtc: null,
          updatedAtUtc: '2026-12-08T12:12:00Z',
        });
      }
    }
    return ok(this.state.managedEntities.filter((e) => e.connectionId === connectionId));
  }

  public async triggerEntitySync(
    connectionId: string,
    entityId: string,
    syncStrategy?: SyncStrategyValue,
  ): Promise<Result<SyncRun, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<SyncRun>();
    if (forced) return forced;
    const entity = this.state.managedEntities.find(
      (e) => e.connectionId === connectionId && e.id === entityId,
    );
    const run: SyncRun = {
      id: `ig_run_test_${this.state.managedRuns.length + 1}`,
      connectionEntityId: entityId,
      triggerType: SyncTriggerType.MANUAL,
      syncStrategy: syncStrategy ?? entity?.syncStrategy ?? SyncStrategy.INCREMENTAL,
      status: SyncRunStatus.QUEUED,
      temporalWorkflowId: `sync:${connectionId}:${entityId}:test`,
      correlationId: `sync:${connectionId}:run${this.state.managedRuns.length + 1}`,
      recordsFetched: 0,
      recordsSynced: 0,
      recordsFailed: 0,
      errorDetail: null,
      startedAtUtc: '2026-12-08T12:15:00Z',
      completedAtUtc: null,
    };
    this.state.managedRuns.unshift(run);
    return ok(run);
  }

  public async stopEntitySync(
    connectionId: string,
    entityId: string,
    clearSchedule = true,
  ): Promise<Result<StopEntitySyncResult, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<StopEntitySyncResult>();
    if (forced) return forced;
    const idx = this.state.managedEntities.findIndex(
      (e) => e.connectionId === connectionId && e.id === entityId,
    );
    const existing = idx >= 0 ? this.state.managedEntities[idx] : undefined;
    if (!existing) {
      return err({ code: 'NOT_FOUND', status: 404, message: 'Entity not found' });
    }
    const canceledRunIds: string[] = [];
    this.state.managedRuns = this.state.managedRuns.map((run) => {
      if (
        run.connectionEntityId === entityId &&
        (run.status === SyncRunStatus.QUEUED || run.status === SyncRunStatus.RUNNING)
      ) {
        canceledRunIds.push(run.id);
        return {
          ...run,
          status: SyncRunStatus.CANCELED,
          completedAtUtc: '2026-12-08T12:16:00Z',
        };
      }
      return run;
    });
    const scheduleCleared =
      clearSchedule &&
      (existing.syncMode === SyncMode.SCHEDULED || existing.temporalScheduleId !== null);
    const updated: ConnectionEntityConfig = scheduleCleared
      ? {
          ...existing,
          syncMode: SyncMode.MANUAL,
          scheduleInterval: null,
          temporalScheduleId: null,
          updatedAtUtc: '2026-12-08T12:16:00Z',
        }
      : existing;
    this.state.managedEntities[idx] = updated;
    return ok({ entity: updated, canceledRunIds, scheduleCleared });
  }

  public async removeConnectionEntity(
    connectionId: string,
    entityId: string,
  ): Promise<Result<void, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<void>();
    if (forced) return forced;
    this.state.managedEntities = this.state.managedEntities.filter(
      (e) => !(e.connectionId === connectionId && e.id === entityId),
    );
    return ok(undefined);
  }

  public async listEntityRuns(
    _connectionId: string,
    entityId: string,
  ): Promise<Result<readonly SyncRun[], ApiProblem>> {
    const forced = this.ctx.consumeForcedError<readonly SyncRun[]>();
    if (forced) return forced;
    return ok(this.state.managedRuns.filter((r) => r.connectionEntityId === entityId));
  }

  private resolveConnectionEntityKey(
    connectionId: string,
    entityId: string,
  ): Result<string, ApiProblem> {
    const conn = this.state.managedConnections.find((c) => c.id === connectionId);
    if (!conn) {
      return err({
        code: 'NOT_FOUND',
        status: 404,
        message: `Connection '${connectionId}' not found`,
      });
    }
    const entity = this.state.managedEntities.find(
      (e) => e.connectionId === connectionId && e.id === entityId,
    );
    if (!entity) {
      return err({
        code: 'NOT_FOUND',
        status: 404,
        message: `Entity '${entityId}' not found on connection '${connectionId}'`,
      });
    }
    const entityKey = canonicalEntityTypeToDataKey(entity.canonicalEntityType);
    if (!entityKey) {
      return err({
        code: 'VALIDATION_ERROR',
        status: 400,
        message: `Unsupported canonical entity type '${entity.canonicalEntityType}'.`,
      });
    }
    return ok(entityKey);
  }

  public async listConnectionEntityRecords(
    params: ListConnectionEntityRecordsParams,
  ): Promise<Result<DataEntityRecordsPage, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<DataEntityRecordsPage>();
    if (forced) return forced;
    const keyRes = this.resolveConnectionEntityKey(params.connectionId, params.entityId);
    if (!keyRes.ok) return keyRes;
    return this.dataExplorer.listDataEntityRecords({
      entityKey: keyRes.value,
      connectionId: params.connectionId,
      query: params.query,
      status: params.status,
      batchId: params.batchId,
      obisCode: params.obisCode,
      limit: params.limit,
      offset: params.offset,
    });
  }

  public async getConnectionEntityRecordDetail(
    connectionId: string,
    entityId: string,
    recordId: string,
  ): Promise<Result<DataEntityRecordDetail, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<DataEntityRecordDetail>();
    if (forced) return forced;
    const keyRes = this.resolveConnectionEntityKey(connectionId, entityId);
    if (!keyRes.ok) return keyRes;
    return ok(this.dataExplorer.buildRecordDetailFixture(keyRes.value, recordId));
  }

  public async resetEntityCheckpoint(
    connectionId: string,
    entityId: string,
  ): Promise<Result<ConnectionEntityConfig, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<ConnectionEntityConfig>();
    if (forced) return forced;
    const idx = this.state.managedEntities.findIndex(
      (e) => e.connectionId === connectionId && e.id === entityId,
    );
    const prev = idx >= 0 ? this.state.managedEntities[idx] : undefined;
    if (!prev) {
      return err({ code: 'NOT_FOUND', status: 404, message: 'Entity not found' });
    }
    const next: ConnectionEntityConfig = { ...prev, checkpointCursor: null };
    this.state.managedEntities[idx] = next;
    return ok(next);
  }

  public async listConnectionRuns(
    connectionId: string,
  ): Promise<Result<readonly SyncRun[], ApiProblem>> {
    const forced = this.ctx.consumeForcedError<readonly SyncRun[]>();
    if (forced) return forced;
    const entityIds = new Set(
      this.state.managedEntities.filter((e) => e.connectionId === connectionId).map((e) => e.id),
    );
    return ok(this.state.managedRuns.filter((r) => entityIds.has(r.connectionEntityId)));
  }
}
