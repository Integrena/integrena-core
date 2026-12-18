import type { ApiProblem, HttpClientPort, Result } from '@integrena/ui/network';
import type { FrontendLoggerPort } from '@integrena/ui/observability';
import type {
  ConnectionEntityConfig,
  DataEntityRecordDetail,
  DataEntityRecordsPage,
  DiscoveredEntity,
  SaveConnectionEntityInput,
  StopEntitySyncResult,
  SyncRun,
  SyncStrategyValue,
} from '../../../domain';
import type { ListConnectionEntityRecordsParams } from '../../../ports';
import { parseAndMapResult } from '../parse-wire';
import {
  ConnectionEntitiesWireSchema,
  ConnectionEntityWireSchema,
  DiscoverEntitiesWireSchema,
  StopEntitySyncWireSchema,
  SyncRunsListWireSchema,
  SyncRunWireSchema,
} from '../schemas';
import { mapConnectionEntity, mapSyncRun } from './connections-mappers';
import {
  mapVoidResult,
  parseEntityRecordDetailResponse,
  parseEntityRecordsResponse,
} from './mappers';

export class ConnectionEntitiesHttpClient {
  private readonly http: HttpClientPort;
  private readonly logger?: FrontendLoggerPort;

  constructor(http: HttpClientPort, logger?: FrontendLoggerPort) {
    this.http = http;
    this.logger = logger;
  }

  public async discoverConnectionEntities(
    connectionId: string,
  ): Promise<Result<readonly DiscoveredEntity[], ApiProblem>> {
    const raw = await this.http.post<unknown>(
      `/api/v1/connections/${encodeURIComponent(connectionId)}/discover`,
      {},
    );
    return parseAndMapResult(
      raw,
      DiscoverEntitiesWireSchema,
      (w) =>
        w.items.map((item) => ({
          name: item.name,
          canonicalEntityType: item.canonical_entity_type,
          primaryKey: item.primary_key,
          description: item.description,
          fields: item.fields.map((f) => ({
            name: f.name,
            fieldType: f.field_type,
            nullable: f.nullable,
          })),
          alreadySelected: item.already_selected,
        })),
      'POST /api/v1/connections/{connection_id}/discover',
      this.logger,
    );
  }

  public async saveConnectionEntities(
    connectionId: string,
    entities: readonly SaveConnectionEntityInput[],
  ): Promise<Result<readonly ConnectionEntityConfig[], ApiProblem>> {
    const raw = await this.http.put<unknown>(
      `/api/v1/connections/${encodeURIComponent(connectionId)}/entities`,
      {
        entities: entities.map((e) => ({
          source_entity_name: e.sourceEntityName,
          canonical_entity_type: e.canonicalEntityType,
          is_enabled: e.isEnabled,
          sync_mode: e.syncMode,
          sync_strategy: e.syncStrategy,
          sync_from: e.syncFrom,
          sync_from_at_utc: e.syncFromAtUtc,
          schedule_interval: e.scheduleInterval ?? null,
          entity_schema: e.entitySchema ?? null,
        })),
      },
    );
    return parseAndMapResult(
      raw,
      ConnectionEntitiesWireSchema,
      (w) => w.items.map((e) => mapConnectionEntity(e)),
      'PUT /api/v1/connections/{connection_id}/entities',
      this.logger,
    );
  }

  public async triggerEntitySync(
    connectionId: string,
    entityId: string,
    syncStrategy?: SyncStrategyValue,
  ): Promise<Result<SyncRun, ApiProblem>> {
    const raw = await this.http.post<unknown>(
      `/api/v1/connections/${encodeURIComponent(connectionId)}/entities/${encodeURIComponent(entityId)}/sync`,
      syncStrategy ? { sync_strategy: syncStrategy } : {},
    );
    return parseAndMapResult(
      raw,
      SyncRunWireSchema,
      (w) => mapSyncRun(w),
      'POST /api/v1/connections/{connection_id}/entities/{entity_id}/sync',
      this.logger,
      202,
    );
  }

  public async stopEntitySync(
    connectionId: string,
    entityId: string,
    clearSchedule = true,
  ): Promise<Result<StopEntitySyncResult, ApiProblem>> {
    const raw = await this.http.post<unknown>(
      `/api/v1/connections/${encodeURIComponent(connectionId)}/entities/${encodeURIComponent(entityId)}/stop`,
      { clear_schedule: clearSchedule },
    );
    return parseAndMapResult(
      raw,
      StopEntitySyncWireSchema,
      (w) => ({
        entity: mapConnectionEntity(w.entity),
        canceledRunIds: w.canceled_run_ids,
        scheduleCleared: w.schedule_cleared,
      }),
      'POST /api/v1/connections/{connection_id}/entities/{entity_id}/stop',
      this.logger,
    );
  }

  public async removeConnectionEntity(
    connectionId: string,
    entityId: string,
  ): Promise<Result<void, ApiProblem>> {
    const raw = await this.http.delete<unknown>(
      `/api/v1/connections/${encodeURIComponent(connectionId)}/entities/${encodeURIComponent(entityId)}`,
    );
    return mapVoidResult(raw);
  }

  public async resetEntityCheckpoint(
    connectionId: string,
    entityId: string,
    reason: string,
  ): Promise<Result<ConnectionEntityConfig, ApiProblem>> {
    const raw = await this.http.post<unknown>(
      `/api/v1/connections/${encodeURIComponent(connectionId)}/entities/${encodeURIComponent(entityId)}/reset-checkpoint`,
      { reason },
    );
    return parseAndMapResult(
      raw,
      ConnectionEntityWireSchema,
      (w) => mapConnectionEntity(w),
      'POST /api/v1/connections/{connection_id}/entities/{entity_id}/reset-checkpoint',
      this.logger,
    );
  }

  public async listConnectionRuns(
    connectionId: string,
    signal?: AbortSignal,
  ): Promise<Result<readonly SyncRun[], ApiProblem>> {
    const raw = await this.http.get<unknown>(
      `/api/v1/connections/${encodeURIComponent(connectionId)}/runs`,
      { signal },
    );
    return parseAndMapResult(
      raw,
      SyncRunsListWireSchema,
      (w) => w.items.map((r) => mapSyncRun(r)),
      'GET /api/v1/connections/{connection_id}/runs',
      this.logger,
    );
  }

  public async listEntityRuns(
    connectionId: string,
    entityId: string,
    signal?: AbortSignal,
  ): Promise<Result<readonly SyncRun[], ApiProblem>> {
    const raw = await this.http.get<unknown>(
      `/api/v1/connections/${encodeURIComponent(connectionId)}/entities/${encodeURIComponent(entityId)}/runs`,
      { signal },
    );
    return parseAndMapResult(
      raw,
      SyncRunsListWireSchema,
      (w) => w.items.map((r) => mapSyncRun(r)),
      'GET /api/v1/connections/{connection_id}/entities/{entity_id}/runs',
      this.logger,
    );
  }

  public async listConnectionEntityRecords(
    params: ListConnectionEntityRecordsParams,
    signal?: AbortSignal,
  ): Promise<Result<DataEntityRecordsPage, ApiProblem>> {
    const raw = await this.http.get<unknown>(
      `/api/v1/connections/${encodeURIComponent(params.connectionId)}/entities/${encodeURIComponent(params.entityId)}/records`,
      {
        signal,
        params: {
          q: params.query,
          status: params.status,
          batch_id: params.batchId,
          obis_code: params.obisCode,
          limit: params.limit,
          offset: params.offset,
        },
      },
    );
    return parseEntityRecordsResponse(
      raw,
      'GET /api/v1/connections/{connection_id}/entities/{entity_id}/records',
      this.logger,
    );
  }

  public async getConnectionEntityRecordDetail(
    connectionId: string,
    entityId: string,
    recordId: string,
    signal?: AbortSignal,
  ): Promise<Result<DataEntityRecordDetail, ApiProblem>> {
    const raw = await this.http.get<unknown>(
      `/api/v1/connections/${encodeURIComponent(connectionId)}/entities/${encodeURIComponent(entityId)}/records/${encodeURIComponent(recordId)}`,
      { signal },
    );
    return parseEntityRecordDetailResponse(
      raw,
      'GET /api/v1/connections/{connection_id}/entities/{entity_id}/records/{record_id}',
      this.logger,
    );
  }
}
