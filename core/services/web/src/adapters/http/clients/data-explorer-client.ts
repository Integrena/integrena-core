import type { ApiProblem, HttpClientPort, Result } from '@integrena/ui/network';
import type { FrontendLoggerPort } from '@integrena/ui/observability';
import type {
  DataEntityCatalogItem,
  DataEntityRecordDetail,
  DataEntityRecordsPage,
  OrphanQualityReport,
} from '../../../domain';
import type { ListEntityRecordsParams } from '../../../ports';
import { parseAndMapResult } from '../parse-wire';
import { DataEntitiesCatalogWireSchema, OrphanQualityWireSchema } from '../schemas';
import {
  mapColumnSchema,
  parseEntityRecordDetailResponse,
  parseEntityRecordsResponse,
} from './mappers';

export class DataExplorerHttpClient {
  private readonly http: HttpClientPort;
  private readonly logger?: FrontendLoggerPort;

  constructor(http: HttpClientPort, logger?: FrontendLoggerPort) {
    this.http = http;
    this.logger = logger;
  }

  public async listDataEntities(
    signal?: AbortSignal,
  ): Promise<Result<readonly DataEntityCatalogItem[], ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/data/entities', { signal });
    return parseAndMapResult(
      raw,
      DataEntitiesCatalogWireSchema,
      (w) =>
        w.entities.map((e) => ({
          entityKey: e.entity_key,
          label: e.label,
          canonicalEntityType: e.canonical_entity_type,
          primaryKey: e.primary_key,
          storageTier: e.storage_tier,
          piiProtected: e.pii_protected,
          totalCount: e.total_count,
          columns: e.columns.map((c) => mapColumnSchema(c)),
        })),
      'GET /api/v1/data/entities',
      this.logger,
    );
  }

  public async listDataEntityRecords(
    params: ListEntityRecordsParams,
    signal?: AbortSignal,
  ): Promise<Result<DataEntityRecordsPage, ApiProblem>> {
    const raw = await this.http.get<unknown>(
      `/api/v1/data/entities/${encodeURIComponent(params.entityKey)}/records`,
      {
        signal,
        params: {
          q: params.query,
          connection_id: params.connectionId,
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
      'GET /api/v1/data/entities/{entity_key}/records',
      this.logger,
    );
  }

  public async getDataEntityRecordDetail(
    entityKey: string,
    recordId: string,
    signal?: AbortSignal,
  ): Promise<Result<DataEntityRecordDetail, ApiProblem>> {
    const raw = await this.http.get<unknown>(
      `/api/v1/data/entities/${encodeURIComponent(entityKey)}/records/${encodeURIComponent(recordId)}`,
      { signal },
    );
    return parseEntityRecordDetailResponse(
      raw,
      'GET /api/v1/data/entities/{entity_key}/records/{record_id}',
      this.logger,
    );
  }

  public async getOrphanQualityReport(
    signal?: AbortSignal,
  ): Promise<Result<OrphanQualityReport, ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/data/quality/orphans', { signal });
    return parseAndMapResult(
      raw,
      OrphanQualityWireSchema,
      (w) => ({
        totalOrphanCount: w.total_orphan_count,
        checks: w.checks.map((c) => ({
          checkKey: c.check_key,
          label: c.label,
          sourceEntityKey: c.source_entity_key,
          targetEntityKey: c.target_entity_key,
          orphanCount: c.orphan_count,
          sampleKeys: c.sample_keys,
        })),
      }),
      'GET /api/v1/data/quality/orphans',
      this.logger,
    );
  }
}
