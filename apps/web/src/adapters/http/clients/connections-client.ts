import type { ApiProblem, HttpClientPort, Result } from '@integrena/ui/network';
import type { FrontendLoggerPort } from '@integrena/ui/observability';
import type {
  ActiveConnectionCard,
  ConnectionDetail,
  ConnectionSpec,
  ConnectionTestResult,
  ConnectorCatalogItem,
  CreateConnectionCommand,
  UpdateConnectionCommand,
} from '../../../domain';
import { parseAndMapResult } from '../parse-wire';
import {
  ConnectionDetailWireSchema,
  ConnectionListWireSchema,
  ConnectionSpecWireSchema,
  ConnectionTestWireSchema,
  ConnectorCatalogWireSchema,
} from '../schemas';
import {
  mapConnectionEntity,
  mapConnectionHealth,
  mapConnectionSpec,
  mapSyncRun,
} from './connections-mappers';
import { mapVoidResult } from './mappers';

export class ConnectionsHttpClient {
  private readonly http: HttpClientPort;
  private readonly logger?: FrontendLoggerPort;

  constructor(http: HttpClientPort, logger?: FrontendLoggerPort) {
    this.http = http;
    this.logger = logger;
  }

  public async listConnectorCatalog(
    signal?: AbortSignal,
  ): Promise<Result<readonly ConnectorCatalogItem[], ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/connections/catalog', { signal });
    return parseAndMapResult(
      raw,
      ConnectorCatalogWireSchema,
      (w) =>
        w.items.map((item) => ({
          vendor: item.vendor,
          name: item.name,
          category: item.category,
          protocol: item.protocol,
          description: item.description,
          defaultAuthType: item.default_auth_type,
          supportsDiscovery: item.supports_discovery,
          supportsWebhooks: item.supports_webhooks,
          sampleEndpointUrl: item.sample_endpoint_url,
        })),
      'GET /api/v1/connections/catalog',
      this.logger,
    );
  }

  public async listConnections(
    signal?: AbortSignal,
  ): Promise<Result<readonly ActiveConnectionCard[], ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/connections', { signal });
    return parseAndMapResult(
      raw,
      ConnectionListWireSchema,
      (w) =>
        w.items.map((item) => ({
          connection: mapConnectionSpec(item.connection),
          entityCount: item.entity_count,
          enabledEntityCount: item.enabled_entity_count,
          totalRecordsSynced: item.total_records_synced,
          lastSyncedAtUtc: item.last_synced_at_utc,
          health: item.health ? mapConnectionHealth(item.health) : null,
        })),
      'GET /api/v1/connections',
      this.logger,
    );
  }

  public async getConnectionDetail(
    connectionId: string,
    signal?: AbortSignal,
  ): Promise<Result<ConnectionDetail, ApiProblem>> {
    const raw = await this.http.get<unknown>(
      `/api/v1/connections/${encodeURIComponent(connectionId)}`,
      { signal },
    );
    return parseAndMapResult(
      raw,
      ConnectionDetailWireSchema,
      (w) => ({
        connection: mapConnectionSpec(w.connection),
        entities: w.entities.map((e) => mapConnectionEntity(e)),
        recentRuns: w.recent_runs.map((r) => mapSyncRun(r)),
        health: w.health ? mapConnectionHealth(w.health) : null,
      }),
      'GET /api/v1/connections/{connection_id}',
      this.logger,
    );
  }

  public async createConnection(
    command: CreateConnectionCommand,
  ): Promise<Result<ConnectionSpec, ApiProblem>> {
    const raw = await this.http.post<unknown>('/api/v1/connections', {
      slug: command.slug,
      name: command.name,
      category: command.category,
      vendor: command.vendor,
      protocol: command.protocol,
      endpoint_url: command.endpointUrl,
      auth_type: command.authType,
      secret_ref: command.secretRef ?? null,
      mtls_cert_path: command.mtlsCertPath ?? null,
      public_config_json: command.publicConfigJson ?? {},
    });
    return parseAndMapResult(
      raw,
      ConnectionSpecWireSchema,
      (w) => mapConnectionSpec(w),
      'POST /api/v1/connections',
      this.logger,
      201,
    );
  }

  public async updateConnection(
    command: UpdateConnectionCommand,
  ): Promise<Result<ConnectionSpec, ApiProblem>> {
    const raw = await this.http.patch<unknown>(
      `/api/v1/connections/${encodeURIComponent(command.connectionId)}`,
      {
        name: command.name,
        endpoint_url: command.endpointUrl,
        auth_type: command.authType,
        secret_ref: command.secretRef,
        mtls_cert_path: command.mtlsCertPath,
        status: command.status,
        public_config_json: command.publicConfigJson,
      },
    );
    return parseAndMapResult(
      raw,
      ConnectionSpecWireSchema,
      (w) => mapConnectionSpec(w),
      'PATCH /api/v1/connections/{connection_id}',
      this.logger,
    );
  }

  public async deleteConnection(connectionId: string): Promise<Result<void, ApiProblem>> {
    const raw = await this.http.delete<unknown>(
      `/api/v1/connections/${encodeURIComponent(connectionId)}`,
    );
    return mapVoidResult(raw);
  }

  public async testConnection(
    connectionId: string,
  ): Promise<Result<ConnectionTestResult, ApiProblem>> {
    const raw = await this.http.post<unknown>(
      `/api/v1/connections/${encodeURIComponent(connectionId)}/test`,
      {},
    );
    return parseAndMapResult(
      raw,
      ConnectionTestWireSchema,
      (w) => ({
        connection: mapConnectionSpec(w.connection),
        status: w.status,
        detail: w.detail,
        testedAtUtc: w.tested_at_utc,
      }),
      'POST /api/v1/connections/{connection_id}/test',
      this.logger,
    );
  }
}
