import { type ApiProblem, err, ok, type Result } from '@integrena/ui/network';
import {
  type ActiveConnectionCard,
  type ConnectionDetail,
  type ConnectionEntityConfig,
  type ConnectionSpec,
  ConnectionStatus,
  type ConnectionTestResult,
  ConnectionTestStatus,
  type ConnectorCatalogItem,
  type CreateConnectionCommand,
  type SyncRun,
  type UpdateConnectionCommand,
} from '../../domain';
import { SEED_CONNECTIONS } from '../seed-fixtures';
import {
  createSeedConnections,
  createSeedEntities,
  createSeedRuns,
  SEED_CONNECTOR_CATALOG,
} from './connections-fixtures';
import type { InMemoryRepoContext } from './context';

export interface ConnectionsMemoryState {
  managedConnections: ConnectionSpec[];
  managedEntities: ConnectionEntityConfig[];
  managedRuns: SyncRun[];
}

export function createConnectionsMemoryState(): ConnectionsMemoryState {
  return {
    managedConnections: createSeedConnections(),
    managedEntities: createSeedEntities(),
    managedRuns: createSeedRuns(),
  };
}

export class InMemoryConnectionsStore {
  private readonly ctx: InMemoryRepoContext;
  private readonly state: ConnectionsMemoryState;

  constructor(ctx: InMemoryRepoContext, state: ConnectionsMemoryState) {
    this.ctx = ctx;
    this.state = state;
  }

  public async listConnectorCatalog(): Promise<Result<readonly ConnectorCatalogItem[], ApiProblem>> {
    const forced = this.ctx.consumeForcedError<readonly ConnectorCatalogItem[]>();
    if (forced) return forced;
    return ok(SEED_CONNECTOR_CATALOG);
  }

  public async listConnections(): Promise<Result<readonly ActiveConnectionCard[], ApiProblem>> {
    const forced = this.ctx.consumeForcedError<readonly ActiveConnectionCard[]>();
    if (forced) return forced;
    return ok(
      this.state.managedConnections.map((conn) => {
        const entities = this.state.managedEntities.filter((e) => e.connectionId === conn.id);
        return {
          connection: conn,
          entityCount: entities.length,
          enabledEntityCount: entities.filter((e) => e.isEnabled).length,
          totalRecordsSynced: entities.reduce((acc, e) => acc + e.totalRecordsSynced, 0),
          lastSyncedAtUtc: entities[0]?.lastSyncedAtUtc ?? null,
          health: SEED_CONNECTIONS.find((h) => h.connectionId === conn.id) ?? null,
        };
      }),
    );
  }

  public async getConnectionDetail(
    connectionId: string,
  ): Promise<Result<ConnectionDetail, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<ConnectionDetail>();
    if (forced) return forced;
    const conn = this.state.managedConnections.find((c) => c.id === connectionId);
    if (!conn) {
      return err({
        code: 'NOT_FOUND',
        status: 404,
        message: `Connection ${connectionId} not found`,
      });
    }
    const entities = this.state.managedEntities.filter((e) => e.connectionId === conn.id);
    const entityIds = new Set(entities.map((e) => e.id));
    return ok({
      connection: conn,
      entities,
      recentRuns: this.state.managedRuns.filter((r) => entityIds.has(r.connectionEntityId)),
      health: SEED_CONNECTIONS.find((h) => h.connectionId === conn.id) ?? null,
    });
  }

  public async createConnection(
    command: CreateConnectionCommand,
  ): Promise<Result<ConnectionSpec, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<ConnectionSpec>();
    if (forced) return forced;
    const created: ConnectionSpec = {
      id: `ig_con_test_${this.state.managedConnections.length + 1}`,
      slug: command.slug,
      name: command.name,
      category: command.category,
      vendor: command.vendor,
      protocol: command.protocol,
      endpointUrl: command.endpointUrl,
      authType: command.authType,
      secretRef: command.secretRef ?? null,
      mtlsCertPath: command.mtlsCertPath ?? null,
      status: ConnectionStatus.ACTIVE,
      publicConfigJson: command.publicConfigJson ?? {},
      lastTestedAtUtc: null,
      lastTestStatus: null,
      createdAtUtc: '2026-12-08T12:00:00Z',
      updatedAtUtc: '2026-12-08T12:00:00Z',
    };
    this.state.managedConnections.push(created);
    return ok(created);
  }

  public async updateConnection(
    command: UpdateConnectionCommand,
  ): Promise<Result<ConnectionSpec, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<ConnectionSpec>();
    if (forced) return forced;
    const idx = this.state.managedConnections.findIndex((c) => c.id === command.connectionId);
    const prev = idx >= 0 ? this.state.managedConnections[idx] : undefined;
    if (!prev) {
      return err({ code: 'NOT_FOUND', status: 404, message: 'Connection not found' });
    }
    const next: ConnectionSpec = {
      ...prev,
      name: command.name ?? prev.name,
      endpointUrl: command.endpointUrl ?? prev.endpointUrl,
      authType: command.authType ?? prev.authType,
      secretRef: command.secretRef !== undefined ? command.secretRef : prev.secretRef,
      mtlsCertPath: command.mtlsCertPath !== undefined ? command.mtlsCertPath : prev.mtlsCertPath,
      status: command.status ?? prev.status,
      updatedAtUtc: '2026-12-08T12:05:00Z',
    };
    this.state.managedConnections[idx] = next;
    return ok(next);
  }

  public async deleteConnection(connectionId: string): Promise<Result<void, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<void>();
    if (forced) return forced;
    this.state.managedConnections = this.state.managedConnections.filter(
      (c) => c.id !== connectionId,
    );
    this.state.managedEntities = this.state.managedEntities.filter(
      (e) => e.connectionId !== connectionId,
    );
    return ok(undefined);
  }

  public async testConnection(
    connectionId: string,
  ): Promise<Result<ConnectionTestResult, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<ConnectionTestResult>();
    if (forced) return forced;
    const idx = this.state.managedConnections.findIndex((c) => c.id === connectionId);
    const conn = idx >= 0 ? this.state.managedConnections[idx] : undefined;
    if (!conn) {
      return err({ code: 'NOT_FOUND', status: 404, message: 'Connection not found' });
    }
    const testedAtUtc = '2026-12-08T12:10:00Z';
    const updatedConn: ConnectionSpec = {
      ...conn,
      lastTestedAtUtc: testedAtUtc,
      lastTestStatus: ConnectionTestStatus.HEALTHY,
      updatedAtUtc: testedAtUtc,
    };
    this.state.managedConnections[idx] = updatedConn;
    return ok({
      connection: updatedConn,
      status: ConnectionTestStatus.HEALTHY,
      detail: `HTTP 200 OK (${conn.endpointUrl}/health)`,
      testedAtUtc,
    });
  }
}
