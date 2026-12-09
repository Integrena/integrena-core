import type { ApiProblem, Result } from '@integrena/ui/network';
import type {
  ActiveConnectionCard,
  AuditLogItem,
  BatchManifest,
  BatchStatusValue,
  ConnectionDetail,
  ConnectionEntityConfig,
  ConnectionHealthItem,
  ConnectionSpec,
  ConnectionTestResult,
  ConnectorCatalogItem,
  CreateConnectionCommand,
  DeliveryLedgerItem,
  DeliveryReplayResult,
  DeliveryStatusValue,
  DiscoveredEntity,
  ExplorerEntityTypeValue,
  ExplorerRecordsPage,
  ExtractionJob,
  ExtractionJobDetail,
  ExtractionJobStatusValue,
  HealthOverview,
  LineageSearchResult,
  OpsPage,
  OutageItem,
  OutageStatusValue,
  PipelineSummary,
  QuarantinePage,
  RawSnippet,
  RecordDetail,
  ReplayExecuteCommand,
  ReplayExecuteResult,
  ReplayPreviewRequest,
  ReplayPreviewResult,
  ReprocessQuarantineResult,
  SaveConnectionEntityInput,
  SliceReplayResult,
  SyncRun,
  UpdateConnectionCommand,
} from '../domain';

export interface ListBatchesParams {
  readonly status?: BatchStatusValue;
  readonly hesVendor?: string;
  readonly correlationId?: string;
  readonly fromUtc?: string;
  readonly toUtc?: string;
  readonly limit?: number;
  readonly offset?: number;
}

export interface GetRawSnippetParams {
  readonly batchId: string;
  readonly offset?: number;
  readonly length?: number;
}

export interface ListQuarantineParams {
  readonly batchId: string;
  readonly reasonCode?: string;
  readonly limit?: number;
  readonly offset?: number;
}

export interface ListExtractionsParams {
  readonly status?: ExtractionJobStatusValue;
  readonly requestedBySystem?: string;
  readonly hesVendor?: string;
  readonly fromUtc?: string;
  readonly toUtc?: string;
  readonly limit?: number;
  readonly offset?: number;
}

export interface ListDeliveriesParams {
  readonly targetSystem?: string;
  readonly status?: DeliveryStatusValue;
  readonly correlationId?: string;
  readonly externalAckId?: string;
  readonly fromUtc?: string;
  readonly toUtc?: string;
  readonly limit?: number;
  readonly offset?: number;
}

export interface ListOutagesParams {
  readonly status?: OutageStatusValue;
  readonly feederId?: string;
  readonly transformerId?: string;
  readonly meterSerial?: string;
  readonly fromUtc?: string;
  readonly toUtc?: string;
  readonly limit?: number;
  readonly offset?: number;
}

export interface ListAuditLogParams {
  readonly actorSubject?: string;
  readonly action?: string;
  readonly resourceType?: string;
  readonly resourceId?: string;
  readonly fromUtc?: string;
  readonly toUtc?: string;
  readonly limit?: number;
  readonly offset?: number;
}

export interface ListRecordsParams {
  readonly entityType: ExplorerEntityTypeValue;
  readonly query?: string;
  readonly status?: string;
  readonly hesVendor?: string;
  readonly batchId?: string;
  readonly obisCode?: string;
  readonly limit?: number;
  readonly offset?: number;
}

export interface OpsCockpitRepositoryPort {
  getHealthOverview(signal?: AbortSignal): Promise<Result<HealthOverview, ApiProblem>>;
  listPipelines(signal?: AbortSignal): Promise<Result<readonly PipelineSummary[], ApiProblem>>;
  listBatches(
    params?: ListBatchesParams,
    signal?: AbortSignal,
  ): Promise<Result<OpsPage<BatchManifest>, ApiProblem>>;
  getBatchRawSnippet(
    params: GetRawSnippetParams,
    signal?: AbortSignal,
  ): Promise<Result<RawSnippet, ApiProblem>>;
  listBatchQuarantine(
    params: ListQuarantineParams,
    signal?: AbortSignal,
  ): Promise<Result<QuarantinePage, ApiProblem>>;
  reprocessQuarantine(
    batchId: string,
    reason: string,
  ): Promise<Result<ReprocessQuarantineResult, ApiProblem>>;
  listExtractions(
    params?: ListExtractionsParams,
    signal?: AbortSignal,
  ): Promise<Result<OpsPage<ExtractionJob>, ApiProblem>>;
  getExtractionDetail(
    jobId: string,
    signal?: AbortSignal,
  ): Promise<Result<ExtractionJobDetail, ApiProblem>>;
  replayExtractionSlice(
    jobId: string,
    sliceId: string,
    reason: string,
  ): Promise<Result<SliceReplayResult, ApiProblem>>;
  listDeliveries(
    params?: ListDeliveriesParams,
    signal?: AbortSignal,
  ): Promise<Result<OpsPage<DeliveryLedgerItem>, ApiProblem>>;
  replayDelivery(
    deliveryId: string,
    reason: string,
    idempotencyKey?: string,
  ): Promise<Result<DeliveryReplayResult, ApiProblem>>;
  listOutages(
    params?: ListOutagesParams,
    signal?: AbortSignal,
  ): Promise<Result<OpsPage<OutageItem>, ApiProblem>>;
  searchLineage(
    query: string,
    signal?: AbortSignal,
  ): Promise<Result<LineageSearchResult, ApiProblem>>;
  getConnectionsHealth(
    signal?: AbortSignal,
  ): Promise<Result<readonly ConnectionHealthItem[], ApiProblem>>;
  listAuditLog(
    params?: ListAuditLogParams,
    signal?: AbortSignal,
  ): Promise<Result<OpsPage<AuditLogItem>, ApiProblem>>;
  previewReplay(request: ReplayPreviewRequest): Promise<Result<ReplayPreviewResult, ApiProblem>>;
  executeReplay(command: ReplayExecuteCommand): Promise<Result<ReplayExecuteResult, ApiProblem>>;
  listRecords(
    params: ListRecordsParams,
    signal?: AbortSignal,
  ): Promise<Result<ExplorerRecordsPage, ApiProblem>>;
  getRecordDetail(
    entityType: ExplorerEntityTypeValue,
    recordId: string,
    signal?: AbortSignal,
  ): Promise<Result<RecordDetail, ApiProblem>>;
  listConnectorCatalog(
    signal?: AbortSignal,
  ): Promise<Result<readonly ConnectorCatalogItem[], ApiProblem>>;
  listConnections(
    signal?: AbortSignal,
  ): Promise<Result<readonly ActiveConnectionCard[], ApiProblem>>;
  getConnectionDetail(
    connectionId: string,
    signal?: AbortSignal,
  ): Promise<Result<ConnectionDetail, ApiProblem>>;
  createConnection(
    command: CreateConnectionCommand,
  ): Promise<Result<ConnectionSpec, ApiProblem>>;
  updateConnection(
    command: UpdateConnectionCommand,
  ): Promise<Result<ConnectionSpec, ApiProblem>>;
  deleteConnection(connectionId: string): Promise<Result<void, ApiProblem>>;
  testConnection(connectionId: string): Promise<Result<ConnectionTestResult, ApiProblem>>;
  discoverConnectionEntities(
    connectionId: string,
  ): Promise<Result<readonly DiscoveredEntity[], ApiProblem>>;
  saveConnectionEntities(
    connectionId: string,
    entities: readonly SaveConnectionEntityInput[],
  ): Promise<Result<readonly ConnectionEntityConfig[], ApiProblem>>;
  triggerEntitySync(
    connectionId: string,
    entityId: string,
  ): Promise<Result<SyncRun, ApiProblem>>;
  resetEntityCheckpoint(
    connectionId: string,
    entityId: string,
    reason: string,
  ): Promise<Result<ConnectionEntityConfig, ApiProblem>>;
  listConnectionRuns(
    connectionId: string,
    signal?: AbortSignal,
  ): Promise<Result<readonly SyncRun[], ApiProblem>>;
}
