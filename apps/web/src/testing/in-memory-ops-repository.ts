import { type ApiProblem, err, ok, type Result } from '@integrena/ui/network';
import {
  type ActiveConnectionCard,
  type AuditLogItem,
  type BatchManifest,
  CanonicalSyncEntityType,
  ConnectionAuthType,
  ConnectionCategory,
  type ConnectionDetail,
  type ConnectionEntityConfig,
  type ConnectionHealthItem,
  ConnectionProtocol,
  type ConnectionSpec,
  ConnectionStatus,
  type ConnectionTestResult,
  ConnectionTestStatus,
  type ConnectorCatalogItem,
  type CreateConnectionCommand,
  type DeliveryLedgerItem,
  type DeliveryReplayResult,
  type DiscoveredEntity,
  ExplorerEntityType,
  type ExplorerEntityTypeValue,
  type ExplorerRecordsPage,
  type ExtractionJob,
  type ExtractionJobDetail,
  type HealthOverview,
  type LineageSearchResult,
  type NotificationChannelValue,
  type NotificationDeliveriesPage,
  type NotificationDeliveryItem,
  type NotificationInboxItem,
  type NotificationInboxPage,
  type NotificationPreferenceItem,
  type NotificationRouteItem,
  type NotificationSeverityValue,
  OperatorAuditAction,
  type OpsPage,
  type OutageItem,
  PipelineStageStatus,
  type PipelineSummary,
  type QuarantinePage,
  type RawSnippet,
  type RecordDetail,
  type ReplayExecuteCommand,
  type ReplayExecuteResult,
  type ReplayPreviewRequest,
  type ReplayPreviewResult,
  ReplayStage,
  ReplayStatus,
  ReplayTargetType,
  type ReprocessQuarantineResult,
  type RetryNotificationDeliveryResult,
  type SaveConnectionEntityInput,
  type SendTestNotificationResult,
  type SliceReplayResult,
  SyncMode,
  type SyncRun,
  SyncRunStatus,
  SyncTriggerType,
  type UpsertNotificationRouteCommand,
  type WorkflowActionResult,
  type WorkflowExecutionDetail,
  type WorkflowExecutionPage,
  type WorkflowExecutionSummary,
  type WorkflowSchedulePage,
  type WorkflowScheduleSummary,
  type UpdateConnectionCommand,
} from '../domain';
import type {
  GetRawSnippetParams,
  ListAuditLogParams,
  ListBatchesParams,
  ListDeliveriesParams,
  ListExtractionsParams,
  ListNotificationDeliveriesParams,
  ListNotificationInboxParams,
  ListOutagesParams,
  ListQuarantineParams,
  ListRecordsParams,
  ListWorkflowsParams,
  OpsCockpitRepositoryPort,
} from '../ports';
import {
  SEED_AUDIT_LOGS,
  SEED_BATCHES,
  SEED_CONNECTIONS,
  SEED_DELIVERIES,
  SEED_EXTRACTION_JOBS,
  SEED_EXTRACTION_SLICES,
  SEED_HEALTH_OVERVIEW,
  SEED_LINEAGE_RESULT,
  SEED_LIVE_PROGRESS,
  SEED_OUTAGES,
  SEED_PIPELINES,
  SEED_QUARANTINE_ROWS,
  SEED_RAW_SNIPPET,
} from './seed-fixtures';

export class InMemoryOpsCockpitRepository implements OpsCockpitRepositoryPort {
  public auditLogs: AuditLogItem[] = [...SEED_AUDIT_LOGS];
  public failNextWith: ApiProblem | null = null;
  public lastReprocessCall: { readonly batchId: string; readonly reason: string } | null = null;
  public lastSliceReplayCall: {
    readonly jobId: string;
    readonly sliceId: string;
    readonly reason: string;
  } | null = null;
  public lastDeliveryReplayCall: {
    readonly deliveryId: string;
    readonly reason: string;
    readonly idempotencyKey?: string;
  } | null = null;
  public lastSurgicalPreviewCall: ReplayPreviewRequest | null = null;
  public lastSurgicalExecuteCall: ReplayExecuteCommand | null = null;

  private consumeForcedError<T>(): Result<T, ApiProblem> | null {
    if (this.failNextWith) {
      const problem = this.failNextWith;
      this.failNextWith = null;
      return err(problem);
    }
    return null;
  }

  async getHealthOverview(): Promise<Result<HealthOverview, ApiProblem>> {
    return this.consumeForcedError<HealthOverview>() ?? ok(SEED_HEALTH_OVERVIEW);
  }

  async listPipelines(): Promise<Result<readonly PipelineSummary[], ApiProblem>> {
    return this.consumeForcedError<readonly PipelineSummary[]>() ?? ok(SEED_PIPELINES);
  }

  async listBatches(params?: ListBatchesParams): Promise<Result<OpsPage<BatchManifest>, ApiProblem>> {
    const forced = this.consumeForcedError<OpsPage<BatchManifest>>();
    if (forced) return forced;
    const filtered = SEED_BATCHES.filter((b) => {
      if (params?.hesVendor && b.hesVendor !== params.hesVendor) return false;
      if (params?.status && b.status !== params.status) return false;
      return true;
    });
    const offset = params?.offset ?? 0;
    const limit = params?.limit ?? filtered.length;
    return ok({ items: filtered.slice(offset, offset + limit), totalCount: filtered.length });
  }

  async getBatchRawSnippet(params: GetRawSnippetParams): Promise<Result<RawSnippet, ApiProblem>> {
    const forced = this.consumeForcedError<RawSnippet>();
    if (forced) return forced;
    const offset = params.offset ?? 0;
    const length = params.length ?? 4096;
    const slice = SEED_RAW_SNIPPET.contentUtf8.slice(0, length);
    return ok({
      ...SEED_RAW_SNIPPET,
      batchId: params.batchId,
      offset,
      bytesReturned: slice.length,
      contentUtf8: slice,
    });
  }

  async listBatchQuarantine(
    params: ListQuarantineParams,
  ): Promise<Result<QuarantinePage, ApiProblem>> {
    const forced = this.consumeForcedError<QuarantinePage>();
    if (forced) return forced;
    const base = SEED_QUARANTINE_ROWS[params.batchId] ?? [];
    const filtered = params.reasonCode
      ? base.filter((row) => row.reasonCode === params.reasonCode)
      : base;
    const offset = params.offset ?? 0;
    const limit = params.limit ?? filtered.length;
    return ok({
      batchId: params.batchId,
      totalCount: filtered.length,
      rows: filtered.slice(offset, offset + limit),
    });
  }

  async reprocessQuarantine(
    batchId: string,
    reason: string,
  ): Promise<Result<ReprocessQuarantineResult, ApiProblem>> {
    const forced = this.consumeForcedError<ReprocessQuarantineResult>();
    if (forced) return forced;
    this.lastReprocessCall = { batchId, reason };
    const auditLogId = `ig_aud_reproc_${this.auditLogs.length + 1}`;
    this.auditLogs.unshift({
      id: auditLogId,
      actorSubject: 'ops-operator',
      action: OperatorAuditAction.QUARANTINE_REPROCESS,
      resourceType: 'AMI_BATCH',
      resourceId: batchId,
      reason,
      metadata: {},
      createdAtUtc: '2026-12-08T12:05:00Z',
    });
    return ok({
      batchId,
      quarantineUri: `s3://integrena-data/quarantine/${batchId}.jsonl`,
      reprocessWorkflowId: `wf-reprocess-${batchId}`,
      auditLogId,
    });
  }

  async listExtractions(
    params?: ListExtractionsParams,
  ): Promise<Result<OpsPage<ExtractionJob>, ApiProblem>> {
    const forced = this.consumeForcedError<OpsPage<ExtractionJob>>();
    if (forced) return forced;
    const filtered = SEED_EXTRACTION_JOBS.filter((job) => {
      if (params?.status && job.status !== params.status) return false;
      if (
        params?.requestedBySystem &&
        !job.requestedBySystem.includes(params.requestedBySystem)
      ) {
        return false;
      }
      return true;
    });
    return ok({ items: filtered, totalCount: filtered.length });
  }

  async getExtractionDetail(jobId: string): Promise<Result<ExtractionJobDetail, ApiProblem>> {
    const forced = this.consumeForcedError<ExtractionJobDetail>();
    if (forced) return forced;
    const job = SEED_EXTRACTION_JOBS.find((j) => j.id === jobId) ?? SEED_EXTRACTION_JOBS[0];
    return ok({
      job,
      slices: SEED_EXTRACTION_SLICES,
      liveProgress: SEED_LIVE_PROGRESS,
    });
  }

  async replayExtractionSlice(
    jobId: string,
    sliceId: string,
    reason: string,
  ): Promise<Result<SliceReplayResult, ApiProblem>> {
    const forced = this.consumeForcedError<SliceReplayResult>();
    if (forced) return forced;
    this.lastSliceReplayCall = { jobId, sliceId, reason };
    const auditLogId = `ig_aud_slice_${this.auditLogs.length + 1}`;
    this.auditLogs.unshift({
      id: auditLogId,
      actorSubject: 'ops-operator',
      action: OperatorAuditAction.EXTRACTION_SLICE_REPLAY,
      resourceType: 'EXTRACTION_SLICE',
      resourceId: sliceId,
      reason,
      metadata: { job_id: jobId },
      createdAtUtc: '2026-12-08T12:06:00Z',
    });
    return ok({
      jobId,
      sliceId,
      replayWorkflowId: `wf-replay-slice-${sliceId}`,
      auditLogId,
    });
  }

  async listDeliveries(
    params?: ListDeliveriesParams,
  ): Promise<Result<OpsPage<DeliveryLedgerItem>, ApiProblem>> {
    const forced = this.consumeForcedError<OpsPage<DeliveryLedgerItem>>();
    if (forced) return forced;
    const filtered = SEED_DELIVERIES.filter((d) => {
      if (params?.status && d.status !== params.status) return false;
      if (params?.targetSystem && !d.targetSystem.includes(params.targetSystem)) return false;
      if (params?.correlationId && d.correlationId !== params.correlationId) return false;
      return true;
    });
    const offset = params?.offset ?? 0;
    const limit = params?.limit ?? filtered.length;
    return ok({ items: filtered.slice(offset, offset + limit), totalCount: filtered.length });
  }

  async replayDelivery(
    deliveryId: string,
    reason: string,
    idempotencyKey?: string,
  ): Promise<Result<DeliveryReplayResult, ApiProblem>> {
    const forced = this.consumeForcedError<DeliveryReplayResult>();
    if (forced) return forced;
    this.lastDeliveryReplayCall = { deliveryId, reason, idempotencyKey };
    const auditLogId = `ig_aud_dlv_${this.auditLogs.length + 1}`;
    this.auditLogs.unshift({
      id: auditLogId,
      actorSubject: 'ops-operator',
      action: OperatorAuditAction.DELIVERY_REPLAY,
      resourceType: 'DELIVERY',
      resourceId: deliveryId,
      reason,
      metadata: idempotencyKey ? { idempotency_key: idempotencyKey } : {},
      createdAtUtc: '2026-12-08T12:07:00Z',
    });
    return ok({
      deliveryId,
      replayId: 'ig_rpl_01J9RPL0001',
      newTraceId: 'ig_trc_01J9TRC0002',
      auditLogId,
      wasIdempotencyHit: false,
    });
  }

  async listOutages(params?: ListOutagesParams): Promise<Result<OpsPage<OutageItem>, ApiProblem>> {
    const forced = this.consumeForcedError<OpsPage<OutageItem>>();
    if (forced) return forced;
    const filtered = SEED_OUTAGES.filter((o) => {
      if (params?.status && o.status !== params.status) return false;
      if (params?.feederId && !o.feederId?.includes(params.feederId)) return false;
      return true;
    });
    return ok({ items: filtered, totalCount: filtered.length });
  }

  async searchLineage(query: string): Promise<Result<LineageSearchResult, ApiProblem>> {
    const forced = this.consumeForcedError<LineageSearchResult>();
    if (forced) return forced;
    return ok({ ...SEED_LINEAGE_RESULT, query });
  }

  async getConnectionsHealth(): Promise<Result<readonly ConnectionHealthItem[], ApiProblem>> {
    return this.consumeForcedError<readonly ConnectionHealthItem[]>() ?? ok(SEED_CONNECTIONS);
  }

  async listAuditLog(
    params?: ListAuditLogParams,
  ): Promise<Result<OpsPage<AuditLogItem>, ApiProblem>> {
    const forced = this.consumeForcedError<OpsPage<AuditLogItem>>();
    if (forced) return forced;
    const filtered = this.auditLogs.filter((entry) => {
      if (params?.action && entry.action !== params.action) return false;
      if (params?.actorSubject && !entry.actorSubject.includes(params.actorSubject)) return false;
      return true;
    });
    return ok({ items: filtered, totalCount: filtered.length });
  }

  async previewReplay(
    request: ReplayPreviewRequest,
  ): Promise<Result<ReplayPreviewResult, ApiProblem>> {
    const forced = this.consumeForcedError<ReplayPreviewResult>();
    if (forced) return forced;
    this.lastSurgicalPreviewCall = request;
    return ok({
      targetId: request.targetId,
      targetType: request.targetType,
      targetStage: request.targetStage,
      affectedEntityCount: 2,
      totalRecordCount: 497,
      windowStartUtc: '2026-12-08T11:00:00Z',
      windowEndUtc: '2026-12-08T12:00:00Z',
      estimatedDurationSeconds: 18,
      willDeliverToEgress: request.targetStage === 'STAGE_3_SILVER_EGRESS',
      requiresIdempotencyKey: true,
    });
  }

  async executeReplay(
    command: ReplayExecuteCommand,
  ): Promise<Result<ReplayExecuteResult, ApiProblem>> {
    const forced = this.consumeForcedError<ReplayExecuteResult>();
    if (forced) return forced;
    this.lastSurgicalExecuteCall = command;
    const auditLogId = `ig_aud_surg_${this.auditLogs.length + 1}`;
    return ok({
      replayId: 'ig_rpl_01J9SURG001',
      traceId: 'ig_trc_01J9SURG001',
      targetStage: command.targetStage,
      targetType: command.targetType,
      targetId: command.targetId,
      status: ReplayStatus.INITIATED,
      initiatedAtUtc: '2026-12-08T12:08:00Z',
      auditLogId,
      wasIdempotencyHit: false,
    });
  }

  async listRecords(
    params: ListRecordsParams,
  ): Promise<Result<ExplorerRecordsPage, ApiProblem>> {
    const forced = this.consumeForcedError<ExplorerRecordsPage>();
    if (forced) return forced;
    const sampleItems = {
      [ExplorerEntityType.METER_ASSET]: [
        {
          entityType: ExplorerEntityType.METER_ASSET,
          recordId: 'ig_mtr_01J9MTR0001',
          primaryKey: 'M-100',
          secondaryKey: 'SP-100',
          status: 'ACTIVE',
          sourceSystem: 'landis_gyr',
          correlationId: null,
          updatedAtUtc: '2026-12-08T11:00:00Z',
          summary: 'landis_gyr (lg-west-01) · America/Chicago',
          attributes: { meter_serial: 'M-100', service_point_id: 'SP-100' },
        },
      ],
      [ExplorerEntityType.SERVICE_ORDER]: [
        {
          entityType: ExplorerEntityType.SERVICE_ORDER,
          recordId: 'ig_ord_01J9SO0001',
          primaryKey: 'CIS-SO-9001',
          secondaryKey: 'M-100',
          status: 'DISPATCHED',
          sourceSystem: 'cis',
          correlationId: 'corr-so-9001',
          updatedAtUtc: '2026-12-08T11:30:00Z',
          summary: 'REMOTE_CONNECT · Service Point SP-100',
          attributes: { external_order_id: 'CIS-SO-9001', order_type: 'REMOTE_CONNECT' },
        },
      ],
      [ExplorerEntityType.WORK_ORDER]: [
        {
          entityType: ExplorerEntityType.WORK_ORDER,
          recordId: 'ig_wrk_01J9WO0001',
          primaryKey: 'SAP-WO-8001',
          secondaryKey: 'M-100',
          status: 'OPEN',
          sourceSystem: 'erp',
          correlationId: 'corr-wo-8001',
          updatedAtUtc: '2026-12-08T11:45:00Z',
          summary: 'METER_INSPECTION · Priority 2',
          attributes: { external_work_order_id: 'SAP-WO-8001' },
        },
      ],
      [ExplorerEntityType.SILVER_INTERVAL]: [
        {
          entityType: ExplorerEntityType.SILVER_INTERVAL,
          recordId: 'ig_bat_01J9AMI0001:M-100:0',
          primaryKey: 'M-100',
          secondaryKey: '1-0:1.8.0',
          status: 'VALIDATED',
          sourceSystem: 'landis_gyr',
          correlationId: 'ig_bat_01J9AMI0001',
          updatedAtUtc: '2026-12-08T11:15:00Z',
          summary: '12.500000 kWh (1-0:1.8.0) · Batch ig_bat_01J9AMI0001',
          attributes: { meter_serial: 'M-100', obis_code: '1-0:1.8.0', value: '12.5' },
        },
      ],
    };
    const all = sampleItems[params.entityType] ?? [];
    const q = params.query?.trim().toLowerCase();
    const filtered = q
      ? all.filter(
          (item) =>
            item.primaryKey.toLowerCase().includes(q) ||
            item.recordId.toLowerCase().includes(q) ||
            item.summary.toLowerCase().includes(q),
        )
      : all;
    return ok({
      entityType: params.entityType,
      items: filtered,
      totalCount: filtered.length,
    });
  }

  async getRecordDetail(
    entityType: ExplorerEntityTypeValue,
    recordId: string,
  ): Promise<Result<RecordDetail, ApiProblem>> {
    const forced = this.consumeForcedError<RecordDetail>();
    if (forced) return forced;
    return ok({
      entityType,
      recordId,
      displayTitle:
        entityType === ExplorerEntityType.SERVICE_ORDER
          ? `Service Order ${recordId}`
          : `Meter ${recordId}`,
      status: 'ACTIVE',
      correlationId: 'corr-ami-20261208-01',
      updatedAtUtc: '2026-12-08T12:00:00Z',
      normalizedFields: {
        id: recordId,
        meter_serial: 'M-100',
        service_point_id: 'SP-100',
        hes_vendor: 'landis_gyr',
      },
      rawPayload: {
        meterSerial: 'M-100',
        servicePointId: 'SP-100',
      },
      stages: [
        {
          stageId: 'stage_0_source',
          stageNumber: 0,
          label: 'Source / HES Asset',
          status: PipelineStageStatus.SUCCEEDED,
          summary: 'Registered under landis_gyr (lg-west-01).',
          timestampUtc: '2026-12-08T11:00:00Z',
          replayStage: ReplayStage.STAGE_0_SOURCE_REFETCH,
          replayTargetType: ReplayTargetType.BATCH,
          replayTargetId: 'ig_bat_01J9AMI0001',
          replayable: true,
          detail: {},
        },
        {
          stageId: 'stage_1_bronze',
          stageNumber: 1,
          label: 'Bronze Raw & Parse',
          status: PipelineStageStatus.SUCCEEDED,
          summary: 'Latest batch ig_bat_01J9AMI0001 (500 raw rows).',
          timestampUtc: '2026-12-08T11:05:00Z',
          replayStage: ReplayStage.STAGE_1_BRONZE_RAW,
          replayTargetType: ReplayTargetType.BATCH,
          replayTargetId: 'ig_bat_01J9AMI0001',
          replayable: true,
          detail: {},
        },
        {
          stageId: 'stage_2_validation',
          stageNumber: 2,
          label: 'Pre-VEE & Quarantine',
          status: PipelineStageStatus.QUARANTINED,
          summary: '3 rows quarantined in ig_bat_01J9AMI0001.',
          timestampUtc: '2026-12-08T11:06:00Z',
          replayStage: ReplayStage.STAGE_2_QUARANTINE,
          replayTargetType: ReplayTargetType.BATCH,
          replayTargetId: 'ig_bat_01J9AMI0001',
          replayable: true,
          detail: {},
        },
        {
          stageId: 'stage_3_egress',
          stageNumber: 3,
          label: 'Downstream Egress',
          status: PipelineStageStatus.FAILED,
          summary: 'Delivery to oracle_mdm failed (HTTP 503).',
          timestampUtc: '2026-12-08T11:10:00Z',
          replayStage: ReplayStage.STAGE_3_SILVER_EGRESS,
          replayTargetType: ReplayTargetType.RECORD,
          replayTargetId: 'ig_dlv_01J9DLV0001',
          replayable: true,
          detail: {},
        },
      ],
      gemCrosswalk: [
        {
          id: 'ig_gem_1',
          entityType: 'METER_ASSET',
          canonicalId: recordId,
          externalSystem: 'sap_isu',
          externalId: 'EQ-99881',
          lastSyncedAtUtc: '2026-12-08T11:00:00Z',
        },
      ],
      deliveries: [
        {
          id: 'ig_dlv_01J9DLV0001',
          targetSystem: 'oracle_mdm',
          transport: 'REST',
          status: 'FAILED',
          attemptCount: 2,
          httpStatusCode: 503,
          externalAckId: null,
          errorCode: 'HTTP_503',
          errorDetail: 'Oracle MDM maintenance',
          createdAtUtc: '2026-12-08T11:08:00Z',
          deliveredAtUtc: null,
        },
      ],
      batches: [
        {
          id: 'ig_bat_01J9AMI0001',
          hesVendor: 'landis_gyr',
          status: 'NORMALIZED',
          rawRowCount: 500,
          validRowCount: 497,
          quarantinedRowCount: 3,
          duplicateRowCount: 0,
          bronzeUri: 'bronze/landis_gyr/ig_bat_01J9AMI0001.xml',
          silverUri: 'silver/landis_gyr/ig_bat_01J9AMI0001.parquet',
          quarantineUri: 'quarantine/landis_gyr/ig_bat_01J9AMI0001.parquet',
          receivedAtUtc: '2026-12-08T11:05:00Z',
        },
      ],
      traces: [],
    });
  }

  private managedConnections: ConnectionSpec[] = [
    {
      id: 'ig_con_local_sap_isu',
      slug: 'sap-isu-local',
      name: 'SAP IS-U Local Simulator',
      category: ConnectionCategory.ERP,
      vendor: 'sap_isu',
      protocol: ConnectionProtocol.REST,
      endpointUrl: 'https://sap-isu.utility.internal/api',
      authType: ConnectionAuthType.OAUTH2_CC,
      secretRef: 'sap_isu_oauth',
      mtlsCertPath: null,
      status: ConnectionStatus.ACTIVE,
      publicConfigJson: { environment: 'local' },
      lastTestedAtUtc: '2026-12-08T11:30:00Z',
      lastTestStatus: ConnectionTestStatus.HEALTHY,
      createdAtUtc: '2026-12-01T00:00:00Z',
      updatedAtUtc: '2026-12-08T11:30:00Z',
    },
    {
      id: 'conn_lg_north',
      slug: 'lg-north-hes',
      name: 'Landis+Gyr Command Center (North)',
      category: ConnectionCategory.HES,
      vendor: 'landis_gyr',
      protocol: ConnectionProtocol.SOAP,
      endpointUrl: 'https://hes-north.utility.internal:8443/multispeak',
      authType: ConnectionAuthType.MTLS,
      secretRef: null,
      mtlsCertPath: 'hes-north/client.crt',
      status: ConnectionStatus.ACTIVE,
      publicConfigJson: {},
      lastTestedAtUtc: '2026-12-08T11:25:00Z',
      lastTestStatus: ConnectionTestStatus.HEALTHY,
      createdAtUtc: '2026-12-01T00:00:00Z',
      updatedAtUtc: '2026-12-08T11:25:00Z',
    },
    {
      id: 'conn_oracle_mdm',
      slug: 'oracle-mdm-egress',
      name: 'Oracle Utilities MDM Egress',
      category: ConnectionCategory.MDM,
      vendor: 'oracle_mdm',
      protocol: ConnectionProtocol.REST,
      endpointUrl: 'https://mdm.utility.internal/api/v2/intervals',
      authType: ConnectionAuthType.OAUTH2_CC,
      secretRef: 'oracle_mdm_oauth',
      mtlsCertPath: 'mdm/client.crt',
      status: ConnectionStatus.ACTIVE,
      publicConfigJson: {},
      lastTestedAtUtc: '2026-12-08T11:20:00Z',
      lastTestStatus: ConnectionTestStatus.UNREACHABLE,
      createdAtUtc: '2026-12-01T00:00:00Z',
      updatedAtUtc: '2026-12-08T11:20:00Z',
    },
  ];

  private managedEntities: ConnectionEntityConfig[] = [
    {
      id: 'ig_ent_local_meter_assets',
      connectionId: 'ig_con_local_sap_isu',
      sourceEntityName: 'MeterAssets',
      canonicalEntityType: CanonicalSyncEntityType.METER_ASSET,
      isEnabled: true,
      syncMode: SyncMode.SCHEDULED,
      scheduleInterval: '15m',
      temporalScheduleId: 'sync-sched-ig_con_local_sap_isu-ig_ent_local_meter_assets',
      webhookSecretRef: null,
      webhookUrl: '/api/v1/webhooks/connections/ig_con_local_sap_isu/ig_ent_local_meter_assets',
      entitySchema: { primary_key: 'meter_serial' },
      checkpointCursor: '2026-12-08T11:00:00Z',
      totalRecordsSynced: 3,
      lastSyncedAtUtc: '2026-12-08T11:00:00Z',
      updatedAtUtc: '2026-12-08T11:00:00Z',
    },
  ];

  private managedRuns: SyncRun[] = [
    {
      id: 'ig_run_local_001',
      connectionEntityId: 'ig_ent_local_meter_assets',
      triggerType: SyncTriggerType.MANUAL,
      status: SyncRunStatus.COMPLETED,
      temporalWorkflowId: 'sync:ig_con_local_sap_isu:ig_ent_local_meter_assets:seed',
      correlationId: 'sync:sap-isu-local:seed001',
      recordsFetched: 3,
      recordsSynced: 3,
      recordsFailed: 0,
      errorDetail: null,
      startedAtUtc: '2026-12-08T10:59:00Z',
      completedAtUtc: '2026-12-08T11:00:00Z',
    },
  ];

  async listConnectorCatalog(): Promise<Result<readonly ConnectorCatalogItem[], ApiProblem>> {
    const forced = this.consumeForcedError<readonly ConnectorCatalogItem[]>();
    if (forced) return forced;
    return ok([
      {
        vendor: 'landis_gyr',
        name: 'Landis+Gyr Command Center HES',
        category: ConnectionCategory.HES,
        protocol: ConnectionProtocol.REST,
        description: 'Smart-meter interval extracts and on-demand reads.',
        defaultAuthType: ConnectionAuthType.MTLS,
        supportsDiscovery: true,
        supportsWebhooks: true,
        sampleEndpointUrl: 'http://localhost:9100/hes/landis-gyr',
      },
      {
        vendor: 'sap_isu',
        name: 'SAP IS-U / S/4HANA Utilities ERP',
        category: ConnectionCategory.ERP,
        protocol: ConnectionProtocol.REST,
        description: 'Authoritative Meter Assets, Service Orders, and Work Orders.',
        defaultAuthType: ConnectionAuthType.OAUTH2_CC,
        supportsDiscovery: true,
        supportsWebhooks: true,
        sampleEndpointUrl: 'http://localhost:9100/enterprise',
      },
      {
        vendor: 'oracle_mdm',
        name: 'Oracle Utilities Meter Data Management',
        category: ConnectionCategory.MDM,
        protocol: ConnectionProtocol.REST,
        description: 'Normalized Silver reading delivery and master meter directory.',
        defaultAuthType: ConnectionAuthType.OAUTH2_CC,
        supportsDiscovery: true,
        supportsWebhooks: true,
        sampleEndpointUrl: 'http://localhost:9100/enterprise',
      },
    ]);
  }

  async listConnections(): Promise<Result<readonly ActiveConnectionCard[], ApiProblem>> {
    const forced = this.consumeForcedError<readonly ActiveConnectionCard[]>();
    if (forced) return forced;
    return ok(
      this.managedConnections.map((conn) => {
        const entities = this.managedEntities.filter((e) => e.connectionId === conn.id);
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

  async getConnectionDetail(connectionId: string): Promise<Result<ConnectionDetail, ApiProblem>> {
    const forced = this.consumeForcedError<ConnectionDetail>();
    if (forced) return forced;
    const conn = this.managedConnections.find((c) => c.id === connectionId);
    if (!conn) {
      return err({
        code: 'NOT_FOUND',
        status: 404,
        message: `Connection ${connectionId} not found`,
      });
    }
    const entities = this.managedEntities.filter((e) => e.connectionId === conn.id);
    const entityIds = new Set(entities.map((e) => e.id));
    return ok({
      connection: conn,
      entities,
      recentRuns: this.managedRuns.filter((r) => entityIds.has(r.connectionEntityId)),
      health: SEED_CONNECTIONS[0] ?? null,
    });
  }

  async createConnection(
    command: CreateConnectionCommand,
  ): Promise<Result<ConnectionSpec, ApiProblem>> {
    const forced = this.consumeForcedError<ConnectionSpec>();
    if (forced) return forced;
    const created: ConnectionSpec = {
      id: `ig_con_test_${this.managedConnections.length + 1}`,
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
    this.managedConnections.push(created);
    return ok(created);
  }

  async updateConnection(
    command: UpdateConnectionCommand,
  ): Promise<Result<ConnectionSpec, ApiProblem>> {
    const forced = this.consumeForcedError<ConnectionSpec>();
    if (forced) return forced;
    const idx = this.managedConnections.findIndex((c) => c.id === command.connectionId);
    if (idx < 0) {
      return err({ code: 'NOT_FOUND', status: 404, message: 'Connection not found' });
    }
    const prev = this.managedConnections[idx];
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
    this.managedConnections[idx] = next;
    return ok(next);
  }

  async deleteConnection(connectionId: string): Promise<Result<void, ApiProblem>> {
    const forced = this.consumeForcedError<void>();
    if (forced) return forced;
    this.managedConnections = this.managedConnections.filter((c) => c.id !== connectionId);
    this.managedEntities = this.managedEntities.filter((e) => e.connectionId !== connectionId);
    return ok(undefined);
  }

  async testConnection(connectionId: string): Promise<Result<ConnectionTestResult, ApiProblem>> {
    const forced = this.consumeForcedError<ConnectionTestResult>();
    if (forced) return forced;
    const conn = this.managedConnections.find((c) => c.id === connectionId);
    if (!conn) {
      return err({ code: 'NOT_FOUND', status: 404, message: 'Connection not found' });
    }
    return ok({
      connection: { ...conn, lastTestStatus: ConnectionTestStatus.HEALTHY },
      status: ConnectionTestStatus.HEALTHY,
      detail: `HTTP 200 OK (${conn.endpointUrl}/health)`,
      testedAtUtc: '2026-12-08T12:10:00Z',
    });
  }

  async discoverConnectionEntities(
    connectionId: string,
  ): Promise<Result<readonly DiscoveredEntity[], ApiProblem>> {
    const forced = this.consumeForcedError<readonly DiscoveredEntity[]>();
    if (forced) return forced;
    const existing = new Set(
      this.managedEntities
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
    ]);
  }

  async saveConnectionEntities(
    connectionId: string,
    entities: readonly SaveConnectionEntityInput[],
  ): Promise<Result<readonly ConnectionEntityConfig[], ApiProblem>> {
    const forced = this.consumeForcedError<readonly ConnectionEntityConfig[]>();
    if (forced) return forced;
    for (const item of entities) {
      const idx = this.managedEntities.findIndex(
        (e) =>
          e.connectionId === connectionId &&
          e.sourceEntityName.toLowerCase() === item.sourceEntityName.toLowerCase(),
      );
      if (idx >= 0) {
        const prev = this.managedEntities[idx];
        if (prev) {
          this.managedEntities[idx] = {
            ...prev,
            canonicalEntityType: item.canonicalEntityType,
            isEnabled: item.isEnabled,
            syncMode: item.syncMode,
            scheduleInterval: item.scheduleInterval ?? null,
            temporalScheduleId:
              item.isEnabled && item.syncMode === SyncMode.SCHEDULED
                ? `sync-sched-${connectionId}-${prev.id}`
                : null,
            webhookSecretRef: item.webhookSecretRef ?? null,
          };
        }
      } else {
        const id = `ig_ent_test_${this.managedEntities.length + 1}`;
        this.managedEntities.push({
          id,
          connectionId,
          sourceEntityName: item.sourceEntityName,
          canonicalEntityType: item.canonicalEntityType,
          isEnabled: item.isEnabled,
          syncMode: item.syncMode,
          scheduleInterval: item.scheduleInterval ?? null,
          temporalScheduleId:
            item.isEnabled && item.syncMode === SyncMode.SCHEDULED
              ? `sync-sched-${connectionId}-${id}`
              : null,
          webhookSecretRef: item.webhookSecretRef ?? null,
          webhookUrl: `/api/v1/webhooks/connections/${connectionId}/${id}`,
          entitySchema: item.entitySchema ?? {},
          checkpointCursor: null,
          totalRecordsSynced: 0,
          lastSyncedAtUtc: null,
          updatedAtUtc: '2026-12-08T12:12:00Z',
        });
      }
    }
    return ok(this.managedEntities.filter((e) => e.connectionId === connectionId));
  }

  async triggerEntitySync(
    connectionId: string,
    entityId: string,
  ): Promise<Result<SyncRun, ApiProblem>> {
    const forced = this.consumeForcedError<SyncRun>();
    if (forced) return forced;
    const run: SyncRun = {
      id: `ig_run_test_${this.managedRuns.length + 1}`,
      connectionEntityId: entityId,
      triggerType: SyncTriggerType.MANUAL,
      status: SyncRunStatus.QUEUED,
      temporalWorkflowId: `sync:${connectionId}:${entityId}:test`,
      correlationId: `sync:${connectionId}:run${this.managedRuns.length + 1}`,
      recordsFetched: 0,
      recordsSynced: 0,
      recordsFailed: 0,
      errorDetail: null,
      startedAtUtc: '2026-12-08T12:15:00Z',
      completedAtUtc: null,
    };
    this.managedRuns.unshift(run);
    return ok(run);
  }

  async resetEntityCheckpoint(
    connectionId: string,
    entityId: string,
    _reason: string,
  ): Promise<Result<ConnectionEntityConfig, ApiProblem>> {
    const forced = this.consumeForcedError<ConnectionEntityConfig>();
    if (forced) return forced;
    const idx = this.managedEntities.findIndex(
      (e) => e.connectionId === connectionId && e.id === entityId,
    );
    if (idx < 0) {
      return err({ code: 'NOT_FOUND', status: 404, message: 'Entity not found' });
    }
    const prev = this.managedEntities[idx];
    if (!prev) {
      return err({ code: 'NOT_FOUND', status: 404, message: 'Entity not found' });
    }
    const next: ConnectionEntityConfig = { ...prev, checkpointCursor: null };
    this.managedEntities[idx] = next;
    return ok(next);
  }

  async listConnectionRuns(connectionId: string): Promise<Result<readonly SyncRun[], ApiProblem>> {
    const forced = this.consumeForcedError<readonly SyncRun[]>();
    if (forced) return forced;
    const entityIds = new Set(
      this.managedEntities.filter((e) => e.connectionId === connectionId).map((e) => e.id),
    );
    return ok(this.managedRuns.filter((r) => entityIds.has(r.connectionEntityId)));
  }

  private workflowsData: WorkflowExecutionSummary[] = [
    {
      workflowId: 'sync:ig_con_local_sap_isu:ig_ent_local_meter_assets:seed',
      runId: 'run-wf-001',
      workflowType: 'energy.ConnectionEntitySyncWorkflow',
      status: 'COMPLETED',
      taskQueue: 'default',
      startTimeUtc: '2026-12-11T06:00:00Z',
      closeTimeUtc: '2026-12-11T06:00:04Z',
      executionDurationMs: 4120,
      historyLength: 14,
    },
    {
      workflowId: 'storm-esc:FDR-NORTH-12',
      runId: 'run-wf-002',
      workflowType: 'energy.OutageEscalationSweepWorkflow',
      status: 'RUNNING',
      taskQueue: 'critical',
      startTimeUtc: '2026-12-11T06:30:00Z',
      closeTimeUtc: null,
      executionDurationMs: null,
      historyLength: 18,
    },
  ];

  private schedulesData: WorkflowScheduleSummary[] = [
    {
      scheduleId: 'sched:sap-isu:meter-assets',
      workflowType: 'energy.ConnectionEntitySyncWorkflow',
      paused: false,
      notes: null,
      cadenceLabel: 'Every 15m',
      nextActionUtc: '2026-12-11T07:45:00Z',
      recentActionCount: 12,
    },
  ];

  private inboxData: NotificationInboxItem[] = [
    {
      id: 'ntf_local_storm_001',
      eventType: 'energy.outage.escalated',
      category: 'OUTAGE',
      severity: 'CRITICAL',
      title: '[CRITICAL] Feeder FDR-NORTH-12 Outage Escalated to OMS',
      body: 'Transformer TX-401 exceeded storm outage threshold.',
      dedupKey: 'outage:FDR-NORTH-12',
      sourceService: 'energy.OutageEscalationSweepWorkflow',
      correlationId: 'storm-esc:FDR-NORTH-12',
      deepLinkPath: '/outages?feederId=FDR-NORTH-12',
      suppressedCount: 42,
      createdAt: '2026-12-11T06:36:00Z',
      isRead: false,
      readAt: null,
      acknowledgedAt: null,
    },
  ];

  private notificationDeliveriesData: NotificationDeliveryItem[] = [
    {
      id: 'ndl_local_storm_wh_fail',
      notificationId: 'ntf_local_storm_001',
      routeId: null,
      routeName: 'PagerDuty On-Call Dispatch',
      channel: 'PAGERDUTY',
      status: 'FAILED',
      attemptCount: 3,
      httpStatus: 503,
      errorCode: 'PAGERDUTY_HTTP_503',
      errorMessage: 'PagerDuty endpoint returned HTTP 503.',
      externalMessageId: null,
      lastAttemptAt: '2026-12-11T06:38:00Z',
      deliveredAt: null,
      createdAt: '2026-12-11T06:36:00Z',
    },
  ];

  private notificationRoutesData: NotificationRouteItem[] = [
    {
      id: 'nrt_local_outage_inapp',
      name: 'Storm Outage Escalations (In-App)',
      eventType: 'energy.outage.escalated',
      channel: 'IN_APP',
      minSeverity: 'HIGH',
      targetAudiences: ['*'],
      endpointUrl: null,
      secretRef: null,
      hasSecretRef: false,
      channelConfig: {},
      cooldownSeconds: 300,
      nonSuppressible: true,
      enabled: true,
      createdAt: '2026-12-01T00:00:00Z',
      updatedAt: '2026-12-01T00:00:00Z',
    },
  ];

  private notificationPrefsData: NotificationPreferenceItem[] = [
    {
      eventType: 'energy.replay.completed',
      channel: 'IN_APP',
      enabled: true,
      updatedAt: '2026-12-01T00:00:00Z',
    },
  ];

  async listWorkflows(
    params?: ListWorkflowsParams,
  ): Promise<Result<WorkflowExecutionPage, ApiProblem>> {
    const forced = this.consumeForcedError<WorkflowExecutionPage>();
    if (forced) return forced;
    let items = [...this.workflowsData];
    if (params?.status) {
      items = items.filter((w) => w.status === params.status);
    }
    if (params?.taskQueue) {
      items = items.filter((w) => w.taskQueue === params.taskQueue);
    }
    if (params?.workflowType) {
      items = items.filter((w) => w.workflowType === params.workflowType);
    }
    if (params?.workflowIdPrefix) {
      const prefix = params.workflowIdPrefix;
      items = items.filter((w) => w.workflowId.startsWith(prefix));
    }
    return ok({ items, nextPageToken: null });
  }

  async getWorkflowDetail(workflowId: string): Promise<Result<WorkflowExecutionDetail, ApiProblem>> {
    const forced = this.consumeForcedError<WorkflowExecutionDetail>();
    if (forced) return forced;
    const found = this.workflowsData.find((w) => w.workflowId === workflowId);
    if (!found) {
      return err({ code: 'NOT_FOUND', status: 404, message: `Workflow '${workflowId}' not found` });
    }
    return ok({
      summary: found,
      steps: [
        {
          eventId: 1,
          stepKind: 'WORKFLOW',
          name: found.workflowType,
          status: 'STARTED',
          attempt: 1,
          timestampUtc: found.startTimeUtc,
          durationMs: null,
          errorMessage: null,
        },
        {
          eventId: 5,
          stepKind: 'ACTIVITY',
          name: 'energy.execute_connection_entity_sync',
          status: 'COMPLETED',
          attempt: 1,
          timestampUtc: found.closeTimeUtc ?? found.startTimeUtc,
          durationMs: 320,
          errorMessage: null,
        },
      ],
      historyTruncated: false,
      totalHistoryLength: found.historyLength,
    });
  }

  async cancelWorkflow(workflowId: string): Promise<Result<WorkflowActionResult, ApiProblem>> {
    const forced = this.consumeForcedError<WorkflowActionResult>();
    if (forced) return forced;
    this.workflowsData = this.workflowsData.map((w) =>
      w.workflowId === workflowId ? { ...w, status: 'CANCELED' } : w,
    );
    return ok({ status: 'CANCELED', resourceId: workflowId, auditLogId: 'ig_aud_cancel' });
  }

  async terminateWorkflow(workflowId: string): Promise<Result<WorkflowActionResult, ApiProblem>> {
    const forced = this.consumeForcedError<WorkflowActionResult>();
    if (forced) return forced;
    this.workflowsData = this.workflowsData.map((w) =>
      w.workflowId === workflowId ? { ...w, status: 'TERMINATED' } : w,
    );
    return ok({ status: 'TERMINATED', resourceId: workflowId, auditLogId: 'ig_aud_term' });
  }

  async listWorkflowSchedules(): Promise<Result<WorkflowSchedulePage, ApiProblem>> {
    const forced = this.consumeForcedError<WorkflowSchedulePage>();
    if (forced) return forced;
    return ok({ items: [...this.schedulesData], nextPageToken: null });
  }

  async pauseSchedule(scheduleId: string): Promise<Result<WorkflowActionResult, ApiProblem>> {
    const forced = this.consumeForcedError<WorkflowActionResult>();
    if (forced) return forced;
    this.schedulesData = this.schedulesData.map((s) =>
      s.scheduleId === scheduleId ? { ...s, paused: true } : s,
    );
    return ok({ status: 'PAUSED', resourceId: scheduleId, auditLogId: 'ig_aud_pause' });
  }

  async unpauseSchedule(scheduleId: string): Promise<Result<WorkflowActionResult, ApiProblem>> {
    const forced = this.consumeForcedError<WorkflowActionResult>();
    if (forced) return forced;
    this.schedulesData = this.schedulesData.map((s) =>
      s.scheduleId === scheduleId ? { ...s, paused: false } : s,
    );
    return ok({ status: 'ACTIVE', resourceId: scheduleId, auditLogId: 'ig_aud_unpause' });
  }

  async triggerSchedule(scheduleId: string): Promise<Result<WorkflowActionResult, ApiProblem>> {
    const forced = this.consumeForcedError<WorkflowActionResult>();
    if (forced) return forced;
    return ok({ status: 'TRIGGERED', resourceId: scheduleId, auditLogId: 'ig_aud_trigger' });
  }

  async listNotificationInbox(
    params?: ListNotificationInboxParams,
  ): Promise<Result<NotificationInboxPage, ApiProblem>> {
    const forced = this.consumeForcedError<NotificationInboxPage>();
    if (forced) return forced;
    const unread = this.inboxData.filter((n) => !n.isRead).length;
    let items = [...this.inboxData];
    if (params?.severity) {
      items = items.filter((n) => n.severity === params.severity);
    }
    if (params?.category) {
      items = items.filter((n) => n.category === params.category);
    }
    if (params?.unreadOnly) {
      items = items.filter((n) => !n.isRead);
    }
    if (params?.search?.trim()) {
      const q = params.search.trim().toLowerCase();
      items = items.filter(
        (n) =>
          n.title.toLowerCase().includes(q) ||
          n.body.toLowerCase().includes(q) ||
          n.eventType.toLowerCase().includes(q),
      );
    }
    const total = items.length;
    const offset = params?.offset ?? 0;
    const limit = params?.limit ?? 50;
    return ok({ items: items.slice(offset, offset + limit), total, unreadCount: unread });
  }

  async getNotificationUnreadCount(): Promise<Result<number, ApiProblem>> {
    const forced = this.consumeForcedError<number>();
    if (forced) return forced;
    return ok(this.inboxData.filter((n) => !n.isRead).length);
  }

  async markNotificationRead(notificationId: string): Promise<Result<void, ApiProblem>> {
    const forced = this.consumeForcedError<void>();
    if (forced) return forced;
    this.inboxData = this.inboxData.map((n) =>
      n.id === notificationId ? { ...n, isRead: true, readAt: '2026-12-11T07:00:00Z' } : n,
    );
    return ok(undefined);
  }

  async markAllNotificationsRead(): Promise<Result<void, ApiProblem>> {
    const forced = this.consumeForcedError<void>();
    if (forced) return forced;
    this.inboxData = this.inboxData.map((n) => ({
      ...n,
      isRead: true,
      readAt: n.readAt ?? '2026-12-11T07:00:00Z',
    }));
    return ok(undefined);
  }

  async acknowledgeNotification(notificationId: string): Promise<Result<void, ApiProblem>> {
    const forced = this.consumeForcedError<void>();
    if (forced) return forced;
    this.inboxData = this.inboxData.map((n) =>
      n.id === notificationId
        ? {
            ...n,
            isRead: true,
            readAt: n.readAt ?? '2026-12-11T07:00:00Z',
            acknowledgedAt: '2026-12-11T07:00:00Z',
          }
        : n,
    );
    return ok(undefined);
  }

  async listNotificationDeliveries(
    params?: ListNotificationDeliveriesParams,
  ): Promise<Result<NotificationDeliveriesPage, ApiProblem>> {
    const forced = this.consumeForcedError<NotificationDeliveriesPage>();
    if (forced) return forced;
    let items = [...this.notificationDeliveriesData];
    if (params?.status) {
      items = items.filter((d) => d.status === params.status);
    }
    if (params?.channel) {
      items = items.filter((d) => d.channel === params.channel);
    }
    if (params?.notificationId) {
      items = items.filter((d) => d.notificationId === params.notificationId);
    }
    const total = items.length;
    const offset = params?.offset ?? 0;
    const limit = params?.limit ?? 50;
    return ok({ items: items.slice(offset, offset + limit), total });
  }

  async retryNotificationDelivery(
    deliveryId: string,
  ): Promise<Result<RetryNotificationDeliveryResult, ApiProblem>> {
    const forced = this.consumeForcedError<RetryNotificationDeliveryResult>();
    if (forced) return forced;
    return ok({
      deliveryId,
      workflowId: `ntf-retry-${deliveryId}`,
      auditLogId: 'ig_aud_ntf_retry',
    });
  }

  async listNotificationRoutes(): Promise<Result<readonly NotificationRouteItem[], ApiProblem>> {
    const forced = this.consumeForcedError<readonly NotificationRouteItem[]>();
    if (forced) return forced;
    return ok([...this.notificationRoutesData]);
  }

  async upsertNotificationRoute(
    command: UpsertNotificationRouteCommand,
  ): Promise<Result<NotificationRouteItem, ApiProblem>> {
    const forced = this.consumeForcedError<NotificationRouteItem>();
    if (forced) return forced;
    const existing = command.routeId
      ? this.notificationRoutesData.find((r) => r.id === command.routeId)
      : undefined;
    const item: NotificationRouteItem = {
      id: command.routeId ?? `nrt_test_${this.notificationRoutesData.length + 1}`,
      name: command.name,
      eventType: command.eventType,
      channel: command.channel,
      minSeverity: command.minSeverity,
      targetAudiences: command.targetAudiences ?? ['*'],
      endpointUrl: command.endpointUrl ?? null,
      secretRef: command.secretRef ?? null,
      hasSecretRef: Boolean(command.secretRef),
      channelConfig: command.channelConfig ?? {},
      cooldownSeconds: command.cooldownSeconds ?? 900,
      nonSuppressible: command.nonSuppressible ?? false,
      enabled: command.enabled ?? true,
      createdAt: existing?.createdAt ?? '2026-12-11T07:00:00Z',
      updatedAt: '2026-12-11T07:00:00Z',
    };
    this.notificationRoutesData = [
      ...this.notificationRoutesData.filter((r) => r.id !== item.id),
      item,
    ];
    return ok(item);
  }

  async deleteNotificationRoute(routeId: string): Promise<Result<void, ApiProblem>> {
    const forced = this.consumeForcedError<void>();
    if (forced) return forced;
    this.notificationRoutesData = this.notificationRoutesData.filter((r) => r.id !== routeId);
    return ok(undefined);
  }

  async sendTestNotification(input: {
    readonly eventType: string;
    readonly severity: NotificationSeverityValue;
    readonly title: string;
    readonly summary: string;
  }): Promise<Result<SendTestNotificationResult, ApiProblem>> {
    const forced = this.consumeForcedError<SendTestNotificationResult>();
    if (forced) return forced;
    return ok({
      workflowId: `ntf-test-${input.eventType}`,
      auditLogId: 'ig_aud_ntf_test',
    });
  }

  async listNotificationPreferences(): Promise<
    Result<readonly NotificationPreferenceItem[], ApiProblem>
  > {
    const forced = this.consumeForcedError<readonly NotificationPreferenceItem[]>();
    if (forced) return forced;
    return ok([...this.notificationPrefsData]);
  }

  async updateNotificationPreference(input: {
    readonly eventType: string;
    readonly channel: NotificationChannelValue;
    readonly enabled: boolean;
  }): Promise<Result<NotificationPreferenceItem, ApiProblem>> {
    const forced = this.consumeForcedError<NotificationPreferenceItem>();
    if (forced) return forced;
    const pref: NotificationPreferenceItem = {
      eventType: input.eventType,
      channel: input.channel,
      enabled: input.enabled,
      updatedAt: '2026-12-11T07:00:00Z',
    };
    this.notificationPrefsData = [
      ...this.notificationPrefsData.filter(
        (p) => !(p.eventType === input.eventType && p.channel === input.channel),
      ),
      pref,
    ];
    return ok(pref);
  }
}
