import { type ApiProblem, err, ok, type Result } from '@integrena/ui/network';
import {
  type ActiveConnectionCard,
  type AuditLogItem,
  type BatchManifest,
  CalendarEventKind,
  canonicalEntityTypeToDataKey,
  CanonicalSyncEntityType,
  ConnectionAuthType,
  ConnectionCategory,
  type ConnectionDetail,
  type ConnectionEntityConfig,
  ConnectionProtocol,
  type ConnectionSpec,
  ConnectionStatus,
  type ConnectionTestResult,
  ConnectionTestStatus,
  type ConnectorCatalogItem,
  type CreateCalendarEventCommand,
  type CreateConnectionCommand,
  type CreatePolicyCommand,
  type CreateWebhookEndpointCommand,
  type CreateWebhookEventRouteCommand,
  type DataEntityCatalogItem,
  type DataEntityRecordDetail,
  type DataEntityRecordsPage,
  DataEntityStorageTier,
  type DeliveryLedgerDetail,
  type DeliveryLedgerItem,
  type DeliveryReplayResult,
  type DiscoveredEntity,
  EntityColumnDataType,
  type ExtractionJob,
  type ExtractionJobDetail,
  type HealthOverview,
  KnownDataEntityKey,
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
  type OrphanQualityReport,
  type PipelineSummary,
  PolicyFieldType,
  type PolicyRecord,
  type PolicyTypeDescriptor,
  type QuarantinePage,
  type RawSnippet,
  type ReplayExecuteCommand,
  type ReplayExecuteResult,
  type ReplayPreviewRequest,
  type ReplayPreviewResult,
  ReplayStatus,
  type ReprocessQuarantineResult,
  type RetryNotificationDeliveryResult,
  type RotateWebhookSecretCommand,
  type SaveConnectionEntityInput,
  type SendTestNotificationResult,
  type SliceReplayResult,
  type StopEntitySyncResult,
  SyncFromWindow,
  SyncMode,
  type SyncRun,
  SyncRunStatus,
  SyncStrategy,
  type SyncStrategyValue,
  SyncTriggerType,
  type UpdateConnectionCommand,
  type UpdatePolicyCommand,
  type UpdateWebhookEndpointCommand,
  type UpsertNotificationRouteCommand,
  type UtilityCalendarEvent,
  WebhookDispatchMode,
  type WebhookEndpoint,
  type WebhookEventRoute,
  WebhookPayloadSemantic,
  WebhookVerificationStrategy,
  type WorkflowActionResult,
  type WorkflowCatalogItem,
  WorkflowCategory,
  type WorkflowExecutionDetail,
  type WorkflowExecutionPage,
  type WorkflowExecutionSummary,
  type WorkflowSchedulePage,
  type WorkflowScheduleSummary,
  WorkflowTriggerKind,
} from '../domain';
import type {
  GetRawSnippetParams,
  ListAuditLogParams,
  ListBatchesParams,
  ListCalendarEventsParams,
  ListConnectionEntityRecordsParams,
  ListDeliveriesParams,
  ListEntityRecordsParams,
  ListExtractionsParams,
  ListNotificationDeliveriesParams,
  ListNotificationInboxParams,
  ListPoliciesParams,
  ListQuarantineParams,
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

  async getDeliveryDetail(deliveryId: string): Promise<Result<DeliveryLedgerDetail, ApiProblem>> {
    const forced = this.consumeForcedError<DeliveryLedgerDetail>();
    if (forced) return forced;
    const found = SEED_DELIVERIES.find((d) => d.id === deliveryId);
    if (!found) {
      return err({ code: 'NOT_FOUND', status: 404, message: `Delivery '${deliveryId}' not found` });
    }
    return ok({
      ...found,
      updatedAtUtc: found.deliveredAtUtc ?? found.createdAtUtc,
      requestPayloadJson: {
        clusterRefId: found.sourceRefId,
        correlationId: found.correlationId,
        count: found.recordCount,
      },
      responsePayloadJson: found.externalAckId
        ? { ackId: found.externalAckId, accepted: found.recordCount }
        : found.errorDetail
          ? { error: found.errorCode, detail: found.errorDetail }
          : null,
      workflowId: found.correlationId
        ? `stream-outage_telemetry-${found.correlationId}`
        : null,
    });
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

  async searchLineage(query: string): Promise<Result<LineageSearchResult, ApiProblem>> {
    const forced = this.consumeForcedError<LineageSearchResult>();
    if (forced) return forced;
    return ok({ ...SEED_LINEAGE_RESULT, query });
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

  private readonly dataCatalog: readonly DataEntityCatalogItem[] = [
    {
      entityKey: KnownDataEntityKey.METER_ASSETS,
      label: 'Meter Assets',
      canonicalEntityType: CanonicalSyncEntityType.METER_ASSET,
      primaryKey: 'meter_serial',
      storageTier: DataEntityStorageTier.POSTGRES,
      piiProtected: false,
      totalCount: 2,
      columns: [
        {
          key: 'meter_serial',
          label: 'Meter Serial',
          dataType: EntityColumnDataType.STRING,
          primary: true,
          pii: false,
          filterable: true,
          sortable: true,
          hiddenByDefault: false,
        },
        {
          key: 'service_point_code',
          label: 'Service Point',
          dataType: EntityColumnDataType.STRING,
          primary: false,
          pii: false,
          filterable: true,
          sortable: true,
          hiddenByDefault: false,
        },
        {
          key: 'model_code',
          label: 'Model',
          dataType: EntityColumnDataType.STRING,
          primary: false,
          pii: false,
          filterable: true,
          sortable: true,
          hiddenByDefault: false,
        },
        {
          key: 'iana_timezone',
          label: 'Timezone',
          dataType: EntityColumnDataType.STRING,
          primary: false,
          pii: false,
          filterable: true,
          sortable: true,
          hiddenByDefault: false,
        },
        {
          key: 'lifecycle_status',
          label: 'Lifecycle Status',
          dataType: EntityColumnDataType.BADGE,
          primary: false,
          pii: false,
          filterable: true,
          sortable: true,
          hiddenByDefault: false,
        },
      ],
    },
    {
      entityKey: KnownDataEntityKey.CONSUMERS,
      label: 'Consumers',
      canonicalEntityType: CanonicalSyncEntityType.CONSUMER,
      primaryKey: 'account_number',
      storageTier: DataEntityStorageTier.POSTGRES,
      piiProtected: true,
      totalCount: 1,
      columns: [
        {
          key: 'account_number',
          label: 'Account Number',
          dataType: EntityColumnDataType.STRING,
          primary: true,
          pii: false,
          filterable: true,
          sortable: true,
          hiddenByDefault: false,
        },
        {
          key: 'full_name',
          label: 'Customer Name',
          dataType: EntityColumnDataType.STRING,
          primary: false,
          pii: true,
          filterable: true,
          sortable: true,
          hiddenByDefault: false,
        },
        {
          key: 'lifecycle_status',
          label: 'Lifecycle Status',
          dataType: EntityColumnDataType.BADGE,
          primary: false,
          pii: false,
          filterable: true,
          sortable: true,
          hiddenByDefault: false,
        },
      ],
    },
    {
      entityKey: KnownDataEntityKey.SERVICE_ORDERS,
      label: 'Service Orders',
      canonicalEntityType: CanonicalSyncEntityType.SERVICE_ORDER,
      primaryKey: 'external_order_id',
      storageTier: DataEntityStorageTier.POSTGRES,
      piiProtected: false,
      totalCount: 1,
      columns: [
        {
          key: 'external_order_id',
          label: 'External Order ID',
          dataType: EntityColumnDataType.STRING,
          primary: true,
          pii: false,
          filterable: true,
          sortable: true,
          hiddenByDefault: false,
        },
        {
          key: 'order_type',
          label: 'Order Type',
          dataType: EntityColumnDataType.ENUM,
          primary: false,
          pii: false,
          filterable: true,
          sortable: true,
          hiddenByDefault: false,
        },
        {
          key: 'service_point_id',
          label: 'Service Point',
          dataType: EntityColumnDataType.STRING,
          primary: false,
          pii: false,
          filterable: true,
          sortable: true,
          hiddenByDefault: false,
        },
        {
          key: 'status',
          label: 'Status',
          dataType: EntityColumnDataType.BADGE,
          primary: false,
          pii: false,
          filterable: true,
          sortable: true,
          hiddenByDefault: false,
        },
      ],
    },
    {
      entityKey: KnownDataEntityKey.METER_EVENTS,
      label: 'Meter Events',
      canonicalEntityType: 'METER_EVENT',
      primaryKey: 'external_event_id',
      storageTier: DataEntityStorageTier.POSTGRES,
      piiProtected: false,
      totalCount: 1,
      columns: [
        {
          key: 'external_event_id',
          label: 'External Event ID',
          dataType: EntityColumnDataType.STRING,
          primary: true,
          pii: false,
          filterable: true,
          sortable: true,
          hiddenByDefault: false,
        },
        {
          key: 'event_category',
          label: 'Category',
          dataType: EntityColumnDataType.BADGE,
          primary: false,
          pii: false,
          filterable: true,
          sortable: true,
          hiddenByDefault: false,
        },
        {
          key: 'meter_serial',
          label: 'Meter Serial',
          dataType: EntityColumnDataType.STRING,
          primary: false,
          pii: false,
          filterable: true,
          sortable: true,
          hiddenByDefault: false,
        },
        {
          key: 'severity',
          label: 'Severity',
          dataType: EntityColumnDataType.BADGE,
          primary: false,
          pii: false,
          filterable: true,
          sortable: true,
          hiddenByDefault: false,
        },
        {
          key: 'status',
          label: 'Status',
          dataType: EntityColumnDataType.BADGE,
          primary: false,
          pii: false,
          filterable: true,
          sortable: true,
          hiddenByDefault: false,
        },
        {
          key: 'feeder_id',
          label: 'Feeder',
          dataType: EntityColumnDataType.STRING,
          primary: false,
          pii: false,
          filterable: true,
          sortable: true,
          hiddenByDefault: false,
        },
      ],
    },
    {
      entityKey: KnownDataEntityKey.DEVICE_COMMANDS,
      label: 'Device Commands',
      canonicalEntityType: 'DEVICE_COMMAND',
      primaryKey: 'external_command_id',
      storageTier: DataEntityStorageTier.POSTGRES,
      piiProtected: false,
      totalCount: 1,
      columns: [
        {
          key: 'external_command_id',
          label: 'External Command ID',
          dataType: EntityColumnDataType.STRING,
          primary: true,
          pii: false,
          filterable: true,
          sortable: true,
          hiddenByDefault: false,
        },
        {
          key: 'meter_serial',
          label: 'Meter Serial',
          dataType: EntityColumnDataType.STRING,
          primary: false,
          pii: false,
          filterable: true,
          sortable: true,
          hiddenByDefault: false,
        },
        {
          key: 'hes_vendor',
          label: 'HES Vendor',
          dataType: EntityColumnDataType.BADGE,
          primary: false,
          pii: false,
          filterable: true,
          sortable: true,
          hiddenByDefault: false,
        },
        {
          key: 'status',
          label: 'Status',
          dataType: EntityColumnDataType.BADGE,
          primary: false,
          pii: false,
          filterable: true,
          sortable: true,
          hiddenByDefault: false,
        },
        {
          key: 'outcome_reason_code',
          label: 'Outcome Reason',
          dataType: EntityColumnDataType.STRING,
          primary: false,
          pii: false,
          filterable: true,
          sortable: false,
          hiddenByDefault: false,
        },
      ],
    },
    {
      entityKey: KnownDataEntityKey.INTERVAL_READINGS,
      label: 'Interval Readings',
      canonicalEntityType: CanonicalSyncEntityType.INTERVAL_READINGS,
      primaryKey: 'meter_serial',
      storageTier: DataEntityStorageTier.LAKEHOUSE_PARQUET,
      piiProtected: false,
      totalCount: 1,
      columns: [
        {
          key: 'meter_serial',
          label: 'Meter Serial',
          dataType: EntityColumnDataType.STRING,
          primary: true,
          pii: false,
          filterable: true,
          sortable: true,
          hiddenByDefault: false,
        },
        {
          key: 'obis_code',
          label: 'OBIS Code',
          dataType: EntityColumnDataType.STRING,
          primary: false,
          pii: false,
          filterable: true,
          sortable: true,
          hiddenByDefault: false,
        },
        {
          key: 'value',
          label: 'Value',
          dataType: EntityColumnDataType.NUMBER,
          primary: false,
          pii: false,
          filterable: true,
          sortable: true,
          hiddenByDefault: false,
        },
      ],
    },
  ];

  async listDataEntities(): Promise<Result<readonly DataEntityCatalogItem[], ApiProblem>> {
    const forced = this.consumeForcedError<readonly DataEntityCatalogItem[]>();
    if (forced) return forced;
    return ok(this.dataCatalog);
  }

  async listDataEntityRecords(
    params: ListEntityRecordsParams,
  ): Promise<Result<DataEntityRecordsPage, ApiProblem>> {
    const forced = this.consumeForcedError<DataEntityRecordsPage>();
    if (forced) return forced;
    const spec =
      this.dataCatalog.find((item) => item.entityKey === params.entityKey) ?? this.dataCatalog[0]!;
    const rowsByKey: Record<string, readonly Readonly<Record<string, unknown>>[]> = {
      [KnownDataEntityKey.METER_ASSETS]: [
        {
          id: 'ig_mtr_01J9MTR0001',
          meter_serial: 'M-100',
          service_point_code: 'SP-100',
          model_code: 'E650',
          iana_timezone: 'America/Chicago',
          lifecycle_status: 'ENERGIZED',
          source_connection_id: 'ig_con_local_sap_isu',
        },
        {
          id: 'ig_mtr_01J9MTR0002',
          meter_serial: 'M-200',
          service_point_code: 'SP-200',
          model_code: 'OW-200',
          iana_timezone: 'America/New_York',
          lifecycle_status: 'ENERGIZED',
          source_connection_id: 'conn_oracle_mdm',
        },
      ],
      [KnownDataEntityKey.CONSUMERS]: [
        {
          id: 'ig_cns_01J9CNS0001',
          account_number: 'ACC-1001',
          full_name: 'A*** S***',
          lifecycle_status: 'ACTIVE',
          source_connection_id: 'ig_con_local_sap_isu',
        },
      ],
      [KnownDataEntityKey.SERVICE_ORDERS]: [
        {
          id: 'ig_ord_01J9SO0001',
          external_order_id: 'CIS-SO-9001',
          order_type: 'REMOTE_CONNECT',
          service_point_id: 'SP-100',
          status: 'DISPATCHED',
          source_connection_id: 'ig_con_local_sap_isu',
        },
      ],
      [KnownDataEntityKey.METER_EVENTS]: [
        {
          id: 'ig_mev_01J9MEV0001',
          external_event_id: 'HES_LANDIS_GYR-T00001-00001',
          event_category: 'OUTAGE',
          event_type_code: '3.26.0.85',
          meter_serial: 'M-100',
          hes_vendor: 'landis_gyr',
          severity: 'FEEDER',
          status: 'ESCALATED',
          feeder_id: 'FDR-7',
          transformer_id: 'TX-42',
          service_point_id: 'SP-100',
        },
      ],
      [KnownDataEntityKey.DEVICE_COMMANDS]: [
        {
          id: 'dcmd_01J9CMD0001',
          batch_id: 'dbat_01J9BAT0001',
          external_command_id: 'MDM-DISC-001',
          meter_serial: 'M-100',
          account_number: 'ACC-1001',
          hes_vendor: 'landis_gyr',
          status: 'SUCCEEDED',
          outcome_reason_code: 'HES_DISCONNECTED',
          outcome_detail: 'HES confirmed disconnect',
        },
      ],
      [KnownDataEntityKey.INTERVAL_READINGS]: [
        {
          id: 'ig_bat_01J9AMI0001:M-100:0',
          meter_serial: 'M-100',
          obis_code: '1-0:1.8.0',
          value: 12.5,
          source_batch_id: 'ig_bat_01J9AMI0001',
        },
      ],
    };

    let filtered = rowsByKey[spec.entityKey] ?? [];
    if (params.connectionId) {
      filtered = filtered.filter((row) => row['source_connection_id'] === params.connectionId);
    }
    if (params.status) {
      const targetStatus = params.status.trim().toUpperCase();
      filtered = filtered.filter(
        (row) =>
          String(row['lifecycle_status'] ?? row['status'] ?? '').toUpperCase() === targetStatus ||
          String(row['hes_vendor'] ?? '').toLowerCase() === params.status?.trim().toLowerCase(),
      );
    }
    if (params.batchId) {
      filtered = filtered.filter((row) => row['source_batch_id'] === params.batchId);
    }
    if (params.obisCode) {
      filtered = filtered.filter((row) => row['obis_code'] === params.obisCode);
    }
    const q = params.query?.trim().toLowerCase();
    if (q) {
      filtered = filtered.filter((row) =>
        Object.values(row).some((val) => String(val ?? '').toLowerCase().includes(q)),
      );
    }
    const offset = params.offset ?? 0;
    const limit = params.limit ?? 50;
    return ok({
      entityKey: spec.entityKey,
      label: spec.label,
      totalCount: filtered.length,
      limit,
      offset,
      piiMasked: spec.piiProtected,
      columns: spec.columns,
      rows: filtered.slice(offset, offset + limit),
    });
  }

  async getDataEntityRecordDetail(
    entityKey: string,
    recordId: string,
  ): Promise<Result<DataEntityRecordDetail, ApiProblem>> {
    const forced = this.consumeForcedError<DataEntityRecordDetail>();
    if (forced) return forced;
    return ok(this.buildRecordDetailFixture(entityKey, recordId));
  }

  private buildRecordDetailFixture(
    entityKey: string,
    recordId: string,
  ): DataEntityRecordDetail {
    const spec =
      this.dataCatalog.find((item) => item.entityKey === entityKey) ?? this.dataCatalog[0]!;
    const isMeterEvent = spec.entityKey === KnownDataEntityKey.METER_EVENTS;
    return {
      entityKey: spec.entityKey,
      recordId,
      piiMasked: spec.piiProtected,
      columns: spec.columns,
      data: isMeterEvent
        ? {
            id: recordId,
            external_event_id: 'HES_LANDIS_GYR-T00001-00001',
            event_category: 'OUTAGE',
            event_type_code: '3.26.0.85',
            meter_serial: 'M-100',
            hes_vendor: 'landis_gyr',
            severity: 'FEEDER',
            status: 'ESCALATED',
            feeder_id: 'FDR-7',
            transformer_id: 'TX-42',
            service_point_id: 'SP-100',
            detected_at_utc: '2026-12-08T11:30:00Z',
          }
        : {
            id: recordId,
            meter_serial: 'M-100',
            service_point_code: 'SP-100',
            model_code: 'E650',
            iana_timezone: 'America/Chicago',
            lifecycle_status: 'ENERGIZED',
          },
      lineage: {
        meterSerial: 'M-100',
        servicePointCode: 'SP-100',
        accountNumber: 'ACC-1001',
        premiseCode: 'PRM-100',
        hesVendor: 'landis_gyr',
        hesEndpointKey: 'lg-west-01',
        hesDeviceId: 'DEV-LG-100',
        substationId: 'SUB-01',
        feederId: 'FDR-7',
        transformerId: 'TX-42',
        rawEvent: {
          id: 'ig_rev_01J9REV0001',
          sourceSystem: isMeterEvent ? 'landis_gyr' : 'sap_isu',
          eventType: isMeterEvent ? 'stream:energy.outages.realtime' : 'sync.meter_assets',
          status: 'NORMALIZED',
          payloadSha256: 'a'.repeat(64),
          payloadBytes: 512,
          bronzeUri: null,
          receivedAtUtc: '2026-12-08T11:00:00Z',
        },
        batches: [
          {
            id: 'ig_bat_01J9AMI0001',
            hesVendor: 'landis_gyr',
            bronzeUri: 'bronze/landis_gyr/ig_bat_01J9AMI0001.xml',
            bronzeSha256: 'e'.repeat(64),
            silverUri: 'silver/landis_gyr/ig_bat_01J9AMI0001.parquet',
            status: 'NORMALIZED',
            rawRowCount: 500,
            validRowCount: 497,
            quarantinedRowCount: 3,
          },
        ],
        deliveries: [
          {
            id: 'ig_dlv_01J9DLV0001',
            targetSystem: 'oracle_mdm',
            transport: 'REST',
            status: 'FAILED',
            externalAckId: null,
            httpStatusCode: 503,
            errorCode: 'HTTP_503',
          },
        ],
        gemEntries: [
          {
            externalSystem: 'sap_isu',
            externalId: 'EQ-99881',
            entityType: 'METER_ASSET',
          },
        ],
        traces: [],
      },
    };
  }

  async getOrphanQualityReport(): Promise<Result<OrphanQualityReport, ApiProblem>> {
    const forced = this.consumeForcedError<OrphanQualityReport>();
    if (forced) return forced;
    return ok({
      totalOrphanCount: 1,
      checks: [
        {
          checkKey: 'meter_assets_missing_hes_binding',
          label: 'Active Meter Assets without a Head-End System routing binding',
          sourceEntityKey: KnownDataEntityKey.METER_ASSETS,
          targetEntityKey: KnownDataEntityKey.METER_HES_BINDINGS,
          orphanCount: 1,
          sampleKeys: ['M-200'],
        },
      ],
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
      syncStrategy: SyncStrategy.INCREMENTAL,
      syncFrom: SyncFromWindow.ALL,
      syncFromAtUtc: null,
      scheduleInterval: '15m',
      temporalScheduleId: 'sync-sched-ig_con_local_sap_isu-ig_ent_local_meter_assets',
      entitySchema: {
        primary_key: 'meter_serial',
        cursor_field: 'updated_at_utc',
        fields: [
          { name: 'meter_serial', field_type: 'string', nullable: false },
          { name: 'service_point_id', field_type: 'string', nullable: true },
          { name: 'status', field_type: 'string', nullable: false },
        ],
      },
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
      syncStrategy: SyncStrategy.INCREMENTAL,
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
        sampleEndpointUrl: 'http://localhost:9100/cis/sap-isu',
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
        sampleEndpointUrl: 'http://localhost:9100/mdm/oracle',
      },
      {
        vendor: 'kafka',
        name: 'Apache Kafka / Redpanda Broker',
        category: ConnectionCategory.MESSAGING,
        protocol: ConnectionProtocol.KAFKA,
        description: 'Event streaming bus for HES telemetry, outage events, and MDM command topics.',
        defaultAuthType: ConnectionAuthType.SASL_SSL,
        supportsDiscovery: false,
        supportsWebhooks: false,
        sampleEndpointUrl: 'redpanda:9092',
      },
      {
        vendor: 'sftp',
        name: 'SFTP File Drop Server',
        category: ConnectionCategory.GATEWAY,
        protocol: ConnectionProtocol.SFTP,
        description: 'Batch CSV/XML file exchange for legacy CIS, billing, and meter drops.',
        defaultAuthType: ConnectionAuthType.BASIC,
        supportsDiscovery: false,
        supportsWebhooks: false,
        sampleEndpointUrl: 'sftp://files.utility.internal:22/drops',
      },
      {
        vendor: 'webhook',
        name: 'Unified Inbound / Outbound Webhook',
        category: ConnectionCategory.GATEWAY,
        protocol: ConnectionProtocol.WEBHOOK,
        description: 'HMAC/mTLS-authenticated push gateway for real-time data sync and commands.',
        defaultAuthType: ConnectionAuthType.HMAC,
        supportsDiscovery: false,
        supportsWebhooks: true,
        sampleEndpointUrl: 'https://api.utility.internal/api/v1/ingress/custom',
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
    const idx = this.managedConnections.findIndex((c) => c.id === connectionId);
    const conn = idx >= 0 ? this.managedConnections[idx] : undefined;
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
    this.managedConnections[idx] = updatedConn;
    return ok({
      connection: updatedConn,
      status: ConnectionTestStatus.HEALTHY,
      detail: `HTTP 200 OK (${conn.endpointUrl}/health)`,
      testedAtUtc,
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
        const id = `ig_ent_test_${this.managedEntities.length + 1}`;
        this.managedEntities.push({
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
    return ok(this.managedEntities.filter((e) => e.connectionId === connectionId));
  }

  async triggerEntitySync(
    connectionId: string,
    entityId: string,
    syncStrategy?: SyncStrategyValue,
  ): Promise<Result<SyncRun, ApiProblem>> {
    const forced = this.consumeForcedError<SyncRun>();
    if (forced) return forced;
    const entity = this.managedEntities.find(
      (e) => e.connectionId === connectionId && e.id === entityId,
    );
    const run: SyncRun = {
      id: `ig_run_test_${this.managedRuns.length + 1}`,
      connectionEntityId: entityId,
      triggerType: SyncTriggerType.MANUAL,
      syncStrategy: syncStrategy ?? entity?.syncStrategy ?? SyncStrategy.INCREMENTAL,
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

  async stopEntitySync(
    connectionId: string,
    entityId: string,
    clearSchedule = true,
  ): Promise<Result<StopEntitySyncResult, ApiProblem>> {
    const forced = this.consumeForcedError<StopEntitySyncResult>();
    if (forced) return forced;
    const idx = this.managedEntities.findIndex(
      (e) => e.connectionId === connectionId && e.id === entityId,
    );
    const existing = idx >= 0 ? this.managedEntities[idx] : undefined;
    if (!existing) {
      return err({ code: 'NOT_FOUND', status: 404, message: 'Entity not found' });
    }
    const canceledRunIds: string[] = [];
    this.managedRuns = this.managedRuns.map((run) => {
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
    this.managedEntities[idx] = updated;
    return ok({
      entity: updated,
      canceledRunIds,
      scheduleCleared,
    });
  }

  async removeConnectionEntity(
    connectionId: string,
    entityId: string,
  ): Promise<Result<void, ApiProblem>> {
    const forced = this.consumeForcedError<void>();
    if (forced) return forced;
    this.managedEntities = this.managedEntities.filter(
      (e) => !(e.connectionId === connectionId && e.id === entityId),
    );
    return ok(undefined);
  }

  async listEntityRuns(
    _connectionId: string,
    entityId: string,
  ): Promise<Result<readonly SyncRun[], ApiProblem>> {
    const forced = this.consumeForcedError<readonly SyncRun[]>();
    if (forced) return forced;
    return ok(this.managedRuns.filter((r) => r.connectionEntityId === entityId));
  }

  private resolveConnectionEntityKey(
    connectionId: string,
    entityId: string,
  ): Result<string, ApiProblem> {
    const conn = this.managedConnections.find((c) => c.id === connectionId);
    if (!conn) {
      return err({
        code: 'NOT_FOUND',
        status: 404,
        message: `Connection '${connectionId}' not found`,
      });
    }
    const entity = this.managedEntities.find(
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

  async listConnectionEntityRecords(
    params: ListConnectionEntityRecordsParams,
  ): Promise<Result<DataEntityRecordsPage, ApiProblem>> {
    const forced = this.consumeForcedError<DataEntityRecordsPage>();
    if (forced) return forced;
    const keyRes = this.resolveConnectionEntityKey(params.connectionId, params.entityId);
    if (!keyRes.ok) return keyRes;
    return this.listDataEntityRecords({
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

  async getConnectionEntityRecordDetail(
    connectionId: string,
    entityId: string,
    recordId: string,
  ): Promise<Result<DataEntityRecordDetail, ApiProblem>> {
    const forced = this.consumeForcedError<DataEntityRecordDetail>();
    if (forced) return forced;
    const keyRes = this.resolveConnectionEntityKey(connectionId, entityId);
    if (!keyRes.ok) return keyRes;
    return ok(this.buildRecordDetailFixture(keyRes.value, recordId));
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
      displayName: 'SAP IS-U → Meter Assets',
      category: WorkflowCategory.CONNECTION_SYNC,
      triggerLabel: 'Scheduled',
      targetSummary: 'sap_isu · Meter Asset',
      status: 'COMPLETED',
      taskQueue: 'default',
      startTimeUtc: '2026-12-11T06:00:00Z',
      closeTimeUtc: '2026-12-11T06:00:04Z',
      executionDurationMs: 4120,
      historyLength: 14,
    },
    {
      workflowId: 'outage-esc:FDR-NORTH-12',
      runId: 'run-wf-002',
      workflowType: 'energy.OutageEscalationSweepWorkflow',
      displayName: 'Outage Escalation Sweep',
      category: WorkflowCategory.BUSINESS,
      triggerLabel: 'Scheduled',
      targetSummary: 'Feeder FDR-NORTH-12',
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
      displayName: 'SAP IS-U → Meter Assets',
      category: WorkflowCategory.CONNECTION_SYNC,
      targetSummary: 'sap_isu · Meter Asset',
      paused: false,
      notes: null,
      cadenceLabel: 'Every 15m',
      nextActionUtc: '2026-12-11T07:45:00Z',
      recentActionCount: 12,
    },
  ];

  private inboxData: NotificationInboxItem[] = [
    {
      id: 'ntf_local_outage_001',
      eventType: 'energy.outage.escalated',
      category: 'OUTAGE',
      severity: 'CRITICAL',
      title: '[CRITICAL] Feeder FDR-NORTH-12 Outage Escalated to OMS',
      body: 'Transformer TX-401 exceeded feeder outage threshold.',
      dedupKey: 'outage:FDR-NORTH-12',
      sourceService: 'energy.OutageEscalationSweepWorkflow',
      correlationId: 'outage-esc:FDR-NORTH-12',
      deepLinkPath: '/explorer?entityKey=meter_events&q=FDR-NORTH-12',
      suppressedCount: 42,
      createdAt: '2026-12-11T06:36:00Z',
      isRead: false,
      readAt: null,
      acknowledgedAt: null,
    },
  ];

  private notificationDeliveriesData: NotificationDeliveryItem[] = [
    {
      id: 'ndl_local_outage_wh_fail',
      notificationId: 'ntf_local_outage_001',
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
      name: 'Outage Escalations (In-App)',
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

  async listWorkflowCatalog(): Promise<Result<readonly WorkflowCatalogItem[], ApiProblem>> {
    const forced = this.consumeForcedError<readonly WorkflowCatalogItem[]>();
    if (forced) return forced;
    return ok([
      {
        workflowType: 'energy.OutageBatchWorkflow',
        displayName: 'Real-Time Outage Processing',
        category: WorkflowCategory.BUSINESS,
        triggerKind: WorkflowTriggerKind.STREAM,
        taskQueue: 'critical',
        description:
          'Ingests HES outage telemetry micro-batches, enriches topology, and delivers clustered alerts to OMS.',
        latestRunId: null,
        latestRunStatus: null,
        latestRunStartedAtUtc: null,
      },
      {
        workflowType: 'energy.OutageEscalationSweepWorkflow',
        displayName: 'Outage Escalation Sweep',
        category: WorkflowCategory.BUSINESS,
        triggerKind: WorkflowTriggerKind.SCHEDULED,
        taskQueue: 'critical',
        description: 'Sweeps overdue open outages and escalates unresolved feeder incidents.',
        latestRunId: 'outage-esc:FDR-NORTH-12',
        latestRunStatus: 'RUNNING',
        latestRunStartedAtUtc: '2026-12-11T06:30:00Z',
      },
      {
        workflowType: 'energy.ConnectionEntitySyncWorkflow',
        displayName: 'Connection Entity Sync',
        category: WorkflowCategory.CONNECTION_SYNC,
        triggerKind: WorkflowTriggerKind.SCHEDULED,
        taskQueue: 'default',
        description: 'Syncs canonical entities from configured utility connections.',
        latestRunId: 'sync:ig_con_local_sap_isu:ig_ent_local_meter_assets:seed',
        latestRunStatus: 'COMPLETED',
        latestRunStartedAtUtc: '2026-12-11T06:00:00Z',
      },
    ]);
  }

  async listWorkflows(
    params?: ListWorkflowsParams,
  ): Promise<Result<WorkflowExecutionPage, ApiProblem>> {
    const forced = this.consumeForcedError<WorkflowExecutionPage>();
    if (forced) return forced;
    let items = [...this.workflowsData];
    if (params?.status) {
      items = items.filter((w) => w.status === params.status);
    }
    if (params?.category) {
      items = items.filter((w) => w.category === params.category);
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
      correlationId: found.workflowId,
      rawEvent: {
        id: 'ig_raw_wf_001',
        sourceSystem: 'landis_gyr',
        eventType: 'stream:energy.outages.realtime',
        status: 'NORMALIZED',
        payloadSha256: 'a'.repeat(64),
        payloadBytes: 512,
        bronzeUri: null,
        correlationId: found.workflowId,
        httpStatusCode: 200,
        requestPayloadJson: {
          batchId: found.workflowId,
          receivedCount: 2,
          events: [
            { externalEventId: 'HES-OUT-001', meterSerial: 'MTR-LG-100001', severity: 'FEEDER' },
          ],
        },
        responsePayloadJson: {
          processedCount: 2,
          rejectedCount: 0,
          status: 'NORMALIZED',
        },
        receivedAtUtc: found.startTimeUtc ?? '2026-12-11T06:30:00Z',
        processedAtUtc: found.closeTimeUtc ?? found.startTimeUtc ?? '2026-12-11T06:30:01Z',
      },
      deliveries: SEED_DELIVERIES.slice(0, 1).map((d) => ({
        id: d.id,
        targetSystem: d.targetSystem,
        transport: d.transport,
        status: d.status,
        externalAckId: d.externalAckId,
        httpStatusCode: d.httpStatusCode,
        errorCode: d.errorCode,
        idempotencyKey: d.idempotencyKey,
        sourceRefType: d.sourceRefType,
        sourceRefId: d.sourceRefId,
        correlationId: d.correlationId,
        attemptCount: d.attemptCount,
        recordCount: d.recordCount,
        payloadSha256: d.payloadSha256,
        errorDetail: d.errorDetail,
        outboundPayloadUri: d.outboundPayloadUri,
        requestPayloadJson: { clusterRefId: d.sourceRefId, count: d.recordCount },
        responsePayloadJson: d.externalAckId
          ? { ackId: d.externalAckId, accepted: d.recordCount }
          : null,
        createdAtUtc: d.createdAtUtc,
        deliveredAtUtc: d.deliveredAtUtc,
      })),
      batchRecords: [
        {
          entityKey: 'meter_events',
          recordId: 'ig_mev_001',
          displayKey: 'HES-OUT-001',
          meterSerial: 'MTR-LG-100001',
          summary: 'OUTAGE · FEEDER · FDR-NORTH-12',
          status: 'OPEN',
          deliveryStatus: 'DELIVERED',
        },
      ],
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

  private policyTypesData: readonly PolicyTypeDescriptor[] = [
    {
      policyType: 'energy.remote_disconnect',
      displayName: 'Remote Disconnection Policy',
      description:
        'Regulatory business windows, happy-hour blackouts, holiday/moratorium rules, safety safeguards, TTL, and per-HES rate caps.',
      category: 'Energy Control',
      defaultConfig: {
        iana_timezone: 'Asia/Kolkata',
        allowed_weekdays: [0, 1, 2, 3, 4],
        allowed_window_start_local: '09:00',
        allowed_window_end_local: '16:00',
        friday_cutoff_local: '13:00',
        happy_hour_blackouts: [],
        block_holidays: true,
        block_day_before_holiday: true,
        block_moratoriums: true,
        require_payment_recheck: true,
        block_life_support: true,
        block_critical_consumers: true,
        block_active_dispute: true,
        block_active_outage: true,
        default_command_ttl_minutes: 240,
        cancel_hes_on_expiry: true,
        max_commands_per_hes_per_min: 500,
      },
      fields: [
        {
          key: 'iana_timezone',
          label: 'Utility Timezone (IANA)',
          fieldType: PolicyFieldType.STRING,
          section: 'Business Windows',
          description: 'Local IANA timezone for windows and holidays.',
          required: true,
          defaultValue: 'Asia/Kolkata',
          minValue: null,
          maxValue: null,
          placeholder: 'Asia/Kolkata',
          options: [],
        },
        {
          key: 'allowed_weekdays',
          label: 'Allowed Business Days',
          fieldType: PolicyFieldType.WEEKDAYS,
          section: 'Business Windows',
          description: 'Days of the week when disconnection is allowed.',
          required: true,
          defaultValue: [0, 1, 2, 3, 4],
          minValue: null,
          maxValue: null,
          placeholder: '',
          options: [],
        },
        {
          key: 'allowed_window_start_local',
          label: 'Window Start (Local HH:MM)',
          fieldType: PolicyFieldType.TIME_HHMM,
          section: 'Business Windows',
          description: '',
          required: true,
          defaultValue: '09:00',
          minValue: null,
          maxValue: null,
          placeholder: '09:00',
          options: [],
        },
        {
          key: 'allowed_window_end_local',
          label: 'Window End (Local HH:MM)',
          fieldType: PolicyFieldType.TIME_HHMM,
          section: 'Business Windows',
          description: '',
          required: true,
          defaultValue: '16:00',
          minValue: null,
          maxValue: null,
          placeholder: '16:00',
          options: [],
        },
        {
          key: 'friday_cutoff_local',
          label: 'Friday Cutoff (Optional HH:MM)',
          fieldType: PolicyFieldType.TIME_HHMM,
          section: 'Business Windows',
          description: '',
          required: false,
          defaultValue: '13:00',
          minValue: null,
          maxValue: null,
          placeholder: '13:00',
          options: [],
        },
        {
          key: 'happy_hour_blackouts',
          label: 'Happy Hour Blackouts',
          fieldType: PolicyFieldType.TIME_RANGES,
          section: 'Happy Hours',
          description: 'Local-time blackout intervals when disconnections pause.',
          required: false,
          defaultValue: [],
          minValue: null,
          maxValue: null,
          placeholder: '',
          options: [],
        },
        {
          key: 'block_life_support',
          label: 'Protect Life-Support Premises',
          fieldType: PolicyFieldType.BOOLEAN,
          section: 'Safety & Regulatory Safeguards',
          description: 'Hard-block premises flagged with medical life-support equipment.',
          required: true,
          defaultValue: true,
          minValue: null,
          maxValue: null,
          placeholder: '',
          options: [],
        },
        {
          key: 'require_payment_recheck',
          label: 'Live CIS Payment Recheck Before Dispatch',
          fieldType: PolicyFieldType.BOOLEAN,
          section: 'Safety & Regulatory Safeguards',
          description: 'Fail-closed live balance verification right before calling HES.',
          required: true,
          defaultValue: true,
          minValue: null,
          maxValue: null,
          placeholder: '',
          options: [],
        },
        {
          key: 'default_command_ttl_minutes',
          label: 'Default Command TTL (Minutes)',
          fieldType: PolicyFieldType.INTEGER,
          section: 'Execution & Throttling',
          description: '',
          required: true,
          defaultValue: 240,
          minValue: 1,
          maxValue: 43200,
          placeholder: '240',
          options: [],
        },
        {
          key: 'max_commands_per_hes_per_min',
          label: 'Per-HES Rate Cap (Commands/Min)',
          fieldType: PolicyFieldType.INTEGER,
          section: 'Execution & Throttling',
          description: '',
          required: true,
          defaultValue: 500,
          minValue: 1,
          maxValue: 100000,
          placeholder: '500',
          options: [],
        },
      ],
    },
  ];

  private policiesData: PolicyRecord[] = [
    {
      id: 'ig_pol_default01',
      policyKey: 'credit_disconnect_default',
      name: 'Residential Credit Disconnect',
      policyType: 'energy.remote_disconnect',
      description: 'Standard residential credit disconnect rules with midday happy hour blackout.',
      scopeJson: { tariff_class: 'RESIDENTIAL' },
      configJson: {
        iana_timezone: 'Asia/Kolkata',
        allowed_weekdays: [0, 1, 2, 3, 4],
        allowed_window_start_local: '09:00',
        allowed_window_end_local: '16:00',
        friday_cutoff_local: '13:00',
        happy_hour_blackouts: [
          { start_local: '12:00', end_local: '13:30', label: 'Midday Peak Happy Hour' },
        ],
        block_holidays: true,
        block_day_before_holiday: true,
        block_moratoriums: true,
        require_payment_recheck: true,
        block_life_support: true,
        block_critical_consumers: true,
        block_active_dispute: true,
        block_active_outage: true,
        default_command_ttl_minutes: 240,
        cancel_hes_on_expiry: true,
        max_commands_per_hes_per_min: 500,
      },
      version: 1,
      isActive: true,
      updatedBy: 'ops-admin',
      createdAtUtc: '2026-12-01T09:00:00Z',
      updatedAtUtc: '2026-12-10T09:00:00Z',
    },
  ];

  private calendarEventsData: UtilityCalendarEvent[] = [
    {
      id: 'ucal_01J9HOL001',
      eventDate: '2026-08-15',
      kind: CalendarEventKind.PUBLIC_HOLIDAY,
      name: 'Independence Day',
      scopeFeederId: null,
      isActive: true,
      createdAtUtc: '2026-12-01T08:00:00Z',
    },
    {
      id: 'ucal_01J9MOR002',
      eventDate: '2026-06-12',
      kind: CalendarEventKind.WEATHER_MORATORIUM,
      name: 'Extreme Heatwave Moratorium',
      scopeFeederId: 'FDR-NORTH-12',
      isActive: true,
      createdAtUtc: '2026-12-05T10:30:00Z',
    },
  ];

  private webhookEndpointsData: WebhookEndpoint[] = [
    {
      id: 'whep_oracle_mdm',
      endpointSlug: 'oracle-mdm',
      ingressPath: '/api/v1/ingress/oracle-mdm',
      name: 'Oracle MDM Inbound Gateway',
      description: 'Receives MDM remote disconnect command batches and real-time sync pushes.',
      verificationStrategy: WebhookVerificationStrategy.HMAC_SHA256,
      primarySecretRef: 'secret/oracle-mdm-hmac-v1',
      secondarySecretRef: null,
      allowedMtlsSubject: null,
      secretRotatedAtUtc: null,
      boundConnectionId: 'conn_oracle_mdm',
      isActive: true,
      eventRoutes: [
        {
          id: 'whrt_disc_cmd',
          endpointId: 'whep_oracle_mdm',
          eventPattern: 'mdm.remote_disconnect.requested',
          payloadSemantic: WebhookPayloadSemantic.COMMAND,
          dispatchMode: WebhookDispatchMode.START_WORKFLOW,
          targetRef: 'energy.RemoteDisconnectBatchWorkflow',
          correlationKeyPath: 'batch_id',
          priority: 10,
          isActive: true,
          createdAtUtc: '2026-12-02T09:00:00Z',
        },
        {
          id: 'whrt_svc_orders',
          endpointId: 'whep_oracle_mdm',
          eventPattern: 'mdm.service_orders.updated',
          payloadSemantic: WebhookPayloadSemantic.DATA,
          dispatchMode: WebhookDispatchMode.SYNC_ENTITY,
          targetRef: 'ServiceOrders',
          correlationKeyPath: null,
          priority: 100,
          isActive: true,
          createdAtUtc: '2026-12-02T09:05:00Z',
        },
      ],
      createdAtUtc: '2026-12-02T09:00:00Z',
      updatedAtUtc: '2026-12-02T09:05:00Z',
    },
  ];

  async listPolicyTypes(): Promise<Result<readonly PolicyTypeDescriptor[], ApiProblem>> {
    const forced = this.consumeForcedError<readonly PolicyTypeDescriptor[]>();
    if (forced) return forced;
    return ok([...this.policyTypesData]);
  }

  async listPolicies(
    params?: ListPoliciesParams,
  ): Promise<Result<readonly PolicyRecord[], ApiProblem>> {
    const forced = this.consumeForcedError<readonly PolicyRecord[]>();
    if (forced) return forced;
    let items = [...this.policiesData];
    if (params?.policyType) {
      items = items.filter((p) => p.policyType === params.policyType);
    }
    if (params?.activeOnly) {
      items = items.filter((p) => p.isActive);
    }
    return ok(items);
  }

  async createPolicy(command: CreatePolicyCommand): Promise<Result<PolicyRecord, ApiProblem>> {
    const forced = this.consumeForcedError<PolicyRecord>();
    if (forced) return forced;
    const created: PolicyRecord = {
      id: `ig_pol_${this.policiesData.length + 1}`,
      policyKey: command.policyKey.trim().toLowerCase(),
      name: command.name.trim(),
      policyType: command.policyType,
      description: command.description ?? '',
      scopeJson: command.scopeJson ?? {},
      configJson: { ...command.configJson },
      version: 1,
      isActive: command.isActive ?? true,
      updatedBy: 'operator@utility.local',
      createdAtUtc: '2026-12-16T12:00:00Z',
      updatedAtUtc: '2026-12-16T12:00:00Z',
    };
    this.policiesData = [...this.policiesData, created];
    return ok(created);
  }

  async updatePolicy(command: UpdatePolicyCommand): Promise<Result<PolicyRecord, ApiProblem>> {
    const forced = this.consumeForcedError<PolicyRecord>();
    if (forced) return forced;
    const existing = this.policiesData.find((p) => p.id === command.policyId);
    if (!existing) {
      return err({ status: 404, code: 'NOT_FOUND', message: 'Policy not found.' });
    }
    const updated: PolicyRecord = {
      ...existing,
      name: command.name ?? existing.name,
      description: command.description ?? existing.description,
      scopeJson: command.scopeJson ?? existing.scopeJson,
      configJson: command.configJson ?? existing.configJson,
      isActive: command.isActive ?? existing.isActive,
      version: existing.version + 1,
      updatedBy: 'operator@utility.local',
      updatedAtUtc: '2026-12-16T12:05:00Z',
    };
    this.policiesData = this.policiesData.map((p) => (p.id === updated.id ? updated : p));
    return ok(updated);
  }

  async deletePolicy(policyId: string): Promise<Result<void, ApiProblem>> {
    const forced = this.consumeForcedError<void>();
    if (forced) return forced;
    this.policiesData = this.policiesData.filter((p) => p.id !== policyId);
    return ok(undefined);
  }

  async listCalendarEvents(
    params?: ListCalendarEventsParams,
  ): Promise<Result<readonly UtilityCalendarEvent[], ApiProblem>> {
    const forced = this.consumeForcedError<readonly UtilityCalendarEvent[]>();
    if (forced) return forced;
    let items = [...this.calendarEventsData];
    if (params?.activeOnly !== false) {
      items = items.filter((e) => e.isActive);
    }
    return ok(items);
  }

  async createCalendarEvent(
    command: CreateCalendarEventCommand,
  ): Promise<Result<UtilityCalendarEvent, ApiProblem>> {
    const forced = this.consumeForcedError<UtilityCalendarEvent>();
    if (forced) return forced;
    const created: UtilityCalendarEvent = {
      id: `ucal_${this.calendarEventsData.length + 1}`,
      eventDate: command.eventDate,
      kind: command.kind,
      name: command.name,
      scopeFeederId: command.scopeFeederId ?? null,
      isActive: command.isActive ?? true,
      createdAtUtc: '2026-12-16T12:00:00Z',
    };
    this.calendarEventsData = [...this.calendarEventsData, created];
    return ok(created);
  }

  async deleteCalendarEvent(eventId: string): Promise<Result<void, ApiProblem>> {
    const forced = this.consumeForcedError<void>();
    if (forced) return forced;
    this.calendarEventsData = this.calendarEventsData.filter((e) => e.id !== eventId);
    return ok(undefined);
  }

  async listWebhookEndpoints(
    boundConnectionId?: string,
  ): Promise<Result<readonly WebhookEndpoint[], ApiProblem>> {
    const forced = this.consumeForcedError<readonly WebhookEndpoint[]>();
    if (forced) return forced;
    const filtered = boundConnectionId
      ? this.webhookEndpointsData.filter((ep) => ep.boundConnectionId === boundConnectionId)
      : this.webhookEndpointsData;
    return ok(filtered.map((ep) => ({ ...ep, eventRoutes: [...ep.eventRoutes] })));
  }

  async createWebhookEndpoint(
    command: CreateWebhookEndpointCommand,
  ): Promise<Result<WebhookEndpoint, ApiProblem>> {
    const forced = this.consumeForcedError<WebhookEndpoint>();
    if (forced) return forced;
    const created: WebhookEndpoint = {
      id: `whep_${command.endpointSlug}`,
      endpointSlug: command.endpointSlug,
      ingressPath: `/api/v1/ingress/${command.endpointSlug}`,
      name: command.name,
      description: command.description ?? '',
      verificationStrategy: command.verificationStrategy,
      primarySecretRef: command.primarySecretRef ?? null,
      secondarySecretRef: null,
      allowedMtlsSubject: command.allowedMtlsSubject ?? null,
      secretRotatedAtUtc: null,
      boundConnectionId: command.boundConnectionId ?? null,
      isActive: true,
      eventRoutes: [],
      createdAtUtc: '2026-12-16T12:00:00Z',
      updatedAtUtc: '2026-12-16T12:00:00Z',
    };
    this.webhookEndpointsData = [...this.webhookEndpointsData, created];
    return ok(created);
  }

  async updateWebhookEndpoint(
    endpointId: string,
    command: UpdateWebhookEndpointCommand,
  ): Promise<Result<WebhookEndpoint, ApiProblem>> {
    const forced = this.consumeForcedError<WebhookEndpoint>();
    if (forced) return forced;
    const existing = this.webhookEndpointsData.find((ep) => ep.id === endpointId);
    if (!existing) {
      return err({ status: 404, code: 'NOT_FOUND', message: 'Webhook endpoint not found.' });
    }
    const updated: WebhookEndpoint = {
      ...existing,
      name: command.name ?? existing.name,
      description: command.description ?? existing.description,
      verificationStrategy: command.verificationStrategy ?? existing.verificationStrategy,
      primarySecretRef:
        command.primarySecretRef !== undefined
          ? command.primarySecretRef
          : existing.primarySecretRef,
      allowedMtlsSubject:
        command.allowedMtlsSubject !== undefined
          ? command.allowedMtlsSubject
          : existing.allowedMtlsSubject,
      boundConnectionId:
        command.boundConnectionId !== undefined
          ? command.boundConnectionId
          : existing.boundConnectionId,
      isActive: command.isActive ?? existing.isActive,
      updatedAtUtc: '2026-12-16T12:04:00Z',
    };
    this.webhookEndpointsData = this.webhookEndpointsData.map((ep) =>
      ep.id === endpointId ? updated : ep,
    );
    return ok(updated);
  }

  async rotateWebhookSecret(
    endpointId: string,
    command: RotateWebhookSecretCommand,
  ): Promise<Result<WebhookEndpoint, ApiProblem>> {
    const forced = this.consumeForcedError<WebhookEndpoint>();
    if (forced) return forced;
    const existing = this.webhookEndpointsData.find((ep) => ep.id === endpointId);
    if (!existing) {
      return err({ status: 404, code: 'NOT_FOUND', message: 'Webhook endpoint not found.' });
    }
    const updated: WebhookEndpoint = {
      ...existing,
      secondarySecretRef: existing.primarySecretRef,
      primarySecretRef: command.newPrimarySecretRef,
      secretRotatedAtUtc: '2026-12-16T12:05:00Z',
      updatedAtUtc: '2026-12-16T12:05:00Z',
    };
    this.webhookEndpointsData = this.webhookEndpointsData.map((ep) =>
      ep.id === endpointId ? updated : ep,
    );
    return ok(updated);
  }

  async deleteWebhookEndpoint(endpointId: string): Promise<Result<void, ApiProblem>> {
    const forced = this.consumeForcedError<void>();
    if (forced) return forced;
    this.webhookEndpointsData = this.webhookEndpointsData.filter((ep) => ep.id !== endpointId);
    return ok(undefined);
  }

  async createWebhookEventRoute(
    endpointId: string,
    command: CreateWebhookEventRouteCommand,
  ): Promise<Result<WebhookEventRoute, ApiProblem>> {
    const forced = this.consumeForcedError<WebhookEventRoute>();
    if (forced) return forced;
    const existing = this.webhookEndpointsData.find((ep) => ep.id === endpointId);
    if (!existing) {
      return err({ status: 404, code: 'NOT_FOUND', message: 'Webhook endpoint not found.' });
    }
    const route: WebhookEventRoute = {
      id: `whrt_${existing.eventRoutes.length + 1}`,
      endpointId,
      eventPattern: command.eventPattern,
      payloadSemantic: command.payloadSemantic,
      dispatchMode: command.dispatchMode,
      targetRef: command.targetRef,
      correlationKeyPath: command.correlationKeyPath ?? null,
      priority: command.priority ?? 100,
      isActive: command.isActive ?? true,
      createdAtUtc: '2026-12-16T12:10:00Z',
    };
    this.webhookEndpointsData = this.webhookEndpointsData.map((ep) =>
      ep.id === endpointId ? { ...ep, eventRoutes: [...ep.eventRoutes, route] } : ep,
    );
    return ok(route);
  }

  async deleteWebhookEventRoute(
    endpointId: string,
    routeId: string,
  ): Promise<Result<void, ApiProblem>> {
    const forced = this.consumeForcedError<void>();
    if (forced) return forced;
    this.webhookEndpointsData = this.webhookEndpointsData.map((ep) =>
      ep.id === endpointId
        ? { ...ep, eventRoutes: ep.eventRoutes.filter((r) => r.id !== routeId) }
        : ep,
    );
    return ok(undefined);
  }
}
