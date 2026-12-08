import type {
  BatchStatusValue,
  CertExpiryStatusValue,
  CircuitBreakerStateValue,
  DeliveryStatusValue,
  DiagnosisSeverityValue,
  ExtractionJobStatusValue,
  ExtractionSliceStatusValue,
  OutageSeverityValue,
  OutageStatusValue,
  ReplayStageValue,
  ReplayStatusValue,
  ReplayTargetTypeValue,
} from './enums';

export interface OpsPage<TItem> {
  readonly items: readonly TItem[];
  readonly totalCount: number;
}

export interface HealthOverview {
  readonly utilityId: string;
  readonly env: string;
  readonly intervalCompletenessPct: number | null;
  readonly rawRows24h: number;
  readonly validRows24h: number;
  readonly quarantinedRows24h: number;
  readonly duplicateRows24h: number;
  readonly activeExtractionJobs: number;
  readonly openOutages: number;
  readonly escalatedOutages: number;
  readonly failedDeliveries24h: number;
  readonly computedAtUtc: string;
}

export interface PipelineStageNode {
  readonly stageId: string;
  readonly label: string;
  readonly kind: string;
  readonly processed24h: number;
  readonly failed24h: number;
  readonly lagCount: number;
}

export interface PipelineEdge {
  readonly sourceStageId: string;
  readonly targetStageId: string;
}

export interface PipelineSummary {
  readonly pipelineId: string;
  readonly name: string;
  readonly stages: readonly PipelineStageNode[];
  readonly edges: readonly PipelineEdge[];
}

export interface BatchManifest {
  readonly id: string;
  readonly hesVendor: string;
  readonly hesEndpointKey: string;
  readonly correlationId: string | null;
  readonly bronzeUri: string;
  readonly bronzeSha256: string;
  readonly bronzeBytes: number;
  readonly silverUri: string | null;
  readonly quarantineUri: string | null;
  readonly rawRowCount: number;
  readonly validRowCount: number;
  readonly quarantinedRowCount: number;
  readonly duplicateRowCount: number;
  readonly isZeroLossBalanced: boolean;
  readonly status: BatchStatusValue;
  readonly receivedAtUtc: string;
  readonly normalizedAtUtc: string | null;
}

export interface RawSnippet {
  readonly batchId: string;
  readonly bronzeUri: string;
  readonly bronzeSha256: string;
  readonly offset: number;
  readonly bytesReturned: number;
  readonly contentUtf8: string;
}

export interface QuarantineRow {
  readonly meterSerial: string;
  readonly reasonCode: string;
  readonly remediationHint: string;
  readonly intervalStartUtc: string | null;
  readonly obisCode: string | null;
  readonly rawValue: string | null;
  readonly detail: string | null;
  readonly rawByteOffset: number | null;
  readonly rawByteLength: number | null;
}

export interface QuarantinePage {
  readonly batchId: string;
  readonly totalCount: number;
  readonly rows: readonly QuarantineRow[];
}

export interface ReprocessQuarantineResult {
  readonly batchId: string;
  readonly quarantineUri: string;
  readonly reprocessWorkflowId: string;
  readonly auditLogId: string;
}

export interface ExtractionJob {
  readonly id: string;
  readonly correlationId: string;
  readonly temporalWorkflowId: string;
  readonly requestedBySystem: string;
  readonly rangeStartUtc: string;
  readonly rangeEndUtc: string;
  readonly deliveryMode: string;
  readonly totalSlices: number;
  readonly completedSlices: number;
  readonly failedSlices: number;
  readonly status: ExtractionJobStatusValue;
  readonly createdAtUtc: string;
  readonly completedAtUtc: string | null;
}

export interface ExtractionSlice {
  readonly id: string;
  readonly jobId: string;
  readonly hesVendor: string;
  readonly hesEndpointKey: string;
  readonly sliceStartUtc: string;
  readonly sliceEndUtc: string;
  readonly meterCount: number;
  readonly status: ExtractionSliceStatusValue;
  readonly batchManifestId: string | null;
  readonly lastErrorCode: string | null;
  readonly lastErrorDetail: string | null;
  readonly dispatchedAtUtc: string | null;
  readonly completedAtUtc: string | null;
}

export interface LiveExtractionProgress {
  readonly correlationId: string;
  readonly totalSlices: number;
  readonly dispatchedSlices: number;
  readonly completedSlices: number;
  readonly failedSlices: number;
  readonly timedOutSlices: number;
}

export interface ExtractionJobDetail {
  readonly job: ExtractionJob;
  readonly slices: readonly ExtractionSlice[];
  readonly liveProgress: LiveExtractionProgress | null;
}

export interface SliceReplayResult {
  readonly jobId: string;
  readonly sliceId: string;
  readonly replayWorkflowId: string;
  readonly auditLogId: string;
}

export interface DeliveryLedgerItem {
  readonly id: string;
  readonly idempotencyKey: string;
  readonly targetSystem: string;
  readonly transport: string;
  readonly sourceRefType: string;
  readonly sourceRefId: string;
  readonly correlationId: string | null;
  readonly status: DeliveryStatusValue;
  readonly attemptCount: number;
  readonly httpStatusCode: number | null;
  readonly externalAckId: string | null;
  readonly payloadSha256: string;
  readonly outboundPayloadUri: string | null;
  readonly errorCode: string | null;
  readonly errorDetail: string | null;
  readonly recordCount: number;
  readonly createdAtUtc: string;
  readonly deliveredAtUtc: string | null;
}

export interface DeliveryReplayResult {
  readonly deliveryId: string;
  readonly replayId: string;
  readonly newTraceId: string;
  readonly auditLogId: string;
  readonly wasIdempotencyHit: boolean;
}

export interface OutageItem {
  readonly id: string;
  readonly externalOutageId: string;
  readonly meterSerial: string;
  readonly hesVendor: string;
  readonly severity: OutageSeverityValue;
  readonly status: OutageStatusValue;
  readonly servicePointId: string | null;
  readonly transformerId: string | null;
  readonly feederId: string | null;
  readonly escalationGroupWorkflowId: string | null;
  readonly detectedAtUtc: string;
  readonly escalatedAtUtc: string | null;
  readonly restoredAtUtc: string | null;
}

export interface DiagnosisCard {
  readonly severity: DiagnosisSeverityValue;
  readonly headline: string;
  readonly remediationHint: string;
}

export interface MeterAssetSummary {
  readonly id: string;
  readonly meterSerial: string;
  readonly hesVendor: string;
  readonly hesEndpointKey: string;
  readonly servicePointId: string | null;
  readonly transformerId: string | null;
  readonly feederId: string | null;
  readonly status: string;
}

export interface LineageBatchSummary {
  readonly id: string;
  readonly hesVendor: string;
  readonly bronzeUri: string;
  readonly bronzeSha256: string;
  readonly silverUri: string | null;
  readonly status: BatchStatusValue;
  readonly rawRowCount: number;
  readonly validRowCount: number;
  readonly quarantinedRowCount: number;
}

export interface LineageDeliverySummary {
  readonly id: string;
  readonly targetSystem: string;
  readonly transport: string;
  readonly status: DeliveryStatusValue;
  readonly externalAckId: string | null;
  readonly httpStatusCode: number | null;
  readonly errorCode: string | null;
}

export interface LineageTraceItem {
  readonly traceId: string;
  readonly parentTraceId: string | null;
  readonly originalTraceId: string | null;
  readonly correlationId: string | null;
  readonly status: string;
  readonly primaryLayer: string;
  readonly replayCount: number;
  readonly createdAt: string | null;
}

export interface LineageSearchResult {
  readonly query: string;
  readonly diagnosis: DiagnosisCard;
  readonly meterAsset: MeterAssetSummary | null;
  readonly batches: readonly LineageBatchSummary[];
  readonly extractionJobId: string | null;
  readonly extractionJobStatus: ExtractionJobStatusValue | null;
  readonly deliveries: readonly LineageDeliverySummary[];
  readonly outageIds: readonly string[];
  readonly serviceOrderId: string | null;
  readonly workOrderId: string | null;
  readonly traces: readonly LineageTraceItem[];
}

export interface ConnectionHealthItem {
  readonly connectionId: string;
  readonly name: string;
  readonly vendor: string;
  readonly protocol: string;
  readonly endpointUrl: string;
  readonly reachable: boolean;
  readonly circuitState: CircuitBreakerStateValue;
  readonly certStatus: CertExpiryStatusValue;
  readonly certExpiresAtUtc: string | null;
  readonly certDaysRemaining: number | null;
  readonly certSubject: string | null;
  readonly detail: string | null;
}

export interface AuditLogItem {
  readonly id: string;
  readonly actorSubject: string;
  readonly action: string;
  readonly resourceType: string;
  readonly resourceId: string;
  readonly reason: string;
  readonly metadata: Readonly<Record<string, string>>;
  readonly createdAtUtc: string;
}

export interface ReplayPreviewRequest {
  readonly targetStage: ReplayStageValue;
  readonly targetType: ReplayTargetTypeValue;
  readonly targetId: string;
  readonly modifiedPayload?: Readonly<Record<string, unknown>> | null;
}

export interface ReplayPreviewResult {
  readonly targetId: string;
  readonly targetType: ReplayTargetTypeValue;
  readonly targetStage: ReplayStageValue;
  readonly affectedEntityCount: number;
  readonly totalRecordCount: number;
  readonly windowStartUtc: string;
  readonly windowEndUtc: string;
  readonly estimatedDurationSeconds: number;
  readonly willDeliverToEgress: boolean;
  readonly requiresIdempotencyKey: boolean;
}

export interface ReplayExecuteCommand {
  readonly targetStage: ReplayStageValue;
  readonly targetType: ReplayTargetTypeValue;
  readonly targetId: string;
  readonly reason: string;
  readonly idempotencyKey?: string;
  readonly originalTraceId?: string | null;
  readonly correlationId?: string | null;
  readonly payloadOverride?: Readonly<Record<string, unknown>> | null;
}

export interface ReplayExecuteResult {
  readonly replayId: string;
  readonly traceId: string;
  readonly targetStage: ReplayStageValue;
  readonly targetType: ReplayTargetTypeValue;
  readonly targetId: string;
  readonly status: ReplayStatusValue;
  readonly initiatedAtUtc: string;
  readonly auditLogId: string;
  readonly wasIdempotencyHit: boolean;
}
