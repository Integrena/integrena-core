import { StatusTone, type StatusToneValue } from '@integrena/ui/strace';
import {
  BatchStatus,
  CertExpiryStatus,
  CircuitBreakerState,
  DeliveryStatus,
  DiagnosisSeverity,
  ExtractionJobStatus,
  ExtractionSliceStatus,
  OutageSeverity,
  OutageStatus,
  ReplayStage,
  type ReplayStageValue,
  ReplayStatus,
} from '../../domain';

const STATUS_TONE_MAP: Readonly<Record<string, StatusToneValue>> = {
  // Batch & extraction statuses
  [BatchStatus.DELIVERED]: StatusTone.HEALTHY,
  [BatchStatus.NORMALIZED]: StatusTone.HEALTHY,
  [BatchStatus.PROCESSING]: StatusTone.REPLAY,
  [BatchStatus.RECEIVED]: StatusTone.NEUTRAL,
  [BatchStatus.FAILED]: StatusTone.CRITICAL,

  [ExtractionJobStatus.COMPLETED]: StatusTone.HEALTHY,
  [ExtractionJobStatus.RUNNING]: StatusTone.REPLAY,
  [ExtractionJobStatus.PARTIAL_SLA]: StatusTone.WARNING,

  [ExtractionSliceStatus.PENDING]: StatusTone.WARNING,
  [ExtractionSliceStatus.DISPATCHED]: StatusTone.REPLAY,

  // Delivery & replay statuses
  [DeliveryStatus.IN_FLIGHT]: StatusTone.REPLAY,
  [DeliveryStatus.RETRYING]: StatusTone.WARNING,
  [ReplayStatus.INITIATED]: StatusTone.REPLAY,

  // Outage statuses & severities
  [OutageStatus.RESTORED]: StatusTone.HEALTHY,
  [OutageStatus.OPEN]: StatusTone.WARNING,
  [OutageStatus.ESCALATING]: StatusTone.WARNING,
  [OutageStatus.ESCALATED]: StatusTone.CRITICAL,

  [OutageSeverity.SINGLE_METER]: StatusTone.NEUTRAL,
  [OutageSeverity.TRANSFORMER]: StatusTone.WARNING,
  [OutageSeverity.FEEDER]: StatusTone.CRITICAL,

  // Circuit breaker & cert expiry
  [CircuitBreakerState.CLOSED]: StatusTone.HEALTHY,
  [CircuitBreakerState.HALF_OPEN]: StatusTone.WARNING,

  [CertExpiryStatus.HEALTHY]: StatusTone.HEALTHY,
  [CertExpiryStatus.WARNING]: StatusTone.WARNING,
  [CertExpiryStatus.CRITICAL]: StatusTone.CRITICAL,
  [CertExpiryStatus.EXPIRED]: StatusTone.CRITICAL,
  [CertExpiryStatus.ERROR]: StatusTone.CRITICAL,
  [CertExpiryStatus.NOT_CONFIGURED]: StatusTone.NEUTRAL,

  // Diagnosis & traces
  [DiagnosisSeverity.INFO]: StatusTone.REPLAY,
  ACTIVE: StatusTone.HEALTHY,
  SUCCEEDED: StatusTone.HEALTHY,
  PROCESSED: StatusTone.HEALTHY,
  REPLAYED: StatusTone.REPLAY,
  DEAD_LETTERED: StatusTone.CRITICAL,
  REJECTED: StatusTone.CRITICAL,
};

const LAYER_LABELS: Readonly<Record<string, string>> = {
  BRONZE: 'Bronze Raw',
  SILVER: 'Silver Normalized',
  QUARANTINE: 'Pre-VEE Quarantine',
  DELIVERY: 'Outbound Delivery',
  TEMPORAL: 'Temporal Orchestration',
  OUTAGE: 'Storm Outage',
  L1_INGEST: 'Stage 1 Bronze',
  L2_REPLICA: 'Stage 1 Replica',
  L3_NORMALIZE: 'Stage 2 Silver',
  L4_STITCH: 'Stage 2 Workflow',
  L5_DELIVER: 'Stage 3 Egress',
};

const REPLAY_STAGE_LABELS: Readonly<Record<ReplayStageValue, string>> = {
  [ReplayStage.STAGE_0_SOURCE_REFETCH]: 'Stage 0 — Re-fetch from Source HES',
  [ReplayStage.STAGE_1_BRONZE_RAW]: 'Stage 1 — Re-parse Bronze Raw',
  [ReplayStage.STAGE_2_QUARANTINE]: 'Stage 2 — Reprocess Quarantine',
  [ReplayStage.STAGE_3_SILVER_EGRESS]: 'Stage 3 — Replay Silver Egress',
};

export function mapOpsStatusTone(status: string): StatusToneValue {
  return STATUS_TONE_MAP[status.toUpperCase()] ?? StatusTone.NEUTRAL;
}

export function mapCircuitBreakerTone(state: string): StatusToneValue {
  switch (state.toUpperCase()) {
    case CircuitBreakerState.CLOSED:
      return StatusTone.HEALTHY;
    case CircuitBreakerState.HALF_OPEN:
      return StatusTone.WARNING;
    case CircuitBreakerState.OPEN:
      return StatusTone.CRITICAL;
    default:
      return StatusTone.NEUTRAL;
  }
}

export function formatLayerLabel(layer: string): string {
  return LAYER_LABELS[layer.toUpperCase()] ?? layer;
}

export function formatReplayStageLabel(stage: ReplayStageValue): string {
  return REPLAY_STAGE_LABELS[stage];
}

export function formatBytesCompact(bytes: number): string {
  if (bytes < 1_024) {
    return `${bytes} B`;
  }
  if (bytes < 1_048_576) {
    return `${(bytes / 1_024).toFixed(1)} KB`;
  }
  return `${(bytes / 1_048_576).toFixed(2)} MB`;
}

export function formatInteger(value: number): string {
  return value.toLocaleString('en-US');
}

export function formatPercentage(value: number | null): string {
  if (value === null || Number.isNaN(value)) {
    return '—';
  }
  return `${value.toFixed(2)}%`;
}

export function clampRawSnippetLength(length: number | null | undefined): number {
  const fallback = 4096;
  if (length === null || length === undefined || !Number.isFinite(length)) {
    return fallback;
  }
  return Math.min(65_536, Math.max(1, Math.trunc(length)));
}
