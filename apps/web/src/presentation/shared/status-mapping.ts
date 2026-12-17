import { StatusTone, type StatusToneValue } from '@integrena/ui/strace';
import {
  BatchStatus,
  CertExpiryStatus,
  CircuitBreakerState,
  ConnectionStatus,
  type ConnectionStatusValue,
  ConnectionTestStatus,
  type ConnectionTestStatusValue,
  DeliveryStatus,
  DiagnosisSeverity,
  ExtractionJobStatus,
  ExtractionSliceStatus,
  MeterEventCategory,
  MeterEventSeverity,
  MeterEventStatus,
  ReplayStage,
  type ReplayStageValue,
  ReplayStatus,
  PlatformCapability,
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

  // Meter event statuses, severities & categories
  [MeterEventStatus.RESOLVED]: StatusTone.HEALTHY,
  [MeterEventStatus.OPEN]: StatusTone.WARNING,
  [MeterEventStatus.ESCALATING]: StatusTone.WARNING,
  [MeterEventStatus.ESCALATED]: StatusTone.CRITICAL,

  [MeterEventSeverity.SINGLE_METER]: StatusTone.NEUTRAL,
  [MeterEventSeverity.TRANSFORMER]: StatusTone.WARNING,
  [MeterEventSeverity.FEEDER]: StatusTone.CRITICAL,

  [MeterEventCategory.OUTAGE]: StatusTone.CRITICAL,
  [MeterEventCategory.TAMPER]: StatusTone.WARNING,
  [MeterEventCategory.POWER_QUALITY]: StatusTone.WARNING,
  [MeterEventCategory.HARDWARE]: StatusTone.WARNING,
  [MeterEventCategory.COMMUNICATION]: StatusTone.NEUTRAL,

  // Canonical lifecycle states
  ENERGIZED: StatusTone.HEALTHY,
  IN_STOCK: StatusTone.NEUTRAL,
  INSTALLED: StatusTone.REPLAY,
  PROVISIONED: StatusTone.REPLAY,
  PARTIAL: StatusTone.WARNING,
  DISCONNECTED: StatusTone.WARNING,
  DE_ENERGIZED: StatusTone.WARNING,
  MOVE_OUT: StatusTone.WARNING,
  SUSPENDED: StatusTone.WARNING,
  REMOVED: StatusTone.NEUTRAL,
  RETIRED: StatusTone.NEUTRAL,
  CLOSED: StatusTone.HEALTHY,
  // Circuit breaker & cert expiry
  [CircuitBreakerState.HALF_OPEN]: StatusTone.WARNING,

  [CertExpiryStatus.HEALTHY]: StatusTone.HEALTHY,
  [CertExpiryStatus.WARNING]: StatusTone.WARNING,
  [CertExpiryStatus.CRITICAL]: StatusTone.CRITICAL,
  [CertExpiryStatus.EXPIRED]: StatusTone.CRITICAL,
  [CertExpiryStatus.ERROR]: StatusTone.CRITICAL,
  [CertExpiryStatus.NOT_CONFIGURED]: StatusTone.NEUTRAL,

  // Diagnosis, notifications, workflows & traces
  [DiagnosisSeverity.INFO]: StatusTone.REPLAY,
  LOW: StatusTone.NEUTRAL,
  MEDIUM: StatusTone.REPLAY,
  HIGH: StatusTone.WARNING,
  ACTIVE: StatusTone.HEALTHY,
  SUCCEEDED: StatusTone.HEALTHY,
  PROCESSED: StatusTone.HEALTHY,
  SENT: StatusTone.HEALTHY,
  QUEUED: StatusTone.REPLAY,
  REPLAYED: StatusTone.REPLAY,
  CONTINUED_AS_NEW: StatusTone.REPLAY,
  PAUSED: StatusTone.WARNING,
  CANCELED: StatusTone.WARNING,
  CANCELLED: StatusTone.WARNING,
  WAITING_WINDOW: StatusTone.WARNING,
  DISPATCHED_ASYNC: StatusTone.REPLAY,
  BLOCKED: StatusTone.WARNING,
  SKIPPED: StatusTone.NEUTRAL,
  SUPPRESSED: StatusTone.NEUTRAL,
  DEAD_LETTERED: StatusTone.CRITICAL,
  QUARANTINED: StatusTone.CRITICAL,
  REJECTED: StatusTone.CRITICAL,
  REJECTED_UNMAPPED_ROUTE: StatusTone.CRITICAL,
  TERMINATED: StatusTone.CRITICAL,
  TIMED_OUT: StatusTone.CRITICAL,
  DEGRADED: StatusTone.WARNING,
  UNHEALTHY: StatusTone.CRITICAL,
};

const LAYER_LABELS: Readonly<Record<string, string>> = {
  BRONZE: 'Raw Ingest',
  SILVER: 'Normalized',
  QUARANTINE: 'Quarantine',
  DELIVERY: 'Outbound Delivery',
  TEMPORAL: 'Workflow Orchestration',
  METER_EVENT: 'Meter Event',
  L1_INGEST: 'Stage 1 Ingest',
  L3_NORMALIZE: 'Stage 2 Normalize',
  L4_STITCH: 'Stage 2 Workflow',
  L5_DELIVER: 'Stage 3 Delivery',
};

const REPLAY_STAGE_LABELS: Readonly<Record<ReplayStageValue, string>> = {
  [ReplayStage.STAGE_0_SOURCE_REFETCH]: 'Stage 0 — Re-fetch from Source',
  [ReplayStage.STAGE_1_BRONZE_RAW]: 'Stage 1 — Re-parse Raw Payload',
  [ReplayStage.STAGE_2_QUARANTINE]: 'Stage 2 — Reprocess Quarantine',
  [ReplayStage.STAGE_3_SILVER_EGRESS]: 'Stage 3 — Replay Delivery',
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

const SEVERITY_TITLE_PREFIX_RE = /^\s*\[(?:CRITICAL|HIGH|WARNING|MEDIUM|LOW|INFO)\]\s*/i;

/**
 * Strips redundant `[CRITICAL]`, `[HIGH]`, `[WARNING]`, or `[INFO]` prefixes from notification
 * titles when a dedicated severity badge is already rendered alongside the headline.
 */
export function stripSeverityPrefix(title: string): string {
  const stripped = title.replace(SEVERITY_TITLE_PREFIX_RE, '').trim();
  return stripped.length > 0 ? stripped : title;
}

export function deriveOperatorRoleLabel(capabilities: ReadonlySet<string>): string {
  if (capabilities.size === 0) {
    return 'Restricted Session';
  }
  if (
    capabilities.has(PlatformCapability.OPS_REPLAY_ADMIN) &&
    capabilities.has(PlatformCapability.SECURITY_AUDITOR)
  ) {
    return 'Administrator';
  }
  if (capabilities.has(PlatformCapability.OPS_REPLAY_ADMIN)) {
    return 'Operations Admin';
  }
  if (capabilities.has(PlatformCapability.SECURITY_AUDITOR)) {
    return 'Security Auditor';
  }
  if (capabilities.has(PlatformCapability.OPS_OPERATOR)) {
    return 'Grid Operator';
  }
  return 'Read-Only Viewer';
}

/**
 * Resolves live connection status badge label & tone, prioritizing failed reachability probes
 * (`UNREACHABLE` / `CERT_ERROR`) over active lifecycle state so unreachable systems never look green.
 */
export function resolveConnectionStatusBadge(
  status: ConnectionStatusValue,
  lastTestStatus: ConnectionTestStatusValue | null | undefined,
): { readonly label: string; readonly tone: StatusToneValue } {
  if (status === ConnectionStatus.DISABLED) {
    return { label: ConnectionStatus.DISABLED, tone: StatusTone.NEUTRAL };
  }
  if (
    lastTestStatus === ConnectionTestStatus.UNREACHABLE ||
    lastTestStatus === ConnectionTestStatus.CERT_ERROR
  ) {
    return { label: lastTestStatus, tone: StatusTone.CRITICAL };
  }
  if (status === ConnectionStatus.ERROR) {
    return { label: ConnectionStatus.ERROR, tone: StatusTone.CRITICAL };
  }
  if (lastTestStatus === ConnectionTestStatus.HEALTHY || status === ConnectionStatus.ACTIVE) {
    return { label: lastTestStatus ?? status, tone: StatusTone.HEALTHY };
  }
  return { label: lastTestStatus ?? status, tone: StatusTone.NEUTRAL };
}
