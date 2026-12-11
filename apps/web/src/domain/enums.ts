export const UtilityCapability = {
  OPS_VIEWER: 'ops:viewer',
  OPS_OPERATOR: 'ops:operator',
  OPS_REPLAY_ADMIN: 'ops:replay_admin',
  SECURITY_AUDITOR: 'security:auditor',
} as const;

export type UtilityCapabilityValue = (typeof UtilityCapability)[keyof typeof UtilityCapability];

export const StandardUtilityRole = {
  OPS_VIEWER: 'role_ops_viewer',
  OPS_OPERATOR: 'role_ops_operator',
  OPS_REPLAY_ADMIN: 'role_ops_replay_admin',
  SECURITY_AUDITOR: 'role_security_auditor',
} as const;

export type StandardUtilityRoleValue =
  (typeof StandardUtilityRole)[keyof typeof StandardUtilityRole];

export const BatchStatus = {
  RECEIVED: 'RECEIVED',
  PROCESSING: 'PROCESSING',
  NORMALIZED: 'NORMALIZED',
  DELIVERED: 'DELIVERED',
  FAILED: 'FAILED',
} as const;

export type BatchStatusValue = (typeof BatchStatus)[keyof typeof BatchStatus];

export const DeliveryMode = {
  STREAMING: 'STREAMING',
  CONSOLIDATED: 'CONSOLIDATED',
} as const;

export type DeliveryModeValue = (typeof DeliveryMode)[keyof typeof DeliveryMode];

export const ExtractionJobStatus = {
  RUNNING: 'RUNNING',
  COMPLETED: 'COMPLETED',
  PARTIAL_SLA: 'PARTIAL_SLA',
  FAILED: 'FAILED',
} as const;

export type ExtractionJobStatusValue =
  (typeof ExtractionJobStatus)[keyof typeof ExtractionJobStatus];

export const ExtractionSliceStatus = {
  PENDING: 'PENDING',
  DISPATCHED: 'DISPATCHED',
  RECEIVED: 'RECEIVED',
  DELIVERED: 'DELIVERED',
  FAILED: 'FAILED',
} as const;

export type ExtractionSliceStatusValue =
  (typeof ExtractionSliceStatus)[keyof typeof ExtractionSliceStatus];

export const DeliveryTransport = {
  KAFKA: 'KAFKA',
  OBJECT_CLAIM_CHECK: 'OBJECT_CLAIM_CHECK',
  SOAP: 'SOAP',
  REST: 'REST',
  SFTP: 'SFTP',
} as const;

export type DeliveryTransportValue =
  (typeof DeliveryTransport)[keyof typeof DeliveryTransport];

export const DeliveryStatus = {
  IN_FLIGHT: 'IN_FLIGHT',
  DELIVERED: 'DELIVERED',
  RETRYING: 'RETRYING',
  FAILED: 'FAILED',
} as const;

export type DeliveryStatusValue = (typeof DeliveryStatus)[keyof typeof DeliveryStatus];

export const OutageStatus = {
  OPEN: 'OPEN',
  ESCALATING: 'ESCALATING',
  ESCALATED: 'ESCALATED',
  RESTORED: 'RESTORED',
} as const;

export type OutageStatusValue = (typeof OutageStatus)[keyof typeof OutageStatus];

export const OutageSeverity = {
  SINGLE_METER: 'SINGLE_METER',
  TRANSFORMER: 'TRANSFORMER',
  FEEDER: 'FEEDER',
} as const;

export type OutageSeverityValue = (typeof OutageSeverity)[keyof typeof OutageSeverity];

export const CertExpiryStatus = {
  HEALTHY: 'HEALTHY',
  WARNING: 'WARNING',
  CRITICAL: 'CRITICAL',
  EXPIRED: 'EXPIRED',
  NOT_CONFIGURED: 'NOT_CONFIGURED',
  ERROR: 'ERROR',
} as const;

export type CertExpiryStatusValue = (typeof CertExpiryStatus)[keyof typeof CertExpiryStatus];

export const CircuitBreakerState = {
  CLOSED: 'CLOSED',
  HALF_OPEN: 'HALF_OPEN',
  OPEN: 'OPEN',
} as const;

export type CircuitBreakerStateValue =
  (typeof CircuitBreakerState)[keyof typeof CircuitBreakerState];

export const DiagnosisSeverity = {
  ERROR: 'ERROR',
  WARNING: 'WARNING',
  INFO: 'INFO',
  HEALTHY: 'HEALTHY',
} as const;

export type DiagnosisSeverityValue = (typeof DiagnosisSeverity)[keyof typeof DiagnosisSeverity];

export const ReplayStage = {
  STAGE_0_SOURCE_REFETCH: 'STAGE_0_SOURCE_REFETCH',
  STAGE_1_BRONZE_RAW: 'STAGE_1_BRONZE_RAW',
  STAGE_2_QUARANTINE: 'STAGE_2_QUARANTINE',
  STAGE_3_SILVER_EGRESS: 'STAGE_3_SILVER_EGRESS',
} as const;

export type ReplayStageValue = (typeof ReplayStage)[keyof typeof ReplayStage];

export const ReplayTargetType = {
  BATCH: 'BATCH',
  SLICE: 'SLICE',
  METER: 'METER',
  RECORD: 'RECORD',
} as const;

export type ReplayTargetTypeValue = (typeof ReplayTargetType)[keyof typeof ReplayTargetType];

export const ReplayStatus = {
  INITIATED: 'INITIATED',
  IN_FLIGHT: 'IN_FLIGHT',
  COMPLETED: 'COMPLETED',
  FAILED: 'FAILED',
} as const;

export type ReplayStatusValue = (typeof ReplayStatus)[keyof typeof ReplayStatus];

export const OperatorAuditAction = {
  QUARANTINE_REPROCESS: 'QUARANTINE_REPROCESS',
  EXTRACTION_SLICE_REPLAY: 'EXTRACTION_SLICE_REPLAY',
  DELIVERY_REPLAY: 'DELIVERY_REPLAY',
  REPLAY_EXECUTE: 'REPLAY_EXECUTE',
  CONNECTION_CREATE: 'CONNECTION_CREATE',
  CONNECTION_UPDATE: 'CONNECTION_UPDATE',
  CONNECTION_DELETE: 'CONNECTION_DELETE',
  CONNECTION_ENTITY_UPDATE: 'CONNECTION_ENTITY_UPDATE',
  CONNECTION_SYNC_TRIGGER: 'CONNECTION_SYNC_TRIGGER',
  CONNECTION_CHECKPOINT_RESET: 'CONNECTION_CHECKPOINT_RESET',
  WORKFLOW_CANCEL: 'WORKFLOW_CANCEL',
  WORKFLOW_TERMINATE: 'WORKFLOW_TERMINATE',
  SCHEDULE_PAUSE: 'SCHEDULE_PAUSE',
  SCHEDULE_UNPAUSE: 'SCHEDULE_UNPAUSE',
  SCHEDULE_TRIGGER: 'SCHEDULE_TRIGGER',
  NOTIFICATION_DELIVERY_RETRY: 'NOTIFICATION_DELIVERY_RETRY',
  NOTIFICATION_ROUTE_UPSERT: 'NOTIFICATION_ROUTE_UPSERT',
  NOTIFICATION_ROUTE_DELETE: 'NOTIFICATION_ROUTE_DELETE',
  NOTIFICATION_TEST_SEND: 'NOTIFICATION_TEST_SEND',
  NOTIFICATION_PREFERENCE_UPDATE: 'NOTIFICATION_PREFERENCE_UPDATE',
} as const;

export type OperatorAuditActionValue =
  (typeof OperatorAuditAction)[keyof typeof OperatorAuditAction];

export const QuarantineReasonCode = {
  UNKNOWN_METER_ASSET: 'UNKNOWN_METER_ASSET',
  INVALID_TIMESTAMP: 'INVALID_TIMESTAMP',
  AMBIGUOUS_DST_MISSING_OFFSET: 'AMBIGUOUS_DST_MISSING_OFFSET',
  NEGATIVE_CONSUMPTION_VALUE: 'NEGATIVE_CONSUMPTION_VALUE',
  IMPLAUSIBLE_SPIKE_THRESHOLD: 'IMPLAUSIBLE_SPIKE_THRESHOLD',
  UNSUPPORTED_UNIT_OR_OBIS: 'UNSUPPORTED_UNIT_OR_OBIS',
  MALFORMED_RECORD_SCHEMA: 'MALFORMED_RECORD_SCHEMA',
} as const;

export type QuarantineReasonCodeValue =
  (typeof QuarantineReasonCode)[keyof typeof QuarantineReasonCode];

export const ExplorerEntityType = {
  METER_ASSET: 'meter_asset',
  SERVICE_ORDER: 'service_order',
  WORK_ORDER: 'work_order',
  SILVER_INTERVAL: 'silver_interval',
} as const;

export type ExplorerEntityTypeValue =
  (typeof ExplorerEntityType)[keyof typeof ExplorerEntityType];

export const PipelineStageStatus = {
  SUCCEEDED: 'SUCCEEDED',
  FAILED: 'FAILED',
  QUARANTINED: 'QUARANTINED',
  IN_FLIGHT: 'IN_FLIGHT',
  PENDING: 'PENDING',
  SKIPPED: 'SKIPPED',
} as const;

export type PipelineStageStatusValue =
  (typeof PipelineStageStatus)[keyof typeof PipelineStageStatus];

export const ConnectionCategory = {
  HES: 'HES',
  MDM: 'MDM',
  ERP: 'ERP',
  OMS: 'OMS',
  GENERIC: 'GENERIC',
} as const;

export type ConnectionCategoryValue = (typeof ConnectionCategory)[keyof typeof ConnectionCategory];

export const ConnectionProtocol = {
  REST: 'REST',
  SOAP: 'SOAP',
  SFTP: 'SFTP',
  WEBHOOK: 'WEBHOOK',
} as const;

export type ConnectionProtocolValue = (typeof ConnectionProtocol)[keyof typeof ConnectionProtocol];

export const ConnectionAuthType = {
  NONE: 'NONE',
  MTLS: 'MTLS',
  OAUTH2_CC: 'OAUTH2_CC',
  API_KEY: 'API_KEY',
  HMAC: 'HMAC',
} as const;

export type ConnectionAuthTypeValue = (typeof ConnectionAuthType)[keyof typeof ConnectionAuthType];

export const ConnectionStatus = {
  ACTIVE: 'ACTIVE',
  DISABLED: 'DISABLED',
  ERROR: 'ERROR',
} as const;

export type ConnectionStatusValue = (typeof ConnectionStatus)[keyof typeof ConnectionStatus];

export const ConnectionTestStatus = {
  HEALTHY: 'HEALTHY',
  UNREACHABLE: 'UNREACHABLE',
  CERT_ERROR: 'CERT_ERROR',
} as const;

export type ConnectionTestStatusValue =
  (typeof ConnectionTestStatus)[keyof typeof ConnectionTestStatus];

export const CanonicalSyncEntityType = {
  METER_ASSET: 'METER_ASSET',
  SERVICE_ORDER: 'SERVICE_ORDER',
  WORK_ORDER: 'WORK_ORDER',
  INTERVAL_READINGS: 'INTERVAL_READINGS',
} as const;

export type CanonicalSyncEntityTypeValue =
  (typeof CanonicalSyncEntityType)[keyof typeof CanonicalSyncEntityType];

export const SyncMode = {
  MANUAL: 'MANUAL',
  SCHEDULED: 'SCHEDULED',
  WEBHOOK: 'WEBHOOK',
} as const;

export type SyncModeValue = (typeof SyncMode)[keyof typeof SyncMode];

export const SyncTriggerType = {
  MANUAL: 'MANUAL',
  SCHEDULED: 'SCHEDULED',
  WEBHOOK: 'WEBHOOK',
} as const;

export type SyncTriggerTypeValue = (typeof SyncTriggerType)[keyof typeof SyncTriggerType];

export const SyncRunStatus = {
  QUEUED: 'QUEUED',
  RUNNING: 'RUNNING',
  COMPLETED: 'COMPLETED',
  FAILED: 'FAILED',
} as const;

export type SyncRunStatusValue = (typeof SyncRunStatus)[keyof typeof SyncRunStatus];

export const WorkflowExecutionStatus = {
  RUNNING: 'RUNNING',
  COMPLETED: 'COMPLETED',
  FAILED: 'FAILED',
  CANCELED: 'CANCELED',
  TERMINATED: 'TERMINATED',
  CONTINUED_AS_NEW: 'CONTINUED_AS_NEW',
  TIMED_OUT: 'TIMED_OUT',
  UNKNOWN: 'UNKNOWN',
} as const;

export type WorkflowExecutionStatusValue =
  (typeof WorkflowExecutionStatus)[keyof typeof WorkflowExecutionStatus];

export const NotificationChannel = {
  IN_APP: 'IN_APP',
  EMAIL: 'EMAIL',
  WEBHOOK: 'WEBHOOK',
  SLACK: 'SLACK',
  TEAMS: 'TEAMS',
  PAGERDUTY: 'PAGERDUTY',
  LOCAL_SINK: 'LOCAL_SINK',
} as const;

export type NotificationChannelValue =
  (typeof NotificationChannel)[keyof typeof NotificationChannel];

export const NotificationSeverity = {
  INFO: 'INFO',
  WARNING: 'WARNING',
  HIGH: 'HIGH',
  CRITICAL: 'CRITICAL',
} as const;

export type NotificationSeverityValue =
  (typeof NotificationSeverity)[keyof typeof NotificationSeverity];

export const NotificationDeliveryStatus = {
  PENDING: 'PENDING',
  DELIVERED: 'DELIVERED',
  FAILED: 'FAILED',
} as const;

export type NotificationDeliveryStatusValue =
  (typeof NotificationDeliveryStatus)[keyof typeof NotificationDeliveryStatus];

export const AlertCategory = {
  OUTAGE: 'OUTAGE',
  DATA_QUALITY: 'DATA_QUALITY',
  SYNC: 'SYNC',
  REPLAY: 'REPLAY',
  SECURITY: 'SECURITY',
  SYSTEM: 'SYSTEM',
} as const;

export type AlertCategoryValue = (typeof AlertCategory)[keyof typeof AlertCategory];
