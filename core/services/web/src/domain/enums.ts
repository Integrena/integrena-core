export const PlatformCapability = {
  OPS_VIEWER: 'ops:viewer',
  OPS_OPERATOR: 'ops:operator',
  OPS_REPLAY_ADMIN: 'ops:replay_admin',
  SECURITY_AUDITOR: 'security:auditor',
  PII_VIEWER: 'pii:viewer',
} as const;

export type PlatformCapabilityValue =
  (typeof PlatformCapability)[keyof typeof PlatformCapability];

export const StandardPlatformRole = {
  OPS_VIEWER: 'role_ops_viewer',
  OPS_OPERATOR: 'role_ops_operator',
  OPS_REPLAY_ADMIN: 'role_ops_replay_admin',
  SECURITY_AUDITOR: 'role_security_auditor',
  PII_VIEWER: 'role_pii_viewer',
} as const;

export type StandardPlatformRoleValue =
  (typeof StandardPlatformRole)[keyof typeof StandardPlatformRole];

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

export const MeterEventCategory = {
  OUTAGE: 'OUTAGE',
  TAMPER: 'TAMPER',
  POWER_QUALITY: 'POWER_QUALITY',
  HARDWARE: 'HARDWARE',
  COMMUNICATION: 'COMMUNICATION',
} as const;

export type MeterEventCategoryValue =
  (typeof MeterEventCategory)[keyof typeof MeterEventCategory];

export const MeterEventStatus = {
  OPEN: 'OPEN',
  ESCALATING: 'ESCALATING',
  ESCALATED: 'ESCALATED',
  RESOLVED: 'RESOLVED',
} as const;

export type MeterEventStatusValue = (typeof MeterEventStatus)[keyof typeof MeterEventStatus];

export const MeterEventSeverity = {
  SINGLE_METER: 'SINGLE_METER',
  TRANSFORMER: 'TRANSFORMER',
  FEEDER: 'FEEDER',
} as const;

export type MeterEventSeverityValue =
  (typeof MeterEventSeverity)[keyof typeof MeterEventSeverity];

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
  CONNECTION_ENTITY_REMOVE: 'CONNECTION_ENTITY_REMOVE',
  CONNECTION_SYNC_TRIGGER: 'CONNECTION_SYNC_TRIGGER',
  CONNECTION_SYNC_STOP: 'CONNECTION_SYNC_STOP',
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
  PII_RECORD_VIEW: 'PII_RECORD_VIEW',
  POLICY_CREATE: 'POLICY_CREATE',
  POLICY_UPDATE: 'POLICY_UPDATE',
  POLICY_DELETE: 'POLICY_DELETE',
  CALENDAR_EVENT_CREATE: 'CALENDAR_EVENT_CREATE',
  CALENDAR_EVENT_DELETE: 'CALENDAR_EVENT_DELETE',
  DISCONNECT_BATCH_CANCEL: 'DISCONNECT_BATCH_CANCEL',
  WEBHOOK_ENDPOINT_CREATE: 'WEBHOOK_ENDPOINT_CREATE',
  WEBHOOK_ENDPOINT_UPDATE: 'WEBHOOK_ENDPOINT_UPDATE',
  WEBHOOK_ENDPOINT_DELETE: 'WEBHOOK_ENDPOINT_DELETE',
  WEBHOOK_SECRET_ROTATE: 'WEBHOOK_SECRET_ROTATE',
  WEBHOOK_ROUTE_CREATE: 'WEBHOOK_ROUTE_CREATE',
  WEBHOOK_ROUTE_DELETE: 'WEBHOOK_ROUTE_DELETE',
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

export const KnownDataEntityKey = {
  CONSUMERS: 'consumers',
  PREMISES: 'premises',
  SERVICE_POINTS: 'service_points',
  METER_ASSETS: 'meter_assets',
  METER_HES_BINDINGS: 'meter_hes_bindings',
  GRID_TOPOLOGY: 'grid_topology',
  SERVICE_ORDERS: 'service_orders',
  WORK_ORDERS: 'work_orders',
  METER_EVENTS: 'meter_events',
  DEVICE_COMMANDS: 'device_commands',
  INTERVAL_READINGS: 'interval_readings',
} as const;

export type KnownDataEntityKeyValue =
  (typeof KnownDataEntityKey)[keyof typeof KnownDataEntityKey];

export const DataEntityStorageTier = {
  POSTGRES: 'POSTGRES',
  LAKEHOUSE_PARQUET: 'LAKEHOUSE_PARQUET',
} as const;

export type DataEntityStorageTierValue =
  (typeof DataEntityStorageTier)[keyof typeof DataEntityStorageTier];

export const EntityColumnDataType = {
  STRING: 'string',
  NUMBER: 'number',
  INTEGER: 'integer',
  BOOLEAN: 'boolean',
  ENUM: 'enum',
  BADGE: 'badge',
  TIMESTAMP: 'timestamp',
} as const;

export type EntityColumnDataTypeValue =
  (typeof EntityColumnDataType)[keyof typeof EntityColumnDataType];

export const ConnectionCategory = {
  HES: 'HES',
  MDM: 'MDM',
  ERP: 'ERP',
  OMS: 'OMS',
  GIS: 'GIS',
  EAM: 'EAM',
  MESSAGING: 'MESSAGING',
  GATEWAY: 'GATEWAY',
  GENERIC: 'GENERIC',
} as const;

export type ConnectionCategoryValue = (typeof ConnectionCategory)[keyof typeof ConnectionCategory];

export const ConnectionProtocol = {
  REST: 'REST',
  SOAP: 'SOAP',
  SFTP: 'SFTP',
  WEBHOOK: 'WEBHOOK',
  KAFKA: 'KAFKA',
} as const;

export type ConnectionProtocolValue = (typeof ConnectionProtocol)[keyof typeof ConnectionProtocol];

export const ConnectionAuthType = {
  NONE: 'NONE',
  BASIC: 'BASIC',
  BEARER_TOKEN: 'BEARER_TOKEN',
  MTLS: 'MTLS',
  OAUTH2_CC: 'OAUTH2_CC',
  API_KEY: 'API_KEY',
  HMAC: 'HMAC',
  SASL_PLAINTEXT: 'SASL_PLAINTEXT',
  SASL_SSL: 'SASL_SSL',
} as const;

export type ConnectionAuthTypeValue = (typeof ConnectionAuthType)[keyof typeof ConnectionAuthType];

export const AUTH_TYPES_REQUIRING_SECRET_REF: ReadonlySet<ConnectionAuthTypeValue> = new Set([
  ConnectionAuthType.BASIC,
  ConnectionAuthType.BEARER_TOKEN,
  ConnectionAuthType.OAUTH2_CC,
  ConnectionAuthType.API_KEY,
  ConnectionAuthType.HMAC,
  ConnectionAuthType.SASL_PLAINTEXT,
  ConnectionAuthType.SASL_SSL,
]);

export function authTypeRequiresSecretRef(authType: ConnectionAuthTypeValue): boolean {
  return AUTH_TYPES_REQUIRING_SECRET_REF.has(authType);
}

export interface ProtocolEndpointMeta {
  readonly inputType: 'text' | 'url';
  readonly label: string;
  readonly placeholder: string;
  readonly supportsDiscovery: boolean;
}

const PROTOCOL_ENDPOINT_META: Readonly<Record<ConnectionProtocolValue, ProtocolEndpointMeta>> = {
  [ConnectionProtocol.REST]: {
    inputType: 'url',
    label: 'Endpoint URL',
    placeholder: 'https://sap-isu.utility.internal/api',
    supportsDiscovery: true,
  },
  [ConnectionProtocol.SOAP]: {
    inputType: 'url',
    label: 'SOAP Endpoint URL',
    placeholder: 'https://hes.utility.internal/soap',
    supportsDiscovery: true,
  },
  [ConnectionProtocol.KAFKA]: {
    inputType: 'text',
    label: 'Bootstrap Servers',
    placeholder: 'redpanda:9092,redpanda-2:9092',
    supportsDiscovery: false,
  },
  [ConnectionProtocol.SFTP]: {
    inputType: 'text',
    label: 'SFTP Endpoint',
    placeholder: 'sftp://files.utility.internal:22/drops',
    supportsDiscovery: false,
  },
  [ConnectionProtocol.WEBHOOK]: {
    inputType: 'url',
    label: 'Ingress / Base URL',
    placeholder: 'https://api.utility.internal/api/v1/ingress/oracle-mdm',
    supportsDiscovery: false,
  },
};

export function getProtocolEndpointMeta(protocol: ConnectionProtocolValue): ProtocolEndpointMeta {
  return PROTOCOL_ENDPOINT_META[protocol];
}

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
  CONSUMER: 'CONSUMER',
  PREMISE: 'PREMISE',
  SERVICE_POINT: 'SERVICE_POINT',
  METER_ASSET: 'METER_ASSET',
  METER_HES_BINDING: 'METER_HES_BINDING',
  GRID_TOPOLOGY: 'GRID_TOPOLOGY',
  SERVICE_ORDER: 'SERVICE_ORDER',
  WORK_ORDER: 'WORK_ORDER',
  INTERVAL_READINGS: 'INTERVAL_READINGS',
} as const;

export type CanonicalSyncEntityTypeValue =
  (typeof CanonicalSyncEntityType)[keyof typeof CanonicalSyncEntityType];

const CANONICAL_TYPE_TO_DATA_KEY: Readonly<Record<string, string>> = {
  [CanonicalSyncEntityType.CONSUMER]: KnownDataEntityKey.CONSUMERS,
  [CanonicalSyncEntityType.PREMISE]: KnownDataEntityKey.PREMISES,
  [CanonicalSyncEntityType.SERVICE_POINT]: KnownDataEntityKey.SERVICE_POINTS,
  [CanonicalSyncEntityType.METER_ASSET]: KnownDataEntityKey.METER_ASSETS,
  [CanonicalSyncEntityType.METER_HES_BINDING]: KnownDataEntityKey.METER_HES_BINDINGS,
  [CanonicalSyncEntityType.GRID_TOPOLOGY]: KnownDataEntityKey.GRID_TOPOLOGY,
  [CanonicalSyncEntityType.SERVICE_ORDER]: KnownDataEntityKey.SERVICE_ORDERS,
  [CanonicalSyncEntityType.WORK_ORDER]: KnownDataEntityKey.WORK_ORDERS,
  [CanonicalSyncEntityType.INTERVAL_READINGS]: KnownDataEntityKey.INTERVAL_READINGS,
};

export function canonicalEntityTypeToDataKey(canonicalType: string): string | null {
  return CANONICAL_TYPE_TO_DATA_KEY[canonicalType.trim().toUpperCase()] ?? null;
}

export const SyncMode = {
  MANUAL: 'MANUAL',
  SCHEDULED: 'SCHEDULED',
  WEBHOOK: 'WEBHOOK',
} as const;

export type SyncModeValue = (typeof SyncMode)[keyof typeof SyncMode];

export const SyncStrategy = {
  INCREMENTAL: 'INCREMENTAL',
  FULL_REFRESH: 'FULL_REFRESH',
} as const;

export type SyncStrategyValue = (typeof SyncStrategy)[keyof typeof SyncStrategy];

export const SyncFromWindow = {
  ALL: 'ALL',
  LAST_30D: 'LAST_30D',
  LAST_7D: 'LAST_7D',
  LAST_24H: 'LAST_24H',
  CUSTOM: 'CUSTOM',
} as const;

export type SyncFromWindowValue = (typeof SyncFromWindow)[keyof typeof SyncFromWindow];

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
  PARTIAL: 'PARTIAL',
  FAILED: 'FAILED',
  CANCELED: 'CANCELED',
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

export const WorkflowCategory = {
  BUSINESS: 'BUSINESS',
  CONNECTION_SYNC: 'CONNECTION_SYNC',
  SYSTEM: 'SYSTEM',
} as const;

export type WorkflowCategoryValue = (typeof WorkflowCategory)[keyof typeof WorkflowCategory];

export const WorkflowTriggerKind = {
  STREAM: 'STREAM',
  SCHEDULED: 'SCHEDULED',
  MANUAL: 'MANUAL',
  WEBHOOK: 'WEBHOOK',
  EVENT: 'EVENT',
} as const;

export type WorkflowTriggerKindValue =
  (typeof WorkflowTriggerKind)[keyof typeof WorkflowTriggerKind];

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

export const CalendarEventKind = {
  PUBLIC_HOLIDAY: 'PUBLIC_HOLIDAY',
  FESTIVAL: 'FESTIVAL',
  WEATHER_MORATORIUM: 'WEATHER_MORATORIUM',
  UTILITY_BLACKOUT: 'UTILITY_BLACKOUT',
} as const;

export type CalendarEventKindValue = (typeof CalendarEventKind)[keyof typeof CalendarEventKind];

export const PolicyFieldType = {
  STRING: 'STRING',
  INTEGER: 'INTEGER',
  BOOLEAN: 'BOOLEAN',
  TIME_HHMM: 'TIME_HHMM',
  WEEKDAYS: 'WEEKDAYS',
  TIME_RANGES: 'TIME_RANGES',
  SELECT: 'SELECT',
} as const;

export type PolicyFieldTypeValue = (typeof PolicyFieldType)[keyof typeof PolicyFieldType];

export const WebhookVerificationStrategy = {
  HMAC_SHA256: 'HMAC_SHA256',
  BEARER_TOKEN: 'BEARER_TOKEN',
  SHARED_HEADER_SECRET: 'SHARED_HEADER_SECRET',
  MUTUAL_TLS: 'MUTUAL_TLS',
} as const;

export type WebhookVerificationStrategyValue =
  (typeof WebhookVerificationStrategy)[keyof typeof WebhookVerificationStrategy];

export const WebhookPayloadSemantic = {
  DATA: 'DATA',
  COMMAND: 'COMMAND',
} as const;

export type WebhookPayloadSemanticValue =
  (typeof WebhookPayloadSemantic)[keyof typeof WebhookPayloadSemantic];

export const WebhookDispatchMode = {
  SYNC_ENTITY: 'SYNC_ENTITY',
  START_WORKFLOW: 'START_WORKFLOW',
  SIGNAL_WORKFLOW: 'SIGNAL_WORKFLOW',
} as const;

export type WebhookDispatchModeValue =
  (typeof WebhookDispatchMode)[keyof typeof WebhookDispatchMode];
