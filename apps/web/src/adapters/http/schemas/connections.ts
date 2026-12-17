import { z } from 'zod';
import {
  CertExpiryStatus,
  CircuitBreakerState,
  ConnectionAuthType,
  ConnectionCategory,
  ConnectionProtocol,
  ConnectionStatus,
  ConnectionTestStatus,
  SyncFromWindow,
  SyncMode,
  SyncRunStatus,
  SyncStrategy,
  SyncTriggerType,
} from '../../../domain';
import { CanonicalSyncEntityTypeSchema } from './common';

export const ConnectionHealthItemWireSchema = z.object({
  connection_id: z.string(),
  name: z.string(),
  vendor: z.string(),
  protocol: z.string(),
  endpoint_url: z.string(),
  reachable: z.boolean(),
  circuit_state: z.enum([
    CircuitBreakerState.CLOSED,
    CircuitBreakerState.HALF_OPEN,
    CircuitBreakerState.OPEN,
  ]),
  cert_status: z.enum([
    CertExpiryStatus.HEALTHY,
    CertExpiryStatus.WARNING,
    CertExpiryStatus.CRITICAL,
    CertExpiryStatus.EXPIRED,
    CertExpiryStatus.NOT_CONFIGURED,
    CertExpiryStatus.ERROR,
  ]),
  cert_expires_at_utc: z.string().nullable(),
  cert_days_remaining: z.number().nullable(),
  cert_subject: z.string().nullable(),
  detail: z.string().nullable(),
});

const ConnectionCategorySchema = z.enum([
  ConnectionCategory.HES,
  ConnectionCategory.MDM,
  ConnectionCategory.ERP,
  ConnectionCategory.OMS,
  ConnectionCategory.GIS,
  ConnectionCategory.EAM,
  ConnectionCategory.MESSAGING,
  ConnectionCategory.GATEWAY,
  ConnectionCategory.GENERIC,
]);

const ConnectionProtocolSchema = z.enum([
  ConnectionProtocol.REST,
  ConnectionProtocol.SOAP,
  ConnectionProtocol.SFTP,
  ConnectionProtocol.WEBHOOK,
  ConnectionProtocol.KAFKA,
]);

const ConnectionAuthTypeSchema = z.enum([
  ConnectionAuthType.NONE,
  ConnectionAuthType.BASIC,
  ConnectionAuthType.BEARER_TOKEN,
  ConnectionAuthType.MTLS,
  ConnectionAuthType.OAUTH2_CC,
  ConnectionAuthType.API_KEY,
  ConnectionAuthType.HMAC,
  ConnectionAuthType.SASL_PLAINTEXT,
  ConnectionAuthType.SASL_SSL,
]);

const ConnectionStatusSchema = z.enum([
  ConnectionStatus.ACTIVE,
  ConnectionStatus.DISABLED,
  ConnectionStatus.ERROR,
]);

const ConnectionTestStatusSchema = z.enum([
  ConnectionTestStatus.HEALTHY,
  ConnectionTestStatus.UNREACHABLE,
  ConnectionTestStatus.CERT_ERROR,
]);

const SyncModeSchema = z.enum([SyncMode.MANUAL, SyncMode.SCHEDULED, SyncMode.WEBHOOK]);

const SyncStrategySchema = z.enum([SyncStrategy.INCREMENTAL, SyncStrategy.FULL_REFRESH]);

const SyncFromWindowSchema = z.enum([
  SyncFromWindow.ALL,
  SyncFromWindow.LAST_30D,
  SyncFromWindow.LAST_7D,
  SyncFromWindow.LAST_24H,
  SyncFromWindow.CUSTOM,
]);

const SyncTriggerTypeSchema = z.enum([
  SyncTriggerType.MANUAL,
  SyncTriggerType.SCHEDULED,
  SyncTriggerType.WEBHOOK,
]);

const SyncRunStatusSchema = z.enum([
  SyncRunStatus.QUEUED,
  SyncRunStatus.RUNNING,
  SyncRunStatus.COMPLETED,
  SyncRunStatus.PARTIAL,
  SyncRunStatus.FAILED,
  SyncRunStatus.CANCELED,
]);

export const ConnectorCatalogItemWireSchema = z.object({
  vendor: z.string(),
  name: z.string(),
  category: ConnectionCategorySchema,
  protocol: ConnectionProtocolSchema,
  description: z.string(),
  default_auth_type: ConnectionAuthTypeSchema,
  supports_discovery: z.boolean(),
  supports_webhooks: z.boolean(),
  sample_endpoint_url: z.string(),
});

export const ConnectorCatalogWireSchema = z.object({
  items: z.array(ConnectorCatalogItemWireSchema),
});

export const ConnectionSpecWireSchema = z.object({
  id: z.string(),
  slug: z.string(),
  name: z.string(),
  category: ConnectionCategorySchema,
  vendor: z.string(),
  protocol: ConnectionProtocolSchema,
  endpoint_url: z.string(),
  auth_type: ConnectionAuthTypeSchema,
  secret_ref: z.string().nullable(),
  mtls_cert_path: z.string().nullable(),
  status: ConnectionStatusSchema,
  public_config_json: z.record(z.string(), z.unknown()),
  last_tested_at_utc: z.string().nullable(),
  last_test_status: ConnectionTestStatusSchema.nullable(),
  created_at_utc: z.string(),
  updated_at_utc: z.string(),
});

export const ActiveConnectionCardWireSchema = z.object({
  connection: ConnectionSpecWireSchema,
  entity_count: z.number(),
  enabled_entity_count: z.number(),
  total_records_synced: z.number(),
  last_synced_at_utc: z.string().nullable(),
  health: ConnectionHealthItemWireSchema.nullable(),
});

export const ConnectionListWireSchema = z.object({
  items: z.array(ActiveConnectionCardWireSchema),
});

export const ConnectionEntityWireSchema = z.object({
  id: z.string(),
  connection_id: z.string(),
  source_entity_name: z.string(),
  canonical_entity_type: CanonicalSyncEntityTypeSchema,
  is_enabled: z.boolean(),
  sync_mode: SyncModeSchema,
  sync_strategy: SyncStrategySchema,
  sync_from: SyncFromWindowSchema,
  sync_from_at_utc: z.string().nullable(),
  schedule_interval: z.string().nullable(),
  temporal_schedule_id: z.string().nullable(),
  entity_schema: z.record(z.string(), z.unknown()),
  checkpoint_cursor: z.string().nullable(),
  total_records_synced: z.number(),
  last_synced_at_utc: z.string().nullable(),
  updated_at_utc: z.string(),
});

export const ConnectionEntitiesWireSchema = z.object({
  items: z.array(ConnectionEntityWireSchema),
});

export const StopEntitySyncWireSchema = z.object({
  entity: ConnectionEntityWireSchema,
  canceled_run_ids: z.array(z.string()),
  schedule_cleared: z.boolean(),
});

export const SyncRunWireSchema = z.object({
  id: z.string(),
  connection_entity_id: z.string(),
  trigger_type: SyncTriggerTypeSchema,
  sync_strategy: SyncStrategySchema,
  status: SyncRunStatusSchema,
  temporal_workflow_id: z.string().nullable(),
  correlation_id: z.string(),
  records_fetched: z.number(),
  records_synced: z.number(),
  records_failed: z.number(),
  error_detail: z.string().nullable(),
  started_at_utc: z.string(),
  completed_at_utc: z.string().nullable(),
});

export const SyncRunsListWireSchema = z.object({
  items: z.array(SyncRunWireSchema),
});

export const ConnectionDetailWireSchema = z.object({
  connection: ConnectionSpecWireSchema,
  entities: z.array(ConnectionEntityWireSchema),
  recent_runs: z.array(SyncRunWireSchema),
  health: ConnectionHealthItemWireSchema.nullable(),
});

export const ConnectionTestWireSchema = z.object({
  connection: ConnectionSpecWireSchema,
  status: ConnectionTestStatusSchema,
  detail: z.string(),
  tested_at_utc: z.string(),
});

export const DiscoverEntitiesWireSchema = z.object({
  connection_id: z.string(),
  items: z.array(
    z.object({
      name: z.string(),
      canonical_entity_type: CanonicalSyncEntityTypeSchema.nullable(),
      primary_key: z.string(),
      description: z.string(),
      fields: z.array(
        z.object({
          name: z.string(),
          field_type: z.string(),
          nullable: z.boolean(),
        }),
      ),
      already_selected: z.boolean(),
    }),
  ),
});
