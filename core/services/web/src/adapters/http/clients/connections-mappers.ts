import type {
  ConnectionEntityConfig,
  ConnectionHealthItem,
  ConnectionSpec,
  SyncRun,
} from '../../../domain';
import type {
  ConnectionEntityWireSchema,
  ConnectionHealthItemWireSchema,
  ConnectionSpecWireSchema,
  SyncRunWireSchema,
} from '../schemas';

export function mapConnectionSpec(
  w: ReturnType<typeof ConnectionSpecWireSchema.parse>,
): ConnectionSpec {
  return {
    id: w.id,
    slug: w.slug,
    name: w.name,
    category: w.category,
    vendor: w.vendor,
    protocol: w.protocol,
    endpointUrl: w.endpoint_url,
    authType: w.auth_type,
    secretRef: w.secret_ref,
    mtlsCertPath: w.mtls_cert_path,
    status: w.status,
    publicConfigJson: w.public_config_json,
    lastTestedAtUtc: w.last_tested_at_utc,
    lastTestStatus: w.last_test_status,
    createdAtUtc: w.created_at_utc,
    updatedAtUtc: w.updated_at_utc,
  };
}

export function mapConnectionHealth(
  w: ReturnType<typeof ConnectionHealthItemWireSchema.parse>,
): ConnectionHealthItem {
  return {
    connectionId: w.connection_id,
    name: w.name,
    vendor: w.vendor,
    protocol: w.protocol,
    endpointUrl: w.endpoint_url,
    reachable: w.reachable,
    circuitState: w.circuit_state,
    certStatus: w.cert_status,
    certExpiresAtUtc: w.cert_expires_at_utc,
    certDaysRemaining: w.cert_days_remaining,
    certSubject: w.cert_subject,
    detail: w.detail,
  };
}

export function mapConnectionEntity(
  w: ReturnType<typeof ConnectionEntityWireSchema.parse>,
): ConnectionEntityConfig {
  return {
    id: w.id,
    connectionId: w.connection_id,
    sourceEntityName: w.source_entity_name,
    canonicalEntityType: w.canonical_entity_type,
    isEnabled: w.is_enabled,
    syncMode: w.sync_mode,
    syncStrategy: w.sync_strategy,
    syncFrom: w.sync_from,
    syncFromAtUtc: w.sync_from_at_utc,
    scheduleInterval: w.schedule_interval,
    temporalScheduleId: w.temporal_schedule_id,
    entitySchema: w.entity_schema,
    checkpointCursor: w.checkpoint_cursor,
    totalRecordsSynced: w.total_records_synced,
    lastSyncedAtUtc: w.last_synced_at_utc,
    updatedAtUtc: w.updated_at_utc,
  };
}

export function mapSyncRun(w: ReturnType<typeof SyncRunWireSchema.parse>): SyncRun {
  return {
    id: w.id,
    connectionEntityId: w.connection_entity_id,
    triggerType: w.trigger_type,
    syncStrategy: w.sync_strategy,
    status: w.status,
    temporalWorkflowId: w.temporal_workflow_id,
    correlationId: w.correlation_id,
    recordsFetched: w.records_fetched,
    recordsSynced: w.records_synced,
    recordsFailed: w.records_failed,
    errorDetail: w.error_detail,
    startedAtUtc: w.started_at_utc,
    completedAtUtc: w.completed_at_utc,
  };
}
