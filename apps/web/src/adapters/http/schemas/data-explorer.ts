import { z } from 'zod';
import { DataEntityStorageTier, EntityColumnDataType } from '../../../domain';
import {
  LineageBatchSummaryWireSchema,
  LineageDeliverySummaryWireSchema,
  LineageTraceItemWireSchema,
  RecordRawEventLineageWireSchema,
} from './common';

export const EntityColumnDataTypeSchema = z.enum([
  EntityColumnDataType.STRING,
  EntityColumnDataType.NUMBER,
  EntityColumnDataType.INTEGER,
  EntityColumnDataType.BOOLEAN,
  EntityColumnDataType.TIMESTAMP,
  EntityColumnDataType.ENUM,
  EntityColumnDataType.BADGE,
]);

export const DataEntityStorageTierSchema = z.enum([
  DataEntityStorageTier.POSTGRES,
  DataEntityStorageTier.LAKEHOUSE_PARQUET,
]);

export const EntityColumnSchemaWireSchema = z.object({
  key: z.string(),
  label: z.string(),
  data_type: EntityColumnDataTypeSchema,
  primary: z.boolean(),
  pii: z.boolean(),
  filterable: z.boolean(),
  sortable: z.boolean(),
  hidden_by_default: z.boolean(),
});

export const DataEntityCatalogItemWireSchema = z.object({
  entity_key: z.string(),
  label: z.string(),
  canonical_entity_type: z.string(),
  primary_key: z.string(),
  storage_tier: DataEntityStorageTierSchema,
  pii_protected: z.boolean(),
  total_count: z.number(),
  columns: z.array(EntityColumnSchemaWireSchema),
});

export const DataEntitiesCatalogWireSchema = z.object({
  entities: z.array(DataEntityCatalogItemWireSchema),
});

export const DataEntityRecordsWireSchema = z.object({
  entity_key: z.string(),
  label: z.string(),
  total_count: z.number(),
  limit: z.number(),
  offset: z.number(),
  pii_masked: z.boolean(),
  columns: z.array(EntityColumnSchemaWireSchema),
  rows: z.array(z.record(z.string(), z.unknown())),
});

export const DataEntityRecordDetailWireSchema = z.object({
  entity_key: z.string(),
  record_id: z.string(),
  pii_masked: z.boolean(),
  columns: z.array(EntityColumnSchemaWireSchema),
  data: z.record(z.string(), z.unknown()),
  lineage: z.object({
    meter_serial: z.string().nullable().optional(),
    service_point_code: z.string().nullable(),
    account_number: z.string().nullable(),
    premise_code: z.string().nullable(),
    hes_vendor: z.string().nullable(),
    hes_endpoint_key: z.string().nullable(),
    hes_device_id: z.string().nullable(),
    substation_id: z.string().nullable(),
    feeder_id: z.string().nullable(),
    transformer_id: z.string().nullable(),
    raw_event: RecordRawEventLineageWireSchema.nullable(),
    batches: z.array(LineageBatchSummaryWireSchema),
    deliveries: z.array(LineageDeliverySummaryWireSchema),
    gem_entries: z.array(
      z.object({
        external_system: z.string(),
        external_id: z.string(),
        entity_type: z.string(),
      }),
    ),
    traces: z.array(LineageTraceItemWireSchema),
    workflow_id: z.string().nullable().optional(),
  }),
});

export const OrphanQualityCheckWireSchema = z.object({
  check_key: z.string(),
  label: z.string(),
  source_entity_key: z.string(),
  target_entity_key: z.string(),
  orphan_count: z.number(),
  sample_keys: z.array(z.string()),
});

export const OrphanQualityWireSchema = z.object({
  total_orphan_count: z.number(),
  checks: z.array(OrphanQualityCheckWireSchema),
});
