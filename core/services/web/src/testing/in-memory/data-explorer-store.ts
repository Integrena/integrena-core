import { type ApiProblem, ok, type Result } from '@integrena/ui/network';
import {
  type DataEntityCatalogItem,
  type DataEntityRecordDetail,
  type DataEntityRecordsPage,
  KnownDataEntityKey,
  type OrphanQualityReport,
} from '../../domain';
import type { ListEntityRecordsParams } from '../../ports';
import type { InMemoryRepoContext } from './context';
import { SEED_DATA_CATALOG, SEED_ENTITY_ROWS_BY_KEY } from './data-explorer-fixtures';

export class InMemoryDataExplorerStore {
  private readonly ctx: InMemoryRepoContext;

  constructor(ctx: InMemoryRepoContext) {
    this.ctx = ctx;
  }

  public async listDataEntities(): Promise<Result<readonly DataEntityCatalogItem[], ApiProblem>> {
    const forced = this.ctx.consumeForcedError<readonly DataEntityCatalogItem[]>();
    if (forced) return forced;
    return ok(SEED_DATA_CATALOG);
  }

  public async listDataEntityRecords(
    params: ListEntityRecordsParams,
  ): Promise<Result<DataEntityRecordsPage, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<DataEntityRecordsPage>();
    if (forced) return forced;
    const spec =
      SEED_DATA_CATALOG.find((item) => item.entityKey === params.entityKey) ?? SEED_DATA_CATALOG[0]!;
    let filtered = SEED_ENTITY_ROWS_BY_KEY[spec.entityKey] ?? [];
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

  public async getDataEntityRecordDetail(
    entityKey: string,
    recordId: string,
  ): Promise<Result<DataEntityRecordDetail, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<DataEntityRecordDetail>();
    if (forced) return forced;
    return ok(this.buildRecordDetailFixture(entityKey, recordId));
  }

  public buildRecordDetailFixture(entityKey: string, recordId: string): DataEntityRecordDetail {
    const spec =
      SEED_DATA_CATALOG.find((item) => item.entityKey === entityKey) ?? SEED_DATA_CATALOG[0]!;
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

  public async getOrphanQualityReport(): Promise<Result<OrphanQualityReport, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<OrphanQualityReport>();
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
}
