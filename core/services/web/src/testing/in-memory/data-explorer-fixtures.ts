import {
  CanonicalSyncEntityType,
  type DataEntityCatalogItem,
  DataEntityStorageTier,
  type EntityColumnDataTypeValue,
  EntityColumnDataType,
  KnownDataEntityKey,
} from '../../domain';

function col(
  key: string,
  label: string,
  dataType: EntityColumnDataTypeValue = EntityColumnDataType.STRING,
  opts?: { readonly primary?: boolean; readonly pii?: boolean; readonly sortable?: boolean },
) {
  return {
    key,
    label,
    dataType,
    primary: opts?.primary ?? false,
    pii: opts?.pii ?? false,
    filterable: true,
    sortable: opts?.sortable ?? true,
    hiddenByDefault: false,
  };
}

export const SEED_DATA_CATALOG: readonly DataEntityCatalogItem[] = [
  {
    entityKey: KnownDataEntityKey.METER_ASSETS,
    label: 'Meter Assets',
    canonicalEntityType: CanonicalSyncEntityType.METER_ASSET,
    primaryKey: 'meter_serial',
    storageTier: DataEntityStorageTier.POSTGRES,
    piiProtected: false,
    totalCount: 2,
    columns: [
      col('meter_serial', 'Meter Serial', EntityColumnDataType.STRING, { primary: true }),
      col('service_point_code', 'Service Point'),
      col('model_code', 'Model'),
      col('iana_timezone', 'Timezone'),
      col('lifecycle_status', 'Lifecycle Status', EntityColumnDataType.BADGE),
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
      col('account_number', 'Account Number', EntityColumnDataType.STRING, { primary: true }),
      col('full_name', 'Customer Name', EntityColumnDataType.STRING, { pii: true }),
      col('lifecycle_status', 'Lifecycle Status', EntityColumnDataType.BADGE),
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
      col('external_order_id', 'External Order ID', EntityColumnDataType.STRING, { primary: true }),
      col('order_type', 'Order Type', EntityColumnDataType.ENUM),
      col('service_point_id', 'Service Point'),
      col('status', 'Status', EntityColumnDataType.BADGE),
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
      col('external_event_id', 'External Event ID', EntityColumnDataType.STRING, { primary: true }),
      col('event_category', 'Category', EntityColumnDataType.BADGE),
      col('meter_serial', 'Meter Serial'),
      col('severity', 'Severity', EntityColumnDataType.BADGE),
      col('status', 'Status', EntityColumnDataType.BADGE),
      col('feeder_id', 'Feeder'),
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
      col('external_command_id', 'External Command ID', EntityColumnDataType.STRING, {
        primary: true,
      }),
      col('meter_serial', 'Meter Serial'),
      col('hes_vendor', 'HES Vendor', EntityColumnDataType.BADGE),
      col('status', 'Status', EntityColumnDataType.BADGE),
      col('outcome_reason_code', 'Outcome Reason', EntityColumnDataType.STRING, {
        sortable: false,
      }),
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
      col('meter_serial', 'Meter Serial', EntityColumnDataType.STRING, { primary: true }),
      col('obis_code', 'OBIS Code'),
      col('value', 'Value', EntityColumnDataType.NUMBER),
    ],
  },
];

export const SEED_ENTITY_ROWS_BY_KEY: Record<string, readonly Readonly<Record<string, unknown>>[]> =
  {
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
