import type { QuarantineRow } from '../../../domain';

export const ALL_QUARANTINE_REASONS = '__ALL__';

function escapeCsvCell(raw: string | number | null | undefined): string {
  if (raw === null || raw === undefined) {
    return '""';
  }
  const str = String(raw);
  // Mitigate spreadsheet formula injection (OWASP CSV injection)
  const safe = /^[=+\-@\t\r]/.test(str) ? `'${str}` : str;
  return `"${safe.replaceAll('"', '""')}"`;
}

export function buildQuarantineCsv(rows: readonly QuarantineRow[]): string {
  const header = [
    'meter_serial',
    'reason_code',
    'remediation_hint',
    'interval_start_utc',
    'obis_code',
    'raw_value',
    'detail',
    'raw_byte_offset',
    'raw_byte_length',
  ];
  const lines = [
    header.join(','),
    ...rows.map((row) =>
      [
        escapeCsvCell(row.meterSerial),
        escapeCsvCell(row.reasonCode),
        escapeCsvCell(row.remediationHint),
        escapeCsvCell(row.intervalStartUtc),
        escapeCsvCell(row.obisCode),
        escapeCsvCell(row.rawValue),
        escapeCsvCell(row.detail),
        escapeCsvCell(row.rawByteOffset),
        escapeCsvCell(row.rawByteLength),
      ].join(','),
    ),
  ];
  return lines.join('\n');
}
