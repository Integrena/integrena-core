import { StatusTone } from '@integrena/ui';
import { type SyncRun, SyncRunStatus, type SyncStrategyValue } from '../../../../domain';

export interface ParsedSchemaField {
  readonly name: string;
  readonly fieldType: string;
  readonly nullable: boolean;
  readonly isPrimaryKey: boolean;
  readonly isCursorField: boolean;
}

export const DEFAULT_PAGE_SIZE = 50;
export const ENTITY_RUNS_PAGE_CAP = 50;

export const STRATEGY_LABELS: Record<SyncStrategyValue, string> = {
  INCREMENTAL: 'Incremental',
  FULL_REFRESH: 'Full Refresh',
};

export function syncRunTone(status: SyncRun['status']) {
  switch (status) {
    case SyncRunStatus.COMPLETED:
      return StatusTone.HEALTHY;
    case SyncRunStatus.PARTIAL:
      return StatusTone.WARNING;
    case SyncRunStatus.FAILED:
      return StatusTone.CRITICAL;
    case SyncRunStatus.RUNNING:
    case SyncRunStatus.QUEUED:
      return StatusTone.REPLAY;
    case SyncRunStatus.CANCELED:
      return StatusTone.NEUTRAL;
  }
}

function isPlainRecord(value: unknown): value is Readonly<Record<string, unknown>> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

export function parseEntitySchema(schema: Readonly<Record<string, unknown>>): {
  readonly primaryKey: string | null;
  readonly cursorField: string | null;
  readonly fields: readonly ParsedSchemaField[];
} {
  const primaryKey =
    typeof schema['primary_key'] === 'string' && schema['primary_key'].trim().length > 0
      ? schema['primary_key'].trim()
      : null;
  const cursorField =
    typeof schema['cursor_field'] === 'string' && schema['cursor_field'].trim().length > 0
      ? schema['cursor_field'].trim()
      : null;
  const rawFields = Array.isArray(schema['fields']) ? schema['fields'] : [];
  const fields: ParsedSchemaField[] = [];
  for (const raw of rawFields) {
    if (!isPlainRecord(raw)) continue;
    const name = typeof raw['name'] === 'string' ? raw['name'].trim() : '';
    if (!name) continue;
    const fieldType =
      typeof raw['field_type'] === 'string'
        ? raw['field_type']
        : typeof raw['type'] === 'string'
          ? raw['type']
          : 'string';
    const nullable = typeof raw['nullable'] === 'boolean' ? raw['nullable'] : true;
    fields.push({
      name,
      fieldType,
      nullable,
      isPrimaryKey: primaryKey !== null && name === primaryKey,
      isCursorField: cursorField !== null && name === cursorField,
    });
  }
  if (fields.length === 0 && primaryKey) {
    fields.push({
      name: primaryKey,
      fieldType: 'string',
      nullable: false,
      isPrimaryKey: true,
      isCursorField: cursorField === primaryKey,
    });
  }
  return { primaryKey, cursorField, fields };
}

export function formatRunDuration(startedAtUtc: string, completedAtUtc: string | null): string {
  if (!completedAtUtc) return 'In progress';
  const startMs = Date.parse(startedAtUtc);
  const endMs = Date.parse(completedAtUtc);
  if (Number.isNaN(startMs) || Number.isNaN(endMs) || endMs < startMs) return '—';
  const totalSeconds = (endMs - startMs) / 1000;
  if (totalSeconds < 60) return `${totalSeconds.toFixed(1)}s`;
  const minutes = Math.floor(totalSeconds / 60);
  const seconds = Math.round(totalSeconds % 60);
  return `${minutes}m ${seconds}s`;
}
