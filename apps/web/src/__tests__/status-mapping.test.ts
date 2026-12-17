import { StatusTone } from '@integrena/ui';
import { describe, expect, it } from 'vitest';
import {
  ConnectionStatus,
  ConnectionTestStatus,
  MeterEventCategory,
  MeterEventSeverity,
  MeterEventStatus,
} from '../domain';
import {
  formatLayerLabel,
  mapOpsStatusTone,
  resolveConnectionStatusBadge,
} from '../presentation/shared/status-mapping';

describe('resolveConnectionStatusBadge', () => {
  it('renders DISABLED connection as neutral even if last health test was HEALTHY', () => {
    const badge = resolveConnectionStatusBadge(
      ConnectionStatus.DISABLED,
      ConnectionTestStatus.HEALTHY,
    );
    expect(badge.label).toBe(ConnectionStatus.DISABLED);
    expect(badge.tone).toBe(StatusTone.NEUTRAL);
  });

  it('renders ERROR connection as critical even if last health test was HEALTHY', () => {
    const badge = resolveConnectionStatusBadge(
      ConnectionStatus.ERROR,
      ConnectionTestStatus.HEALTHY,
    );
    expect(badge.label).toBe(ConnectionStatus.ERROR);
    expect(badge.tone).toBe(StatusTone.CRITICAL);
  });

  it('prioritizes UNREACHABLE probe failure over ACTIVE status', () => {
    const badge = resolveConnectionStatusBadge(
      ConnectionStatus.ACTIVE,
      ConnectionTestStatus.UNREACHABLE,
    );
    expect(badge.label).toBe(ConnectionTestStatus.UNREACHABLE);
    expect(badge.tone).toBe(StatusTone.CRITICAL);
  });
});

describe('MeterEvent status, severity, category & layer mappings', () => {
  it('maps all MeterEventStatus values to expected tones', () => {
    expect(mapOpsStatusTone(MeterEventStatus.OPEN)).toBe(StatusTone.WARNING);
    expect(mapOpsStatusTone(MeterEventStatus.ESCALATING)).toBe(StatusTone.WARNING);
    expect(mapOpsStatusTone(MeterEventStatus.ESCALATED)).toBe(StatusTone.CRITICAL);
    expect(mapOpsStatusTone(MeterEventStatus.RESOLVED)).toBe(StatusTone.HEALTHY);
  });

  it('maps all MeterEventSeverity values to expected tones', () => {
    expect(mapOpsStatusTone(MeterEventSeverity.SINGLE_METER)).toBe(StatusTone.NEUTRAL);
    expect(mapOpsStatusTone(MeterEventSeverity.TRANSFORMER)).toBe(StatusTone.WARNING);
    expect(mapOpsStatusTone(MeterEventSeverity.FEEDER)).toBe(StatusTone.CRITICAL);
  });

  it('maps all MeterEventCategory values to expected tones', () => {
    expect(mapOpsStatusTone(MeterEventCategory.OUTAGE)).toBe(StatusTone.CRITICAL);
    expect(mapOpsStatusTone(MeterEventCategory.TAMPER)).toBe(StatusTone.WARNING);
    expect(mapOpsStatusTone(MeterEventCategory.POWER_QUALITY)).toBe(StatusTone.WARNING);
    expect(mapOpsStatusTone(MeterEventCategory.HARDWARE)).toBe(StatusTone.WARNING);
    expect(mapOpsStatusTone(MeterEventCategory.COMMUNICATION)).toBe(StatusTone.NEUTRAL);
  });

  it('formats METER_EVENT trace layer label cleanly', () => {
    expect(formatLayerLabel('METER_EVENT')).toBe('Meter Event');
  });
});
