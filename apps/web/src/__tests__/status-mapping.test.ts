import { StatusTone } from '@integrena/ui';
import { describe, expect, it } from 'vitest';
import { ConnectionStatus, ConnectionTestStatus } from '../domain';
import { resolveConnectionStatusBadge } from '../presentation/shared/status-mapping';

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
