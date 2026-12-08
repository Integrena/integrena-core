import type { FrontendLoggerPort } from '@integrena/ui/observability';
import { RecordingLoggerFake } from '@integrena/ui/testing';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { render, type RenderResult } from '@testing-library/react';
import React from 'react';
import { DEV_SANDBOX_CAPABILITIES, OpsCockpitProvider } from '../application';
import type { OperatorSessionState, OpsCockpitRepositoryPort } from '../ports';
import { InMemoryOpsCockpitRepository } from './in-memory-ops-repository';

export interface RenderCockpitOptions {
  readonly repository?: OpsCockpitRepositoryPort;
  readonly logger?: FrontendLoggerPort;
  readonly session?: Partial<OperatorSessionState>;
}

export interface RenderCockpitResult extends RenderResult {
  readonly repository: OpsCockpitRepositoryPort;
  readonly logger: RecordingLoggerFake;
  readonly queryClient: QueryClient;
}

export function renderWithCockpit(
  ui: React.ReactElement,
  options?: RenderCockpitOptions,
): RenderCockpitResult {
  const repository = options?.repository ?? new InMemoryOpsCockpitRepository();
  const logger =
    options?.logger instanceof RecordingLoggerFake
      ? options.logger
      : new RecordingLoggerFake();
  const queryClient = new QueryClient({
    defaultOptions: {
      queries: { retry: false, gcTime: 0 },
      mutations: { retry: false },
    },
  });

  const mergedSession: Partial<OperatorSessionState> = {
    isAuthenticated: true,
    subject: 'test-operator@utility.internal',
    utilityId: 'reference-sandbox',
    orgUnitId: 'opco_root',
    availableOrgUnits: ['opco_root', 'div_north'],
    capabilities: DEV_SANDBOX_CAPABILITIES,
    ...options?.session,
  };

  const result = render(
    <QueryClientProvider client={queryClient}>
      <OpsCockpitProvider repository={repository} logger={logger} initialSession={mergedSession}>
        {ui}
      </OpsCockpitProvider>
    </QueryClientProvider>,
  );

  return {
    ...result,
    repository,
    logger,
    queryClient,
  };
}
