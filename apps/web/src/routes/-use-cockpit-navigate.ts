import { useNavigate } from '@tanstack/react-router';
import { useCallback } from 'react';
import type { CockpitNavigateFn, CockpitNavTarget } from '../presentation/shared';

/**
 * Strongly-typed TanStack Router navigation bridge — zero `as '/'` or `as never` casts.
 */
export function useCockpitNavigate(): CockpitNavigateFn {
  const navigate = useNavigate();

  return useCallback(
    (target: CockpitNavTarget) => {
      switch (target.to) {
        case '/':
          void navigate({ to: '/' });
          return;
        case '/lineage':
          void navigate({ to: '/lineage', search: target.q ? { q: target.q } : {} });
          return;
        case '/explorer':
          void navigate({
            to: '/explorer',
            search: {
              ...(target.entityType ? { entityType: target.entityType } : {}),
              ...(target.q ? { q: target.q } : {}),
              ...(target.batchId ? { batchId: target.batchId } : {}),
            },
          });
          return;
        case '/explorer/$entityType/$recordId':
          void navigate({
            to: '/explorer/$entityType/$recordId',
            params: { entityType: target.entityType, recordId: target.recordId },
          });
          return;
        case '/batches':
          void navigate({ to: '/batches' });
          return;
        case '/extractions':
          void navigate({ to: '/extractions' });
          return;
        case '/extractions/$jobId':
          void navigate({ to: '/extractions/$jobId', params: { jobId: target.jobId } });
          return;
        case '/quarantine':
          void navigate({
            to: '/quarantine',
            search: target.batchId ? { batchId: target.batchId } : {},
          });
          return;
        case '/deliveries':
          void navigate({
            to: '/deliveries',
            search: target.correlationId ? { correlationId: target.correlationId } : {},
          });
          return;
        case '/outages':
          void navigate({
            to: '/outages',
            search: target.feederId ? { feederId: target.feederId } : {},
          });
          return;
        case '/connections':
          void navigate({ to: '/connections' });
          return;
        case '/connections/new':
          void navigate({
            to: '/connections/new',
            search: target.vendor ? { vendor: target.vendor } : {},
          });
          return;
        case '/connections/$connectionId':
          void navigate({
            to: '/connections/$connectionId',
            params: { connectionId: target.connectionId },
          });
          return;
        case '/workflows':
          void navigate({ to: '/workflows' });
          return;
        case '/workflows/$workflowId':
          void navigate({
            to: '/workflows/$workflowId',
            params: { workflowId: target.workflowId },
          });
          return;
        case '/notifications':
          void navigate({ to: '/notifications' });
          return;
        case '/audit-log':
          void navigate({ to: '/audit-log' });
          return;
      }
    },
    [navigate],
  );
}
