import type { ExplorerEntityTypeValue } from '../../domain';

export type CockpitNavTarget =
  | { readonly to: '/' }
  | { readonly to: '/lineage'; readonly q?: string }
  | {
      readonly to: '/explorer';
      readonly entityType?: ExplorerEntityTypeValue;
      readonly q?: string;
      readonly batchId?: string;
    }
  | {
      readonly to: '/explorer/$entityType/$recordId';
      readonly entityType: ExplorerEntityTypeValue;
      readonly recordId: string;
    }
  | { readonly to: '/batches' }
  | { readonly to: '/extractions' }
  | { readonly to: '/extractions/$jobId'; readonly jobId: string }
  | { readonly to: '/quarantine'; readonly batchId?: string }
  | { readonly to: '/deliveries'; readonly correlationId?: string }
  | { readonly to: '/outages'; readonly feederId?: string }
  | { readonly to: '/connections' }
  | { readonly to: '/connections/new'; readonly vendor?: string }
  | { readonly to: '/connections/$connectionId'; readonly connectionId: string }
  | { readonly to: '/audit-log' };

export type CockpitNavigateFn = (target: CockpitNavTarget) => void;

export function cockpitTargetToHref(target: CockpitNavTarget): string {
  switch (target.to) {
    case '/':
      return '/';
    case '/lineage':
      return target.q ? `/lineage?q=${encodeURIComponent(target.q)}` : '/lineage';
    case '/explorer': {
      const qs = new URLSearchParams();
      if (target.entityType) qs.set('entityType', target.entityType);
      if (target.q) qs.set('q', target.q);
      if (target.batchId) qs.set('batchId', target.batchId);
      const encoded = qs.toString();
      return encoded ? `/explorer?${encoded}` : '/explorer';
    }
    case '/explorer/$entityType/$recordId':
      return `/explorer/${encodeURIComponent(target.entityType)}/${encodeURIComponent(target.recordId)}`;
    case '/batches':
      return '/batches';
    case '/extractions':
      return '/extractions';
    case '/extractions/$jobId':
      return `/extractions/${encodeURIComponent(target.jobId)}`;
    case '/quarantine':
      return target.batchId
        ? `/quarantine?batchId=${encodeURIComponent(target.batchId)}`
        : '/quarantine';
    case '/deliveries':
      return target.correlationId
        ? `/deliveries?correlationId=${encodeURIComponent(target.correlationId)}`
        : '/deliveries';
    case '/outages':
      return target.feederId
        ? `/outages?feederId=${encodeURIComponent(target.feederId)}`
        : '/outages';
    case '/connections':
      return '/connections';
    case '/connections/new':
      return target.vendor
        ? `/connections/new?vendor=${encodeURIComponent(target.vendor)}`
        : '/connections/new';
    case '/connections/$connectionId':
      return `/connections/${encodeURIComponent(target.connectionId)}`;
    case '/audit-log':
      return '/audit-log';
  }
}
