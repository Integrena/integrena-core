export type CockpitNavTarget =
  | { readonly to: '/' }
  | { readonly to: '/lineage'; readonly q?: string }
  | { readonly to: '/extractions' }
  | { readonly to: '/extractions/$jobId'; readonly jobId: string }
  | { readonly to: '/quarantine'; readonly batchId?: string }
  | { readonly to: '/deliveries'; readonly correlationId?: string }
  | { readonly to: '/outages'; readonly feederId?: string }
  | { readonly to: '/connections' }
  | { readonly to: '/audit-log' };

export type CockpitNavigateFn = (target: CockpitNavTarget) => void;

export function cockpitTargetToHref(target: CockpitNavTarget): string {
  switch (target.to) {
    case '/':
      return '/';
    case '/lineage':
      return target.q ? `/lineage?q=${encodeURIComponent(target.q)}` : '/lineage';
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
    case '/audit-log':
      return '/audit-log';
  }
}
