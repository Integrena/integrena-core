import { ExplorerEntityType, type ExplorerEntityTypeValue } from '../../domain';

const EXPLORER_ENTITY_TYPES: readonly ExplorerEntityTypeValue[] = [
  ExplorerEntityType.METER_ASSET,
  ExplorerEntityType.SERVICE_ORDER,
  ExplorerEntityType.WORK_ORDER,
  ExplorerEntityType.SILVER_INTERVAL,
];

function parseExplorerEntityType(raw: string | null): ExplorerEntityTypeValue | undefined {
  if (!raw) return undefined;
  return EXPLORER_ENTITY_TYPES.find((value) => value === raw);
}

function safeDecodePathParam(raw: string): string | null {
  try {
    return decodeURIComponent(raw);
  } catch {
    return null;
  }
}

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
  | { readonly to: '/workflows' }
  | { readonly to: '/workflows/$workflowId'; readonly workflowId: string }
  | { readonly to: '/notifications' }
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
    case '/workflows':
      return '/workflows';
    case '/workflows/$workflowId':
      return `/workflows/${encodeURIComponent(target.workflowId)}`;
    case '/notifications':
      return '/notifications';
    case '/audit-log':
      return '/audit-log';
  }
}

/**
 * Safely parse an internal relative deep-link path (preserving query parameters and path IDs)
 * into a strongly-typed CockpitNavTarget. Rejects external URLs or protocol-relative paths.
 */
export function parseCockpitDeepLink(rawPath: string | null | undefined): CockpitNavTarget | null {
  if (!rawPath) {
    return null;
  }
  const trimmed = rawPath.trim();
  if (!trimmed.startsWith('/') || trimmed.startsWith('//')) {
    return null;
  }
  let parsed: URL;
  try {
    parsed = new URL(trimmed, 'https://cockpit.local');
  } catch {
    return null;
  }
  if (parsed.origin !== 'https://cockpit.local') {
    return null;
  }

  const pathname = parsed.pathname.replace(/\/+$/, '') || '/';
  const params = parsed.searchParams;

  if (pathname === '/') return { to: '/' };
  if (pathname === '/notifications') return { to: '/notifications' };
  if (pathname === '/audit-log') return { to: '/audit-log' };
  if (pathname === '/batches') return { to: '/batches' };
  if (pathname === '/lineage') {
    const q = params.get('q') ?? undefined;
    return q ? { to: '/lineage', q } : { to: '/lineage' };
  }
  if (pathname === '/explorer') {
    const entityType = parseExplorerEntityType(params.get('entityType'));
    const q = params.get('q') ?? undefined;
    const batchId = params.get('batchId') ?? undefined;
    return {
      to: '/explorer',
      ...(entityType ? { entityType } : {}),
      ...(q ? { q } : {}),
      ...(batchId ? { batchId } : {}),
    };
  }
  if (pathname.startsWith('/explorer/')) {
    const parts = pathname.slice('/explorer/'.length).split('/').filter(Boolean);
    if (parts.length === 2) {
      const decodedType = safeDecodePathParam(parts[0] ?? '');
      const entityType = parseExplorerEntityType(decodedType);
      const recordId = safeDecodePathParam(parts[1] ?? '');
      if (entityType && recordId) {
        return { to: '/explorer/$entityType/$recordId', entityType, recordId };
      }
    }
    return null;
  }
  if (pathname === '/outages') {
    const feederId = params.get('feederId') ?? undefined;
    return feederId ? { to: '/outages', feederId } : { to: '/outages' };
  }
  if (pathname === '/quarantine') {
    const batchId = params.get('batchId') ?? undefined;
    return batchId ? { to: '/quarantine', batchId } : { to: '/quarantine' };
  }
  if (pathname === '/deliveries') {
    const correlationId = params.get('correlationId') ?? undefined;
    return correlationId ? { to: '/deliveries', correlationId } : { to: '/deliveries' };
  }
  if (pathname === '/extractions') {
    return { to: '/extractions' };
  }
  if (pathname.startsWith('/extractions/')) {
    const jobId = safeDecodePathParam(pathname.slice('/extractions/'.length));
    return jobId ? { to: '/extractions/$jobId', jobId } : null;
  }
  if (pathname === '/connections') {
    return { to: '/connections' };
  }
  if (pathname === '/connections/new') {
    const vendor = params.get('vendor') ?? undefined;
    return vendor ? { to: '/connections/new', vendor } : { to: '/connections/new' };
  }
  if (pathname.startsWith('/connections/')) {
    const connectionId = safeDecodePathParam(pathname.slice('/connections/'.length));
    return connectionId ? { to: '/connections/$connectionId', connectionId } : null;
  }
  if (pathname === '/workflows') {
    return { to: '/workflows' };
  }
  if (pathname.startsWith('/workflows/')) {
    const workflowId = safeDecodePathParam(pathname.slice('/workflows/'.length));
    return workflowId ? { to: '/workflows/$workflowId', workflowId } : null;
  }
  return null;
}
