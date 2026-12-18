const ENTITY_KEY_PATTERN = /^[a-z0-9_]{2,64}$/;

function parseExplorerEntityKey(raw: string | null): string | undefined {
  if (!raw) return undefined;
  const cleaned = raw.trim().toLowerCase();
  return ENTITY_KEY_PATTERN.test(cleaned) ? cleaned : undefined;
}

function safeDecodePathParam(raw: string): string | null {
  try {
    return decodeURIComponent(raw);
  } catch {
    return null;
  }
}

export type ConnectionsHubTab = 'catalog' | 'active';
export type ConnectionDetailTab = 'connection' | 'entities' | 'inbound-routes';

export type CockpitNavTarget =
  | { readonly to: '/' }
  | { readonly to: '/lineage'; readonly q?: string }
  | {
      readonly to: '/explorer';
      readonly entityKey?: string;
      readonly q?: string;
      readonly batchId?: string;
    }
  | {
      readonly to: '/explorer/$entityKey/$recordId';
      readonly entityKey: string;
      readonly recordId: string;
    }
  | { readonly to: '/batches' }
  | { readonly to: '/extractions' }
  | { readonly to: '/extractions/$jobId'; readonly jobId: string }
  | { readonly to: '/quarantine'; readonly batchId?: string }
  | { readonly to: '/deliveries'; readonly correlationId?: string }
  | { readonly to: '/deliveries/$deliveryId'; readonly deliveryId: string }
  | { readonly to: '/connections'; readonly tab?: ConnectionsHubTab }
  | { readonly to: '/connections/new'; readonly vendor?: string }
  | {
      readonly to: '/connections/$connectionId';
      readonly connectionId: string;
      readonly tab?: ConnectionDetailTab;
    }
  | {
      readonly to: '/connections/$connectionId/entities/$entityId';
      readonly connectionId: string;
      readonly entityId: string;
    }
  | {
      readonly to: '/connections/$connectionId/entities/$entityId/records/$recordId';
      readonly connectionId: string;
      readonly entityId: string;
      readonly recordId: string;
    }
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
      if (target.entityKey) qs.set('entityKey', target.entityKey);
      if (target.q) qs.set('q', target.q);
      if (target.batchId) qs.set('batchId', target.batchId);
      const encoded = qs.toString();
      return encoded ? `/explorer?${encoded}` : '/explorer';
    }
    case '/explorer/$entityKey/$recordId':
      return `/explorer/${encodeURIComponent(target.entityKey)}/${encodeURIComponent(target.recordId)}`;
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
    case '/deliveries/$deliveryId':
      return `/deliveries/${encodeURIComponent(target.deliveryId)}`;
    case '/connections':
      return target.tab === 'active' ? '/connections?tab=active' : '/connections';
    case '/connections/new':
      return target.vendor
        ? `/connections/new?vendor=${encodeURIComponent(target.vendor)}`
        : '/connections/new';
    case '/connections/$connectionId':
      return target.tab === 'entities' || target.tab === 'inbound-routes'
        ? `/connections/${encodeURIComponent(target.connectionId)}?tab=${target.tab}`
        : `/connections/${encodeURIComponent(target.connectionId)}`;
    case '/connections/$connectionId/entities/$entityId':
      return `/connections/${encodeURIComponent(target.connectionId)}/entities/${encodeURIComponent(target.entityId)}`;
    case '/connections/$connectionId/entities/$entityId/records/$recordId':
      return `/connections/${encodeURIComponent(target.connectionId)}/entities/${encodeURIComponent(target.entityId)}/records/${encodeURIComponent(target.recordId)}`;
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
    const entityKey = parseExplorerEntityKey(params.get('entityKey'));
    const q = params.get('q') ?? undefined;
    const batchId = params.get('batchId') ?? undefined;
    return {
      to: '/explorer',
      ...(entityKey ? { entityKey } : {}),
      ...(q ? { q } : {}),
      ...(batchId ? { batchId } : {}),
    };
  }
  if (pathname.startsWith('/explorer/')) {
    const parts = pathname.slice('/explorer/'.length).split('/').filter(Boolean);
    if (parts.length === 2) {
      const decodedKey = safeDecodePathParam(parts[0] ?? '');
      const entityKey = parseExplorerEntityKey(decodedKey);
      const recordId = safeDecodePathParam(parts[1] ?? '');
      if (entityKey && recordId) {
        return { to: '/explorer/$entityKey/$recordId', entityKey, recordId };
      }
    }
    return null;
  }
  if (pathname === '/quarantine') {
    const batchId = params.get('batchId') ?? undefined;
    return batchId ? { to: '/quarantine', batchId } : { to: '/quarantine' };
  }
  if (pathname === '/deliveries') {
    const correlationId = params.get('correlationId') ?? undefined;
    return correlationId ? { to: '/deliveries', correlationId } : { to: '/deliveries' };
  }
  if (pathname.startsWith('/deliveries/')) {
    const deliveryId = safeDecodePathParam(pathname.slice('/deliveries/'.length));
    return deliveryId ? { to: '/deliveries/$deliveryId', deliveryId } : null;
  }
  if (pathname === '/extractions') {
    return { to: '/extractions' };
  }
  if (pathname.startsWith('/extractions/')) {
    const jobId = safeDecodePathParam(pathname.slice('/extractions/'.length));
    return jobId ? { to: '/extractions/$jobId', jobId } : null;
  }
  if (pathname === '/connections') {
    const tab = params.get('tab');
    return tab === 'active' ? { to: '/connections', tab: 'active' } : { to: '/connections' };
  }
  if (pathname === '/connections/new') {
    const vendor = params.get('vendor') ?? undefined;
    return vendor ? { to: '/connections/new', vendor } : { to: '/connections/new' };
  }
  if (pathname.startsWith('/connections/')) {
    const parts = pathname.slice('/connections/'.length).split('/').filter(Boolean);
    if (parts.length === 5 && parts[1] === 'entities' && parts[3] === 'records') {
      const connectionId = safeDecodePathParam(parts[0] ?? '');
      const entityId = safeDecodePathParam(parts[2] ?? '');
      const recordId = safeDecodePathParam(parts[4] ?? '');
      if (connectionId && entityId && recordId) {
        return {
          to: '/connections/$connectionId/entities/$entityId/records/$recordId',
          connectionId,
          entityId,
          recordId,
        };
      }
      return null;
    }
    if (parts.length === 3 && parts[1] === 'entities') {
      const connectionId = safeDecodePathParam(parts[0] ?? '');
      const entityId = safeDecodePathParam(parts[2] ?? '');
      if (connectionId && entityId) {
        return {
          to: '/connections/$connectionId/entities/$entityId',
          connectionId,
          entityId,
        };
      }
      return null;
    }
    const connectionId = safeDecodePathParam(pathname.slice('/connections/'.length));
    if (!connectionId) return null;
    const tab = params.get('tab');
    return tab === 'entities' || tab === 'inbound-routes'
      ? { to: '/connections/$connectionId', connectionId, tab }
      : { to: '/connections/$connectionId', connectionId };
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
