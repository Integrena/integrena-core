import type {
  GetRawSnippetParams,
  ListAuditLogParams,
  ListBatchesParams,
  ListDeliveriesParams,
  ListExtractionsParams,
  ListOutagesParams,
  ListQuarantineParams,
} from '../ports';

export const opsQueryKeys = {
  all: (orgUnitId: string, subject: string) => ['integrena-ops', orgUnitId, subject] as const,
  healthOverview: (orgUnitId: string, subject: string) =>
    ['integrena-ops', orgUnitId, subject, 'health-overview'] as const,
  pipelines: (orgUnitId: string, subject: string) =>
    ['integrena-ops', orgUnitId, subject, 'pipelines'] as const,
  batchesPrefix: (orgUnitId: string, subject: string) =>
    ['integrena-ops', orgUnitId, subject, 'batches'] as const,
  batches: (orgUnitId: string, subject: string, params?: ListBatchesParams) =>
    ['integrena-ops', orgUnitId, subject, 'batches', 'list', params ?? {}] as const,
  rawSnippet: (orgUnitId: string, subject: string, params: GetRawSnippetParams) =>
    ['integrena-ops', orgUnitId, subject, 'raw-snippet', params] as const,
  quarantinePrefix: (orgUnitId: string, subject: string) =>
    ['integrena-ops', orgUnitId, subject, 'quarantine'] as const,
  quarantine: (orgUnitId: string, subject: string, params: ListQuarantineParams) =>
    ['integrena-ops', orgUnitId, subject, 'quarantine', 'list', params] as const,
  extractionsPrefix: (orgUnitId: string, subject: string) =>
    ['integrena-ops', orgUnitId, subject, 'extractions'] as const,
  extractions: (orgUnitId: string, subject: string, params?: ListExtractionsParams) =>
    ['integrena-ops', orgUnitId, subject, 'extractions', 'list', params ?? {}] as const,
  extractionDetail: (orgUnitId: string, subject: string, jobId: string) =>
    ['integrena-ops', orgUnitId, subject, 'extractions', 'detail', jobId] as const,
  deliveriesPrefix: (orgUnitId: string, subject: string) =>
    ['integrena-ops', orgUnitId, subject, 'deliveries'] as const,
  deliveries: (orgUnitId: string, subject: string, params?: ListDeliveriesParams) =>
    ['integrena-ops', orgUnitId, subject, 'deliveries', 'list', params ?? {}] as const,
  outagesPrefix: (orgUnitId: string, subject: string) =>
    ['integrena-ops', orgUnitId, subject, 'outages'] as const,
  outages: (orgUnitId: string, subject: string, params?: ListOutagesParams) =>
    ['integrena-ops', orgUnitId, subject, 'outages', 'list', params ?? {}] as const,
  lineagePrefix: (orgUnitId: string, subject: string) =>
    ['integrena-ops', orgUnitId, subject, 'lineage'] as const,
  lineageSearch: (orgUnitId: string, subject: string, query: string) =>
    ['integrena-ops', orgUnitId, subject, 'lineage', 'search', query] as const,
  connectionsHealth: (orgUnitId: string, subject: string) =>
    ['integrena-ops', orgUnitId, subject, 'connections-health'] as const,
  auditLogPrefix: (orgUnitId: string, subject: string) =>
    ['integrena-ops', orgUnitId, subject, 'audit-log'] as const,
  auditLog: (orgUnitId: string, subject: string, params?: ListAuditLogParams) =>
    ['integrena-ops', orgUnitId, subject, 'audit-log', 'list', params ?? {}] as const,
};
