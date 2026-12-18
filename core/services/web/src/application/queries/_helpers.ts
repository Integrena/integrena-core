import {
  type ApiProblem,
  type PlatformResultQueryView,
  projectPlatformResultQuery,
  type Result,
  resultQueryStaleTime,
} from '@integrena/ui/network';
import { type PlaceholderDataFunction, skipToken, useQuery } from '@tanstack/react-query';
import { type SyncRun, SyncRunStatus } from '../../domain';
import type { OpsCockpitRepositoryPort } from '../../ports';
import { useOperatorSession, useOpsRepository } from '../providers';

export const HEALTH_POLL_MS = 15_000;
export const ACTIVE_EXTRACTION_POLL_MS = 5_000;
export const ACTIVE_SYNC_RUN_POLL_MS = 2_000;
export const SCHEDULED_RUNS_POLL_MS = 10_000;
export const NOTIFICATION_UNREAD_POLL_MS = 30_000;
export const WORKFLOW_LIST_POLL_MS = 10_000;
export const ACTIVE_WORKFLOW_POLL_MS = 5_000;

export function hasActiveSyncRuns(runs: readonly SyncRun[]): boolean {
  return runs.some(
    (run) => run.status === SyncRunStatus.QUEUED || run.status === SyncRunStatus.RUNNING,
  );
}

export function isTerminalAuthProblem<T>(data: Result<T, ApiProblem> | undefined): boolean {
  if (!data || data.ok) {
    return false;
  }
  return data.error.status === 401 || data.error.status === 403;
}

/**
 * Preserves previous page data ONLY within the same (orgUnitId, subject, optional batchId/entity) scope,
 * preventing cross-OU or cross-entity data leaks during transitions.
 */
export function keepPreviousWithinScope<T>(
  orgUnitId: string,
  subject: string,
  scopePredicate?: (previousQueryKey: readonly unknown[]) => boolean,
): PlaceholderDataFunction<Result<T, ApiProblem>, Error, Result<T, ApiProblem>, readonly unknown[]> {
  return (previousData, previousQuery) => {
    if (!previousQuery) {
      return undefined;
    }
    if (previousQuery.queryKey[1] !== orgUnitId || previousQuery.queryKey[2] !== subject) {
      return undefined;
    }
    if (scopePredicate && !scopePredicate(previousQuery.queryKey)) {
      return undefined;
    }
    return previousData;
  };
}


export interface ScopedResultQueryOptions<TData> {
  readonly queryKey: (orgUnitId: string, subject: string) => readonly unknown[];
  readonly queryFn: (
    repo: OpsCockpitRepositoryPort,
    signal: AbortSignal,
  ) => Promise<Result<TData, ApiProblem>>;
  readonly staleMs: number;
  readonly enabled?: boolean;
  readonly keepPrevious?: boolean;
  readonly matchPreviousKey?: (prevKey: readonly unknown[]) => boolean;
  readonly refetchInterval?:
    | false
    | number
    | ((data: Result<TData, ApiProblem> | undefined) => number | false);
}

export function useScopedResultQuery<TData>(
  options: ScopedResultQueryOptions<TData>,
): PlatformResultQueryView<TData> {
  const repo = useOpsRepository();
  const { orgUnitId, subject, isAuthenticated, isLoading } = useOperatorSession();
  const canQuery = isAuthenticated && !isLoading && (options.enabled ?? true);
  const { refetchInterval } = options;
  const query = useQuery<Result<TData, ApiProblem>>({
    queryKey: options.queryKey(orgUnitId, subject),
    queryFn: canQuery ? ({ signal }) => options.queryFn(repo, signal) : skipToken,
    staleTime: resultQueryStaleTime(options.staleMs),
    placeholderData: options.keepPrevious
      ? keepPreviousWithinScope<TData>(orgUnitId, subject, options.matchPreviousKey)
      : undefined,
    refetchInterval:
      typeof refetchInterval === 'function'
        ? (q) => {
            const current = q.state.data;
            if (isTerminalAuthProblem(current)) {
              return false;
            }
            return refetchInterval(current);
          }
        : typeof refetchInterval === 'number'
          ? (q) => (isTerminalAuthProblem(q.state.data) ? false : refetchInterval)
          : refetchInterval,
    refetchIntervalInBackground: false,
  });
  return projectPlatformResultQuery(query);
}
