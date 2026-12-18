import type { FrontendLoggerPort, LogAttributes } from '../observability';
import { ApiErrorCode, type ApiProblem, type Result } from './ports';

export interface PlatformResultQuerySource<T> {
  readonly data: Result<T, ApiProblem> | undefined;
  readonly error?: unknown;
  readonly isLoading: boolean;
  readonly isFetching: boolean;
  readonly isError: boolean;
  readonly refetch: () => Promise<unknown>;
}

export interface PlatformResultQueryView<T> {
  readonly data: T | undefined;
  readonly problem: ApiProblem | null;
  readonly error: ApiProblem | null;
  readonly isError: boolean;
  readonly isLoading: boolean;
  readonly isFetching: boolean;
  readonly refetch: () => Promise<unknown>;
}

/**
 * Projects a TanStack Query wrapping Result<T, ApiProblem> into a UI-friendly view
 * without throwing exceptions inside queryFn for expected HTTP/network errors.
 */
export function projectPlatformResultQuery<T>(
  query: PlatformResultQuerySource<T>,
): PlatformResultQueryView<T> {
  const result = query.data;
  const resultProblem = result && !result.ok ? result.error : null;
  const fallbackProblem: ApiProblem | null =
    !resultProblem && query.isError
      ? {
          code: ApiErrorCode.NETWORK_FAILURE,
          status: 0,
          message:
            query.error instanceof Error
              ? query.error.message
              : 'Unexpected query execution error',
        }
      : null;
  const problem = resultProblem ?? fallbackProblem;
  return {
    data: result?.ok ? result.value : undefined,
    problem,
    error: problem,
    isError: query.isError || problem !== null,
    isLoading: query.isLoading,
    isFetching: query.isFetching,
    refetch: query.refetch,
  };
}

/**
 * Dynamic staleTime function for TanStack Query hooks wrapping Result<T, ApiProblem>.
 * - Transient failures (5xx, 401, network): 0ms so next mount/focus retries immediately.
 * - 429 Rate Limited: honors Retry-After header when present.
 * - 403 Forbidden: keeps freshMs to avoid hammering PDP on permanent permission denials.
 */
export function resultQueryStaleTime<T>(
  freshMs: number,
): (query: { readonly state: { readonly data: Result<T, ApiProblem> | undefined } }) => number {
  return (query) => {
    const data = query.state.data;
    if (data && !data.ok) {
      if (data.error.code === ApiErrorCode.RATE_LIMITED && data.error.retryAfterSeconds) {
        return data.error.retryAfterSeconds * 1000;
      }
      if (data.error.code === ApiErrorCode.FORBIDDEN) {
        return freshMs;
      }
      return 0;
    }
    return freshMs;
  };
}

/**
 * Emits structured INFO/ERROR telemetry for a Result-returning platform mutation
 * and returns true iff the mutation succeeded (so callers can gate cache invalidation).
 */
export function recordPlatformMutationOutcome<T>(
  logger: FrontendLoggerPort,
  eventPrefix: string,
  result: Result<T, ApiProblem>,
  attributes?: LogAttributes,
): boolean {
  if (result.ok) {
    logger.info(`${eventPrefix}.succeeded`, attributes);
    return true;
  }
  logger.error(`${eventPrefix}.failed`, {
    ...attributes,
    error_code: result.error.code,
    status: result.error.status,
    detail: result.error.message,
    correlation_id: result.error.correlationId,
  });
  return false;
}
