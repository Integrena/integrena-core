import { ApiErrorCode, type ApiProblem, err, ok, type Result } from '@integrena/ui/network';
import type { FrontendLoggerPort } from '@integrena/ui/observability';
import type { z } from 'zod';

export function parseAndMapResult<TOutput, TDomain>(
  rawResult: Result<unknown, ApiProblem>,
  schema: z.ZodType<TOutput>,
  mapper: (wire: TOutput) => TDomain,
  endpoint: string,
  logger?: FrontendLoggerPort,
  httpStatus = 200,
): Result<TDomain, ApiProblem> {
  if (!rawResult.ok) {
    return rawResult;
  }
  const parsed = schema.safeParse(rawResult.value);
  if (parsed.success) {
    return ok(mapper(parsed.data));
  }
  const issues = parsed.error.issues
    .slice(0, 5)
    .map((issue) => `${issue.path.join('.') || 'root'}: ${issue.message}`)
    .join('; ');
  logger?.error('wire_contract.schema_drift', {
    endpoint,
    issue_count: parsed.error.issues.length,
    issues,
  });
  return err({
    code: ApiErrorCode.SCHEMA_DRIFT,
    status: httpStatus,
    message: `Unexpected API response contract from ${endpoint}: ${issues}`,
  });
}
