import { type ApiProblem, err, type Result } from '@integrena/ui/network';
import type { AuditLogItem, ReplayExecuteCommand, ReplayPreviewRequest } from '../../domain';
import { SEED_AUDIT_LOGS } from '../seed-fixtures';

export class InMemoryRepoContext {
  public auditLogs: AuditLogItem[] = [...SEED_AUDIT_LOGS];
  public failNextWith: ApiProblem | null = null;
  public lastReprocessCall: { readonly batchId: string; readonly reason: string } | null = null;
  public lastSliceReplayCall: {
    readonly jobId: string;
    readonly sliceId: string;
    readonly reason: string;
  } | null = null;
  public lastDeliveryReplayCall: {
    readonly deliveryId: string;
    readonly reason: string;
    readonly idempotencyKey?: string;
  } | null = null;
  public lastSurgicalPreviewCall: ReplayPreviewRequest | null = null;
  public lastSurgicalExecuteCall: ReplayExecuteCommand | null = null;

  public consumeForcedError<T>(): Result<T, ApiProblem> | null {
    if (this.failNextWith) {
      const problem = this.failNextWith;
      this.failNextWith = null;
      return err(problem);
    }
    return null;
  }
}
