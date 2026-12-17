import { type ApiProblem, err, ok, type Result } from '@integrena/ui/network';
import type {
  CreateCalendarEventCommand,
  CreatePolicyCommand,
  PolicyRecord,
  PolicyTypeDescriptor,
  UpdatePolicyCommand,
  UtilityCalendarEvent,
} from '../../domain';
import type { ListCalendarEventsParams, ListPoliciesParams } from '../../ports';
import type { InMemoryRepoContext } from './context';
import {
  createSeedCalendarEvents,
  createSeedPolicies,
  SEED_POLICY_TYPES,
} from './policies-fixtures';

export class InMemoryPoliciesStore {
  private readonly ctx: InMemoryRepoContext;
  private policiesData: PolicyRecord[] = createSeedPolicies();
  private calendarEventsData: UtilityCalendarEvent[] = createSeedCalendarEvents();

  constructor(ctx: InMemoryRepoContext) {
    this.ctx = ctx;
  }

  public async listPolicyTypes(): Promise<Result<readonly PolicyTypeDescriptor[], ApiProblem>> {
    const forced = this.ctx.consumeForcedError<readonly PolicyTypeDescriptor[]>();
    if (forced) return forced;
    return ok([...SEED_POLICY_TYPES]);
  }

  public async listPolicies(
    params?: ListPoliciesParams,
  ): Promise<Result<readonly PolicyRecord[], ApiProblem>> {
    const forced = this.ctx.consumeForcedError<readonly PolicyRecord[]>();
    if (forced) return forced;
    let items = [...this.policiesData];
    if (params?.policyType) items = items.filter((p) => p.policyType === params.policyType);
    if (params?.activeOnly) items = items.filter((p) => p.isActive);
    return ok(items);
  }

  public async createPolicy(
    command: CreatePolicyCommand,
  ): Promise<Result<PolicyRecord, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<PolicyRecord>();
    if (forced) return forced;
    const created: PolicyRecord = {
      id: `ig_pol_${this.policiesData.length + 1}`,
      policyKey: command.policyKey.trim().toLowerCase(),
      name: command.name.trim(),
      policyType: command.policyType,
      description: command.description ?? '',
      scopeJson: command.scopeJson ?? {},
      configJson: { ...command.configJson },
      version: 1,
      isActive: command.isActive ?? true,
      updatedBy: 'operator@utility.local',
      createdAtUtc: '2026-12-16T12:00:00Z',
      updatedAtUtc: '2026-12-16T12:00:00Z',
    };
    this.policiesData = [...this.policiesData, created];
    return ok(created);
  }

  public async updatePolicy(
    command: UpdatePolicyCommand,
  ): Promise<Result<PolicyRecord, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<PolicyRecord>();
    if (forced) return forced;
    const existing = this.policiesData.find((p) => p.id === command.policyId);
    if (!existing) {
      return err({ status: 404, code: 'NOT_FOUND', message: 'Policy not found.' });
    }
    const updated: PolicyRecord = {
      ...existing,
      name: command.name ?? existing.name,
      description: command.description ?? existing.description,
      scopeJson: command.scopeJson ?? existing.scopeJson,
      configJson: command.configJson ?? existing.configJson,
      isActive: command.isActive ?? existing.isActive,
      version: existing.version + 1,
      updatedBy: 'operator@utility.local',
      updatedAtUtc: '2026-12-16T12:05:00Z',
    };
    this.policiesData = this.policiesData.map((p) => (p.id === updated.id ? updated : p));
    return ok(updated);
  }

  public async deletePolicy(policyId: string): Promise<Result<void, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<void>();
    if (forced) return forced;
    this.policiesData = this.policiesData.filter((p) => p.id !== policyId);
    return ok(undefined);
  }

  public async listCalendarEvents(
    params?: ListCalendarEventsParams,
  ): Promise<Result<readonly UtilityCalendarEvent[], ApiProblem>> {
    const forced = this.ctx.consumeForcedError<readonly UtilityCalendarEvent[]>();
    if (forced) return forced;
    let items = [...this.calendarEventsData];
    if (params?.activeOnly !== false) {
      items = items.filter((e) => e.isActive);
    }
    return ok(items);
  }

  public async createCalendarEvent(
    command: CreateCalendarEventCommand,
  ): Promise<Result<UtilityCalendarEvent, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<UtilityCalendarEvent>();
    if (forced) return forced;
    const created: UtilityCalendarEvent = {
      id: `ucal_${this.calendarEventsData.length + 1}`,
      eventDate: command.eventDate,
      kind: command.kind,
      name: command.name,
      scopeFeederId: command.scopeFeederId ?? null,
      isActive: command.isActive ?? true,
      createdAtUtc: '2026-12-16T12:00:00Z',
    };
    this.calendarEventsData = [...this.calendarEventsData, created];
    return ok(created);
  }

  public async deleteCalendarEvent(eventId: string): Promise<Result<void, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<void>();
    if (forced) return forced;
    this.calendarEventsData = this.calendarEventsData.filter((e) => e.id !== eventId);
    return ok(undefined);
  }
}
