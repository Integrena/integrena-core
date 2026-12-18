import type { ApiProblem, HttpClientPort, Result } from '@integrena/ui/network';
import type { FrontendLoggerPort } from '@integrena/ui/observability';
import type {
  CreateCalendarEventCommand,
  CreatePolicyCommand,
  PolicyRecord,
  PolicyTypeDescriptor,
  UpdatePolicyCommand,
  UtilityCalendarEvent,
} from '../../../domain';
import type { ListCalendarEventsParams, ListPoliciesParams } from '../../../ports';
import { parseAndMapResult } from '../parse-wire';
import {
  DeleteCalendarEventWireSchema,
  DeletePolicyWireSchema,
  PolicyListWireSchema,
  PolicyTypeListWireSchema,
  PolicyTypeWireSchema,
  PolicyWireSchema,
  UtilityCalendarEventListWireSchema,
  UtilityCalendarEventWireSchema,
} from '../schemas';

function mapPolicyType(w: ReturnType<typeof PolicyTypeWireSchema.parse>): PolicyTypeDescriptor {
  return {
    policyType: w.policy_type,
    displayName: w.display_name,
    description: w.description,
    category: w.category,
    defaultConfig: w.default_config,
    fields: w.fields.map((f) => ({
      key: f.key,
      label: f.label,
      fieldType: f.field_type,
      section: f.section,
      description: f.description,
      required: f.required,
      defaultValue: f.default_value,
      minValue: f.min_value,
      maxValue: f.max_value,
      placeholder: f.placeholder,
      options: f.options,
    })),
  };
}

function mapPolicyRecord(w: ReturnType<typeof PolicyWireSchema.parse>): PolicyRecord {
  return {
    id: w.id,
    policyKey: w.policy_key,
    name: w.name,
    policyType: w.policy_type,
    description: w.description,
    scopeJson: w.scope_json,
    configJson: w.config_json,
    version: w.version,
    isActive: w.is_active,
    updatedBy: w.updated_by,
    createdAtUtc: w.created_at_utc,
    updatedAtUtc: w.updated_at_utc,
  };
}

function mapCalendarEvent(
  ev: ReturnType<typeof UtilityCalendarEventWireSchema.parse>,
): UtilityCalendarEvent {
  return {
    id: ev.id,
    eventDate: ev.event_date,
    kind: ev.kind,
    name: ev.name,
    scopeFeederId: ev.scope_feeder_id,
    isActive: ev.is_active,
    createdAtUtc: ev.created_at_utc,
  };
}

export class PoliciesHttpClient {
  private readonly http: HttpClientPort;
  private readonly logger?: FrontendLoggerPort;

  constructor(http: HttpClientPort, logger?: FrontendLoggerPort) {
    this.http = http;
    this.logger = logger;
  }

  public async listPolicyTypes(
    signal?: AbortSignal,
  ): Promise<Result<readonly PolicyTypeDescriptor[], ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/policies/types', { signal });
    return parseAndMapResult(
      raw,
      PolicyTypeListWireSchema,
      (w) => w.items.map((t) => mapPolicyType(t)),
      'GET /api/v1/policies/types',
      this.logger,
    );
  }

  public async listPolicies(
    params?: ListPoliciesParams,
    signal?: AbortSignal,
  ): Promise<Result<readonly PolicyRecord[], ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/policies', {
      signal,
      params: { policy_type: params?.policyType, active_only: params?.activeOnly },
    });
    return parseAndMapResult(
      raw,
      PolicyListWireSchema,
      (w) => w.items.map((p) => mapPolicyRecord(p)),
      'GET /api/v1/policies',
      this.logger,
    );
  }

  public async createPolicy(
    command: CreatePolicyCommand,
  ): Promise<Result<PolicyRecord, ApiProblem>> {
    const raw = await this.http.post<unknown>('/api/v1/policies', {
      policy_key: command.policyKey,
      name: command.name,
      policy_type: command.policyType,
      description: command.description ?? '',
      scope_json: command.scopeJson ?? {},
      config_json: command.configJson,
      is_active: command.isActive ?? true,
      reason: command.reason,
    });
    return parseAndMapResult(
      raw,
      PolicyWireSchema,
      (w) => mapPolicyRecord(w),
      'POST /api/v1/policies',
      this.logger,
      201,
    );
  }

  public async updatePolicy(
    command: UpdatePolicyCommand,
  ): Promise<Result<PolicyRecord, ApiProblem>> {
    const body: Record<string, unknown> = { reason: command.reason };
    if (command.name !== undefined) body.name = command.name;
    if (command.description !== undefined) body.description = command.description;
    if (command.scopeJson !== undefined) body.scope_json = command.scopeJson;
    if (command.configJson !== undefined) body.config_json = command.configJson;
    if (command.isActive !== undefined) body.is_active = command.isActive;
    const raw = await this.http.put<unknown>(
      `/api/v1/policies/${encodeURIComponent(command.policyId)}`,
      body,
    );
    return parseAndMapResult(
      raw,
      PolicyWireSchema,
      (w) => mapPolicyRecord(w),
      'PUT /api/v1/policies/{id}',
      this.logger,
    );
  }

  public async deletePolicy(policyId: string, reason: string): Promise<Result<void, ApiProblem>> {
    const raw = await this.http.delete<unknown>(
      `/api/v1/policies/${encodeURIComponent(policyId)}`,
      { params: { reason } },
    );
    return parseAndMapResult(
      raw,
      DeletePolicyWireSchema,
      () => undefined,
      'DELETE /api/v1/policies/{id}',
      this.logger,
    );
  }

  public async listCalendarEvents(
    params?: ListCalendarEventsParams,
    signal?: AbortSignal,
  ): Promise<Result<readonly UtilityCalendarEvent[], ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/energy/calendar', {
      signal,
      params: {
        start_date: params?.startDate,
        end_date: params?.endDate,
        active_only: params?.activeOnly,
      },
    });
    return parseAndMapResult(
      raw,
      UtilityCalendarEventListWireSchema,
      (w) => w.items.map((ev) => mapCalendarEvent(ev)),
      'GET /api/v1/energy/calendar',
      this.logger,
    );
  }

  public async createCalendarEvent(
    command: CreateCalendarEventCommand,
  ): Promise<Result<UtilityCalendarEvent, ApiProblem>> {
    const raw = await this.http.post<unknown>('/api/v1/energy/calendar', {
      event_date: command.eventDate,
      kind: command.kind,
      name: command.name,
      scope_feeder_id: command.scopeFeederId ?? null,
      is_active: command.isActive ?? true,
      reason: command.reason,
    });
    return parseAndMapResult(
      raw,
      UtilityCalendarEventWireSchema,
      (w) => mapCalendarEvent(w),
      'POST /api/v1/energy/calendar',
      this.logger,
      201,
    );
  }

  public async deleteCalendarEvent(
    eventId: string,
    reason: string,
  ): Promise<Result<void, ApiProblem>> {
    const raw = await this.http.delete<unknown>(
      `/api/v1/energy/calendar/${encodeURIComponent(eventId)}`,
      { params: { reason } },
    );
    return parseAndMapResult(
      raw,
      DeleteCalendarEventWireSchema,
      () => undefined,
      'DELETE /api/v1/energy/calendar/{id}',
      this.logger,
    );
  }
}
