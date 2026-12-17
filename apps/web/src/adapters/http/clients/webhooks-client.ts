import type { ApiProblem, HttpClientPort, Result } from '@integrena/ui/network';
import type { FrontendLoggerPort } from '@integrena/ui/observability';
import type {
  CreateWebhookEndpointCommand,
  CreateWebhookEventRouteCommand,
  RotateWebhookSecretCommand,
  UpdateWebhookEndpointCommand,
  WebhookEndpoint,
  WebhookEventRoute,
} from '../../../domain';
import { parseAndMapResult } from '../parse-wire';
import {
  WebhookEndpointListWireSchema,
  WebhookEndpointWireSchema,
  WebhookEventRouteWireSchema,
} from '../schemas';
import { mapVoidResult } from './mappers';

function mapWebhookRoute(
  r: ReturnType<typeof WebhookEventRouteWireSchema.parse>,
): WebhookEventRoute {
  return {
    id: r.id,
    endpointId: r.endpoint_id,
    eventPattern: r.event_pattern,
    payloadSemantic: r.payload_semantic,
    dispatchMode: r.dispatch_mode,
    targetRef: r.target_ref,
    correlationKeyPath: r.correlation_key_path,
    priority: r.priority,
    isActive: r.is_active,
    createdAtUtc: r.created_at_utc,
  };
}

function mapWebhookEndpoint(
  ep: ReturnType<typeof WebhookEndpointWireSchema.parse>,
): WebhookEndpoint {
  return {
    id: ep.id,
    endpointSlug: ep.endpoint_slug,
    ingressPath: ep.ingress_path,
    name: ep.name,
    description: ep.description,
    verificationStrategy: ep.verification_strategy,
    primarySecretRef: ep.primary_secret_ref,
    secondarySecretRef: ep.secondary_secret_ref,
    allowedMtlsSubject: ep.allowed_mtls_subject,
    secretRotatedAtUtc: ep.secret_rotated_at_utc,
    boundConnectionId: ep.bound_connection_id,
    isActive: ep.is_active,
    eventRoutes: ep.event_routes.map((r) => mapWebhookRoute(r)),
    createdAtUtc: ep.created_at_utc,
    updatedAtUtc: ep.updated_at_utc,
  };
}

export class WebhooksHttpClient {
  private readonly http: HttpClientPort;
  private readonly logger?: FrontendLoggerPort;

  constructor(http: HttpClientPort, logger?: FrontendLoggerPort) {
    this.http = http;
    this.logger = logger;
  }

  public async listWebhookEndpoints(
    boundConnectionId?: string,
    signal?: AbortSignal,
  ): Promise<Result<readonly WebhookEndpoint[], ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/webhook-endpoints', {
      signal,
      params: { bound_connection_id: boundConnectionId },
    });
    return parseAndMapResult(
      raw,
      WebhookEndpointListWireSchema,
      (w) => w.items.map((ep) => mapWebhookEndpoint(ep)),
      'GET /api/v1/webhook-endpoints',
      this.logger,
    );
  }

  public async createWebhookEndpoint(
    command: CreateWebhookEndpointCommand,
  ): Promise<Result<WebhookEndpoint, ApiProblem>> {
    const raw = await this.http.post<unknown>('/api/v1/webhook-endpoints', {
      endpoint_slug: command.endpointSlug,
      name: command.name,
      verification_strategy: command.verificationStrategy,
      primary_secret_ref: command.primarySecretRef ?? null,
      allowed_mtls_subject: command.allowedMtlsSubject ?? null,
      description: command.description ?? '',
      bound_connection_id: command.boundConnectionId ?? null,
    });
    return parseAndMapResult(
      raw,
      WebhookEndpointWireSchema,
      (w) => mapWebhookEndpoint(w),
      'POST /api/v1/webhook-endpoints',
      this.logger,
      201,
    );
  }

  public async updateWebhookEndpoint(
    endpointId: string,
    command: UpdateWebhookEndpointCommand,
  ): Promise<Result<WebhookEndpoint, ApiProblem>> {
    const body: Record<string, unknown> = {};
    if (command.name !== undefined) body.name = command.name;
    if (command.description !== undefined) body.description = command.description;
    if (command.verificationStrategy !== undefined) {
      body.verification_strategy = command.verificationStrategy;
    }
    if (command.primarySecretRef !== undefined) body.primary_secret_ref = command.primarySecretRef;
    if (command.allowedMtlsSubject !== undefined) {
      body.allowed_mtls_subject = command.allowedMtlsSubject;
    }
    if (command.boundConnectionId !== undefined) {
      body.bound_connection_id = command.boundConnectionId;
    }
    if (command.isActive !== undefined) body.is_active = command.isActive;
    const raw = await this.http.put<unknown>(
      `/api/v1/webhook-endpoints/${encodeURIComponent(endpointId)}`,
      body,
    );
    return parseAndMapResult(
      raw,
      WebhookEndpointWireSchema,
      (w) => mapWebhookEndpoint(w),
      'PUT /api/v1/webhook-endpoints/{id}',
      this.logger,
    );
  }

  public async rotateWebhookSecret(
    endpointId: string,
    command: RotateWebhookSecretCommand,
  ): Promise<Result<WebhookEndpoint, ApiProblem>> {
    const raw = await this.http.post<unknown>(
      `/api/v1/webhook-endpoints/${encodeURIComponent(endpointId)}/rotate-secret`,
      {
        new_primary_secret_ref: command.newPrimarySecretRef,
        reason: command.reason,
      },
    );
    return parseAndMapResult(
      raw,
      WebhookEndpointWireSchema,
      (w) => mapWebhookEndpoint(w),
      'POST /api/v1/webhook-endpoints/{id}/rotate-secret',
      this.logger,
    );
  }

  public async deleteWebhookEndpoint(endpointId: string): Promise<Result<void, ApiProblem>> {
    const raw = await this.http.delete<unknown>(
      `/api/v1/webhook-endpoints/${encodeURIComponent(endpointId)}`,
    );
    return mapVoidResult(raw);
  }

  public async createWebhookEventRoute(
    endpointId: string,
    command: CreateWebhookEventRouteCommand,
  ): Promise<Result<WebhookEventRoute, ApiProblem>> {
    const raw = await this.http.post<unknown>(
      `/api/v1/webhook-endpoints/${encodeURIComponent(endpointId)}/routes`,
      {
        event_pattern: command.eventPattern,
        payload_semantic: command.payloadSemantic,
        dispatch_mode: command.dispatchMode,
        target_ref: command.targetRef,
        correlation_key_path: command.correlationKeyPath ?? null,
        priority: command.priority ?? 100,
        is_active: command.isActive ?? true,
      },
    );
    return parseAndMapResult(
      raw,
      WebhookEventRouteWireSchema,
      (w) => mapWebhookRoute(w),
      'POST /api/v1/webhook-endpoints/{id}/routes',
      this.logger,
      201,
    );
  }

  public async deleteWebhookEventRoute(
    endpointId: string,
    routeId: string,
  ): Promise<Result<void, ApiProblem>> {
    const raw = await this.http.delete<unknown>(
      `/api/v1/webhook-endpoints/${encodeURIComponent(endpointId)}/routes/${encodeURIComponent(routeId)}`,
    );
    return mapVoidResult(raw);
  }
}
