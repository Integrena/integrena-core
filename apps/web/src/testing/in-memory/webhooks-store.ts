import { type ApiProblem, err, ok, type Result } from '@integrena/ui/network';
import {
  type CreateWebhookEndpointCommand,
  type CreateWebhookEventRouteCommand,
  type RotateWebhookSecretCommand,
  type UpdateWebhookEndpointCommand,
  WebhookDispatchMode,
  type WebhookEndpoint,
  type WebhookEventRoute,
  WebhookPayloadSemantic,
  WebhookVerificationStrategy,
} from '../../domain';
import type { InMemoryRepoContext } from './context';

export class InMemoryWebhooksStore {
  private readonly ctx: InMemoryRepoContext;

  private webhookEndpointsData: WebhookEndpoint[] = [
    {
      id: 'whep_oracle_mdm',
      endpointSlug: 'oracle-mdm',
      ingressPath: '/api/v1/ingress/oracle-mdm',
      name: 'Oracle MDM Inbound Gateway',
      description: 'Receives MDM remote disconnect command batches and real-time sync pushes.',
      verificationStrategy: WebhookVerificationStrategy.HMAC_SHA256,
      primarySecretRef: 'secret/oracle-mdm-hmac-v1',
      secondarySecretRef: null,
      allowedMtlsSubject: null,
      secretRotatedAtUtc: null,
      boundConnectionId: 'conn_oracle_mdm',
      isActive: true,
      eventRoutes: [
        {
          id: 'whrt_disc_cmd',
          endpointId: 'whep_oracle_mdm',
          eventPattern: 'mdm.remote_disconnect.requested',
          payloadSemantic: WebhookPayloadSemantic.COMMAND,
          dispatchMode: WebhookDispatchMode.START_WORKFLOW,
          targetRef: 'energy.RemoteDisconnectBatchWorkflow',
          correlationKeyPath: 'batch_id',
          priority: 10,
          isActive: true,
          createdAtUtc: '2026-12-02T09:00:00Z',
        },
        {
          id: 'whrt_svc_orders',
          endpointId: 'whep_oracle_mdm',
          eventPattern: 'mdm.service_orders.updated',
          payloadSemantic: WebhookPayloadSemantic.DATA,
          dispatchMode: WebhookDispatchMode.SYNC_ENTITY,
          targetRef: 'ServiceOrders',
          correlationKeyPath: null,
          priority: 100,
          isActive: true,
          createdAtUtc: '2026-12-02T09:05:00Z',
        },
      ],
      createdAtUtc: '2026-12-02T09:00:00Z',
      updatedAtUtc: '2026-12-02T09:05:00Z',
    },
  ];

  constructor(ctx: InMemoryRepoContext) {
    this.ctx = ctx;
  }

  public async listWebhookEndpoints(
    boundConnectionId?: string,
  ): Promise<Result<readonly WebhookEndpoint[], ApiProblem>> {
    const forced = this.ctx.consumeForcedError<readonly WebhookEndpoint[]>();
    if (forced) return forced;
    const filtered = boundConnectionId
      ? this.webhookEndpointsData.filter((ep) => ep.boundConnectionId === boundConnectionId)
      : this.webhookEndpointsData;
    return ok(filtered.map((ep) => ({ ...ep, eventRoutes: [...ep.eventRoutes] })));
  }

  public async createWebhookEndpoint(
    command: CreateWebhookEndpointCommand,
  ): Promise<Result<WebhookEndpoint, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<WebhookEndpoint>();
    if (forced) return forced;
    const created: WebhookEndpoint = {
      id: `whep_${command.endpointSlug}`,
      endpointSlug: command.endpointSlug,
      ingressPath: `/api/v1/ingress/${command.endpointSlug}`,
      name: command.name,
      description: command.description ?? '',
      verificationStrategy: command.verificationStrategy,
      primarySecretRef: command.primarySecretRef ?? null,
      secondarySecretRef: null,
      allowedMtlsSubject: command.allowedMtlsSubject ?? null,
      secretRotatedAtUtc: null,
      boundConnectionId: command.boundConnectionId ?? null,
      isActive: true,
      eventRoutes: [],
      createdAtUtc: '2026-12-16T12:00:00Z',
      updatedAtUtc: '2026-12-16T12:00:00Z',
    };
    this.webhookEndpointsData = [...this.webhookEndpointsData, created];
    return ok(created);
  }

  public async updateWebhookEndpoint(
    endpointId: string,
    command: UpdateWebhookEndpointCommand,
  ): Promise<Result<WebhookEndpoint, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<WebhookEndpoint>();
    if (forced) return forced;
    const existing = this.webhookEndpointsData.find((ep) => ep.id === endpointId);
    if (!existing) {
      return err({ status: 404, code: 'NOT_FOUND', message: 'Webhook endpoint not found.' });
    }
    const updated: WebhookEndpoint = {
      ...existing,
      name: command.name ?? existing.name,
      description: command.description ?? existing.description,
      verificationStrategy: command.verificationStrategy ?? existing.verificationStrategy,
      primarySecretRef:
        command.primarySecretRef !== undefined
          ? command.primarySecretRef
          : existing.primarySecretRef,
      allowedMtlsSubject:
        command.allowedMtlsSubject !== undefined
          ? command.allowedMtlsSubject
          : existing.allowedMtlsSubject,
      boundConnectionId:
        command.boundConnectionId !== undefined
          ? command.boundConnectionId
          : existing.boundConnectionId,
      isActive: command.isActive ?? existing.isActive,
      updatedAtUtc: '2026-12-16T12:04:00Z',
    };
    this.webhookEndpointsData = this.webhookEndpointsData.map((ep) =>
      ep.id === endpointId ? updated : ep,
    );
    return ok(updated);
  }

  public async rotateWebhookSecret(
    endpointId: string,
    command: RotateWebhookSecretCommand,
  ): Promise<Result<WebhookEndpoint, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<WebhookEndpoint>();
    if (forced) return forced;
    const existing = this.webhookEndpointsData.find((ep) => ep.id === endpointId);
    if (!existing) {
      return err({ status: 404, code: 'NOT_FOUND', message: 'Webhook endpoint not found.' });
    }
    const updated: WebhookEndpoint = {
      ...existing,
      secondarySecretRef: existing.primarySecretRef,
      primarySecretRef: command.newPrimarySecretRef,
      secretRotatedAtUtc: '2026-12-16T12:05:00Z',
      updatedAtUtc: '2026-12-16T12:05:00Z',
    };
    this.webhookEndpointsData = this.webhookEndpointsData.map((ep) =>
      ep.id === endpointId ? updated : ep,
    );
    return ok(updated);
  }

  public async deleteWebhookEndpoint(endpointId: string): Promise<Result<void, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<void>();
    if (forced) return forced;
    this.webhookEndpointsData = this.webhookEndpointsData.filter((ep) => ep.id !== endpointId);
    return ok(undefined);
  }

  public async createWebhookEventRoute(
    endpointId: string,
    command: CreateWebhookEventRouteCommand,
  ): Promise<Result<WebhookEventRoute, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<WebhookEventRoute>();
    if (forced) return forced;
    const existing = this.webhookEndpointsData.find((ep) => ep.id === endpointId);
    if (!existing) {
      return err({ status: 404, code: 'NOT_FOUND', message: 'Webhook endpoint not found.' });
    }
    const route: WebhookEventRoute = {
      id: `whrt_${existing.eventRoutes.length + 1}`,
      endpointId,
      eventPattern: command.eventPattern,
      payloadSemantic: command.payloadSemantic,
      dispatchMode: command.dispatchMode,
      targetRef: command.targetRef,
      correlationKeyPath: command.correlationKeyPath ?? null,
      priority: command.priority ?? 100,
      isActive: command.isActive ?? true,
      createdAtUtc: '2026-12-16T12:10:00Z',
    };
    this.webhookEndpointsData = this.webhookEndpointsData.map((ep) =>
      ep.id === endpointId ? { ...ep, eventRoutes: [...ep.eventRoutes, route] } : ep,
    );
    return ok(route);
  }

  public async deleteWebhookEventRoute(
    endpointId: string,
    routeId: string,
  ): Promise<Result<void, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<void>();
    if (forced) return forced;
    this.webhookEndpointsData = this.webhookEndpointsData.map((ep) =>
      ep.id === endpointId
        ? { ...ep, eventRoutes: ep.eventRoutes.filter((r) => r.id !== routeId) }
        : ep,
    );
    return ok(undefined);
  }
}
