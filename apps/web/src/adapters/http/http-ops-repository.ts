import type { HttpClientPort } from '@integrena/ui/network';
import type { FrontendLoggerPort } from '@integrena/ui/observability';
import type {
  CreateCalendarEventCommand,
  CreateConnectionCommand,
  CreatePolicyCommand,
  CreateWebhookEndpointCommand,
  CreateWebhookEventRouteCommand,
  NotificationChannelValue,
  NotificationSeverityValue,
  ReplayExecuteCommand,
  ReplayPreviewRequest,
  RotateWebhookSecretCommand,
  SaveConnectionEntityInput,
  SyncStrategyValue,
  UpdateConnectionCommand,
  UpdatePolicyCommand,
  UpdateWebhookEndpointCommand,
  UpsertNotificationRouteCommand,
} from '../../domain';
import type {
  GetRawSnippetParams,
  ListAuditLogParams,
  ListBatchesParams,
  ListCalendarEventsParams,
  ListConnectionEntityRecordsParams,
  ListDeliveriesParams,
  ListEntityRecordsParams,
  ListExtractionsParams,
  ListNotificationDeliveriesParams,
  ListNotificationInboxParams,
  ListPoliciesParams,
  ListQuarantineParams,
  ListSchedulesParams,
  ListWorkflowsParams,
  OpsCockpitRepositoryPort,
} from '../../ports';
import { ConnectionEntitiesHttpClient } from './clients/connection-entities-client';
import { ConnectionsHttpClient } from './clients/connections-client';
import { DataExplorerHttpClient } from './clients/data-explorer-client';
import { DeliveriesLineageHttpClient } from './clients/deliveries-lineage-client';
import { NotificationsHttpClient } from './clients/notifications-client';
import { OperationsHttpClient } from './clients/operations-client';
import { PoliciesHttpClient } from './clients/policies-client';
import { WebhooksHttpClient } from './clients/webhooks-client';
import { WorkflowsHttpClient } from './clients/workflows-client';

export class HttpOpsCockpitRepository implements OpsCockpitRepositoryPort {
  private readonly ops: OperationsHttpClient;
  private readonly deliveries: DeliveriesLineageHttpClient;
  private readonly data: DataExplorerHttpClient;
  private readonly connections: ConnectionsHttpClient;
  private readonly entities: ConnectionEntitiesHttpClient;
  private readonly workflows: WorkflowsHttpClient;
  private readonly notifications: NotificationsHttpClient;
  private readonly policies: PoliciesHttpClient;
  private readonly webhooks: WebhooksHttpClient;

  constructor(http: HttpClientPort, logger?: FrontendLoggerPort) {
    this.ops = new OperationsHttpClient(http, logger);
    this.deliveries = new DeliveriesLineageHttpClient(http, logger);
    this.data = new DataExplorerHttpClient(http, logger);
    this.connections = new ConnectionsHttpClient(http, logger);
    this.entities = new ConnectionEntitiesHttpClient(http, logger);
    this.workflows = new WorkflowsHttpClient(http, logger);
    this.notifications = new NotificationsHttpClient(http, logger);
    this.policies = new PoliciesHttpClient(http, logger);
    this.webhooks = new WebhooksHttpClient(http, logger);
  }

  public getHealthOverview(s?: AbortSignal) { return this.ops.getHealthOverview(s); }
  public listPipelines(s?: AbortSignal) { return this.ops.listPipelines(s); }
  public listBatches(p?: ListBatchesParams, s?: AbortSignal) { return this.ops.listBatches(p, s); }
  public getBatchRawSnippet(p: GetRawSnippetParams, s?: AbortSignal) { return this.ops.getBatchRawSnippet(p, s); }
  public listBatchQuarantine(p: ListQuarantineParams, s?: AbortSignal) { return this.ops.listBatchQuarantine(p, s); }
  public reprocessQuarantine(id: string, reason: string) { return this.ops.reprocessQuarantine(id, reason); }
  public listExtractions(p?: ListExtractionsParams, s?: AbortSignal) { return this.ops.listExtractions(p, s); }
  public getExtractionDetail(id: string, s?: AbortSignal) { return this.ops.getExtractionDetail(id, s); }
  public replayExtractionSlice(jobId: string, sliceId: string, reason: string) { return this.ops.replayExtractionSlice(jobId, sliceId, reason); }

  public listDeliveries(p?: ListDeliveriesParams, s?: AbortSignal) { return this.deliveries.listDeliveries(p, s); }
  public getDeliveryDetail(id: string, s?: AbortSignal) { return this.deliveries.getDeliveryDetail(id, s); }
  public replayDelivery(id: string, reason: string, idempotencyKey?: string) { return this.deliveries.replayDelivery(id, reason, idempotencyKey); }
  public searchLineage(query: string, s?: AbortSignal) { return this.deliveries.searchLineage(query, s); }
  public listAuditLog(p?: ListAuditLogParams, s?: AbortSignal) { return this.deliveries.listAuditLog(p, s); }
  public previewReplay(req: ReplayPreviewRequest) { return this.deliveries.previewReplay(req); }
  public executeReplay(cmd: ReplayExecuteCommand) { return this.deliveries.executeReplay(cmd); }

  public listDataEntities(s?: AbortSignal) { return this.data.listDataEntities(s); }
  public listDataEntityRecords(p: ListEntityRecordsParams, s?: AbortSignal) { return this.data.listDataEntityRecords(p, s); }
  public getDataEntityRecordDetail(key: string, id: string, s?: AbortSignal) { return this.data.getDataEntityRecordDetail(key, id, s); }
  public getOrphanQualityReport(s?: AbortSignal) { return this.data.getOrphanQualityReport(s); }

  public listConnectorCatalog(s?: AbortSignal) { return this.connections.listConnectorCatalog(s); }
  public listConnections(s?: AbortSignal) { return this.connections.listConnections(s); }
  public getConnectionDetail(id: string, s?: AbortSignal) { return this.connections.getConnectionDetail(id, s); }
  public createConnection(cmd: CreateConnectionCommand) { return this.connections.createConnection(cmd); }
  public updateConnection(cmd: UpdateConnectionCommand) { return this.connections.updateConnection(cmd); }
  public deleteConnection(id: string) { return this.connections.deleteConnection(id); }
  public testConnection(id: string) { return this.connections.testConnection(id); }

  public discoverConnectionEntities(id: string) { return this.entities.discoverConnectionEntities(id); }
  public saveConnectionEntities(id: string, entities: readonly SaveConnectionEntityInput[]) { return this.entities.saveConnectionEntities(id, entities); }
  public triggerEntitySync(cId: string, eId: string, st?: SyncStrategyValue) { return this.entities.triggerEntitySync(cId, eId, st); }
  public stopEntitySync(cId: string, eId: string, clearSchedule?: boolean) { return this.entities.stopEntitySync(cId, eId, clearSchedule); }
  public removeConnectionEntity(cId: string, eId: string) { return this.entities.removeConnectionEntity(cId, eId); }
  public resetEntityCheckpoint(cId: string, eId: string, reason: string) { return this.entities.resetEntityCheckpoint(cId, eId, reason); }
  public listConnectionRuns(id: string, s?: AbortSignal) { return this.entities.listConnectionRuns(id, s); }
  public listEntityRuns(cId: string, eId: string, s?: AbortSignal) { return this.entities.listEntityRuns(cId, eId, s); }
  public listConnectionEntityRecords(p: ListConnectionEntityRecordsParams, s?: AbortSignal) { return this.entities.listConnectionEntityRecords(p, s); }
  public getConnectionEntityRecordDetail(cId: string, eId: string, rId: string, s?: AbortSignal) { return this.entities.getConnectionEntityRecordDetail(cId, eId, rId, s); }

  public listWorkflowCatalog(s?: AbortSignal) { return this.workflows.listWorkflowCatalog(s); }
  public listWorkflows(p?: ListWorkflowsParams, s?: AbortSignal) { return this.workflows.listWorkflows(p, s); }
  public getWorkflowDetail(id: string, runId?: string, s?: AbortSignal) { return this.workflows.getWorkflowDetail(id, runId, s); }
  public cancelWorkflow(id: string, reason: string, runId?: string) { return this.workflows.cancelWorkflow(id, reason, runId); }
  public terminateWorkflow(id: string, reason: string, runId?: string) { return this.workflows.terminateWorkflow(id, reason, runId); }
  public listWorkflowSchedules(p?: ListSchedulesParams, s?: AbortSignal) { return this.workflows.listWorkflowSchedules(p, s); }
  public pauseSchedule(id: string, reason: string) { return this.workflows.pauseSchedule(id, reason); }
  public unpauseSchedule(id: string, reason: string) { return this.workflows.unpauseSchedule(id, reason); }
  public triggerSchedule(id: string) { return this.workflows.triggerSchedule(id); }

  public listNotificationInbox(p?: ListNotificationInboxParams, s?: AbortSignal) { return this.notifications.listNotificationInbox(p, s); }
  public getNotificationUnreadCount(s?: AbortSignal) { return this.notifications.getNotificationUnreadCount(s); }
  public markNotificationRead(id: string) { return this.notifications.markNotificationRead(id); }
  public markAllNotificationsRead() { return this.notifications.markAllNotificationsRead(); }
  public acknowledgeNotification(id: string) { return this.notifications.acknowledgeNotification(id); }
  public listNotificationDeliveries(p?: ListNotificationDeliveriesParams, s?: AbortSignal) { return this.notifications.listNotificationDeliveries(p, s); }
  public retryNotificationDelivery(id: string, reason: string) { return this.notifications.retryNotificationDelivery(id, reason); }
  public listNotificationRoutes(s?: AbortSignal) { return this.notifications.listNotificationRoutes(s); }
  public upsertNotificationRoute(cmd: UpsertNotificationRouteCommand) { return this.notifications.upsertNotificationRoute(cmd); }
  public deleteNotificationRoute(id: string) { return this.notifications.deleteNotificationRoute(id); }
  public sendTestNotification(input: { readonly eventType: string; readonly severity: NotificationSeverityValue; readonly title: string; readonly summary: string }) { return this.notifications.sendTestNotification(input); }
  public listNotificationPreferences(s?: AbortSignal) { return this.notifications.listNotificationPreferences(s); }
  public updateNotificationPreference(input: { readonly eventType: string; readonly channel: NotificationChannelValue; readonly enabled: boolean }) { return this.notifications.updateNotificationPreference(input); }

  public listPolicyTypes(s?: AbortSignal) { return this.policies.listPolicyTypes(s); }
  public listPolicies(p?: ListPoliciesParams, s?: AbortSignal) { return this.policies.listPolicies(p, s); }
  public createPolicy(cmd: CreatePolicyCommand) { return this.policies.createPolicy(cmd); }
  public updatePolicy(cmd: UpdatePolicyCommand) { return this.policies.updatePolicy(cmd); }
  public deletePolicy(id: string, reason: string) { return this.policies.deletePolicy(id, reason); }
  public listCalendarEvents(p?: ListCalendarEventsParams, s?: AbortSignal) { return this.policies.listCalendarEvents(p, s); }
  public createCalendarEvent(cmd: CreateCalendarEventCommand) { return this.policies.createCalendarEvent(cmd); }
  public deleteCalendarEvent(id: string, reason: string) { return this.policies.deleteCalendarEvent(id, reason); }

  public listWebhookEndpoints(boundConnectionId?: string, s?: AbortSignal) { return this.webhooks.listWebhookEndpoints(boundConnectionId, s); }
  public createWebhookEndpoint(cmd: CreateWebhookEndpointCommand) { return this.webhooks.createWebhookEndpoint(cmd); }
  public updateWebhookEndpoint(id: string, cmd: UpdateWebhookEndpointCommand) { return this.webhooks.updateWebhookEndpoint(id, cmd); }
  public rotateWebhookSecret(id: string, cmd: RotateWebhookSecretCommand) { return this.webhooks.rotateWebhookSecret(id, cmd); }
  public deleteWebhookEndpoint(id: string) { return this.webhooks.deleteWebhookEndpoint(id); }
  public createWebhookEventRoute(id: string, cmd: CreateWebhookEventRouteCommand) { return this.webhooks.createWebhookEventRoute(id, cmd); }
  public deleteWebhookEventRoute(id: string, rId: string) { return this.webhooks.deleteWebhookEventRoute(id, rId); }
}
