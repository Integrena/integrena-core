import type { ApiProblem } from '@integrena/ui/network';
import type {
  AuditLogItem,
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
} from '../domain';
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
  ListWorkflowsParams,
  OpsCockpitRepositoryPort,
} from '../ports';
import { InMemoryConnectionEntitiesStore } from './in-memory/connection-entities-store';
import {
  createConnectionsMemoryState,
  InMemoryConnectionsStore,
} from './in-memory/connections-store';
import { InMemoryRepoContext } from './in-memory/context';
import { InMemoryDataExplorerStore } from './in-memory/data-explorer-store';
import { InMemoryNotificationsStore } from './in-memory/notifications-store';
import { InMemoryOperationsStore } from './in-memory/operations-store';
import { InMemoryPoliciesStore } from './in-memory/policies-store';
import { InMemoryWebhooksStore } from './in-memory/webhooks-store';
import { InMemoryWorkflowsStore } from './in-memory/workflows-store';

export class InMemoryOpsCockpitRepository implements OpsCockpitRepositoryPort {
  private readonly ctx = new InMemoryRepoContext();
  private readonly ops: InMemoryOperationsStore;
  private readonly dataExplorer: InMemoryDataExplorerStore;
  private readonly connections: InMemoryConnectionsStore;
  private readonly entities: InMemoryConnectionEntitiesStore;
  private readonly workflows: InMemoryWorkflowsStore;
  private readonly notifications: InMemoryNotificationsStore;
  private readonly policies: InMemoryPoliciesStore;
  private readonly webhooks: InMemoryWebhooksStore;

  constructor() {
    const connState = createConnectionsMemoryState();
    this.ops = new InMemoryOperationsStore(this.ctx);
    this.dataExplorer = new InMemoryDataExplorerStore(this.ctx);
    this.connections = new InMemoryConnectionsStore(this.ctx, connState);
    this.entities = new InMemoryConnectionEntitiesStore(this.ctx, connState, this.dataExplorer);
    this.workflows = new InMemoryWorkflowsStore(this.ctx);
    this.notifications = new InMemoryNotificationsStore(this.ctx);
    this.policies = new InMemoryPoliciesStore(this.ctx);
    this.webhooks = new InMemoryWebhooksStore(this.ctx);
  }

  public get auditLogs(): AuditLogItem[] { return this.ctx.auditLogs; }
  public set auditLogs(value: AuditLogItem[]) { this.ctx.auditLogs = value; }
  public get failNextWith(): ApiProblem | null { return this.ctx.failNextWith; }
  public set failNextWith(value: ApiProblem | null) { this.ctx.failNextWith = value; }
  public get lastReprocessCall() { return this.ctx.lastReprocessCall; }
  public get lastSliceReplayCall() { return this.ctx.lastSliceReplayCall; }
  public get lastDeliveryReplayCall() { return this.ctx.lastDeliveryReplayCall; }
  public get lastSurgicalPreviewCall() { return this.ctx.lastSurgicalPreviewCall; }
  public get lastSurgicalExecuteCall() { return this.ctx.lastSurgicalExecuteCall; }

  public getHealthOverview() { return this.ops.getHealthOverview(); }
  public listPipelines() { return this.ops.listPipelines(); }
  public listBatches(p?: ListBatchesParams) { return this.ops.listBatches(p); }
  public getBatchRawSnippet(p: GetRawSnippetParams) { return this.ops.getBatchRawSnippet(p); }
  public listBatchQuarantine(p: ListQuarantineParams) { return this.ops.listBatchQuarantine(p); }
  public reprocessQuarantine(id: string, reason: string) { return this.ops.reprocessQuarantine(id, reason); }
  public listExtractions(p?: ListExtractionsParams) { return this.ops.listExtractions(p); }
  public getExtractionDetail(id: string) { return this.ops.getExtractionDetail(id); }
  public replayExtractionSlice(jobId: string, sliceId: string, reason: string) { return this.ops.replayExtractionSlice(jobId, sliceId, reason); }
  public listDeliveries(p?: ListDeliveriesParams) { return this.ops.listDeliveries(p); }
  public getDeliveryDetail(id: string) { return this.ops.getDeliveryDetail(id); }
  public replayDelivery(id: string, reason: string, idempotencyKey?: string) { return this.ops.replayDelivery(id, reason, idempotencyKey); }
  public searchLineage(query: string) { return this.ops.searchLineage(query); }
  public listAuditLog(p?: ListAuditLogParams) { return this.ops.listAuditLog(p); }
  public previewReplay(req: ReplayPreviewRequest) { return this.ops.previewReplay(req); }
  public executeReplay(cmd: ReplayExecuteCommand) { return this.ops.executeReplay(cmd); }

  public listDataEntities() { return this.dataExplorer.listDataEntities(); }
  public listDataEntityRecords(p: ListEntityRecordsParams) { return this.dataExplorer.listDataEntityRecords(p); }
  public getDataEntityRecordDetail(key: string, id: string) { return this.dataExplorer.getDataEntityRecordDetail(key, id); }
  public getOrphanQualityReport() { return this.dataExplorer.getOrphanQualityReport(); }

  public listConnectorCatalog() { return this.connections.listConnectorCatalog(); }
  public listConnections() { return this.connections.listConnections(); }
  public getConnectionDetail(id: string) { return this.connections.getConnectionDetail(id); }
  public createConnection(cmd: CreateConnectionCommand) { return this.connections.createConnection(cmd); }
  public updateConnection(cmd: UpdateConnectionCommand) { return this.connections.updateConnection(cmd); }
  public deleteConnection(id: string) { return this.connections.deleteConnection(id); }
  public testConnection(id: string) { return this.connections.testConnection(id); }

  public discoverConnectionEntities(id: string) { return this.entities.discoverConnectionEntities(id); }
  public saveConnectionEntities(id: string, entities: readonly SaveConnectionEntityInput[]) { return this.entities.saveConnectionEntities(id, entities); }
  public triggerEntitySync(cId: string, eId: string, st?: SyncStrategyValue) { return this.entities.triggerEntitySync(cId, eId, st); }
  public stopEntitySync(cId: string, eId: string, clearSchedule?: boolean) { return this.entities.stopEntitySync(cId, eId, clearSchedule); }
  public removeConnectionEntity(cId: string, eId: string) { return this.entities.removeConnectionEntity(cId, eId); }
  public resetEntityCheckpoint(cId: string, eId: string) { return this.entities.resetEntityCheckpoint(cId, eId); }
  public listConnectionRuns(id: string) { return this.entities.listConnectionRuns(id); }
  public listEntityRuns(cId: string, eId: string) { return this.entities.listEntityRuns(cId, eId); }
  public listConnectionEntityRecords(p: ListConnectionEntityRecordsParams) { return this.entities.listConnectionEntityRecords(p); }
  public getConnectionEntityRecordDetail(cId: string, eId: string, rId: string) { return this.entities.getConnectionEntityRecordDetail(cId, eId, rId); }

  public listWorkflowCatalog() { return this.workflows.listWorkflowCatalog(); }
  public listWorkflows(p?: ListWorkflowsParams) { return this.workflows.listWorkflows(p); }
  public getWorkflowDetail(id: string) { return this.workflows.getWorkflowDetail(id); }
  public cancelWorkflow(id: string) { return this.workflows.cancelWorkflow(id); }
  public terminateWorkflow(id: string) { return this.workflows.terminateWorkflow(id); }
  public listWorkflowSchedules() { return this.workflows.listWorkflowSchedules(); }
  public pauseSchedule(id: string) { return this.workflows.pauseSchedule(id); }
  public unpauseSchedule(id: string) { return this.workflows.unpauseSchedule(id); }
  public triggerSchedule(id: string) { return this.workflows.triggerSchedule(id); }

  public listNotificationInbox(p?: ListNotificationInboxParams) { return this.notifications.listNotificationInbox(p); }
  public getNotificationUnreadCount() { return this.notifications.getNotificationUnreadCount(); }
  public markNotificationRead(id: string) { return this.notifications.markNotificationRead(id); }
  public markAllNotificationsRead() { return this.notifications.markAllNotificationsRead(); }
  public acknowledgeNotification(id: string) { return this.notifications.acknowledgeNotification(id); }
  public listNotificationDeliveries(p?: ListNotificationDeliveriesParams) { return this.notifications.listNotificationDeliveries(p); }
  public retryNotificationDelivery(id: string) { return this.notifications.retryNotificationDelivery(id); }
  public listNotificationRoutes() { return this.notifications.listNotificationRoutes(); }
  public upsertNotificationRoute(cmd: UpsertNotificationRouteCommand) { return this.notifications.upsertNotificationRoute(cmd); }
  public deleteNotificationRoute(id: string) { return this.notifications.deleteNotificationRoute(id); }
  public sendTestNotification(input: { readonly eventType: string; readonly severity: NotificationSeverityValue; readonly title: string; readonly summary: string }) { return this.notifications.sendTestNotification(input); }
  public listNotificationPreferences() { return this.notifications.listNotificationPreferences(); }
  public updateNotificationPreference(input: { readonly eventType: string; readonly channel: NotificationChannelValue; readonly enabled: boolean }) { return this.notifications.updateNotificationPreference(input); }

  public listPolicyTypes() { return this.policies.listPolicyTypes(); }
  public listPolicies(p?: ListPoliciesParams) { return this.policies.listPolicies(p); }
  public createPolicy(cmd: CreatePolicyCommand) { return this.policies.createPolicy(cmd); }
  public updatePolicy(cmd: UpdatePolicyCommand) { return this.policies.updatePolicy(cmd); }
  public deletePolicy(id: string) { return this.policies.deletePolicy(id); }
  public listCalendarEvents(p?: ListCalendarEventsParams) { return this.policies.listCalendarEvents(p); }
  public createCalendarEvent(cmd: CreateCalendarEventCommand) { return this.policies.createCalendarEvent(cmd); }
  public deleteCalendarEvent(id: string) { return this.policies.deleteCalendarEvent(id); }

  public listWebhookEndpoints(boundConnectionId?: string) { return this.webhooks.listWebhookEndpoints(boundConnectionId); }
  public createWebhookEndpoint(cmd: CreateWebhookEndpointCommand) { return this.webhooks.createWebhookEndpoint(cmd); }
  public updateWebhookEndpoint(id: string, cmd: UpdateWebhookEndpointCommand) { return this.webhooks.updateWebhookEndpoint(id, cmd); }
  public rotateWebhookSecret(id: string, cmd: RotateWebhookSecretCommand) { return this.webhooks.rotateWebhookSecret(id, cmd); }
  public deleteWebhookEndpoint(id: string) { return this.webhooks.deleteWebhookEndpoint(id); }
  public createWebhookEventRoute(id: string, cmd: CreateWebhookEventRouteCommand) { return this.webhooks.createWebhookEventRoute(id, cmd); }
  public deleteWebhookEventRoute(id: string, rId: string) { return this.webhooks.deleteWebhookEventRoute(id, rId); }
}
