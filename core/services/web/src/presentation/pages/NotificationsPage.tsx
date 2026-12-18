import { Button, PageHeader, Tabs, TabsContent, TabsList, TabsTrigger } from '@integrena/ui';
import { useIsFetching, useQueryClient } from '@tanstack/react-query';
import { Bell, RefreshCw, Send, ShieldAlert, Sliders } from 'lucide-react';
import React, { useState } from 'react';
import { opsQueryKeys, useNotificationUnreadCount, useOperatorSession } from '../../application';
import { canExecuteReplay, canOperateCockpit } from '../../domain';
import type { CockpitNavigateFn } from '../shared';
import { AlertRulesTab } from './notifications/AlertRulesTab';
import { NotificationDeliveriesTab } from './notifications/NotificationDeliveriesTab';
import { NotificationInboxTab } from './notifications/NotificationInboxTab';
import { NotificationPreferencesTab } from './notifications/NotificationPreferencesTab';
import { SendTestAlertDialog } from './notifications/SendTestAlertDialog';

export interface NotificationsPageProps {
  readonly onNavigate: CockpitNavigateFn;
}

export function NotificationsPage({ onNavigate }: NotificationsPageProps): React.JSX.Element {
  const queryClient = useQueryClient();
  const { capabilities, orgUnitId, subject } = useOperatorSession();
  const canOperate = canOperateCockpit(capabilities);
  const canAdmin = canExecuteReplay(capabilities);

  const [testModalOpen, setTestModalOpen] = useState<boolean>(false);
  const unreadQuery = useNotificationUnreadCount();
  const unreadCount = unreadQuery.data ?? 0;
  const isFetchingNotifications =
    useIsFetching({ queryKey: opsQueryKeys.notificationsPrefix(orgUnitId, subject) }) > 0;

  return (
    <div className="space-y-6">
      <PageHeader
        title="Notifications"
        actions={
          <>
            {canAdmin ? (
              <Button
                type="button"
                variant="outline"
                size="sm"
                className="gap-1.5"
                onClick={() => setTestModalOpen(true)}
              >
                <Send aria-hidden="true" className="h-3.5 w-3.5" />
                <span>Send Test Alert</span>
              </Button>
            ) : null}
            <Button
              type="button"
              variant="outline"
              size="sm"
              disabled={isFetchingNotifications}
              className="gap-1.5"
              onClick={() => {
                void queryClient.invalidateQueries({
                  queryKey: opsQueryKeys.notificationsPrefix(orgUnitId, subject),
                });
              }}
            >
              <RefreshCw
                aria-hidden="true"
                className={`h-3.5 w-3.5 ${isFetchingNotifications ? 'animate-spin' : ''}`}
              />
              <span>Refresh</span>
            </Button>
          </>
        }
      />

      <Tabs defaultValue="inbox" className="space-y-4">
        <TabsList variant="underline">
          <TabsTrigger value="inbox" variant="underline" className="gap-1.5">
            <Bell aria-hidden="true" className="h-3.5 w-3.5" />
            <span>Inbox {unreadCount > 0 ? `(${unreadCount})` : ''}</span>
          </TabsTrigger>
          <TabsTrigger value="deliveries" variant="underline" className="gap-1.5">
            <Send aria-hidden="true" className="h-3.5 w-3.5" />
            <span>Delivery Log</span>
          </TabsTrigger>
          <TabsTrigger value="rules" variant="underline" className="gap-1.5">
            <ShieldAlert aria-hidden="true" className="h-3.5 w-3.5" />
            <span>Alert Rules</span>
          </TabsTrigger>
          <TabsTrigger value="preferences" variant="underline" className="gap-1.5">
            <Sliders aria-hidden="true" className="h-3.5 w-3.5" />
            <span>My Preferences</span>
          </TabsTrigger>
        </TabsList>

        <TabsContent value="inbox" className="mt-4">
          <NotificationInboxTab onNavigate={onNavigate} />
        </TabsContent>

        <TabsContent value="deliveries" className="mt-4">
          <NotificationDeliveriesTab canOperate={canOperate} />
        </TabsContent>

        <TabsContent value="rules" className="mt-4">
          <AlertRulesTab canAdmin={canAdmin} />
        </TabsContent>

        <TabsContent value="preferences" className="mt-4">
          <NotificationPreferencesTab />
        </TabsContent>
      </Tabs>

      <SendTestAlertDialog open={testModalOpen} onOpenChange={setTestModalOpen} />
    </div>
  );
}
