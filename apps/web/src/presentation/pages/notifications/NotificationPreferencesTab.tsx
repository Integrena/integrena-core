import {
  Badge,
  DataTable,
  DataTableColumnHeader,
  FormSection,
  Switch,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import { Sliders } from 'lucide-react';
import React, { useMemo } from 'react';
import {
  useNotificationPreferences,
  useNotificationRoutes,
  useUpdateNotificationPreference,
} from '../../../application';
import { ApiProblemBanner } from '../../shared';
import { DEFAULT_EVENT_TYPES, PREFERENCE_CHANNELS } from './notification-constants';

interface PreferenceRow {
  readonly eventType: string;
}

export function NotificationPreferencesTab(): React.JSX.Element {
  const prefsQuery = useNotificationPreferences();
  const routesQuery = useNotificationRoutes();
  const { mutate: mutatePref, isPending: isPrefPending } = useUpdateNotificationPreference();

  const prefs = useMemo(() => prefsQuery.data ?? [], [prefsQuery.data]);
  const routes = useMemo(() => routesQuery.data ?? [], [routesQuery.data]);

  const knownEventRows = useMemo<PreferenceRow[]>(
    () =>
      Array.from(
        new Set([
          ...DEFAULT_EVENT_TYPES,
          ...routes.map((r) => r.eventType),
          ...prefs.map((p) => p.eventType),
        ]),
      )
        .sort()
        .map((eventType) => ({ eventType })),
    [prefs, routes],
  );

  const prefMap = useMemo(() => {
    const m = new Map<string, boolean>();
    for (const p of prefs) {
      m.set(`${p.eventType}::${p.channel}`, p.enabled);
    }
    return m;
  }, [prefs]);

  const columns = useMemo<ColumnDef<PreferenceRow>[]>(
    () => [
      {
        accessorKey: 'eventType',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Event Type" />,
        cell: ({ row }) => (
          <span className="font-mono text-xs font-medium text-foreground">
            {row.original.eventType}
          </span>
        ),
      },
      ...PREFERENCE_CHANNELS.map(
        (channel): ColumnDef<PreferenceRow> => ({
          id: channel,
          header: () => <span className="block text-center">{channel}</span>,
          meta: { cellClassName: 'text-center', stopRowClick: true },
          cell: ({ row }) => {
            const eventType = row.original.eventType;
            const isMandatory = routes.some(
              (r) =>
                r.enabled &&
                r.eventType === eventType &&
                r.channel === channel &&
                r.nonSuppressible,
            );
            const isEnabled = isMandatory || (prefMap.get(`${eventType}::${channel}`) ?? true);
            return (
              <div className="inline-flex items-center justify-center gap-2">
                <Switch
                  aria-label={`Toggle ${eventType} on ${channel}`}
                  checked={isEnabled}
                  disabled={isMandatory || isPrefPending}
                  onCheckedChange={(checked) =>
                    mutatePref({ eventType, channel, enabled: checked })
                  }
                />
                {isMandatory ? (
                  <Badge
                    variant="outline"
                    className="text-xs"
                    title="Locked by non-suppressible safety policy"
                  >
                    Mandatory
                  </Badge>
                ) : null}
              </div>
            );
          },
        }),
      ),
    ],
    [isPrefPending, mutatePref, prefMap, routes],
  );

  return (
    <div className="space-y-4">
      <ApiProblemBanner
        problem={prefsQuery.problem ?? routesQuery.problem}
        titlePrefix="Unable to Load Preferences"
        onRetry={() => {
          void prefsQuery.refetch();
          void routesQuery.refetch();
        }}
      />

      <FormSection title="Personal Alert Preferences">
        <DataTable
          variant="grid"
          maxHeight="none"
          columns={columns}
          data={knownEventRows}
          getRowId={(r) => r.eventType}
          isLoading={prefsQuery.isLoading || routesQuery.isLoading}
          ariaLabel="Personal alert preferences"
          emptyIcon={<Sliders aria-hidden="true" className="h-6 w-6" />}
          emptyTitle="No alert categories available"
        />
      </FormSection>
    </div>
  );
}
