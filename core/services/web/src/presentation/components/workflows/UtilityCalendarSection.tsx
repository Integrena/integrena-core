import {
  type ApiProblem,
  Badge,
  Button,
  DataTable,
  FormSection,
  formatLocalTimestamp,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import { CalendarOff, Plus, Trash2 } from 'lucide-react';
import React, { useMemo, useState } from 'react';
import type { CreateCalendarEventCommand, UtilityCalendarEvent } from '../../../domain';
import { AuditedActionDialog } from '../../shared';
import { AddCalendarEventDialog, CALENDAR_KIND_LABELS } from './AddCalendarEventDialog';

export interface UtilityCalendarSectionProps {
  readonly events: readonly UtilityCalendarEvent[];
  readonly isLoading: boolean;
  readonly canOperate: boolean;
  readonly canAdmin: boolean;
  readonly isMutating: boolean;
  readonly deleteProblem?: ApiProblem | null;
  readonly onResetDeleteProblem?: () => void;
  readonly onCreate: (command: CreateCalendarEventCommand) => Promise<boolean>;
  readonly onDelete: (eventId: string, reason: string) => Promise<boolean>;
}

export function UtilityCalendarSection({
  events,
  isLoading,
  canOperate,
  canAdmin,
  isMutating,
  deleteProblem = null,
  onResetDeleteProblem,
  onCreate,
  onDelete,
}: UtilityCalendarSectionProps): React.JSX.Element {
  const [addOpen, setAddOpen] = useState(false);
  const [deleteTarget, setDeleteTarget] = useState<UtilityCalendarEvent | null>(null);

  const columns = useMemo<ColumnDef<UtilityCalendarEvent>[]>(() => {
    const base: ColumnDef<UtilityCalendarEvent>[] = [
      {
        accessorKey: 'eventDate',
        header: 'Date',
        cell: ({ row }) => (
          <span className="font-mono text-xs font-medium text-foreground">
            {row.original.eventDate}
          </span>
        ),
      },
      {
        accessorKey: 'kind',
        header: 'Category',
        cell: ({ row }) => (
          <Badge variant="outline">
            {CALENDAR_KIND_LABELS[row.original.kind] ?? row.original.kind}
          </Badge>
        ),
      },
      {
        accessorKey: 'name',
        header: 'Event Name',
        cell: ({ row }) => (
          <span className="text-sm font-medium text-foreground">{row.original.name}</span>
        ),
      },
      {
        accessorKey: 'scopeFeederId',
        header: 'Scope',
        cell: ({ row }) => (
          <span className="text-xs text-muted-foreground">
            {row.original.scopeFeederId
              ? `Feeder ${row.original.scopeFeederId}`
              : 'All Utility Feeders'}
          </span>
        ),
      },
      {
        accessorKey: 'createdAtUtc',
        header: 'Added',
        cell: ({ row }) => (
          <span className="text-xs text-muted-foreground">
            {formatLocalTimestamp(row.original.createdAtUtc)}
          </span>
        ),
      },
    ];
    if (canAdmin) {
      base.push({
        id: 'actions',
        header: '',
        meta: { stopRowClick: true },
        cell: ({ row }) => (
          <Button
            type="button"
            size="icon"
            variant="ghost"
            disabled={isMutating}
            aria-label={`Remove ${row.original.name}`}
            onClick={() => {
              onResetDeleteProblem?.();
              setDeleteTarget(row.original);
            }}
          >
            <Trash2 aria-hidden="true" className="h-4 w-4 text-muted-foreground" />
          </Button>
        ),
      });
    }
    return base;
  }, [canAdmin, isMutating]);

  return (
    <FormSection
      title="Utility Holiday & Moratorium Calendar"
      description="Public holidays, festivals, and extreme-weather moratoriums blocking remote disconnects."
      actions={
        canOperate ? (
          <Button
            type="button"
            size="sm"
            variant="outline"
            className="gap-1.5"
            onClick={() => setAddOpen(true)}
          >
            <Plus aria-hidden="true" className="h-3.5 w-3.5" />
            <span>Add Calendar Event</span>
          </Button>
        ) : null
      }
    >
      <DataTable
        variant="grid"
        columns={columns}
        data={events}
        getRowId={(ev) => ev.id}
        isLoading={isLoading}
        ariaLabel="Utility holiday and moratorium calendar"
        emptyIcon={<CalendarOff aria-hidden="true" className="h-6 w-6" />}
        emptyTitle="No blackout dates scheduled"
      />

      <AddCalendarEventDialog
        open={addOpen}
        onOpenChange={setAddOpen}
        isMutating={isMutating}
        onCreate={onCreate}
      />

      <AuditedActionDialog
        open={deleteTarget !== null}
        onOpenChange={(open) => {
          if (!open) {
            setDeleteTarget(null);
            onResetDeleteProblem?.();
          }
        }}
        title="Remove Calendar Event"
        description="Removing a blackout date re-enables remote disconnection workflows on that date."
        targetLabel="Calendar Event"
        targetId={deleteTarget ? `${deleteTarget.name} (${deleteTarget.eventDate})` : ''}
        confirmLabel="Confirm Remove"
        confirmVariant="destructive"
        reasonPlaceholder="e.g. NWS-2026-07: Weather moratorium lifted early"
        isPending={isMutating}
        problem={deleteProblem}
        onConfirm={async ({ reason }) => {
          if (!deleteTarget) return false;
          return onDelete(deleteTarget.id, reason);
        }}
      />
    </FormSection>
  );
}
