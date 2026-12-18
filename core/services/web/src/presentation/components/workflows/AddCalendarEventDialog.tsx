import {
  Button,
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
  Input,
  Label,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@integrena/ui';
import React, { useEffect, useId, useState } from 'react';
import {
  CalendarEventKind,
  type CalendarEventKindValue,
  type CreateCalendarEventCommand,
} from '../../../domain';

export const CALENDAR_KIND_LABELS: Readonly<Record<CalendarEventKindValue, string>> = {
  [CalendarEventKind.PUBLIC_HOLIDAY]: 'Public Holiday',
  [CalendarEventKind.FESTIVAL]: 'Festival',
  [CalendarEventKind.WEATHER_MORATORIUM]: 'Weather Moratorium',
  [CalendarEventKind.UTILITY_BLACKOUT]: 'Utility Blackout',
};

function todayIsoDate(): string {
  return new Date().toISOString().slice(0, 10);
}

const DEFAULT_CALENDAR_REASON = 'Added regulatory blackout date';

export interface AddCalendarEventDialogProps {
  readonly open: boolean;
  readonly onOpenChange: (open: boolean) => void;
  readonly isMutating: boolean;
  readonly onCreate: (command: CreateCalendarEventCommand) => Promise<boolean>;
}

export function AddCalendarEventDialog({
  open,
  onOpenChange,
  isMutating,
  onCreate,
}: AddCalendarEventDialogProps): React.JSX.Element {
  const idPrefix = useId();
  const dateId = `${idPrefix}-date`;
  const kindId = `${idPrefix}-kind`;
  const nameId = `${idPrefix}-name`;
  const feederId = `${idPrefix}-feeder`;
  const reasonId = `${idPrefix}-reason`;

  const [eventDate, setEventDate] = useState(todayIsoDate);
  const [kind, setKind] = useState<CalendarEventKindValue>(CalendarEventKind.PUBLIC_HOLIDAY);
  const [name, setName] = useState('');
  const [scopeFeederId, setScopeFeederId] = useState('');
  const [reason, setReason] = useState(DEFAULT_CALENDAR_REASON);
  const [formError, setFormError] = useState<string | null>(null);

  useEffect(() => {
    if (!open) {
      setEventDate(todayIsoDate());
      setKind(CalendarEventKind.PUBLIC_HOLIDAY);
      setName('');
      setScopeFeederId('');
      setReason(DEFAULT_CALENDAR_REASON);
      setFormError(null);
    }
  }, [open]);

  const handleOpenChange = (next: boolean): void => {
    if (!next && isMutating) return;
    onOpenChange(next);
  };

  const handleSubmit = async (e: React.FormEvent): Promise<void> => {
    e.preventDefault();
    setFormError(null);
    if (!eventDate.trim() || !name.trim()) {
      setFormError('Date and Event Name are required.');
      return;
    }
    if (reason.trim().length < 5) {
      setFormError('Audit reason must be at least 5 characters.');
      return;
    }
    const ok = await onCreate({
      eventDate: eventDate.trim(),
      kind,
      name: name.trim(),
      scopeFeederId: scopeFeederId.trim() || null,
      isActive: true,
      reason: reason.trim(),
    });
    if (ok) {
      onOpenChange(false);
    }
  };

  return (
    <Dialog open={open} onOpenChange={handleOpenChange}>
      <DialogContent className="sm:max-w-md">
        <DialogHeader>
          <DialogTitle>Add Utility Calendar Event</DialogTitle>
          <DialogDescription>
            Schedule a holiday, festival, or weather moratorium blocking remote disconnects.
          </DialogDescription>
        </DialogHeader>
        <form onSubmit={(e) => void handleSubmit(e)} className="space-y-4">
          <div className="space-y-1.5">
            <Label htmlFor={dateId}>Date (YYYY-MM-DD)</Label>
            <Input
              id={dateId}
              type="date"
              value={eventDate}
              onChange={(e) => setEventDate(e.target.value)}
            />
          </div>
          <div className="space-y-1.5">
            <Label htmlFor={kindId}>Category</Label>
            <Select
              value={kind}
              onValueChange={(val) => setKind(val as CalendarEventKindValue)}
            >
              <SelectTrigger id={kindId}>
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                {Object.values(CalendarEventKind).map((k) => (
                  <SelectItem key={k} value={k}>
                    {CALENDAR_KIND_LABELS[k]}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </div>
          <div className="space-y-1.5">
            <Label htmlFor={nameId}>Event Name</Label>
            <Input
              id={nameId}
              value={name}
              placeholder="Diwali Festival / Heatwave Moratorium"
              onChange={(e) => setName(e.target.value)}
            />
          </div>
          <div className="space-y-1.5">
            <Label htmlFor={feederId}>Feeder Scope (Optional)</Label>
            <Input
              id={feederId}
              value={scopeFeederId}
              placeholder="Leave blank for utility-wide"
              onChange={(e) => setScopeFeederId(e.target.value)}
            />
          </div>
          <div className="space-y-1.5">
            <Label htmlFor={reasonId}>Audit Reason</Label>
            <Input
              id={reasonId}
              value={reason}
              onChange={(e) => setReason(e.target.value)}
            />
          </div>
          {formError ? (
            <p role="alert" className="text-xs font-medium text-destructive">
              {formError}
            </p>
          ) : null}
          <DialogFooter>
            <Button
              type="button"
              variant="outline"
              disabled={isMutating}
              onClick={() => handleOpenChange(false)}
            >
              Cancel
            </Button>
            <Button type="submit" disabled={isMutating}>
              {isMutating ? 'Adding...' : 'Add Event'}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}
