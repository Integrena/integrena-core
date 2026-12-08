export type RollingTimeWindow = '6h' | '24h' | '7d' | '30d';

export type TimeBucketGranularity = '15m' | 'hour' | 'day';

export interface RollingTimeWindowOption {
  readonly value: RollingTimeWindow;
  readonly label: string;
  readonly shortLabel: string;
}

export const ROLLING_TIME_WINDOW_OPTIONS: readonly RollingTimeWindowOption[] = [
  { value: '6h', label: 'Last 6 hours', shortLabel: '6h' },
  { value: '24h', label: 'Last 24 hours', shortLabel: '24h' },
  { value: '7d', label: 'Last 7 days', shortLabel: '7d' },
  { value: '30d', label: 'Last 30 days', shortLabel: '30d' },
];

export const CHART_SERIES_PALETTE: readonly string[] = [
  'bg-chart-1',
  'bg-chart-2',
  'bg-chart-3',
  'bg-chart-4',
  'bg-chart-5',
];

export function getTimeWindowDisplayLabel(window: RollingTimeWindow): string {
  return ROLLING_TIME_WINDOW_OPTIONS.find((opt) => opt.value === window)?.label ?? window;
}

export function formatGranularityDescriptor(granularity: TimeBucketGranularity): {
  readonly cadence: string;
  readonly unit: string;
} {
  if (granularity === '15m') {
    return { cadence: '15-minute', unit: '15m' };
  }
  if (granularity === 'hour') {
    return { cadence: 'Hourly', unit: 'hr' };
  }
  return { cadence: 'Daily', unit: 'day' };
}

export function formatChartInteger(value: number): string {
  return new Intl.NumberFormat(undefined, { maximumFractionDigits: 0 }).format(value);
}

export function computeNiceChartMax(maxValue: number): number {
  if (maxValue <= 0) return 4;
  if (maxValue <= 4) return 4;
  if (maxValue <= 8) return 8;
  const magnitude = 10 ** Math.floor(Math.log10(maxValue));
  const normalized = maxValue / magnitude;
  if (normalized <= 1) return magnitude;
  if (normalized <= 2) return 2 * magnitude;
  if (normalized <= 5) return 5 * magnitude;
  return 10 * magnitude;
}

export function getLocalTimeZoneLabel(referenceDate: Date = new Date(), timeZone?: string): string {
  try {
    const part = new Intl.DateTimeFormat(undefined, {
      timeZone,
      timeZoneName: 'short',
    })
      .formatToParts(referenceDate)
      .find((entry) => entry.type === 'timeZoneName')?.value;
    return part || 'Local';
  } catch {
    return 'Local';
  }
}

export function formatBucketAxisLabel(
  iso: string,
  granularity: TimeBucketGranularity,
  timeZone?: string,
): string {
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return '';

  if (granularity === '15m' || granularity === 'hour') {
    return new Intl.DateTimeFormat(undefined, {
      hour: '2-digit',
      minute: '2-digit',
      hourCycle: 'h23',
      timeZone,
    }).format(date);
  }

  return new Intl.DateTimeFormat(undefined, {
    month: 'short',
    day: 'numeric',
    timeZone,
  }).format(date);
}

export function formatBucketRangeHeading(
  startIso: string,
  endIso: string,
  granularity: TimeBucketGranularity,
  timeZone?: string,
): string {
  const startDate = new Date(startIso);
  const endDate = new Date(endIso);
  if (Number.isNaN(startDate.getTime()) || Number.isNaN(endDate.getTime())) {
    return startIso;
  }

  const tzLabel = getLocalTimeZoneLabel(startDate, timeZone);
  const dayFmt = new Intl.DateTimeFormat(undefined, {
    month: 'short',
    day: 'numeric',
    timeZone,
  });
  const timeFmt = new Intl.DateTimeFormat(undefined, {
    hour: '2-digit',
    minute: '2-digit',
    hourCycle: 'h23',
    timeZone,
  });

  const startDay = dayFmt.format(startDate);
  const endDay = dayFmt.format(endDate);
  const startTime = timeFmt.format(startDate);
  const endTime = timeFmt.format(endDate);

  if (granularity === 'day' && startTime === '00:00' && endTime === '00:00') {
    const fullDay = new Intl.DateTimeFormat(undefined, {
      weekday: 'short',
      month: 'short',
      day: 'numeric',
      year: 'numeric',
      timeZone,
    }).format(startDate);
    return `${fullDay} (${tzLabel})`;
  }

  if (startDay === endDay) {
    return `${startDay}, ${startTime}–${endTime} ${tzLabel}`;
  }
  return `${startDay} ${startTime} – ${endDay} ${endTime} ${tzLabel}`;
}

export function formatLocalTimeRangeChip(
  afterIso?: string,
  beforeIso?: string,
  timeZone?: string,
): string {
  const start = afterIso ? new Date(afterIso) : null;
  const end = beforeIso ? new Date(beforeIso) : null;
  const validStart = start && !Number.isNaN(start.getTime()) ? start : null;
  const validEnd = end && !Number.isNaN(end.getTime()) ? end : null;

  const dayFmt = new Intl.DateTimeFormat(undefined, {
    month: 'short',
    day: 'numeric',
    timeZone,
  });
  const timeFmt = new Intl.DateTimeFormat(undefined, {
    hour: '2-digit',
    minute: '2-digit',
    hourCycle: 'h23',
    timeZone,
  });

  if (validStart && validEnd) {
    const tzLabel = getLocalTimeZoneLabel(validStart, timeZone);
    const startDay = dayFmt.format(validStart);
    const endDay = dayFmt.format(validEnd);
    const startTime = timeFmt.format(validStart);
    const endTime = timeFmt.format(validEnd);
    if (startDay === endDay) {
      return `${startDay}, ${startTime}–${endTime} ${tzLabel}`;
    }
    return `${startDay} ${startTime} – ${endDay} ${endTime} ${tzLabel}`;
  }

  if (validStart) {
    const tzLabel = getLocalTimeZoneLabel(validStart, timeZone);
    return `Since ${dayFmt.format(validStart)}, ${timeFmt.format(validStart)} ${tzLabel}`;
  }

  if (validEnd) {
    const tzLabel = getLocalTimeZoneLabel(validEnd, timeZone);
    return `Before ${dayFmt.format(validEnd)}, ${timeFmt.format(validEnd)} ${tzLabel}`;
  }

  return `${afterIso ?? ''} – ${beforeIso ?? ''}`.trim();
}

export function resolveAxisLabelStep(
  bucketCount: number,
  granularity: TimeBucketGranularity,
): number {
  if (granularity === '15m' || granularity === 'hour') {
    return 4;
  }
  if (bucketCount <= 7) {
    return 1;
  }
  return 5;
}
