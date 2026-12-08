import { BarChart3, ChevronRight } from 'lucide-react';
import { useId, useMemo, useState } from 'react';
import {
  computeNiceChartMax,
  formatBucketAxisLabel,
  formatBucketRangeHeading,
  formatChartInteger,
  resolveAxisLabelStep,
  type TimeBucketGranularity,
} from '../../lib/time-series';
import { cn } from '../../lib/utils';
import { Badge } from './badge';
import { Card, CardContent } from './card';
import { SegmentedControl, type SegmentedControlOption } from './segmented-control';

export interface TimeSeriesBarSegment {
  readonly key: string;
  readonly label: string;
  readonly count: number;
  readonly colorClass: string;
  /** Optional text accent used inside the hover/focus inspection header. */
  readonly textColorClass?: string;
}

export interface TimeSeriesBucketItem {
  readonly startIso: string;
  readonly endIso: string;
  /** Total volume in this bucket (used for empty detection, hover total, and click eligibility). */
  readonly total: number;
  /** Stacked bar segments in semantic priority order (first segment anchors to the X-axis). */
  readonly segments: readonly TimeSeriesBarSegment[];
  /** Optional concise breakdown appended to the column's accessible label. */
  readonly ariaSummary?: string;
}

export interface TimeSeriesLegendItem {
  readonly key: string;
  readonly label: string;
  readonly secondaryLabel?: string | null;
  readonly colorClass: string;
  readonly count?: number;
  readonly sharePct?: number;
  readonly alertLabel?: string;
  readonly onClick?: () => void;
}

export interface TimeSeriesChartMode<TMode extends string = string> {
  readonly value: TMode;
  readonly label: string;
  /** `'header'` renders compact inline dots next to the mode toggle; `'footer'` renders rich chips below the chart. */
  readonly legendPlacement?: 'header' | 'footer';
  readonly legendItems: readonly TimeSeriesLegendItem[];
  readonly buckets: readonly TimeSeriesBucketItem[];
  /** Optional hover label for unplotted remainder when `bucket.total > sum(segments)` (e.g. "in flight"). */
  readonly unplottedRemainderLabel?: string;
}

export interface TimeSeriesBarChartProps<TMode extends string = string> {
  readonly title: string;
  readonly description?: string;
  readonly granularity: TimeBucketGranularity;
  readonly modes: readonly TimeSeriesChartMode<TMode>[];
  readonly activeMode?: TMode;
  readonly defaultMode?: TMode;
  readonly onModeChange?: (mode: TMode) => void;
  /** Plural noun for the summary total (e.g. "transactions", "runs", "events"). */
  readonly totalUnitLabel?: string;
  readonly emptyTitle?: string;
  readonly emptyDescription?: string;
  readonly onSelectBucket?: (bucket: TimeSeriesBucketItem, mode: TMode) => void;
  readonly timeZone?: string;
  readonly className?: string;
}

export function TimeSeriesBarChart<TMode extends string = string>({
  title,
  description,
  granularity,
  modes,
  activeMode: controlledMode,
  defaultMode,
  onModeChange,
  totalUnitLabel = 'events',
  emptyTitle = 'No activity in this window',
  emptyDescription,
  onSelectBucket,
  timeZone,
  className,
}: TimeSeriesBarChartProps<TMode>) {
  const headingId = useId();
  const fallbackMode = defaultMode ?? modes[0]?.value;
  const [uncontrolledMode, setUncontrolledMode] = useState<TMode | undefined>(fallbackMode);
  const [activeIndex, setActiveIndex] = useState<number | null>(null);

  const selectedModeValue = controlledMode ?? uncontrolledMode ?? modes[0]?.value;
  const currentMode = useMemo(
    () => modes.find((entry) => entry.value === selectedModeValue) ?? modes[0],
    [modes, selectedModeValue],
  );

  const handleModeChange = (nextMode: TMode) => {
    if (controlledMode === undefined) {
      setUncontrolledMode(nextMode);
    }
    setActiveIndex(null);
    onModeChange?.(nextMode);
  };

  const modeOptions = useMemo<readonly SegmentedControlOption<TMode>[]>(
    () => modes.map((entry) => ({ value: entry.value, label: entry.label })),
    [modes],
  );

  const buckets = useMemo(() => currentMode?.buckets ?? [], [currentMode]);
  const legendPlacement = currentMode?.legendPlacement ?? 'header';
  const legendItems = currentMode?.legendItems ?? [];
  const unplottedRemainderLabel = currentMode?.unplottedRemainderLabel;

  const { totalInWindow, niceMax, yTicks, axisStep } = useMemo(() => {
    let total = 0;
    let peak = 0;
    for (const bucket of buckets) {
      total += bucket.total;
      let plotted = 0;
      for (const seg of bucket.segments) {
        plotted += Math.max(0, seg.count);
      }
      if (plotted > peak) peak = plotted;
    }
    const maxScale = computeNiceChartMax(peak);
    const ticks = [
      maxScale,
      Math.round(maxScale * 0.75),
      Math.round(maxScale * 0.5),
      Math.round(maxScale * 0.25),
      0,
    ];
    return {
      totalInWindow: total,
      niceMax: maxScale,
      yTicks: ticks,
      axisStep: resolveAxisLabelStep(buckets.length, granularity),
    };
  }, [buckets, granularity]);

  const activeBucket = activeIndex !== null ? (buckets[activeIndex] ?? null) : null;
  const activePlottedTotal = activeBucket
    ? activeBucket.segments.reduce((sum, seg) => sum + Math.max(0, seg.count), 0)
    : 0;
  const activeRemainder = activeBucket ? Math.max(0, activeBucket.total - activePlottedTotal) : 0;

  return (
    <section aria-labelledby={headingId} className={cn('space-y-3', className)}>
      <div className="flex flex-col gap-2 sm:flex-row sm:items-center sm:justify-between">
        <div>
          <h2 id={headingId} className="text-base font-semibold tracking-tight text-foreground">
            {title}
          </h2>
          {description ? (
            <p className="mt-0.5 text-xs text-muted-foreground">{description}</p>
          ) : null}
        </div>

        <div className="flex flex-wrap items-center gap-3">
          {legendPlacement === 'header' && legendItems.length > 0 ? (
            <div className="flex flex-wrap items-center gap-3 text-xs text-muted-foreground">
              {legendItems.map((item) => (
                <span key={item.key} className="inline-flex items-center gap-1.5">
                  <span className={cn('h-2.5 w-2.5 rounded-xs', item.colorClass)} />
                  {item.label}
                </span>
              ))}
            </div>
          ) : null}

          {modes.length > 1 && currentMode ? (
            <SegmentedControl
              value={currentMode.value}
              onChange={handleModeChange}
              options={modeOptions}
              ariaLabel={`${title} breakdown mode`}
            />
          ) : null}
        </div>
      </div>

      <Card className="flex flex-col">
        <CardContent className="flex flex-col gap-3.5 pt-5">
          {totalInWindow === 0 ? (
            <div className="flex min-h-[220px] flex-col items-center justify-center rounded-lg border border-dashed border-border bg-muted/20 px-4 py-8 text-center">
              <div className="mb-2.5 flex h-10 w-10 items-center justify-center rounded-full bg-muted text-muted-foreground">
                <BarChart3 aria-hidden="true" className="h-5 w-5" />
              </div>
              <p className="text-sm font-medium text-foreground">{emptyTitle}</p>
              {emptyDescription ? (
                <p className="mt-1 max-w-sm text-xs text-muted-foreground">{emptyDescription}</p>
              ) : null}
            </div>
          ) : (
            <>
              {/* Interactive Inspection Header */}
              <div className="flex min-h-7 flex-wrap items-center justify-between gap-2 text-xs">
                {activeBucket ? (
                  <>
                    <span className="font-medium text-foreground">
                      {formatBucketRangeHeading(
                        activeBucket.startIso,
                        activeBucket.endIso,
                        granularity,
                        timeZone,
                      )}
                    </span>
                    <div className="flex flex-wrap items-center gap-3 tabular-nums">
                      <span className="font-semibold text-foreground">
                        {formatChartInteger(activeBucket.total)} total
                      </span>
                      {activeBucket.segments
                        .filter((seg) => seg.count > 0)
                        .map((seg) => (
                          <span
                            key={seg.key}
                            className={cn(
                              'inline-flex items-center gap-1',
                              seg.textColorClass ?? 'text-foreground',
                            )}
                          >
                            {!seg.textColorClass ? (
                              <span className={cn('h-2 w-2 rounded-xs', seg.colorClass)} />
                            ) : null}
                            <span className="font-medium">{seg.label}</span>
                            <span
                              className={seg.textColorClass ? undefined : 'text-muted-foreground'}
                            >
                              {formatChartInteger(seg.count)}
                            </span>
                          </span>
                        ))}
                      {activeRemainder > 0 && unplottedRemainderLabel ? (
                        <span className="text-muted-foreground">
                          {formatChartInteger(activeRemainder)} {unplottedRemainderLabel}
                        </span>
                      ) : null}
                    </div>
                  </>
                ) : (
                  <span className="ml-auto font-medium text-muted-foreground tabular-nums">
                    {formatChartInteger(totalInWindow)} {totalUnitLabel}
                  </span>
                )}
              </div>

              {/* Chart Plot Area */}
              <div className="flex gap-2.5 pt-1">
                {/* Y-Axis Labels */}
                <div
                  className="flex h-48 w-9 shrink-0 flex-col justify-between pb-0.5 text-right font-mono text-[11px] text-muted-foreground tabular-nums"
                  aria-hidden="true"
                >
                  {yTicks.map((tick, idx) => (
                    <span key={`${tick}-${idx}`} className="leading-none">
                      {formatChartInteger(tick)}
                    </span>
                  ))}
                </div>

                {/* Plot Grid + Sleek Thin Stacked Bars */}
                <div className="min-w-0 flex-1">
                  <div className="relative h-48">
                    <div
                      className="pointer-events-none absolute inset-0 flex flex-col justify-between"
                      aria-hidden="true"
                    >
                      {yTicks.map((tick, idx) => (
                        <div
                          key={`grid-${tick}-${idx}`}
                          className={
                            idx === yTicks.length - 1
                              ? 'border-b border-border'
                              : 'border-b border-dashed border-border/60'
                          }
                        />
                      ))}
                    </div>

                    <div
                      className="relative z-10 flex h-full items-end gap-1 px-0.5"
                      onMouseLeave={() => setActiveIndex(null)}
                    >
                      {buckets.map((bucket, idx) => {
                        const isActive = activeIndex === idx;
                        const plottedTotal = bucket.segments.reduce(
                          (sum, seg) => sum + Math.max(0, seg.count),
                          0,
                        );
                        const heightPct = niceMax > 0 ? (plottedTotal / niceMax) * 100 : 0;
                        const isClickable = Boolean(onSelectBucket) && bucket.total > 0;
                        const heading = formatBucketRangeHeading(
                          bucket.startIso,
                          bucket.endIso,
                          granularity,
                          timeZone,
                        );
                        const detail =
                          bucket.ariaSummary ??
                          bucket.segments
                            .filter((seg) => seg.count > 0)
                            .map((seg) => `${seg.count} ${seg.label}`)
                            .join(', ');
                        const ariaLabel = isClickable
                          ? `${heading}: ${bucket.total} total${detail ? `, ${detail}` : ''}. Click to inspect.`
                          : `${heading}: ${bucket.total} total${detail ? `, ${detail}` : ''}.`;

                        const columnClass = cn(
                          'group relative flex h-full flex-1 flex-col justify-end rounded-t-xs transition-colors focus-visible:outline-none focus-visible:ring-1 focus-visible:ring-ring',
                          isClickable ? 'cursor-pointer' : 'cursor-default',
                          isActive ? 'bg-accent/55' : 'hover:bg-accent/35',
                        );

                        const barVisual =
                          plottedTotal > 0 ? (
                            <div
                              className="mx-auto flex w-2.5 max-w-full flex-col-reverse overflow-hidden rounded-t-[3px] transition-all sm:w-3.5"
                              style={{ height: `${Math.max(heightPct, 3)}%` }}
                            >
                              {bucket.segments.map((seg) => {
                                if (seg.count <= 0) return null;
                                const segPct = (seg.count / plottedTotal) * 100;
                                return (
                                  <span
                                    key={seg.key}
                                    className={cn('block w-full', seg.colorClass)}
                                    style={{ height: `${segPct}%` }}
                                  />
                                );
                              })}
                            </div>
                          ) : (
                            <span className="mx-auto block h-0.5 w-2.5 max-w-full rounded-full bg-border/45 sm:w-3.5" />
                          );

                        if (isClickable) {
                          return (
                            <button
                              key={bucket.startIso}
                              type="button"
                              aria-label={ariaLabel}
                              onMouseEnter={() => setActiveIndex(idx)}
                              onFocus={() => setActiveIndex(idx)}
                              onBlur={() => setActiveIndex((prev) => (prev === idx ? null : prev))}
                              onClick={() =>
                                currentMode && onSelectBucket?.(bucket, currentMode.value)
                              }
                              className={columnClass}
                            >
                              {barVisual}
                            </button>
                          );
                        }

                        return (
                          <div
                            key={bucket.startIso}
                            role="img"
                            tabIndex={0}
                            aria-label={ariaLabel}
                            onMouseEnter={() => setActiveIndex(idx)}
                            onFocus={() => setActiveIndex(idx)}
                            onBlur={() => setActiveIndex((prev) => (prev === idx ? null : prev))}
                            className={columnClass}
                          >
                            {barVisual}
                          </div>
                        );
                      })}
                    </div>
                  </div>

                  {/* X-Axis Labels */}
                  <div
                    className="mt-2 flex items-center gap-1 px-0.5 font-mono text-[10px] text-muted-foreground tabular-nums"
                    aria-hidden="true"
                  >
                    {buckets.map((bucket, idx) => {
                      const showLabel = idx % axisStep === 0 || idx === buckets.length - 1;
                      return (
                        <div
                          key={`axis-${bucket.startIso}`}
                          className="flex-1 truncate text-center"
                        >
                          {showLabel
                            ? formatBucketAxisLabel(bucket.startIso, granularity, timeZone)
                            : ''}
                        </div>
                      );
                    })}
                  </div>
                </div>
              </div>

              {/* Rich Interactive Footer Legend Chips */}
              {legendPlacement === 'footer' && legendItems.length > 0 ? (
                <div
                  className="flex flex-wrap items-center gap-2 border-t border-border/60 pt-3"
                  aria-label={`${currentMode?.label ?? title} breakdown`}
                >
                  {legendItems.map((item) => {
                    const content = (
                      <>
                        <span className={cn('h-2.5 w-2.5 shrink-0 rounded-xs', item.colorClass)} />
                        <span className="font-mono font-semibold text-foreground">
                          {item.label}
                        </span>
                        {item.secondaryLabel ? (
                          <span className="max-w-[140px] truncate text-muted-foreground">
                            {item.secondaryLabel}
                          </span>
                        ) : null}
                        {item.count !== undefined ? (
                          <span className="font-medium text-foreground tabular-nums">
                            {formatChartInteger(item.count)}
                          </span>
                        ) : null}
                        {item.sharePct !== undefined ? (
                          <span className="text-[11px] text-muted-foreground tabular-nums">
                            ({item.sharePct}%)
                          </span>
                        ) : null}
                        {item.alertLabel ? (
                          <Badge
                            variant="outline"
                            className="h-4 border-destructive/30 bg-destructive/10 px-1 text-[10px] font-medium text-destructive"
                          >
                            {item.alertLabel}
                          </Badge>
                        ) : null}
                        {item.onClick ? (
                          <ChevronRight
                            aria-hidden="true"
                            className="h-3 w-3 text-muted-foreground/60 transition-transform group-hover:translate-x-0.5 group-hover:text-foreground"
                          />
                        ) : null}
                      </>
                    );

                    if (item.onClick) {
                      return (
                        <button
                          key={item.key}
                          type="button"
                          onClick={item.onClick}
                          className="group inline-flex items-center gap-1.5 rounded-md border border-border bg-card px-2.5 py-1 text-xs transition-colors hover:bg-muted/60 focus-visible:outline-none focus-visible:ring-1 focus-visible:ring-ring"
                        >
                          {content}
                        </button>
                      );
                    }

                    return (
                      <div
                        key={item.key}
                        className="inline-flex items-center gap-1.5 rounded-md border border-border/60 bg-muted/20 px-2.5 py-1 text-xs"
                      >
                        {content}
                      </div>
                    );
                  })}
                </div>
              ) : null}
            </>
          )}
        </CardContent>
      </Card>
    </section>
  );
}
