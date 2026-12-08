import {
  Card,
  CardContent,
  CardHeader,
  CardTitle,
  StatusBadge,
  StatusTone,
} from '@integrena/ui';
import { ArrowDown, ArrowRight, GitBranch } from 'lucide-react';
import React, { useMemo } from 'react';
import type { PipelineStageNode, PipelineSummary } from '../../domain';
import type { CockpitNavigateFn, CockpitNavTarget } from './navigation';
import { formatInteger } from './status-mapping';

export interface VisualPipelineCardProps {
  readonly pipeline: PipelineSummary;
  readonly onNavigate?: CockpitNavigateFn;
}

function computeTopologicalColumns(
  pipeline: PipelineSummary,
): readonly (readonly PipelineStageNode[])[] {
  const stageById = new Map<string, PipelineStageNode>();
  const inDegree = new Map<string, number>();
  const outgoing = new Map<string, string[]>();

  for (const stage of pipeline.stages) {
    stageById.set(stage.stageId, stage);
    inDegree.set(stage.stageId, 0);
    outgoing.set(stage.stageId, []);
  }

  for (const edge of pipeline.edges) {
    if (!stageById.has(edge.sourceStageId) || !stageById.has(edge.targetStageId)) {
      continue;
    }
    outgoing.get(edge.sourceStageId)?.push(edge.targetStageId);
    inDegree.set(edge.targetStageId, (inDegree.get(edge.targetStageId) ?? 0) + 1);
  }

  const columns: PipelineStageNode[][] = [];
  const visited = new Set<string>();
  let frontier = pipeline.stages
    .filter((s) => (inDegree.get(s.stageId) ?? 0) === 0)
    .map((s) => s.stageId);

  while (frontier.length > 0) {
    const colNodes: PipelineStageNode[] = [];
    const nextFrontier: string[] = [];
    for (const id of frontier) {
      if (visited.has(id)) continue;
      visited.add(id);
      const node = stageById.get(id);
      if (node) {
        colNodes.push(node);
      }
      for (const targetId of outgoing.get(id) ?? []) {
        const nextDeg = (inDegree.get(targetId) ?? 1) - 1;
        inDegree.set(targetId, nextDeg);
        if (nextDeg <= 0 && !visited.has(targetId)) {
          nextFrontier.push(targetId);
        }
      }
    }
    if (colNodes.length > 0) {
      columns.push(colNodes);
    }
    frontier = nextFrontier;
  }

  const remaining = pipeline.stages.filter((s) => !visited.has(s.stageId));
  if (remaining.length > 0) {
    columns.push(remaining);
  }
  return columns;
}

function resolveStageTarget(stage: PipelineStageNode): CockpitNavTarget | null {
  const kind = stage.kind.toUpperCase();
  const id = stage.stageId.toLowerCase();
  if (id.includes('quarantine') || kind.includes('NORMALIZ') || kind.includes('VEE')) {
    return { to: '/quarantine' };
  }
  if (id.includes('outage') || kind.includes('OUTAGE')) {
    return { to: '/outages' };
  }
  if (id.includes('egress') || id.includes('deliver') || kind.includes('DELIVER')) {
    return { to: '/deliveries' };
  }
  if (id.includes('extract') || id.includes('hes') || kind.includes('INGEST')) {
    return { to: '/extractions' };
  }
  return null;
}

export function VisualPipelineCard({
  pipeline,
  onNavigate,
}: VisualPipelineCardProps): React.JSX.Element {
  const columns = useMemo(() => computeTopologicalColumns(pipeline), [pipeline]);
  const downstreamMap = useMemo(() => {
    const labelById = new Map(pipeline.stages.map((s) => [s.stageId, s.label]));
    const map = new Map<string, string[]>();
    for (const edge of pipeline.edges) {
      const targetLabel = labelById.get(edge.targetStageId);
      if (!targetLabel) continue;
      const list = map.get(edge.sourceStageId) ?? [];
      list.push(targetLabel);
      map.set(edge.sourceStageId, list);
    }
    return map;
  }, [pipeline]);

  const totalFailed = pipeline.stages.reduce((acc, s) => acc + s.failed24h, 0);
  const totalLag = pipeline.stages.reduce((acc, s) => acc + s.lagCount, 0);
  const overallTone =
    pipeline.stages.length === 0
      ? StatusTone.NEUTRAL
      : totalFailed > 0
        ? StatusTone.CRITICAL
        : totalLag > 0
          ? StatusTone.WARNING
          : StatusTone.HEALTHY;
  const overallLabel =
    pipeline.stages.length === 0
      ? 'EMPTY'
      : totalFailed > 0
        ? 'DEGRADED'
        : totalLag > 0
          ? 'BACKLOG'
          : 'HEALTHY';

  return (
    <Card>
      <CardHeader className="flex flex-row flex-wrap items-center justify-between gap-2 pb-3">
        <div className="flex items-center gap-2">
          <GitBranch aria-hidden="true" className="h-4 w-4 text-primary" />
          <CardTitle className="text-base">{pipeline.name}</CardTitle>
          <span className="rounded border border-border bg-muted px-1.5 py-0.5 font-mono text-[11px] text-muted-foreground">
            {pipeline.pipelineId}
          </span>
        </div>
        <StatusBadge label={overallLabel} tone={overallTone} />
      </CardHeader>
      <CardContent>
        {pipeline.stages.length === 0 ? (
          <p className="py-4 text-center text-xs text-muted-foreground">
            No pipeline stages configured.
          </p>
        ) : (
          <div className="flex flex-col gap-3 sm:flex-row sm:items-stretch">
            {columns.map((column, colIdx) => (
              <React.Fragment key={`col-${colIdx}`}>
                <div className="flex min-w-[180px] flex-1 flex-col justify-center gap-2">
                  {column.map((stage) => {
                    const stageTone =
                      stage.failed24h > 0
                        ? StatusTone.CRITICAL
                        : stage.lagCount > 0
                          ? StatusTone.WARNING
                          : StatusTone.HEALTHY;
                    const target = resolveStageTarget(stage);
                    const targets = downstreamMap.get(stage.stageId) ?? [];
                    const showTargets = targets.length > 1 || (column.length > 1 && targets.length > 0);
                    const interactive = Boolean(onNavigate && target);

                    const body = (
                      <>
                        <div className="flex items-center justify-between gap-2">
                          <span className="truncate text-xs font-semibold text-foreground">
                            {stage.label}
                          </span>
                          <StatusBadge label={stage.kind} tone={stageTone} />
                        </div>
                        <div className="mt-2 grid grid-cols-3 gap-2 text-[11px]">
                          <div>
                            <div className="text-muted-foreground">24h OK</div>
                            <div className="font-mono font-semibold tabular-nums text-foreground">
                              {formatInteger(stage.processed24h)}
                            </div>
                          </div>
                          <div>
                            <div className="text-muted-foreground">Failed</div>
                            <div
                              className={`font-mono font-semibold tabular-nums ${
                                stage.failed24h > 0 ? 'text-status-critical-fg' : 'text-foreground'
                              }`}
                            >
                              {formatInteger(stage.failed24h)}
                            </div>
                          </div>
                          <div>
                            <div className="text-muted-foreground">Lag</div>
                            <div
                              className={`font-mono font-semibold tabular-nums ${
                                stage.lagCount > 0 ? 'text-status-warning-fg' : 'text-foreground'
                              }`}
                            >
                              {formatInteger(stage.lagCount)}
                            </div>
                          </div>
                        </div>
                        {showTargets ? (
                          <div className="mt-2 truncate border-t border-border/60 pt-1.5 font-mono text-[10px] text-muted-foreground">
                            → {targets.join(' · ')}
                          </div>
                        ) : null}
                      </>
                    );

                    if (interactive && onNavigate && target) {
                      return (
                        <button
                          key={stage.stageId}
                          type="button"
                          onClick={() => onNavigate(target)}
                          className="w-full cursor-pointer rounded-lg border border-border bg-muted/30 p-3 text-left transition-colors hover:border-foreground/30 hover:bg-muted/60 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                        >
                          {body}
                        </button>
                      );
                    }

                    return (
                      <div
                        key={stage.stageId}
                        className="w-full rounded-lg border border-border bg-muted/30 p-3 text-left"
                      >
                        {body}
                      </div>
                    );
                  })}
                </div>
                {colIdx < columns.length - 1 ? (
                  <div className="flex items-center justify-center">
                    <ArrowDown
                      aria-hidden="true"
                      className="h-4 w-4 shrink-0 text-muted-foreground sm:hidden"
                    />
                    <ArrowRight
                      aria-hidden="true"
                      className="hidden h-4 w-4 shrink-0 text-muted-foreground sm:block"
                    />
                  </div>
                ) : null}
              </React.Fragment>
            ))}
          </div>
        )}
      </CardContent>
    </Card>
  );
}
