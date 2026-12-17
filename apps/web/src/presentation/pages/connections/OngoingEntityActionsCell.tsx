import {
  Button,
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@integrena/ui';
import {
  CalendarClock,
  Eye,
  Loader2,
  MoreHorizontal,
  Pause,
  Play,
  RefreshCw,
  RotateCcw,
  Settings2,
  Square,
  Trash2,
  Webhook,
} from 'lucide-react';
import React from 'react';
import {
  type ConnectionEntityConfig,
  SyncMode,
  SyncStrategy,
  type SyncStrategyValue,
} from '../../../domain';
import type { CockpitNavigateFn } from '../../shared';

export interface OngoingEntityActionsCellProps {
  readonly connectionId: string;
  readonly entity: ConnectionEntityConfig;
  readonly canOperate: boolean;
  readonly canAdmin: boolean;
  readonly isSyncing: boolean;
  readonly isSyncingSelected: boolean;
  readonly isStopPending: boolean;
  readonly onNavigate: CockpitNavigateFn;
  readonly onOpenOngoingSync: (entity: ConnectionEntityConfig) => void;
  readonly onSyncEntityNow: (
    entity: ConnectionEntityConfig,
    strategyOverride?: SyncStrategyValue,
  ) => Promise<boolean>;
  readonly onStopEntity: (entity: ConnectionEntityConfig) => Promise<void>;
  readonly onToggleEntityEnabled: (entity: ConnectionEntityConfig) => void;
  readonly onRequestReset: (entity: ConnectionEntityConfig) => void;
  readonly onRequestRemove: (entity: ConnectionEntityConfig) => void;
}

export function OngoingEntityActionsCell({
  connectionId,
  entity,
  canOperate,
  canAdmin,
  isSyncing,
  isSyncingSelected,
  isStopPending,
  onNavigate,
  onOpenOngoingSync,
  onSyncEntityNow,
  onStopEntity,
  onToggleEntityEnabled,
  onRequestReset,
  onRequestRemove,
}: OngoingEntityActionsCellProps): React.JSX.Element {
  const canStop = isSyncing || entity.syncMode === SyncMode.SCHEDULED;

  return (
    <div className="flex items-center gap-1.5">
      {canOperate && entity.syncMode === SyncMode.MANUAL ? (
        <Button
          type="button"
          variant="default"
          size="sm"
          disabled={isSyncing || !entity.isEnabled}
          onClick={() => onOpenOngoingSync(entity)}
          className="h-7 gap-1 px-2.5 text-xs"
        >
          {isSyncing ? (
            <Loader2 aria-hidden="true" className="h-3 w-3 animate-spin" />
          ) : (
            <CalendarClock aria-hidden="true" className="h-3 w-3" />
          )}
          <span>{isSyncing ? 'Syncing' : 'Automate Sync'}</span>
        </Button>
      ) : null}

      {canOperate && entity.syncMode === SyncMode.SCHEDULED ? (
        <Button
          type="button"
          variant="outline"
          size="sm"
          onClick={() => onOpenOngoingSync(entity)}
          className="h-7 gap-1 px-2.5 text-xs"
        >
          <Settings2 aria-hidden="true" className="h-3 w-3" />
          <span>Configure</span>
        </Button>
      ) : null}

      {canOperate && entity.syncMode === SyncMode.WEBHOOK ? (
        <Button
          type="button"
          variant="outline"
          size="sm"
          onClick={() => onOpenOngoingSync(entity)}
          className="h-7 gap-1 px-2.5 text-xs"
        >
          <Webhook aria-hidden="true" className="h-3 w-3" />
          <span>Webhook</span>
        </Button>
      ) : null}

      {canOperate && canStop ? (
        <Button
          type="button"
          variant="destructiveGhost"
          size="sm"
          disabled={isStopPending}
          aria-label={`Stop sync for ${entity.sourceEntityName}`}
          onClick={() => void onStopEntity(entity)}
          className="h-7 gap-1 px-2.5 text-xs"
        >
          <Square aria-hidden="true" className="h-2.5 w-2.5" />
          <span>Stop</span>
        </Button>
      ) : null}

      <DropdownMenu>
        <DropdownMenuTrigger asChild>
          <Button
            type="button"
            variant="outline"
            size="sm"
            aria-label={`More actions for ${entity.sourceEntityName}`}
            className="h-7 w-7 p-0 text-foreground"
          >
            <MoreHorizontal aria-hidden="true" className="h-4 w-4" />
          </Button>
        </DropdownMenuTrigger>
        <DropdownMenuContent align="end" className="w-56">
          <DropdownMenuItem
            onSelect={() =>
              onNavigate({
                to: '/connections/$connectionId/entities/$entityId',
                connectionId,
                entityId: entity.id,
              })
            }
          >
            <Eye aria-hidden="true" className="mr-2 h-4 w-4" />
            <span>Inspect Normalized Data</span>
          </DropdownMenuItem>
          {canOperate ? (
            <DropdownMenuItem onSelect={() => onOpenOngoingSync(entity)}>
              <Settings2 aria-hidden="true" className="mr-2 h-4 w-4" />
              <span>Configure Ongoing Sync</span>
            </DropdownMenuItem>
          ) : null}
          {canOperate ? (
            <DropdownMenuItem
              disabled={!entity.isEnabled || isSyncing || isSyncingSelected}
              onSelect={() => void onSyncEntityNow(entity)}
            >
              <Play aria-hidden="true" className="mr-2 h-4 w-4" />
              <span>{entity.syncMode === SyncMode.MANUAL ? 'Sync Now' : 'Run Catch-Up Now'}</span>
            </DropdownMenuItem>
          ) : null}
          {canOperate ? (
            <DropdownMenuItem
              disabled={!entity.isEnabled || isSyncing}
              onSelect={() => void onSyncEntityNow(entity, SyncStrategy.FULL_REFRESH)}
            >
              <RefreshCw aria-hidden="true" className="mr-2 h-4 w-4" />
              <span>Run Full Refresh Once</span>
            </DropdownMenuItem>
          ) : null}
          {canOperate ? (
            <DropdownMenuItem onSelect={() => onToggleEntityEnabled(entity)}>
              {entity.isEnabled ? (
                <>
                  <Pause aria-hidden="true" className="mr-2 h-4 w-4" />
                  <span>Pause Entity</span>
                </>
              ) : (
                <>
                  <Play aria-hidden="true" className="mr-2 h-4 w-4" />
                  <span>Resume Entity</span>
                </>
              )}
            </DropdownMenuItem>
          ) : null}
          {canAdmin ? (
            <>
              <DropdownMenuSeparator />
              <DropdownMenuItem onSelect={() => onRequestReset(entity)}>
                <RotateCcw aria-hidden="true" className="mr-2 h-4 w-4" />
                <span>Reset &amp; Re-backfill</span>
              </DropdownMenuItem>
            </>
          ) : null}
          {canOperate ? (
            <>
              <DropdownMenuSeparator />
              <DropdownMenuItem
                className="text-destructive focus:text-destructive"
                onSelect={() => onRequestRemove(entity)}
              >
                <Trash2 aria-hidden="true" className="mr-2 h-4 w-4" />
                <span>Remove Entity</span>
              </DropdownMenuItem>
            </>
          ) : null}
        </DropdownMenuContent>
      </DropdownMenu>
    </div>
  );
}
