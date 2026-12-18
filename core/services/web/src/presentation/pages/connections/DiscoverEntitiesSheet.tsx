import {
  Button,
  Input,
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
  Skeleton,
} from '@integrena/ui';
import { RefreshCw, Search } from 'lucide-react';
import React from 'react';
import { ApiProblemBanner } from '../../shared';
import { DiscoveredEntityCard } from './DiscoveredEntityCard';
import { useDiscoverEntities } from './use-discover-entities';

export interface DiscoverEntitiesSheetProps {
  readonly connectionId: string;
  readonly open: boolean;
  readonly onOpenChange: (open: boolean) => void;
}

export function DiscoverEntitiesSheet({
  connectionId,
  open,
  onOpenChange,
}: DiscoverEntitiesSheetProps): React.JSX.Element {
  const state = useDiscoverEntities(connectionId, open, onOpenChange);

  return (
    <Sheet open={open} onOpenChange={(nextOpen) => { if (!nextOpen) state.handleClose(); }}>
      <SheetContent
        side="right"
        className="flex w-full flex-col gap-0 p-0 sm:max-w-xl"
        onEscapeKeyDown={(e) => { if (state.isSavePending) e.preventDefault(); }}
        onPointerDownOutside={(e) => { if (state.isSavePending) e.preventDefault(); }}
      >
        <SheetHeader className="border-b border-border px-6 py-4 pr-12 text-left">
          <div className="flex items-center justify-between gap-3">
            <div>
              <SheetTitle className="text-base">Discover &amp; Add Entities</SheetTitle>
              <SheetDescription className="text-xs">
                Select upstream entities to subscribe and sync.
              </SheetDescription>
            </div>
            <Button
              type="button"
              variant="outline"
              size="sm"
              disabled={state.isDiscoverPending}
              onClick={() => void state.runDiscovery()}
              className="shrink-0 gap-1.5"
            >
              <RefreshCw
                aria-hidden="true"
                className={`h-3.5 w-3.5 ${state.isDiscoverPending ? 'animate-spin' : ''}`}
              />
              <span>{state.isDiscoverPending ? 'Discovering...' : 'Refresh'}</span>
            </Button>
          </div>
        </SheetHeader>

        <div className="flex items-center justify-between gap-3 border-b border-border bg-muted/20 px-6 py-3">
          <div className="relative min-w-0 flex-1">
            <Search
              aria-hidden="true"
              className="pointer-events-none absolute left-3 top-1/2 h-4 w-4 -translate-y-1/2 text-muted-foreground"
            />
            <Input
              aria-label="Search discovered entities"
              value={state.discoverSearch}
              onChange={(e) => state.setDiscoverSearch(e.target.value)}
              placeholder="Search entity name, canonical type, or primary key..."
              className="pl-9"
            />
          </div>
          {state.selectableVisible.length > 0 ? (
            <Button
              type="button"
              variant="ghost"
              size="sm"
              onClick={state.handleToggleAll}
              className="shrink-0 text-muted-foreground hover:text-foreground"
            >
              {state.allVisibleSelected
                ? 'Clear selection'
                : `Select all (${state.selectableVisible.length})`}
            </Button>
          ) : null}
        </div>

        <div className="scrollbar-thin min-w-0 flex-1 space-y-2 overflow-y-auto px-6 py-4">
          <ApiProblemBanner problem={state.problem} />
          {state.isDiscoverPending && state.discoveredItems.length === 0 ? (
            <div className="space-y-2 py-4">
              <Skeleton className="h-14 rounded-lg" />
              <Skeleton className="h-14 rounded-lg" />
            </div>
          ) : state.filteredDiscovered.length === 0 ? (
            <p className="py-8 text-center text-sm text-muted-foreground">No entities returned.</p>
          ) : (
            state.filteredDiscovered.map((item) => (
              <DiscoveredEntityCard
                key={item.name}
                item={item}
                isSelected={state.selectedNames.has(item.name)}
                isSaving={state.isSavePending}
                onToggle={state.handleToggleOne}
              />
            ))
          )}
        </div>

        <SheetFooter className="border-t border-border bg-muted/20 px-6 py-3 sm:items-center sm:justify-between">
          <span className="text-xs tabular-nums text-muted-foreground">
            {state.availableDiscovered.length === 0 && state.discoveredItems.length > 0
              ? 'All discovered entities are subscribed'
              : `${state.selectedNames.size} selected of ${state.availableDiscovered.length} available`}
          </span>
          <div className="flex items-center gap-2">
            <Button
              type="button"
              variant="outline"
              size="sm"
              disabled={state.isSavePending}
              onClick={state.handleClose}
            >
              Cancel
            </Button>
            <Button
              type="button"
              size="sm"
              disabled={state.selectedNames.size === 0 || state.isSavePending}
              onClick={() => void state.handleAddSelected()}
            >
              {state.isSavePending
                ? 'Subscribing...'
                : `Add Selected (${state.selectedNames.size})`}
            </Button>
          </div>
        </SheetFooter>
      </SheetContent>
    </Sheet>
  );
}
