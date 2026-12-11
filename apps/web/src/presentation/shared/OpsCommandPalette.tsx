import {
  CommandDialog,
  CommandEmpty,
  CommandGroup,
  CommandInput,
  CommandItem,
  CommandList,
  CommandSeparator,
} from '@integrena/ui';
import {
  Activity,
  AlertTriangle,
  Bell,
  Cable,
  Database,
  FileSearch,
  Layers,
  Package,
  Search,
  Send,
  ShieldCheck,
  Workflow,
  Zap,
} from 'lucide-react';
import React, { useEffect, useState } from 'react';
import { useOperatorSession } from '../../application';
import { canViewAuditLog } from '../../domain';
import type { CockpitNavigateFn, CockpitNavTarget } from './navigation';

export interface OpsCommandPaletteProps {
  readonly open: boolean;
  readonly onOpenChange: (open: boolean) => void;
  readonly onNavigate: CockpitNavigateFn;
}

export function OpsCommandPalette({
  open,
  onOpenChange,
  onNavigate,
}: OpsCommandPaletteProps): React.JSX.Element {
  const { capabilities } = useOperatorSession();
  const canAudit = canViewAuditLog(capabilities);
  const [query, setQuery] = useState('');

  useEffect(() => {
    const handleKeyDown = (event: KeyboardEvent) => {
      if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === 'k') {
        event.preventDefault();
        onOpenChange(!open);
      }
    };
    window.addEventListener('keydown', handleKeyDown);
    return () => window.removeEventListener('keydown', handleKeyDown);
  }, [open, onOpenChange]);

  const handleOpenChange = (nextOpen: boolean) => {
    if (!nextOpen) {
      setQuery('');
    }
    onOpenChange(nextOpen);
  };

  const closeAndNavigate = (target: CockpitNavTarget) => {
    setQuery('');
    onOpenChange(false);
    onNavigate(target);
  };

  const trimmed = query.trim();

  return (
    <CommandDialog open={open} onOpenChange={handleOpenChange}>
      <CommandInput
        placeholder="Search meter serial (M-100), batch ID (ig_bat_...), correlation ID, or jump to view..."
        value={query}
        onValueChange={setQuery}
      />
      <CommandList>
        <CommandEmpty>No matching operational views.</CommandEmpty>

        {trimmed.length > 0 ? (
          <>
            <CommandGroup heading="Instant <2s Support Lineage Search">
              <CommandItem
                value={`lineage-search-${trimmed}`}
                onSelect={() => closeAndNavigate({ to: '/lineage', q: trimmed })}
              >
                <Search aria-hidden="true" className="h-4 w-4 text-primary" />
                <span>
                  Trace end-to-end lineage for <strong className="font-mono">{trimmed}</strong>
                </span>
              </CommandItem>
              <CommandItem
                value={`workflow-jump-${trimmed}`}
                onSelect={() =>
                  closeAndNavigate({ to: '/workflows/$workflowId', workflowId: trimmed })
                }
              >
                <Workflow aria-hidden="true" className="h-4 w-4 text-primary" />
                <span>
                  Open Workflow <strong className="font-mono">{trimmed}</strong>
                </span>
              </CommandItem>
              {trimmed.startsWith('ig_job_') ? (
                <CommandItem
                  value={`extraction-job-${trimmed}`}
                  onSelect={() =>
                    closeAndNavigate({ to: '/extractions/$jobId', jobId: trimmed })
                  }
                >
                  <Layers aria-hidden="true" className="h-4 w-4 text-primary" />
                  <span>
                    Open Extraction Job <strong className="font-mono">{trimmed}</strong>
                  </span>
                </CommandItem>
              ) : null}
            </CommandGroup>
            <CommandSeparator />
          </>
        ) : null}

        <CommandGroup heading="Energy Operations Cockpit">
          <CommandItem
            value="grid health overview dashboard pipelines"
            onSelect={() => closeAndNavigate({ to: '/' })}
          >
            <Activity aria-hidden="true" className="h-4 w-4" />
            <span>Dashboard &amp; Grid Pipelines</span>
          </CommandItem>
          <CommandItem
            value="workflows schedules temporal runs executions"
            onSelect={() => closeAndNavigate({ to: '/workflows' })}
          >
            <Workflow aria-hidden="true" className="h-4 w-4" />
            <span>Workflows &amp; Schedules</span>
          </CommandItem>
          <CommandItem
            value="notifications alerts inbox rules channels"
            onSelect={() => closeAndNavigate({ to: '/notifications' })}
          >
            <Bell aria-hidden="true" className="h-4 w-4" />
            <span>Notifications &amp; Alert Rules</span>
          </CommandItem>
          <CommandItem
            value="data records explorer meters service orders work orders"
            onSelect={() => closeAndNavigate({ to: '/explorer' })}
          >
            <Database aria-hidden="true" className="h-4 w-4" />
            <span>Data Records Explorer</span>
          </CommandItem>
          <CommandItem
            value="ami batches bronze silver ingest manifests"
            onSelect={() => closeAndNavigate({ to: '/batches' })}
          >
            <Package aria-hidden="true" className="h-4 w-4" />
            <span>AMI Ingestion Batches</span>
          </CommandItem>
          <CommandItem
            value="lineage search trace meter diagnosis"
            onSelect={() => closeAndNavigate({ to: '/lineage' })}
          >
            <FileSearch aria-hidden="true" className="h-4 w-4" />
            <span>Global Lineage &amp; Audit Search</span>
          </CommandItem>
          <CommandItem
            value="extraction jobs hes slices temporal"
            onSelect={() => closeAndNavigate({ to: '/extractions' })}
          >
            <Layers aria-hidden="true" className="h-4 w-4" />
            <span>Extraction Jobs &amp; Live Slices</span>
          </CommandItem>
          <CommandItem
            value="quarantine pre-vee ami batches bronze"
            onSelect={() => closeAndNavigate({ to: '/quarantine' })}
          >
            <AlertTriangle aria-hidden="true" className="h-4 w-4" />
            <span>Quarantine &amp; Pre-VEE Workbench</span>
          </CommandItem>
          <CommandItem
            value="outbound deliveries mdm oms ledger"
            onSelect={() => closeAndNavigate({ to: '/deliveries' })}
          >
            <Send aria-hidden="true" className="h-4 w-4" />
            <span>Outbound Delivery Ledger</span>
          </CommandItem>
          <CommandItem
            value="storm outages feeder escalations"
            onSelect={() => closeAndNavigate({ to: '/outages' })}
          >
            <Zap aria-hidden="true" className="h-4 w-4" />
            <span>Storm Outages &amp; Escalations</span>
          </CommandItem>
          <CommandItem
            value="connections mtls x509 certificates circuit breaker"
            onSelect={() => closeAndNavigate({ to: '/connections' })}
          >
            <Cable aria-hidden="true" className="h-4 w-4" />
            <span>Connections &amp; mTLS Certificates</span>
          </CommandItem>
          {canAudit ? (
            <CommandItem
              value="audit log nerc cip security"
              onSelect={() => closeAndNavigate({ to: '/audit-log' })}
            >
              <ShieldCheck aria-hidden="true" className="h-4 w-4" />
              <span>Immutable Operator Audit Log</span>
            </CommandItem>
          ) : null}
        </CommandGroup>
      </CommandList>
    </CommandDialog>
  );
}
