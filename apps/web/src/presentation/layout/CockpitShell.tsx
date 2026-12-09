import {
  Button,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  Sheet,
  SheetContent,
  SheetDescription,
  SheetHeader,
  SheetTitle,
} from '@integrena/ui';
import {
  Activity,
  AlertTriangle,
  Cable,
  Database,
  FileSearch,
  Layers,
  LogOut,
  Menu,
  Moon,
  Package,
  Search,
  Send,
  ShieldCheck,
  Sun,
  Zap,
} from 'lucide-react';
import { useTheme } from 'next-themes';
import React, { useState } from 'react';
import { useOperatorSession } from '../../application';
import { canViewAuditLog } from '../../domain';
import {
  type CockpitNavigateFn,
  type CockpitNavTarget,
  cockpitTargetToHref,
  OpsCommandPalette,
} from '../shared';

export interface CockpitNavItem {
  readonly target: CockpitNavTarget;
  readonly label: string;
  readonly icon: React.ReactNode;
  readonly hidden?: boolean;
}

export interface CockpitShellProps {
  readonly activePath: string;
  readonly onNavigate: CockpitNavigateFn;
  readonly children: React.ReactNode;
}

export function CockpitShell({
  activePath,
  onNavigate,
  children,
}: CockpitShellProps): React.JSX.Element {
  const {
    utilityId,
    orgUnitId,
    availableOrgUnits,
    setOrgUnitId,
    subject,
    authMode,
    capabilities,
    signOut,
  } = useOperatorSession();
  const { resolvedTheme, setTheme } = useTheme();
  const [commandOpen, setCommandOpen] = useState(false);
  const [mobileNavOpen, setMobileNavOpen] = useState(false);
  const canAudit = canViewAuditLog(capabilities);

  const navItems: readonly CockpitNavItem[] = [
    {
      target: { to: '/' },
      label: 'Grid Health',
      icon: <Activity aria-hidden="true" className="h-4 w-4" />,
    },
    {
      target: { to: '/lineage' },
      label: 'Lineage Search',
      icon: <FileSearch aria-hidden="true" className="h-4 w-4" />,
    },
    {
      target: { to: '/explorer' },
      label: 'Data Explorer',
      icon: <Database aria-hidden="true" className="h-4 w-4" />,
    },
    {
      target: { to: '/batches' },
      label: 'Batches',
      icon: <Package aria-hidden="true" className="h-4 w-4" />,
    },
    {
      target: { to: '/extractions' },
      label: 'Extractions',
      icon: <Layers aria-hidden="true" className="h-4 w-4" />,
    },
    {
      target: { to: '/quarantine' },
      label: 'Quarantine',
      icon: <AlertTriangle aria-hidden="true" className="h-4 w-4" />,
    },
    {
      target: { to: '/deliveries' },
      label: 'Deliveries',
      icon: <Send aria-hidden="true" className="h-4 w-4" />,
    },
    {
      target: { to: '/outages' },
      label: 'Storm Outages',
      icon: <Zap aria-hidden="true" className="h-4 w-4" />,
    },
    {
      target: { to: '/connections' },
      label: 'Connections',
      icon: <Cable aria-hidden="true" className="h-4 w-4" />,
    },
    {
      target: { to: '/audit-log' },
      label: 'Audit Log',
      icon: <ShieldCheck aria-hidden="true" className="h-4 w-4" />,
      hidden: !canAudit,
    },
  ];

  const isNavActive = (path: string): boolean => {
    if (path === '/') {
      return activePath === '/';
    }
    return activePath === path || activePath.startsWith(`${path}/`);
  };

  const handleLinkClick = (
    event: React.MouseEvent<HTMLAnchorElement>,
    target: CockpitNavTarget,
  ) => {
    if (event.metaKey || event.ctrlKey || event.shiftKey || event.altKey || event.button !== 0) {
      return;
    }
    event.preventDefault();
    setMobileNavOpen(false);
    onNavigate(target);
  };

  const renderNavList = (navAriaLabel: string) => (
    <nav aria-label={navAriaLabel} className="flex-1 space-y-1 p-3">
      {navItems
        .filter((item) => !item.hidden)
        .map((item) => {
          const href = cockpitTargetToHref(item.target);
          const active = isNavActive(item.target.to);
          return (
            <a
              key={item.target.to}
              href={href}
              aria-current={active ? 'page' : undefined}
              onClick={(event) => handleLinkClick(event, item.target)}
              className={`flex w-full items-center gap-2.5 rounded-md px-3 py-2 text-left text-sm font-medium transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring ${
                active
                  ? 'bg-accent text-accent-foreground'
                  : 'text-muted-foreground hover:bg-muted/60 hover:text-foreground'
              }`}
            >
              {item.icon}
              <span className="truncate">{item.label}</span>
            </a>
          );
        })}
    </nav>
  );

  const renderSessionFooter = () => (
    <div className="space-y-2 border-t border-border p-3 text-xs">
      <div className="rounded-md border border-border bg-background/70 px-2.5 py-2">
        <div className="text-[10px] font-medium uppercase tracking-wider text-muted-foreground">
          Utility Cell
        </div>
        <div className="mt-0.5 truncate font-mono font-semibold text-foreground">{utilityId}</div>
      </div>

      <div className="flex items-center justify-between gap-2 px-1">
        <div className="min-w-0">
          <div className="truncate font-mono text-xs font-medium text-foreground">{subject}</div>
          <div className="text-[10px] text-muted-foreground">
            {authMode === 'oidc' ? 'OIDC Authenticated' : 'Local Operator Session'}
          </div>
        </div>
        {authMode === 'oidc' ? (
          <Button
            type="button"
            variant="ghost"
            size="icon"
            aria-label="Sign out"
            onClick={signOut}
            className="h-7 w-7 shrink-0"
          >
            <LogOut aria-hidden="true" className="h-3.5 w-3.5" />
          </Button>
        ) : null}
      </div>
    </div>
  );

  return (
    <div className="flex min-h-screen bg-background text-foreground">
      <aside className="hidden w-60 shrink-0 flex-col border-r border-border bg-sidebar md:flex">
        <div className="flex h-14 items-center gap-2.5 border-b border-border px-4">
          <div className="flex h-8 w-8 items-center justify-center rounded-lg bg-primary text-primary-foreground">
            <Zap aria-hidden="true" className="h-4 w-4" />
          </div>
          <div className="min-w-0">
            <div className="truncate text-sm font-semibold tracking-tight text-foreground">
              Integrena
            </div>
            <div className="truncate font-mono text-[11px] text-muted-foreground">
              Energy Ops Cockpit
            </div>
          </div>
        </div>

        {renderNavList('Energy Operations Navigation')}
        {renderSessionFooter()}
      </aside>

      <Sheet open={mobileNavOpen} onOpenChange={setMobileNavOpen}>
        <SheetContent side="left" className="flex w-72 flex-col p-0">
          <SheetHeader className="border-b border-border px-4 py-3 text-left">
            <SheetTitle className="flex items-center gap-2 text-sm">
              <Zap aria-hidden="true" className="h-4 w-4 text-primary" />
              <span>Integrena Energy Ops</span>
            </SheetTitle>
            <SheetDescription className="sr-only">
              Mobile navigation for the Energy Operations Cockpit
            </SheetDescription>
          </SheetHeader>
          {renderNavList('Mobile Energy Operations Navigation')}
          {renderSessionFooter()}
        </SheetContent>
      </Sheet>

      <div className="flex min-w-0 flex-1 flex-col">
        <header className="sticky top-0 z-20 flex h-14 items-center justify-between gap-3 border-b border-border bg-background/95 px-4 backdrop-blur-sm sm:px-6">
          <div className="flex min-w-0 flex-1 items-center gap-2">
            <Button
              type="button"
              variant="ghost"
              size="icon"
              aria-label="Open navigation menu"
              aria-expanded={mobileNavOpen}
              onClick={() => setMobileNavOpen(true)}
              className="h-8 w-8 shrink-0 md:hidden"
            >
              <Menu aria-hidden="true" className="h-4 w-4" />
            </Button>

            <Button
              type="button"
              variant="outline"
              size="sm"
              onClick={() => setCommandOpen(true)}
              className="h-8 w-full max-w-sm justify-between gap-2 text-xs text-muted-foreground"
            >
              <span className="flex items-center gap-2 truncate">
                <Search aria-hidden="true" className="h-3.5 w-3.5 shrink-0" />
                <span className="truncate">Search meter, batch, correlation ID…</span>
              </span>
              <kbd className="hidden rounded border border-border bg-muted px-1.5 py-0.5 font-mono text-[10px] sm:inline-block">
                ⌘K
              </kbd>
            </Button>
          </div>

          <div className="flex items-center gap-2">
            {availableOrgUnits.length > 1 ? (
              <Select value={orgUnitId} onValueChange={setOrgUnitId}>
                <SelectTrigger aria-label="Operating unit scope" className="h-8 w-40 font-mono text-xs">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  {availableOrgUnits.map((ou) => (
                    <SelectItem key={ou} value={ou} className="font-mono text-xs">
                      {ou}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            ) : (
              <span className="inline-flex rounded-md border border-border bg-muted px-2 py-1 font-mono text-xs text-muted-foreground">
                OU: {orgUnitId}
              </span>
            )}

            <Button
              type="button"
              variant="ghost"
              size="icon"
              aria-label="Toggle color theme"
              onClick={() => setTheme(resolvedTheme === 'dark' ? 'light' : 'dark')}
              className="h-8 w-8"
            >
              {resolvedTheme === 'dark' ? (
                <Sun aria-hidden="true" className="h-4 w-4" />
              ) : (
                <Moon aria-hidden="true" className="h-4 w-4" />
              )}
            </Button>
          </div>
        </header>

        <main className="mx-auto w-full max-w-[1440px] flex-1 p-4 sm:p-6">{children}</main>
      </div>

      <OpsCommandPalette open={commandOpen} onOpenChange={setCommandOpen} onNavigate={onNavigate} />
    </div>
  );
}
