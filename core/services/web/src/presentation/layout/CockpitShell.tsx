import {
  Badge,
  Button,
  Popover,
  PopoverContent,
  PopoverTrigger,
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
  Skeleton,
  StatusBadge,
} from '@integrena/ui';
import {
  Bell,
  Cable,
  CheckCheck,
  Database,
  LayoutDashboard,
  LogOut,
  Menu,
  Moon,
  Send,
  ShieldCheck,
  Sun,
  Workflow,
  Zap,
} from 'lucide-react';
import React, { useState } from 'react';
import {
  useAppTheme,
  useMarkAllNotificationsRead,
  useNotificationInbox,
  useNotificationUnreadCount,
  useOperatorSession,
} from '../../application';
import { canViewAuditLog } from '../../domain';
import {
  ApiProblemBanner,
  type CockpitNavigateFn,
  type CockpitNavTarget,
  cockpitTargetToHref,
  deriveOperatorRoleLabel,
  mapOpsStatusTone,
  OpsCommandPalette,
  parseCockpitDeepLink,
  stripSeverityPrefix,
} from '../shared';

export interface CockpitNavItem {
  readonly target: CockpitNavTarget;
  readonly label: string;
  readonly icon: React.ReactNode;
  readonly hidden?: boolean;
  readonly badgeCount?: number;
  readonly matchPrefixes?: readonly string[];
}

interface CockpitNavGroup {
  readonly heading: string;
  readonly items: readonly CockpitNavItem[];
}

const DATA_WORKSPACE_PREFIXES = [
  '/explorer',
  '/batches',
  '/extractions',
  '/quarantine',
  '/lineage',
] as const;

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
    email,
    authMode,
    capabilities,
    signOut,
  } = useOperatorSession();
  const { resolvedTheme, toggleTheme } = useAppTheme();
  const [commandOpen, setCommandOpen] = useState(false);
  const [mobileNavOpen, setMobileNavOpen] = useState(false);
  const [bellOpen, setBellOpen] = useState(false);
  const canAudit = canViewAuditLog(capabilities);
  const operatorDisplayName = email && email.trim().length > 0 ? email.trim() : subject;
  const operatorInitial = operatorDisplayName.charAt(0).toUpperCase() || 'O';
  const operatorRoleLabel = deriveOperatorRoleLabel(capabilities);

  const unreadQuery = useNotificationUnreadCount();
  const unreadCount = unreadQuery.data ?? 0;
  const recentInbox = useNotificationInbox(
    { limit: 5, offset: 0 },
    { enabled: bellOpen },
  );
  const markAllRead = useMarkAllNotificationsRead();

  const navGroups: readonly CockpitNavGroup[] = [
    {
      heading: 'Overview',
      items: [
        {
          target: { to: '/' },
          label: 'Dashboard',
          icon: <LayoutDashboard aria-hidden="true" className="h-4 w-4" />,
        },
        {
          target: { to: '/notifications' },
          label: 'Notifications',
          icon: <Bell aria-hidden="true" className="h-4 w-4" />,
          badgeCount: unreadCount > 0 ? unreadCount : undefined,
        },
      ],
    },
    {
      heading: 'Integration',
      items: [
        {
          target: { to: '/connections' },
          label: 'Connections',
          icon: <Cable aria-hidden="true" className="h-4 w-4" />,
        },
        {
          target: { to: '/workflows' },
          label: 'Workflows',
          icon: <Workflow aria-hidden="true" className="h-4 w-4" />,
        },
        {
          target: { to: '/explorer' },
          label: 'Data',
          icon: <Database aria-hidden="true" className="h-4 w-4" />,
          matchPrefixes: DATA_WORKSPACE_PREFIXES,
        },
      ],
    },
    {
      heading: 'Operations',
      items: [
        {
          target: { to: '/deliveries' },
          label: 'Deliveries',
          icon: <Send aria-hidden="true" className="h-4 w-4" />,
        },
        {
          target: { to: '/audit-log' },
          label: 'Audit Log',
          icon: <ShieldCheck aria-hidden="true" className="h-4 w-4" />,
          hidden: !canAudit,
        },
      ],
    },
  ];

  const matchesPrefix = (prefix: string): boolean => {
    if (prefix === '/') {
      return activePath === '/';
    }
    return activePath === prefix || activePath.startsWith(`${prefix}/`);
  };

  const isNavActive = (item: CockpitNavItem): boolean => {
    if (item.matchPrefixes) {
      return item.matchPrefixes.some((prefix) => matchesPrefix(prefix));
    }
    return matchesPrefix(item.target.to);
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
    <nav aria-label={navAriaLabel} className="scrollbar-thin flex-1 space-y-5 overflow-y-auto px-3 py-4">
      {navGroups.map((group) => {
        const visibleItems = group.items.filter((item) => !item.hidden);
        if (visibleItems.length === 0) {
          return null;
        }
        return (
          <div key={group.heading} className="space-y-1">
            <div className="px-3 pb-1 text-xs font-semibold uppercase tracking-wider text-muted-foreground/75">
              {group.heading}
            </div>
            {visibleItems.map((item) => {
              const href = cockpitTargetToHref(item.target);
              const active = isNavActive(item);
              return (
                <a
                  key={item.target.to}
                  href={href}
                  aria-current={active ? 'page' : undefined}
                  onClick={(event) => handleLinkClick(event, item.target)}
                  className={`flex w-full items-center justify-between gap-2.5 rounded-md px-3 py-2 text-left text-sm font-medium transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-sidebar-ring ${
                    active
                      ? 'bg-sidebar-accent text-sidebar-accent-foreground font-semibold'
                      : 'text-sidebar-foreground/80 hover:bg-muted/70 hover:text-foreground'
                  }`}
                >
                  <span className="flex min-w-0 items-center gap-2.5">
                    {item.icon}
                    <span className="truncate">{item.label}</span>
                  </span>
                  {item.badgeCount !== undefined ? (
                    <Badge variant="destructive" className="h-5 min-w-5 justify-center px-1.5 text-xs">
                      {item.badgeCount > 99 ? '99+' : item.badgeCount}
                    </Badge>
                  ) : null}
                </a>
              );
            })}
          </div>
        );
      })}
    </nav>
  );

  const renderSessionFooter = () => (
    <div className="space-y-2.5 border-t border-sidebar-border p-3 text-xs">
      <div className="rounded-lg border border-sidebar-border bg-muted/40 px-2.5 py-2">
        <div className="text-xs font-medium uppercase tracking-wider text-muted-foreground">
          Utility Cell
        </div>
        <div className="mt-0.5 truncate font-mono text-xs font-semibold text-foreground">
          {utilityId}
        </div>
      </div>

      <div className="flex items-center justify-between gap-2 px-0.5">
        <div className="flex min-w-0 items-center gap-2.5">
          <div
            aria-hidden="true"
            className="flex h-8 w-8 shrink-0 items-center justify-center rounded-full bg-primary text-xs font-semibold text-primary-foreground"
          >
            {operatorInitial}
          </div>
          <div className="min-w-0">
            <div
              title={operatorDisplayName}
              className="truncate text-xs font-medium text-foreground"
            >
              {operatorDisplayName}
            </div>
            <div className="truncate text-xs text-muted-foreground">{operatorRoleLabel}</div>
          </div>
        </div>
        {authMode === 'oidc' ? (
          <Button
            type="button"
            variant="ghost"
            size="icon"
            aria-label="Sign out"
            title="Sign out"
            onClick={signOut}
            className="h-7 w-7 shrink-0 text-muted-foreground hover:bg-destructive/10 hover:text-destructive"
          >
            <LogOut aria-hidden="true" className="h-3.5 w-3.5" />
          </Button>
        ) : null}
      </div>
    </div>
  );

  return (
    <div className="min-h-screen bg-background text-foreground">
      <aside className="hidden border-r border-sidebar-border bg-sidebar text-sidebar-foreground md:fixed md:inset-y-0 md:z-30 md:flex md:w-60 md:flex-col">
        <div className="flex h-14 shrink-0 items-center gap-2.5 border-b border-sidebar-border px-4">
          <div className="flex h-8 w-8 shrink-0 items-center justify-center rounded-lg bg-primary text-primary-foreground shadow-2xs">
            <Zap aria-hidden="true" className="h-4 w-4" />
          </div>
          <div className="min-w-0">
            <div className="truncate text-sm font-semibold tracking-tight text-foreground">
              Integrena
            </div>
            <div className="truncate text-xs text-muted-foreground">
              Energy Ops Cockpit
            </div>
          </div>
        </div>

        {renderNavList('Energy Operations Navigation')}
        {renderSessionFooter()}
      </aside>

      <Sheet open={mobileNavOpen} onOpenChange={setMobileNavOpen}>
        <SheetContent side="left" className="flex w-72 flex-col bg-sidebar p-0 text-sidebar-foreground">
          <SheetHeader className="border-b border-sidebar-border px-4 py-3 text-left">
            <SheetTitle className="flex items-center gap-2 text-sm">
              <Zap aria-hidden="true" className="h-4 w-4 text-brand-ink" />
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

      <div className="flex min-h-screen min-w-0 flex-1 flex-col md:ml-60">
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
          </div>

          <div className="flex items-center gap-2">
            <Popover open={bellOpen} onOpenChange={setBellOpen}>
              <PopoverTrigger asChild>
                <Button
                  type="button"
                  variant="ghost"
                  size="icon"
                  aria-label={
                    unreadCount > 0
                      ? `Notifications (${unreadCount} unread)`
                      : 'Notifications'
                  }
                  className="relative h-8 w-8"
                >
                  <Bell aria-hidden="true" className="h-4 w-4" />
                  {unreadCount > 0 ? (
                    <span className="absolute -right-0.5 -top-0.5 flex h-4 min-w-4 items-center justify-center rounded-full bg-destructive px-1 text-xs font-semibold text-destructive-foreground">
                      {unreadCount > 99 ? '99+' : unreadCount}
                    </span>
                  ) : null}
                </Button>
              </PopoverTrigger>
              <PopoverContent align="end" className="w-80 p-0">
                <div className="flex items-center justify-between border-b border-border px-3 py-2.5">
                  <span className="text-xs font-semibold">Notifications</span>
                  <div className="flex items-center gap-1">
                    {unreadCount > 0 ? (
                      <Button
                        type="button"
                        variant="ghost"
                        size="sm"
                        className="h-7 gap-1 px-2 text-xs"
                        disabled={markAllRead.isPending}
                        onClick={() => markAllRead.mutate()}
                      >
                        <CheckCheck aria-hidden="true" className="h-3 w-3" />
                        {markAllRead.isPending ? 'Marking…' : 'Mark all read'}
                      </Button>
                    ) : null}
                  </div>
                </div>
                <div className="max-h-72 divide-y divide-border overflow-y-auto">
                  {recentInbox.isLoading ? (
                    <div className="space-y-2 p-3">
                      <Skeleton className="h-10 w-full" />
                      <Skeleton className="h-10 w-full" />
                    </div>
                  ) : recentInbox.problem ? (
                    <div className="p-2">
                      <ApiProblemBanner
                        problem={recentInbox.problem}
                        titlePrefix="Unable to Load Alerts"
                        onRetry={() => void recentInbox.refetch()}
                      />
                    </div>
                  ) : (recentInbox.data?.items ?? []).length === 0 ? (
                    <div className="p-4 text-center text-xs text-muted-foreground">
                      No operational alerts yet.
                    </div>
                  ) : (
                    (recentInbox.data?.items ?? []).map((item) => (
                      <button
                        key={item.id}
                        type="button"
                        onClick={() => {
                          setBellOpen(false);
                          const deepTarget = parseCockpitDeepLink(item.deepLinkPath);
                          onNavigate(deepTarget ?? { to: '/notifications' });
                        }}
                        className={`flex w-full flex-col gap-0.5 px-3 py-2.5 text-left transition-colors hover:bg-muted/60 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring ${
                          item.isRead ? 'opacity-70' : 'bg-accent/20'
                        }`}
                      >
                        <div className="flex items-center justify-between gap-2">
                          <span className="truncate text-xs font-medium text-foreground">
                            {stripSeverityPrefix(item.title)}
                          </span>
                          <StatusBadge
                            tone={mapOpsStatusTone(item.severity)}
                            label={item.severity}
                            className="shrink-0"
                          />
                        </div>
                        <p className="line-clamp-2 text-xs text-muted-foreground">{item.body}</p>
                      </button>
                    ))
                  )}
                </div>
                <div className="border-t border-border p-2">
                  <Button
                    type="button"
                    variant="ghost"
                    size="sm"
                    className="h-7 w-full text-xs"
                    onClick={() => {
                      setBellOpen(false);
                      onNavigate({ to: '/notifications' });
                    }}
                  >
                    Open Notification Center
                  </Button>
                </div>
              </PopoverContent>
            </Popover>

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
              title={resolvedTheme === 'dark' ? 'Switch to light mode' : 'Switch to dark mode'}
              onClick={toggleTheme}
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

        <main className="mx-auto w-full max-w-screen-2xl flex-1 p-6">{children}</main>
      </div>

      <OpsCommandPalette open={commandOpen} onOpenChange={setCommandOpen} onNavigate={onNavigate} />
    </div>
  );
}
