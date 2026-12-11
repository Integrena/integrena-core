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
} from '@integrena/ui';
import {
  AlertTriangle,
  Bell,
  Cable,
  CheckCheck,
  Database,
  FileSearch,
  Layers,
  LayoutDashboard,
  LogOut,
  Menu,
  Moon,
  Package,
  Search,
  Send,
  ShieldCheck,
  Sun,
  Workflow,
  Zap,
} from 'lucide-react';
import { useTheme } from 'next-themes';
import React, { useState } from 'react';
import {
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
  OpsCommandPalette,
  parseCockpitDeepLink,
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
  '/deliveries',
  '/lineage',
] as const;

const DATA_SUB_NAV_ITEMS: readonly {
  readonly target: CockpitNavTarget;
  readonly label: string;
  readonly icon: React.ReactNode;
}[] = [
  { target: { to: '/explorer' }, label: 'Records', icon: <Database aria-hidden="true" className="h-3.5 w-3.5" /> },
  { target: { to: '/batches' }, label: 'AMI Batches', icon: <Package aria-hidden="true" className="h-3.5 w-3.5" /> },
  { target: { to: '/extractions' }, label: 'Extractions', icon: <Layers aria-hidden="true" className="h-3.5 w-3.5" /> },
  { target: { to: '/quarantine' }, label: 'Quarantine', icon: <AlertTriangle aria-hidden="true" className="h-3.5 w-3.5" /> },
  { target: { to: '/deliveries' }, label: 'Deliveries', icon: <Send aria-hidden="true" className="h-3.5 w-3.5" /> },
  { target: { to: '/lineage' }, label: 'Lineage', icon: <FileSearch aria-hidden="true" className="h-3.5 w-3.5" /> },
];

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
  const [bellOpen, setBellOpen] = useState(false);
  const canAudit = canViewAuditLog(capabilities);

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
          target: { to: '/outages' },
          label: 'Outages',
          icon: <Zap aria-hidden="true" className="h-4 w-4" />,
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

  const inDataWorkspace = DATA_WORKSPACE_PREFIXES.some((prefix) => matchesPrefix(prefix));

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
    <nav aria-label={navAriaLabel} className="flex-1 space-y-5 overflow-y-auto p-3">
      {navGroups.map((group) => {
        const visibleItems = group.items.filter((item) => !item.hidden);
        if (visibleItems.length === 0) {
          return null;
        }
        return (
          <div key={group.heading} className="space-y-1">
            <div className="px-3 pb-1 text-[11px] font-medium uppercase tracking-wider text-muted-foreground/80">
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
                  className={`flex w-full items-center justify-between gap-2.5 rounded-md px-3 py-2 text-left text-sm font-medium transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring ${
                    active
                      ? 'bg-accent text-accent-foreground'
                      : 'text-muted-foreground hover:bg-muted/60 hover:text-foreground'
                  }`}
                >
                  <span className="flex min-w-0 items-center gap-2.5">
                    {item.icon}
                    <span className="truncate">{item.label}</span>
                  </span>
                  {item.badgeCount !== undefined ? (
                    <Badge variant="destructive" className="h-5 min-w-5 justify-center px-1.5 text-[10px]">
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
                <span className="truncate">Search meter, batch, workflow, correlation ID…</span>
              </span>
              <kbd className="hidden rounded border border-border bg-muted px-1.5 py-0.5 font-mono text-[10px] sm:inline-block">
                ⌘K
              </kbd>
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
                    <span className="absolute -right-0.5 -top-0.5 flex h-4 min-w-4 items-center justify-center rounded-full bg-destructive px-1 text-[10px] font-semibold text-destructive-foreground">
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
                        className="h-6 gap-1 px-2 text-[11px]"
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
                        className={`flex w-full flex-col gap-0.5 px-3 py-2.5 text-left transition-colors hover:bg-muted/60 ${
                          item.isRead ? 'opacity-70' : 'bg-accent/20'
                        }`}
                      >
                        <div className="flex items-center justify-between gap-2">
                          <span className="truncate text-xs font-medium text-foreground">
                            {item.title}
                          </span>
                          <Badge
                            variant={item.severity === 'CRITICAL' ? 'destructive' : 'secondary'}
                            className="shrink-0 text-[10px]"
                          >
                            {item.severity}
                          </Badge>
                        </div>
                        <p className="line-clamp-2 text-[11px] text-muted-foreground">{item.body}</p>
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

        {inDataWorkspace ? (
          <div className="sticky top-14 z-10 border-b border-border bg-background/95 px-4 backdrop-blur-sm sm:px-6">
            <nav
              aria-label="Data workspace sections"
              className="mx-auto flex max-w-[1440px] items-center gap-1 overflow-x-auto py-1.5"
            >
              {DATA_SUB_NAV_ITEMS.map((tab) => {
                const href = cockpitTargetToHref(tab.target);
                const active = matchesPrefix(tab.target.to);
                return (
                  <a
                    key={tab.target.to}
                    href={href}
                    aria-current={active ? 'page' : undefined}
                    onClick={(event) => handleLinkClick(event, tab.target)}
                    className={`inline-flex shrink-0 items-center gap-1.5 rounded-md px-2.5 py-1.5 text-xs font-medium transition-colors ${
                      active
                        ? 'bg-background text-foreground shadow-xs'
                        : 'text-muted-foreground hover:bg-muted hover:text-foreground'
                    }`}
                  >
                    {tab.icon}
                    <span>{tab.label}</span>
                  </a>
                );
              })}
            </nav>
          </div>
        ) : null}

        <main className="mx-auto w-full max-w-[1440px] flex-1 p-4 sm:p-6">{children}</main>
      </div>

      <OpsCommandPalette open={commandOpen} onOpenChange={setCommandOpen} onNavigate={onNavigate} />
    </div>
  );
}
