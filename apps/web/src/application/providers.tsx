import { FetchHttpClientAdapter } from '@integrena/ui/network';
import {
  type FrontendLoggerPort,
  StructuredJsonLoggerAdapter,
} from '@integrena/ui/observability';
import { useQueryClient } from '@tanstack/react-query';
import React, {
  createContext,
  useCallback,
  useContext,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
} from 'react';
import { toast as sonnerToast } from 'sonner';
import { HttpOpsCockpitRepository } from '../adapters/http';
import { PlatformCapability } from '../domain';
import type {
  OperatorSessionContextValue,
  OperatorSessionState,
  OpsCockpitRepositoryPort,
  ToastNotificationPort,
} from '../ports';

interface OpsRuntimeContextValue {
  readonly repository: OpsCockpitRepositoryPort;
  readonly logger: FrontendLoggerPort;
  readonly toast: ToastNotificationPort;
}

const OpsRuntimeContext = createContext<OpsRuntimeContextValue | null>(null);
const OperatorSessionContext = createContext<OperatorSessionContextValue | null>(null);

const FAIL_CLOSED_CAPABILITIES: ReadonlySet<string> = new Set();

const DEFAULT_TOAST_ADAPTER: ToastNotificationPort = {
  success: (message) => {
    sonnerToast.success(message);
  },
  error: (message) => {
    sonnerToast.error(message);
  },
  info: (message) => {
    sonnerToast.info(message);
  },
};

/**
 * Explicit local-dev / test sandbox capability bundle.
 * Never used as a default fallback in production builds.
 */
export const DEV_SANDBOX_CAPABILITIES: ReadonlySet<string> = new Set([
  PlatformCapability.OPS_VIEWER,
  PlatformCapability.OPS_OPERATOR,
  PlatformCapability.OPS_REPLAY_ADMIN,
  PlatformCapability.SECURITY_AUDITOR,
]);

export interface OpsCockpitProviderProps {
  readonly children: React.ReactNode;
  readonly apiBaseUrl?: string;
  readonly repository?: OpsCockpitRepositoryPort;
  readonly logger?: FrontendLoggerPort;
  readonly toast?: ToastNotificationPort;
  readonly initialSession?: Partial<OperatorSessionState>;
  readonly onUnauthorized?: () => void;
  readonly onSignIn?: () => void;
  readonly onSignOut?: () => void;
}

export function OpsCockpitProvider({
  children,
  apiBaseUrl = '',
  repository: injectedRepository,
  logger: injectedLogger,
  toast: injectedToast,
  initialSession,
  onUnauthorized,
  onSignIn,
  onSignOut,
}: OpsCockpitProviderProps): React.JSX.Element {
  const queryClient = useQueryClient();

  const isAuthenticated = initialSession?.isAuthenticated ?? false;
  const isLoading = initialSession?.isLoading ?? false;
  const authMode = initialSession?.authMode ?? 'local_session';
  const subject = initialSession?.subject ?? 'anonymous';
  const email = initialSession?.email ?? null;
  const utilityId = initialSession?.utilityId ?? 'utility-cell';
  const initialOrgUnit = initialSession?.orgUnitId ?? 'opco_root';
  const accessToken = initialSession?.accessToken ?? null;
  const capabilities = initialSession?.capabilities ?? FAIL_CLOSED_CAPABILITIES;
  const rawAvailableOrgUnits = initialSession?.availableOrgUnits;

  const availableOrgUnits = useMemo<readonly string[]>(() => {
    const raw = rawAvailableOrgUnits ?? [initialOrgUnit];
    return raw.includes(initialOrgUnit) ? raw : [initialOrgUnit, ...raw];
  }, [initialOrgUnit, rawAvailableOrgUnits]);

  // Derive active orgUnitId synchronously during render (zero effect lag on session/OU switch)
  const scopeKey = `${subject}:${initialOrgUnit}`;
  const [orgUnitOverride, setOrgUnitOverride] = useState<{
    readonly scopeKey: string;
    readonly orgUnitId: string;
  } | null>(null);
  const orgUnitId =
    orgUnitOverride && orgUnitOverride.scopeKey === scopeKey
      ? orgUnitOverride.orgUnitId
      : initialOrgUnit;

  const tokenRef = useRef<string | null>(accessToken);
  const orgUnitRef = useRef<string>(orgUnitId);
  const onUnauthorizedRef = useRef<(() => void) | undefined>(onUnauthorized);

  // Sync refs in useLayoutEffect so values commit BEFORE child useEffect/TanStack Query dispatches
  useLayoutEffect(() => {
    tokenRef.current = accessToken;
    orgUnitRef.current = orgUnitId;
    onUnauthorizedRef.current = onUnauthorized;
  }, [accessToken, onUnauthorized, orgUnitId]);

  // Cancel in-flight requests and purge cross-operator caches immediately on subject change
  const prevSubjectRef = useRef<string>(subject);
  useLayoutEffect(() => {
    if (prevSubjectRef.current !== subject) {
      prevSubjectRef.current = subject;
      void queryClient.cancelQueries();
      queryClient.clear();
    }
  }, [queryClient, subject]);

  const logger = useMemo<FrontendLoggerPort>(
    () =>
      injectedLogger ??
      new StructuredJsonLoggerAdapter({ bindings: { service: 'integrena-web' } }),
    [injectedLogger],
  );

  const toast = injectedToast ?? DEFAULT_TOAST_ADAPTER;

  const repository = useMemo<OpsCockpitRepositoryPort>(() => {
    if (injectedRepository) {
      return injectedRepository;
    }
    const httpClient = new FetchHttpClientAdapter({
      baseUrl: apiBaseUrl,
      getToken: () => tokenRef.current,
      getOrgUnitId: () => orgUnitRef.current,
      onUnauthorized: () => {
        onUnauthorizedRef.current?.();
      },
      logger,
    });
    return new HttpOpsCockpitRepository(httpClient, logger);
  }, [apiBaseUrl, injectedRepository, logger]);

  const setOrgUnitId = useCallback(
    (nextOrgUnitId: string) => {
      const clean = nextOrgUnitId.trim();
      if (clean) {
        orgUnitRef.current = clean;
        setOrgUnitOverride({ scopeKey, orgUnitId: clean });
      }
    },
    [scopeKey],
  );

  const signIn = useCallback(() => {
    onSignIn?.();
  }, [onSignIn]);

  const signOut = useCallback(() => {
    void queryClient.cancelQueries();
    queryClient.clear();
    onSignOut?.();
  }, [onSignOut, queryClient]);

  const sessionValue = useMemo<OperatorSessionContextValue>(
    () => ({
      isAuthenticated,
      isLoading,
      authMode,
      subject,
      email,
      utilityId,
      orgUnitId,
      availableOrgUnits,
      capabilities,
      accessToken,
      setOrgUnitId,
      signIn,
      signOut,
    }),
    [
      accessToken,
      authMode,
      availableOrgUnits,
      capabilities,
      email,
      isAuthenticated,
      isLoading,
      orgUnitId,
      setOrgUnitId,
      signIn,
      signOut,
      subject,
      utilityId,
    ],
  );

  const runtimeValue = useMemo<OpsRuntimeContextValue>(
    () => ({ repository, logger, toast }),
    [repository, logger, toast],
  );

  return (
    <OperatorSessionContext.Provider value={sessionValue}>
      <OpsRuntimeContext.Provider value={runtimeValue}>{children}</OpsRuntimeContext.Provider>
    </OperatorSessionContext.Provider>
  );
}

export function useOpsRepository(): OpsCockpitRepositoryPort {
  const ctx = useContext(OpsRuntimeContext);
  if (!ctx) {
    throw new Error('useOpsRepository must be used within OpsCockpitProvider');
  }
  return ctx.repository;
}

export function useOpsLogger(): FrontendLoggerPort {
  const ctx = useContext(OpsRuntimeContext);
  if (!ctx) {
    throw new Error('useOpsLogger must be used within OpsCockpitProvider');
  }
  return ctx.logger;
}

export function useOpsToast(): ToastNotificationPort {
  const ctx = useContext(OpsRuntimeContext);
  if (!ctx) {
    throw new Error('useOpsToast must be used within OpsCockpitProvider');
  }
  return ctx.toast;
}

export function useOperatorSession(): OperatorSessionContextValue {
  const ctx = useContext(OperatorSessionContext);
  if (!ctx) {
    throw new Error('useOperatorSession must be used within OpsCockpitProvider');
  }
  return ctx;
}
