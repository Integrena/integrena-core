export type AuthMode = 'oidc' | 'local_session';

export interface OperatorSessionState {
  readonly isAuthenticated: boolean;
  readonly isLoading: boolean;
  readonly authMode: AuthMode;
  readonly subject: string;
  readonly email: string | null;
  readonly utilityId: string;
  readonly orgUnitId: string;
  readonly availableOrgUnits: readonly string[];
  readonly capabilities: ReadonlySet<string>;
  readonly accessToken: string | null;
}

export interface OperatorSessionActions {
  readonly setOrgUnitId: (orgUnitId: string) => void;
  readonly signIn: () => void;
  readonly signOut: () => void;
}

export type OperatorSessionContextValue = OperatorSessionState & OperatorSessionActions;
