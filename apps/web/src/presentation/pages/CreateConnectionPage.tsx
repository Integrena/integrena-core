import {
  Badge,
  Button,
  FormGrid,
  FormRow,
  FormSection,
  Input,
  PageHeader,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@integrena/ui';
import { Lock, Sparkles } from 'lucide-react';
import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { useConnectorCatalog, useCreateConnection, useOperatorSession } from '../../application';
import {
  authTypeRequiresSecretRef,
  canOperateCockpit,
  ConnectionAuthType,
  type ConnectionAuthTypeValue,
  ConnectionCategory,
  type ConnectionCategoryValue,
  ConnectionProtocol,
  type ConnectionProtocolValue,
  type ConnectorCatalogItem,
  getProtocolEndpointMeta,
  PlatformCapability,
} from '../../domain';
import {
  AccessRestrictedCard,
  ApiProblemBanner,
  type CockpitNavigateFn,
  ConnectorIcon,
} from '../shared';

export interface CreateConnectionPageProps {
  readonly initialVendor?: string;
  readonly onNavigate: CockpitNavigateFn;
}

export function CreateConnectionPage({
  initialVendor,
  onNavigate,
}: CreateConnectionPageProps): React.JSX.Element {
  const catalogQuery = useConnectorCatalog();
  const createMutation = useCreateConnection();
  const session = useOperatorSession();
  const canOperate = canOperateCockpit(session.capabilities);

  const catalogItems = catalogQuery.data ?? [];
  const [selectedVendorKey, setSelectedVendorKey] = useState<string | undefined>(initialVendor);
  const selectedCatalog = useMemo(
    () => catalogItems.find((c) => c.vendor === selectedVendorKey),
    [catalogItems, selectedVendorKey],
  );

  const [vendor, setVendor] = useState(initialVendor || 'sap_isu');
  const [name, setName] = useState('');
  const [slug, setSlug] = useState('');
  const [category, setCategory] = useState<ConnectionCategoryValue>(ConnectionCategory.ERP);
  const [protocol, setProtocol] = useState<ConnectionProtocolValue>(ConnectionProtocol.REST);
  const [endpointUrl, setEndpointUrl] = useState('https://sap-isu.utility.internal/api');
  const [authType, setAuthType] = useState<ConnectionAuthTypeValue>(ConnectionAuthType.NONE);
  const [secretRef, setSecretRef] = useState('');
  const [mtlsCertPath, setMtlsCertPath] = useState('');
  const [validationError, setValidationError] = useState<string | null>(null);

  const requiresSecretRef = authTypeRequiresSecretRef(authType);
  const requiresMtlsCert = authType === ConnectionAuthType.MTLS;
  const endpointMeta = getProtocolEndpointMeta(protocol);

  const applyCatalogTemplate = useCallback((item: ConnectorCatalogItem): void => {
    setSelectedVendorKey(item.vendor);
    setVendor(item.vendor);
    setName(item.name);
    setSlug(`${item.vendor.replaceAll('_', '-')}-01`);
    setCategory(item.category);
    setProtocol(item.protocol);
    setEndpointUrl(item.sampleEndpointUrl || getProtocolEndpointMeta(item.protocol).placeholder);
    setAuthType(item.defaultAuthType);
    setValidationError(null);
  }, []);

  const appliedInitialVendorRef = useRef<string | null>(null);

  useEffect(() => {
    if (!initialVendor || !selectedCatalog) {
      return;
    }
    if (appliedInitialVendorRef.current === selectedCatalog.vendor) {
      return;
    }
    appliedInitialVendorRef.current = selectedCatalog.vendor;
    applyCatalogTemplate(selectedCatalog);
  }, [applyCatalogTemplate, initialVendor, selectedCatalog]);

  const handleSubmit = async (e: React.FormEvent<HTMLFormElement>): Promise<void> => {
    e.preventDefault();
    setValidationError(null);
    if (!slug.trim() || !name.trim() || !endpointUrl.trim()) {
      setValidationError(`Connection name, slug, and ${endpointMeta.label.toLowerCase()} are required.`);
      return;
    }
    if (requiresSecretRef && !secretRef.trim()) {
      setValidationError(`Auth type ${authType} requires a logical secret_ref key.`);
      return;
    }
    if (requiresMtlsCert && !mtlsCertPath.trim()) {
      setValidationError('Auth type MTLS requires a relative mTLS certificate path.');
      return;
    }
    const result = await createMutation.mutateAsync({
      slug: slug.trim().toLowerCase(),
      name: name.trim(),
      category,
      vendor: vendor.trim().toLowerCase(),
      protocol,
      endpointUrl: endpointUrl.trim(),
      authType,
      secretRef: requiresSecretRef ? secretRef.trim() || null : null,
      mtlsCertPath: requiresMtlsCert ? mtlsCertPath.trim() || null : null,
    });
    if (result.ok) {
      onNavigate({ to: '/connections/$connectionId', connectionId: result.value.id });
    }
  };

  const problem = createMutation.data && !createMutation.data.ok ? createMutation.data.error : null;

  if (!canOperate) {
    return (
      <div className="space-y-6">
        <PageHeader
          title="Connect Utility Endpoint"
          backButton={{
            label: 'Back to Connections',
            onClick: () => onNavigate({ to: '/connections' }),
          }}
        />
        <AccessRestrictedCard
          title="Connection Provisioning Restricted"
          description="Creating or modifying external utility connections requires operator write privileges."
          requiredCapability={PlatformCapability.OPS_OPERATOR}
        />
      </div>
    );
  }

  return (
    <div className="space-y-6">
      <PageHeader
        title="New Connection"
        backButton={{
          label: 'Back to Connections',
          onClick: () => onNavigate({ to: '/connections' }),
        }}
      />

      <ApiProblemBanner problem={problem} titlePrefix="Create Connection Failed" />

      {!initialVendor && catalogItems.length > 0 ? (
        <FormSection title="Select Connector">
          <div className="grid grid-cols-1 gap-2.5 sm:grid-cols-2 lg:grid-cols-3">
            {catalogItems.map((item) => {
              const isSelected = selectedVendorKey === item.vendor;
              return (
                <button
                  key={item.vendor}
                  type="button"
                  aria-pressed={isSelected}
                  onClick={() => applyCatalogTemplate(item)}
                  className={`flex items-center gap-3 rounded-lg border p-3 text-left transition-all focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring ${
                    isSelected
                      ? 'border-brand-ink bg-accent/60 ring-1 ring-brand-ink/30'
                      : 'border-border bg-card hover:border-foreground/25 hover:bg-muted/40'
                  }`}
                >
                  <ConnectorIcon connectorType={item.vendor} label={item.name} size="sm" />
                  <div className="min-w-0 flex-1">
                    <div className="truncate text-sm font-semibold text-foreground">
                      {item.name}
                    </div>
                    <div className="mt-0.5 flex items-center gap-1.5 font-mono text-xs text-muted-foreground">
                      <span>{item.category}</span>
                      <span>·</span>
                      <span>{item.protocol}</span>
                    </div>
                  </div>
                </button>
              );
            })}
          </div>
        </FormSection>
      ) : null}

      <form onSubmit={(e) => void handleSubmit(e)} className="space-y-6">
        <FormSection
          title="Connection Specification"
          actions={
            selectedCatalog ? (
              <div className="flex items-center gap-2">
                <ConnectorIcon
                  connectorType={selectedCatalog.vendor}
                  label={selectedCatalog.name}
                  size="sm"
                />
                <Badge variant="secondary" className="gap-1 text-xs">
                  <Sparkles aria-hidden="true" className="h-3 w-3 text-brand-ink" />
                  <span>{selectedCatalog.name}</span>
                </Badge>
              </div>
            ) : undefined
          }
        >
          <FormGrid>
            <FormRow label="Connection Name" htmlFor="conn-name" required>
              <Input
                id="conn-name"
                placeholder="SAP IS-U Production"
                value={name}
                onChange={(e) => setName(e.target.value)}
                required
              />
            </FormRow>

            <FormRow label="Slug" htmlFor="conn-slug" required>
              <Input
                id="conn-slug"
                placeholder="sap-isu-prod"
                value={slug}
                onChange={(e) => setSlug(e.target.value)}
                className="font-mono"
                required
              />
            </FormRow>

            <FormRow label="Category" htmlFor="conn-category" required>
              <Select
                value={category}
                onValueChange={(v) => {
                  const next = Object.values(ConnectionCategory).find((item) => item === v);
                  if (next) setCategory(next);
                }}
              >
                <SelectTrigger id="conn-category">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  {Object.values(ConnectionCategory).map((val) => (
                    <SelectItem key={val} value={val}>
                      {val}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </FormRow>

            <FormRow label="Protocol" htmlFor="conn-protocol" required>
              <Select
                value={protocol}
                onValueChange={(v) => {
                  const next = Object.values(ConnectionProtocol).find((item) => item === v);
                  if (next) setProtocol(next);
                }}
              >
                <SelectTrigger id="conn-protocol">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  {Object.values(ConnectionProtocol).map((val) => (
                    <SelectItem key={val} value={val}>
                      {val}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </FormRow>

            <FormRow label="Vendor Key" htmlFor="conn-vendor" required>
              <Input
                id="conn-vendor"
                value={vendor}
                onChange={(e) => setVendor(e.target.value)}
                className="font-mono"
                required
              />
            </FormRow>

            <FormRow label={endpointMeta.label} htmlFor="conn-url" required>
              <Input
                id="conn-url"
                type={endpointMeta.inputType}
                placeholder={endpointMeta.placeholder}
                value={endpointUrl}
                onChange={(e) => setEndpointUrl(e.target.value)}
                className="font-mono"
                required
              />
            </FormRow>
          </FormGrid>
        </FormSection>

        <FormSection
          title="Authentication & Secret References"
          actions={
            <Badge variant="outline" className="gap-1.5 text-xs font-medium text-muted-foreground">
              <Lock aria-hidden="true" className="h-3 w-3 text-brand-ink" />
              <span>Zero-Plaintext</span>
            </Badge>
          }
          footer={
            <>
              <Button
                type="button"
                variant="outline"
                onClick={() => onNavigate({ to: '/connections' })}
              >
                Cancel
              </Button>
              <Button type="submit" disabled={createMutation.isPending}>
                {createMutation.isPending ? 'Creating…' : 'Save & Continue'}
              </Button>
            </>
          }
        >
          <FormGrid>
            <FormRow label="Auth Type" htmlFor="conn-auth-type" required>
              <Select
                value={authType}
                onValueChange={(v) => {
                  const next = Object.values(ConnectionAuthType).find((item) => item === v);
                  if (next) setAuthType(next);
                }}
              >
                <SelectTrigger id="conn-auth-type">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  {Object.values(ConnectionAuthType).map((val) => (
                    <SelectItem key={val} value={val}>
                      {val}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </FormRow>

            {requiresSecretRef ? (
              <FormRow label="Secret Reference Key" htmlFor="conn-secret-ref" required>
                <Input
                  id="conn-secret-ref"
                  placeholder="sap_isu_oauth"
                  value={secretRef}
                  onChange={(e) => setSecretRef(e.target.value)}
                  className="font-mono"
                  required
                />
              </FormRow>
            ) : null}

            {requiresMtlsCert ? (
              <FormRow label="mTLS Certificate Path" htmlFor="conn-mtls-path" required>
                <Input
                  id="conn-mtls-path"
                  placeholder="client.crt"
                  value={mtlsCertPath}
                  onChange={(e) => setMtlsCertPath(e.target.value)}
                  className="font-mono"
                  required
                />
              </FormRow>
            ) : null}
          </FormGrid>

          {validationError ? (
            <div
              role="alert"
              className="rounded-md border border-status-critical-border bg-status-critical-bg px-3 py-2 text-xs font-medium text-status-critical-fg"
            >
              {validationError}
            </div>
          ) : null}
        </FormSection>
      </form>
    </div>
  );
}
