import {
  Button,
  Card,
  CardContent,
  CardHeader,
  CardTitle,
  Input,
  Label,
  PageHeader,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@integrena/ui';
import { ArrowLeft, Cable, Lock } from 'lucide-react';
import React, { useEffect, useMemo, useState } from 'react';
import { useConnectorCatalog, useCreateConnection, useOperatorSession } from '../../application';
import {
  canOperateCockpit,
  ConnectionAuthType,
  type ConnectionAuthTypeValue,
  ConnectionCategory,
  type ConnectionCategoryValue,
  ConnectionProtocol,
  type ConnectionProtocolValue,
} from '../../domain';
import { ApiProblemBanner, type CockpitNavigateFn } from '../shared';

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

  const selectedCatalog = useMemo(
    () => (catalogQuery.data ?? []).find((c) => c.vendor === initialVendor),
    [catalogQuery.data, initialVendor],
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

  const requiresSecretRef =
    authType === ConnectionAuthType.API_KEY ||
    authType === ConnectionAuthType.OAUTH2_CC ||
    authType === ConnectionAuthType.HMAC;
  const requiresMtlsCert = authType === ConnectionAuthType.MTLS;

  useEffect(() => {
    if (!selectedCatalog) {
      return;
    }
    setVendor(selectedCatalog.vendor);
    setName(selectedCatalog.name);
    setSlug(`${selectedCatalog.vendor.replaceAll('_', '-')}-01`);
    setCategory(selectedCatalog.category);
    setProtocol(selectedCatalog.protocol);
    setEndpointUrl(selectedCatalog.sampleEndpointUrl || 'https://api.utility.internal');
    setAuthType(selectedCatalog.defaultAuthType);
  }, [selectedCatalog]);

  const handleSubmit = async (e: React.FormEvent<HTMLFormElement>): Promise<void> => {
    e.preventDefault();
    setValidationError(null);
    if (!slug.trim() || !name.trim() || !endpointUrl.trim()) {
      setValidationError('Connection name, slug, and endpoint URL are required.');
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
      secretRef: secretRef.trim() || null,
      mtlsCertPath: mtlsCertPath.trim() || null,
    });
    if (result.ok) {
      onNavigate({ to: '/connections/$connectionId', connectionId: result.value.id });
    }
  };

  const problem = createMutation.data && !createMutation.data.ok ? createMutation.data.error : null;

  return (
    <div className="space-y-6">
      <PageHeader
        title="Connect Utility Endpoint"
        description="Configure an external HES, MDM, ERP, OMS, or REST endpoint. Secrets are referenced strictly by logical key (NERC CIP zero plaintext)."
        actions={
          <Button
            type="button"
            variant="outline"
            size="sm"
            onClick={() => onNavigate({ to: '/connections' })}
            className="gap-1.5"
          >
            <ArrowLeft aria-hidden="true" className="h-3.5 w-3.5" />
            <span>Back to Connections</span>
          </Button>
        }
      />

      <ApiProblemBanner problem={problem} titlePrefix="Create Connection Failed" />

      <Card>
        <CardHeader>
          <CardTitle className="flex items-center gap-2 text-base">
            <Cable aria-hidden="true" className="h-4 w-4 text-primary" />
            <span>Connection Specification</span>
          </CardTitle>
        </CardHeader>
        <CardContent>
          <form onSubmit={(e) => void handleSubmit(e)} className="space-y-5">
            <div className="grid grid-cols-1 gap-4 md:grid-cols-2">
              <div className="space-y-2">
                <Label htmlFor="conn-name">Connection Name</Label>
                <Input
                  id="conn-name"
                  placeholder="SAP IS-U Production"
                  value={name}
                  onChange={(e) => setName(e.target.value)}
                  required
                />
              </div>
              <div className="space-y-2">
                <Label htmlFor="conn-slug">Slug (unique identifier)</Label>
                <Input
                  id="conn-slug"
                  placeholder="sap-isu-prod"
                  value={slug}
                  onChange={(e) => setSlug(e.target.value)}
                  className="font-mono"
                  required
                />
              </div>
            </div>

            <div className="grid grid-cols-1 gap-4 md:grid-cols-3">
              <div className="space-y-2">
                <Label htmlFor="conn-category">Category</Label>
                <Select
                  value={category}
                  onValueChange={(v) => setCategory(v as ConnectionCategoryValue)}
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
              </div>

              <div className="space-y-2">
                <Label htmlFor="conn-vendor">Vendor Key</Label>
                <Input
                  id="conn-vendor"
                  value={vendor}
                  onChange={(e) => setVendor(e.target.value)}
                  className="font-mono"
                  required
                />
              </div>

              <div className="space-y-2">
                <Label htmlFor="conn-protocol">Protocol</Label>
                <Select
                  value={protocol}
                  onValueChange={(v) => setProtocol(v as ConnectionProtocolValue)}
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
              </div>
            </div>

            <div className="space-y-2">
              <Label htmlFor="conn-url">Endpoint URL</Label>
              <Input
                id="conn-url"
                type="url"
                placeholder="https://sap-isu.utility.internal/api"
                value={endpointUrl}
                onChange={(e) => setEndpointUrl(e.target.value)}
                className="font-mono"
                required
              />
            </div>

            <div className="rounded-lg border border-border bg-muted/30 p-4 space-y-4">
              <div className="flex items-center gap-2 text-xs font-medium text-foreground">
                <Lock aria-hidden="true" className="h-3.5 w-3.5 text-primary" />
                <span>Authentication & NERC CIP Secret References (Zero Plaintext Secrets)</span>
              </div>
              <div className="grid grid-cols-1 gap-4 md:grid-cols-3">
                <div className="space-y-2">
                  <Label htmlFor="conn-auth-type">Auth Type</Label>
                  <Select
                    value={authType}
                    onValueChange={(v) => setAuthType(v as ConnectionAuthTypeValue)}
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
                </div>

                <div className="space-y-2">
                  <Label htmlFor="conn-secret-ref">
                    Secret Reference Key {requiresSecretRef ? '*' : '(optional)'}
                  </Label>
                  <Input
                    id="conn-secret-ref"
                    placeholder="sap_isu_oauth"
                    value={secretRef}
                    onChange={(e) => setSecretRef(e.target.value)}
                    className="font-mono"
                    required={requiresSecretRef}
                  />
                </div>

                <div className="space-y-2">
                  <Label htmlFor="conn-mtls-path">
                    mTLS Certificate Path {requiresMtlsCert ? '*' : '(optional)'}
                  </Label>
                  <Input
                    id="conn-mtls-path"
                    placeholder="client.crt"
                    value={mtlsCertPath}
                    onChange={(e) => setMtlsCertPath(e.target.value)}
                    className="font-mono"
                    required={requiresMtlsCert}
                  />
                </div>
              </div>
            </div>

            {validationError ? (
              <p role="alert" className="text-xs font-medium text-destructive">
                {validationError}
              </p>
            ) : null}

            <div className="flex items-center justify-end gap-2">
              <Button
                type="button"
                variant="outline"
                onClick={() => onNavigate({ to: '/connections' })}
              >
                Cancel
              </Button>
              <Button type="submit" disabled={!canOperate || createMutation.isPending}>
                {createMutation.isPending ? 'Creating...' : 'Save & Continue'}
              </Button>
            </div>
          </form>
        </CardContent>
      </Card>
    </div>
  );
}
