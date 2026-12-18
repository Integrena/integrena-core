import {
  Button,
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
  Input,
  Label,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@integrena/ui';
import React, { useEffect, useId, useState } from 'react';
import {
  type CreateWebhookEndpointCommand,
  WebhookVerificationStrategy,
  type WebhookVerificationStrategyValue,
} from '../../../domain';

export interface CreateWebhookEndpointDialogProps {
  readonly open: boolean;
  readonly onOpenChange: (open: boolean) => void;
  readonly connectionId: string;
  readonly defaultSlug: string;
  readonly defaultName: string;
  readonly isPending: boolean;
  readonly onSubmit: (command: CreateWebhookEndpointCommand) => Promise<boolean>;
}

export function CreateWebhookEndpointDialog({
  open,
  onOpenChange,
  connectionId,
  defaultSlug,
  defaultName,
  isPending,
  onSubmit,
}: CreateWebhookEndpointDialogProps): React.JSX.Element {
  const idPrefix = useId();
  const slugId = `${idPrefix}-slug`;
  const nameId = `${idPrefix}-name`;
  const strategyId = `${idPrefix}-strategy`;
  const mtlsId = `${idPrefix}-mtls`;
  const secretId = `${idPrefix}-secret`;

  const [slug, setSlug] = useState(defaultSlug);
  const [name, setName] = useState(defaultName);
  const [strategy, setStrategy] = useState<WebhookVerificationStrategyValue>(
    WebhookVerificationStrategy.HMAC_SHA256,
  );
  const [secretRef, setSecretRef] = useState('');
  const [mtlsSubject, setMtlsSubject] = useState('');
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    if (!open) {
      setSlug(defaultSlug);
      setName(defaultName);
      setStrategy(WebhookVerificationStrategy.HMAC_SHA256);
      setSecretRef('');
      setMtlsSubject('');
      setError(null);
    }
  }, [defaultName, defaultSlug, open]);

  const isMtls = strategy === WebhookVerificationStrategy.MUTUAL_TLS;

  const handleOpenChange = (next: boolean): void => {
    if (!next && isPending) return;
    onOpenChange(next);
  };

  const handleSubmit = async (e: React.FormEvent): Promise<void> => {
    e.preventDefault();
    setError(null);
    if (!slug.trim() || !name.trim()) {
      setError('Endpoint slug and display name are required.');
      return;
    }
    if (isMtls && !mtlsSubject.trim()) {
      setError('Allowed mTLS client subject DN is required for Mutual TLS verification.');
      return;
    }
    if (!isMtls && !secretRef.trim()) {
      setError('Primary Secret Ref is required for secret-based verification.');
      return;
    }
    const ok = await onSubmit({
      endpointSlug: slug.trim().toLowerCase(),
      name: name.trim(),
      verificationStrategy: strategy,
      primarySecretRef: isMtls ? null : secretRef.trim(),
      allowedMtlsSubject: isMtls ? mtlsSubject.trim() : null,
      boundConnectionId: connectionId,
    });
    if (ok) onOpenChange(false);
  };

  return (
    <Dialog open={open} onOpenChange={handleOpenChange}>
      <DialogContent className="sm:max-w-md">
        <DialogHeader>
          <DialogTitle>Create Inbound Webhook Endpoint</DialogTitle>
          <DialogDescription>
            Expose a clean ingress URL (/api/v1/ingress/{slug || 'slug'}) for DATA sync and COMMAND
            events from this system.
          </DialogDescription>
        </DialogHeader>
        <form onSubmit={(e) => void handleSubmit(e)} className="space-y-4">
          <div className="space-y-1.5">
            <Label htmlFor={slugId}>Endpoint Slug</Label>
            <Input
              id={slugId}
              value={slug}
              placeholder="oracle-mdm"
              onChange={(e) => setSlug(e.target.value)}
            />
          </div>
          <div className="space-y-1.5">
            <Label htmlFor={nameId}>Display Name</Label>
            <Input
              id={nameId}
              value={name}
              placeholder="Oracle MDM Inbound Gateway"
              onChange={(e) => setName(e.target.value)}
            />
          </div>
          <div className="space-y-1.5">
            <Label htmlFor={strategyId}>Verification Strategy</Label>
            <Select
              value={strategy}
              onValueChange={(v) => setStrategy(v as WebhookVerificationStrategyValue)}
            >
              <SelectTrigger id={strategyId}>
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value={WebhookVerificationStrategy.HMAC_SHA256}>HMAC-SHA256</SelectItem>
                <SelectItem value={WebhookVerificationStrategy.BEARER_TOKEN}>
                  Bearer Token
                </SelectItem>
                <SelectItem value={WebhookVerificationStrategy.SHARED_HEADER_SECRET}>
                  Shared Header Secret
                </SelectItem>
                <SelectItem value={WebhookVerificationStrategy.MUTUAL_TLS}>Mutual TLS</SelectItem>
              </SelectContent>
            </Select>
          </div>
          {isMtls ? (
            <div className="space-y-1.5">
              <Label htmlFor={mtlsId}>Allowed mTLS Client Subject</Label>
              <Input
                id={mtlsId}
                value={mtlsSubject}
                placeholder="CN=mdm.utility.internal"
                onChange={(e) => setMtlsSubject(e.target.value)}
              />
            </div>
          ) : (
            <div className="space-y-1.5">
              <Label htmlFor={secretId}>Primary Secret Ref</Label>
              <Input
                id={secretId}
                value={secretRef}
                placeholder="secret/oracle-mdm-hmac"
                onChange={(e) => setSecretRef(e.target.value)}
              />
            </div>
          )}
          {error ? (
            <p role="alert" className="text-xs font-medium text-destructive">
              {error}
            </p>
          ) : null}
          <DialogFooter>
            <Button
              type="button"
              variant="outline"
              disabled={isPending}
              onClick={() => handleOpenChange(false)}
            >
              Cancel
            </Button>
            <Button type="submit" disabled={isPending}>
              {isPending ? 'Creating...' : 'Create Endpoint'}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}
