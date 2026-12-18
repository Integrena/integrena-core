import { FormGrid, FormRow, FormSection, Input, Label, Switch } from '@integrena/ui';
import React, { useId } from 'react';
import { NotificationChannel } from '../../../domain';
import { type AlertRuleDraft, SECRET_URL_CHANNELS } from './alert-rule-validation';

export interface AlertRuleTransportSectionProps {
  readonly draft: AlertRuleDraft;
  readonly onChange: (patch: Partial<AlertRuleDraft>) => void;
}

export function AlertRuleTransportSection({
  draft,
  onChange,
}: AlertRuleTransportSectionProps): React.JSX.Element | null {
  const smtpUseTlsId = useId();

  const needsTransport =
    draft.channel === NotificationChannel.WEBHOOK ||
    draft.channel === NotificationChannel.EMAIL ||
    SECRET_URL_CHANNELS.includes(draft.channel);

  if (!needsTransport) return null;

  return (
    <FormSection title="Transport & Secret Reference">
      <FormGrid>
        {draft.channel === NotificationChannel.WEBHOOK ? (
          <FormRow label="Webhook HTTPS Endpoint URL" htmlFor="rule-endpoint-url" required span={2}>
            <Input
              id="rule-endpoint-url"
              value={draft.endpointUrl}
              onChange={(e) => onChange({ endpointUrl: e.target.value })}
              placeholder="https://hooks.utility.example/alerts"
              className="font-mono"
            />
          </FormRow>
        ) : null}

        {draft.channel === NotificationChannel.EMAIL ? (
          <>
            <FormRow label="SMTP Host" htmlFor="smtp-host" required>
              <Input
                id="smtp-host"
                value={draft.smtpHost}
                onChange={(e) => onChange({ smtpHost: e.target.value })}
                placeholder="smtp.example.internal"
                className="font-mono"
              />
            </FormRow>
            <FormRow label="SMTP Port" htmlFor="smtp-port" required>
              <Input
                id="smtp-port"
                type="number"
                min={1}
                max={65535}
                value={draft.smtpPort}
                onChange={(e) => onChange({ smtpPort: e.target.value })}
              />
            </FormRow>
            <FormRow
              label="Recipient Email Addresses (comma-separated)"
              htmlFor="smtp-to"
              required
              span={2}
            >
              <Input
                id="smtp-to"
                value={draft.smtpToAddresses}
                onChange={(e) => onChange({ smtpToAddresses: e.target.value })}
                placeholder="oncall@utility.example, ops@utility.example"
              />
            </FormRow>
            <FormRow label="From Address" htmlFor="smtp-from">
              <Input
                id="smtp-from"
                value={draft.smtpFromAddress}
                onChange={(e) => onChange({ smtpFromAddress: e.target.value })}
              />
            </FormRow>
            <FormRow label="SMTP Username (Optional)" htmlFor="smtp-username">
              <Input
                id="smtp-username"
                value={draft.smtpUsername}
                onChange={(e) => onChange({ smtpUsername: e.target.value })}
              />
            </FormRow>
            <div className="flex items-center gap-2 py-2 xl:col-span-2">
              <Switch
                id={smtpUseTlsId}
                checked={draft.smtpUseTls}
                onCheckedChange={(checked) => onChange({ smtpUseTls: checked })}
              />
              <Label htmlFor={smtpUseTlsId} className="cursor-pointer text-xs font-normal">
                Enforce STARTTLS encryption
              </Label>
            </div>
          </>
        ) : null}

        <FormRow
          label={
            draft.channel === NotificationChannel.EMAIL
              ? 'Secret Reference (Optional SMTP Password)'
              : 'Secret Reference (secret_store key)'
          }
          htmlFor="rule-secret-ref"
          required={draft.channel !== NotificationChannel.EMAIL}
          span={2}
        >
          <Input
            id="rule-secret-ref"
            value={draft.secretRef}
            onChange={(e) => onChange({ secretRef: e.target.value })}
            placeholder="e.g. pagerduty_outage_routing_key"
            className="font-mono"
          />
        </FormRow>
      </FormGrid>
    </FormSection>
  );
}
