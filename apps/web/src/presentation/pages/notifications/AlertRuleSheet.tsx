import {
  Button,
  FormGrid,
  FormRow,
  FormSection,
  Input,
  Label,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
  Switch,
} from '@integrena/ui';
import React, { useEffect, useId, useState } from 'react';
import { useUpsertNotificationRoute } from '../../../application';
import {
  NotificationChannel,
  type NotificationChannelValue,
  type NotificationRouteItem,
  NotificationSeverity,
  type NotificationSeverityValue,
} from '../../../domain';
import { ApiProblemBanner } from '../../shared';

const SECRET_URL_CHANNELS: readonly NotificationChannelValue[] = [
  NotificationChannel.SLACK,
  NotificationChannel.TEAMS,
  NotificationChannel.PAGERDUTY,
];

const SEVERITY_VALUES: readonly NotificationSeverityValue[] = [
  NotificationSeverity.INFO,
  NotificationSeverity.WARNING,
  NotificationSeverity.HIGH,
  NotificationSeverity.CRITICAL,
];

const CHANNEL_VALUES: readonly NotificationChannelValue[] = [
  NotificationChannel.IN_APP,
  NotificationChannel.LOCAL_SINK,
  NotificationChannel.EMAIL,
  NotificationChannel.WEBHOOK,
  NotificationChannel.SLACK,
  NotificationChannel.TEAMS,
  NotificationChannel.PAGERDUTY,
];

function parseSeverity(value: string): NotificationSeverityValue | undefined {
  return SEVERITY_VALUES.find((v) => v === value);
}

function parseChannel(value: string): NotificationChannelValue | undefined {
  return CHANNEL_VALUES.find((v) => v === value);
}

function parseStrictNonNegativeInt(raw: string): number {
  const trimmed = raw.trim();
  if (!/^\d+$/.test(trimmed)) return Number.NaN;
  return Number(trimmed);
}

export interface AlertRuleSheetProps {
  readonly open: boolean;
  readonly editingRoute: NotificationRouteItem | null;
  readonly onOpenChange: (open: boolean) => void;
}

export function AlertRuleSheet({
  open,
  editingRoute,
  onOpenChange,
}: AlertRuleSheetProps): React.JSX.Element {
  const upsertRoute = useUpsertNotificationRoute();

  const ruleChannelSelectId = useId();
  const ruleSeveritySelectId = useId();
  const ruleNonSuppressibleId = useId();
  const ruleEnabledId = useId();
  const smtpUseTlsId = useId();

  const [ruleName, setRuleName] = useState('');
  const [ruleEventType, setRuleEventType] = useState('energy.outage.escalated');
  const [ruleChannel, setRuleChannel] = useState<NotificationChannelValue>(
    NotificationChannel.IN_APP,
  );
  const [ruleSeverity, setRuleSeverity] = useState<NotificationSeverityValue>(
    NotificationSeverity.HIGH,
  );
  const [ruleAudiences, setRuleAudiences] = useState('*');
  const [ruleEndpointUrl, setRuleEndpointUrl] = useState('');
  const [ruleSecretRef, setRuleSecretRef] = useState('');
  const [ruleCooldown, setRuleCooldown] = useState('900');
  const [ruleNonSuppressible, setRuleNonSuppressible] = useState(false);
  const [ruleEnabled, setRuleEnabled] = useState(true);
  const [smtpHost, setSmtpHost] = useState('');
  const [smtpPort, setSmtpPort] = useState('587');
  const [smtpFromAddress, setSmtpFromAddress] = useState('alerts@localhost');
  const [smtpToAddresses, setSmtpToAddresses] = useState('');
  const [smtpUsername, setSmtpUsername] = useState('');
  const [smtpUseTls, setSmtpUseTls] = useState(true);
  const [validationError, setValidationError] = useState<string | null>(null);

  const { reset: resetUpsertRoute } = upsertRoute;

  useEffect(() => {
    if (!open) {
      return;
    }
    resetUpsertRoute();
    setValidationError(null);
    if (editingRoute) {
      const cfg = editingRoute.channelConfig;
      setRuleName(editingRoute.name);
      setRuleEventType(editingRoute.eventType);
      setRuleChannel(editingRoute.channel);
      setRuleSeverity(editingRoute.minSeverity);
      setRuleAudiences(editingRoute.targetAudiences.join(', '));
      setRuleEndpointUrl(editingRoute.endpointUrl ?? '');
      setRuleSecretRef(editingRoute.secretRef ?? '');
      setRuleCooldown(String(editingRoute.cooldownSeconds));
      setRuleNonSuppressible(editingRoute.nonSuppressible);
      setRuleEnabled(editingRoute.enabled);
      setSmtpHost(typeof cfg.smtp_host === 'string' ? cfg.smtp_host : '');
      setSmtpPort(typeof cfg.smtp_port === 'number' ? String(cfg.smtp_port) : '587');
      setSmtpFromAddress(
        typeof cfg.from_address === 'string' ? cfg.from_address : 'alerts@localhost',
      );
      setSmtpToAddresses(
        Array.isArray(cfg.to_addresses)
          ? cfg.to_addresses.filter((v): v is string => typeof v === 'string').join(', ')
          : '',
      );
      setSmtpUsername(typeof cfg.smtp_username === 'string' ? cfg.smtp_username : '');
      setSmtpUseTls(typeof cfg.use_tls === 'boolean' ? cfg.use_tls : true);
    } else {
      setRuleName('');
      setRuleEventType('energy.outage.escalated');
      setRuleChannel(NotificationChannel.IN_APP);
      setRuleSeverity(NotificationSeverity.HIGH);
      setRuleAudiences('*');
      setRuleEndpointUrl('');
      setRuleSecretRef('');
      setRuleCooldown('900');
      setRuleNonSuppressible(false);
      setRuleEnabled(true);
      setSmtpHost('');
      setSmtpPort('587');
      setSmtpFromAddress('alerts@localhost');
      setSmtpToAddresses('');
      setSmtpUsername('');
      setSmtpUseTls(true);
    }
  }, [editingRoute, open, resetUpsertRoute]);

  const handleSave = async () => {
    const trimmedName = ruleName.trim();
    const trimmedEvent = ruleEventType.trim();
    if (!trimmedName || !trimmedEvent) {
      setValidationError('Rule Name and Event Type are required.');
      return;
    }

    const parsedCooldown = parseStrictNonNegativeInt(ruleCooldown);
    if (Number.isNaN(parsedCooldown) || parsedCooldown < 0 || parsedCooldown > 86_400) {
      setValidationError('Cooldown must be a whole number between 0 and 86400 seconds.');
      return;
    }

    const isSecretUrlChannel = SECRET_URL_CHANNELS.includes(ruleChannel);
    const channelSupportsSecret =
      isSecretUrlChannel ||
      ruleChannel === NotificationChannel.WEBHOOK ||
      ruleChannel === NotificationChannel.EMAIL;
    const trimmedSecretRef = channelSupportsSecret ? ruleSecretRef.trim() : '';
    const trimmedEndpoint = ruleEndpointUrl.trim();
    let channelConfig: Record<string, unknown> =
      editingRoute && editingRoute.channel === ruleChannel
        ? { ...editingRoute.channelConfig }
        : {};

    if (isSecretUrlChannel && !trimmedSecretRef) {
      setValidationError(
        `${ruleChannel} requires a mounted secret_store key in Secret Reference.`,
      );
      return;
    }

    if (ruleChannel === NotificationChannel.WEBHOOK) {
      if (!trimmedEndpoint || !trimmedSecretRef) {
        setValidationError(
          'WEBHOOK rules require both a target HTTPS Endpoint URL and an HMAC Secret Reference.',
        );
        return;
      }
      try {
        const parsedUrl = new URL(trimmedEndpoint);
        if (parsedUrl.protocol !== 'https:') {
          setValidationError('WEBHOOK Endpoint URL must use the https:// scheme.');
          return;
        }
      } catch {
        setValidationError('Enter a valid https:// Webhook Endpoint URL.');
        return;
      }
    }

    if (ruleChannel === NotificationChannel.EMAIL) {
      const cleanedHost = smtpHost.trim();
      const parsedPort = parseStrictNonNegativeInt(smtpPort);
      const recipients = smtpToAddresses
        .split(',')
        .map((addr) => addr.trim())
        .filter((addr) => addr.length > 0);
      if (!cleanedHost) {
        setValidationError('EMAIL rules require an SMTP Host (e.g., smtp.example.internal).');
        return;
      }
      if (Number.isNaN(parsedPort) || parsedPort < 1 || parsedPort > 65535) {
        setValidationError('SMTP Port must be a whole number between 1 and 65535.');
        return;
      }
      if (recipients.length === 0) {
        setValidationError('EMAIL rules require at least one recipient email address.');
        return;
      }
      channelConfig = {
        smtp_host: cleanedHost,
        smtp_port: parsedPort,
        from_address: smtpFromAddress.trim() || 'alerts@localhost',
        to_addresses: recipients,
        use_tls: smtpUseTls,
        ...(smtpUsername.trim() ? { smtp_username: smtpUsername.trim() } : {}),
      };
    }

    setValidationError(null);
    const audiences = ruleAudiences
      .split(',')
      .map((item) => item.trim())
      .filter((item) => item.length > 0);

    try {
      const res = await upsertRoute.mutateAsync({
        routeId: editingRoute?.id,
        name: trimmedName,
        eventType: trimmedEvent,
        channel: ruleChannel,
        minSeverity: ruleSeverity,
        targetAudiences: audiences.length > 0 ? audiences : ['*'],
        endpointUrl:
          ruleChannel === NotificationChannel.WEBHOOK ? trimmedEndpoint || null : null,
        secretRef: trimmedSecretRef || null,
        channelConfig,
        cooldownSeconds: parsedCooldown,
        nonSuppressible: ruleNonSuppressible,
        enabled: ruleEnabled,
      });
      if (res.ok) {
        onOpenChange(false);
      }
    } catch (error) {
      setValidationError(error instanceof Error ? error.message : 'Unable to save alert rule.');
    }
  };

  const ruleProblem = upsertRoute.data && !upsertRoute.data.ok ? upsertRoute.data.error : null;

  return (
    <Sheet
      open={open}
      onOpenChange={(next) => {
        if (!next && upsertRoute.isPending) return;
        onOpenChange(next);
      }}
    >
      <SheetContent side="right" className="flex w-full flex-col p-0 sm:max-w-2xl">
        <SheetHeader className="border-b border-border px-6 py-4">
          <SheetTitle>{editingRoute ? 'Edit Alert Rule' : 'Add Alert Rule'}</SheetTitle>
          <SheetDescription>
            Route operational events to Cockpit Inbox, Local Dev Sink, Email (SMTP), Signed
            Webhooks, Slack, Teams, or PagerDuty.
          </SheetDescription>
        </SheetHeader>

        <div className="scrollbar-thin flex-1 space-y-5 overflow-y-auto px-6 py-5">
          <ApiProblemBanner problem={ruleProblem} titlePrefix="Unable to Save Alert Rule" />
          {validationError ? (
            <div
              role="alert"
              className="rounded-md border border-status-critical-border bg-status-critical-bg px-3 py-2 text-xs font-medium text-status-critical-fg"
            >
              {validationError}
            </div>
          ) : null}

          <FormSection title="Matching & Delivery Channel">
            <FormGrid>
              <FormRow label="Rule Name" htmlFor="rule-name" required>
                <Input
                  id="rule-name"
                  value={ruleName}
                  onChange={(e) => setRuleName(e.target.value)}
                  placeholder="e.g. Feeder Outage PagerDuty Escalation"
                />
              </FormRow>
              <FormRow label="Event Type" htmlFor="rule-event-type" required>
                <Input
                  id="rule-event-type"
                  value={ruleEventType}
                  onChange={(e) => setRuleEventType(e.target.value)}
                  placeholder="energy.outage.escalated"
                  className="font-mono"
                />
              </FormRow>
              <FormRow label="Channel" htmlFor={ruleChannelSelectId} required>
                <Select
                  value={ruleChannel}
                  onValueChange={(v) => {
                    const parsed = parseChannel(v);
                    if (parsed) {
                      setRuleChannel(parsed);
                      if (
                        parsed === NotificationChannel.IN_APP ||
                        parsed === NotificationChannel.LOCAL_SINK
                      ) {
                        setRuleSecretRef('');
                      }
                    }
                  }}
                >
                  <SelectTrigger id={ruleChannelSelectId} aria-label="Alert rule channel">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value={NotificationChannel.IN_APP}>IN_APP (Inbox)</SelectItem>
                    <SelectItem value={NotificationChannel.LOCAL_SINK}>
                      LOCAL_SINK (Dev Log)
                    </SelectItem>
                    <SelectItem value={NotificationChannel.EMAIL}>EMAIL (SMTP)</SelectItem>
                    <SelectItem value={NotificationChannel.WEBHOOK}>
                      WEBHOOK (HMAC Signed)
                    </SelectItem>
                    <SelectItem value={NotificationChannel.SLACK}>SLACK (secret_ref)</SelectItem>
                    <SelectItem value={NotificationChannel.TEAMS}>TEAMS (secret_ref)</SelectItem>
                    <SelectItem value={NotificationChannel.PAGERDUTY}>
                      PAGERDUTY (secret_ref)
                    </SelectItem>
                  </SelectContent>
                </Select>
              </FormRow>
              <FormRow label="Min Severity" htmlFor={ruleSeveritySelectId} required>
                <Select
                  value={ruleSeverity}
                  onValueChange={(v) => {
                    const parsed = parseSeverity(v);
                    if (parsed) setRuleSeverity(parsed);
                  }}
                >
                  <SelectTrigger id={ruleSeveritySelectId} aria-label="Alert rule minimum severity">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value={NotificationSeverity.INFO}>INFO</SelectItem>
                    <SelectItem value={NotificationSeverity.WARNING}>WARNING</SelectItem>
                    <SelectItem value={NotificationSeverity.HIGH}>HIGH</SelectItem>
                    <SelectItem value={NotificationSeverity.CRITICAL}>CRITICAL</SelectItem>
                  </SelectContent>
                </Select>
              </FormRow>
              <FormRow label="Target Audiences (comma-separated)" htmlFor="rule-audiences">
                <Input
                  id="rule-audiences"
                  value={ruleAudiences}
                  onChange={(e) => setRuleAudiences(e.target.value)}
                  placeholder="*, role_ops_operator"
                />
              </FormRow>
              <FormRow label="Burst Cooldown (seconds)" htmlFor="rule-cooldown">
                <Input
                  id="rule-cooldown"
                  type="number"
                  min={0}
                  max={86400}
                  value={ruleCooldown}
                  onChange={(e) => setRuleCooldown(e.target.value)}
                />
              </FormRow>
            </FormGrid>
          </FormSection>

          {ruleChannel === NotificationChannel.WEBHOOK ||
          ruleChannel === NotificationChannel.EMAIL ||
          SECRET_URL_CHANNELS.includes(ruleChannel) ? (
            <FormSection title="Transport & Secret Reference">
              <FormGrid>
                {ruleChannel === NotificationChannel.WEBHOOK ? (
                  <FormRow label="Webhook HTTPS Endpoint URL" htmlFor="rule-endpoint-url" required span={2}>
                    <Input
                      id="rule-endpoint-url"
                      value={ruleEndpointUrl}
                      onChange={(e) => setRuleEndpointUrl(e.target.value)}
                      placeholder="https://hooks.utility.example/alerts"
                      className="font-mono"
                    />
                  </FormRow>
                ) : null}

                {ruleChannel === NotificationChannel.EMAIL ? (
                  <>
                    <FormRow label="SMTP Host" htmlFor="smtp-host" required>
                      <Input
                        id="smtp-host"
                        value={smtpHost}
                        onChange={(e) => setSmtpHost(e.target.value)}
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
                        value={smtpPort}
                        onChange={(e) => setSmtpPort(e.target.value)}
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
                        value={smtpToAddresses}
                        onChange={(e) => setSmtpToAddresses(e.target.value)}
                        placeholder="oncall@utility.example, ops@utility.example"
                      />
                    </FormRow>
                    <FormRow label="From Address" htmlFor="smtp-from">
                      <Input
                        id="smtp-from"
                        value={smtpFromAddress}
                        onChange={(e) => setSmtpFromAddress(e.target.value)}
                      />
                    </FormRow>
                    <FormRow label="SMTP Username (Optional)" htmlFor="smtp-username">
                      <Input
                        id="smtp-username"
                        value={smtpUsername}
                        onChange={(e) => setSmtpUsername(e.target.value)}
                      />
                    </FormRow>
                    <div className="flex items-center gap-2 py-2 xl:col-span-2">
                      <Switch
                        id={smtpUseTlsId}
                        checked={smtpUseTls}
                        onCheckedChange={setSmtpUseTls}
                      />
                      <Label htmlFor={smtpUseTlsId} className="cursor-pointer text-xs font-normal">
                        Enforce STARTTLS encryption
                      </Label>
                    </div>
                  </>
                ) : null}

                <FormRow
                  label={
                    ruleChannel === NotificationChannel.EMAIL
                      ? 'Secret Reference (Optional SMTP Password)'
                      : 'Secret Reference (secret_store key)'
                  }
                  htmlFor="rule-secret-ref"
                  required={ruleChannel !== NotificationChannel.EMAIL}
                  span={2}
                >
                  <Input
                    id="rule-secret-ref"
                    value={ruleSecretRef}
                    onChange={(e) => setRuleSecretRef(e.target.value)}
                    placeholder="e.g. pagerduty_outage_routing_key"
                    className="font-mono"
                  />
                </FormRow>
              </FormGrid>
            </FormSection>
          ) : null}

          <FormSection title="Policy Controls">
            <div className="flex flex-wrap items-center gap-6">
              <div className="flex items-center gap-2">
                <Switch
                  id={ruleEnabledId}
                  checked={ruleEnabled}
                  onCheckedChange={setRuleEnabled}
                />
                <Label htmlFor={ruleEnabledId} className="cursor-pointer text-xs font-normal">
                  Rule enabled
                </Label>
              </div>
              <div className="flex items-center gap-2">
                <Switch
                  id={ruleNonSuppressibleId}
                  checked={ruleNonSuppressible}
                  onCheckedChange={setRuleNonSuppressible}
                />
                <Label
                  htmlFor={ruleNonSuppressibleId}
                  className="cursor-pointer text-xs font-normal"
                >
                  Non-Suppressible (safety-critical — operators cannot mute)
                </Label>
              </div>
            </div>
          </FormSection>
        </div>

        <SheetFooter className="border-t border-border bg-muted/20 px-6 py-3">
          <Button
            type="button"
            variant="outline"
            disabled={upsertRoute.isPending}
            onClick={() => onOpenChange(false)}
          >
            Cancel
          </Button>
          <Button type="button" disabled={upsertRoute.isPending} onClick={() => void handleSave()}>
            {upsertRoute.isPending
              ? 'Saving…'
              : editingRoute
                ? 'Save Rule Changes'
                : 'Create Alert Rule'}
          </Button>
        </SheetFooter>
      </SheetContent>
    </Sheet>
  );
}
