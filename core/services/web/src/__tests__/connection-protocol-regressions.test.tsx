import { screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import {
  authTypeRequiresSecretRef,
  ConnectionAuthType,
  ConnectionCategory,
  ConnectionProtocol,
  getProtocolEndpointMeta,
} from '../domain';
import { ConnectionDetailPage, CreateConnectionPage } from '../presentation/pages';
import { InMemoryOpsCockpitRepository, renderWithCockpit } from '../testing';

describe('Connection Protocol & Auth Regressions', () => {
  it('requires secret_ref for all seven secret-backed ConnectionAuthType values', () => {
    const expectedSecretAuthTypes = [
      ConnectionAuthType.BASIC,
      ConnectionAuthType.BEARER_TOKEN,
      ConnectionAuthType.OAUTH2_CC,
      ConnectionAuthType.API_KEY,
      ConnectionAuthType.HMAC,
      ConnectionAuthType.SASL_PLAINTEXT,
      ConnectionAuthType.SASL_SSL,
    ];
    for (const authType of expectedSecretAuthTypes) {
      expect(authTypeRequiresSecretRef(authType)).toBe(true);
    }
    expect(authTypeRequiresSecretRef(ConnectionAuthType.NONE)).toBe(false);
    expect(authTypeRequiresSecretRef(ConnectionAuthType.MTLS)).toBe(false);
  });

  it('exposes text endpoint inputs and disabled discovery for Kafka and SFTP protocols', () => {
    expect(getProtocolEndpointMeta(ConnectionProtocol.KAFKA)).toEqual(
      expect.objectContaining({ inputType: 'text', supportsDiscovery: false }),
    );
    expect(getProtocolEndpointMeta(ConnectionProtocol.SFTP)).toEqual(
      expect.objectContaining({ inputType: 'text', supportsDiscovery: false }),
    );
    expect(getProtocolEndpointMeta(ConnectionProtocol.WEBHOOK)).toEqual(
      expect.objectContaining({ inputType: 'url', supportsDiscovery: false }),
    );
    expect(getProtocolEndpointMeta(ConnectionProtocol.REST)).toEqual(
      expect.objectContaining({ inputType: 'url', supportsDiscovery: true }),
    );
  });

  it('allows creating a Kafka connection with schemeless bootstrap servers and SASL_SSL secret_ref', async () => {
    const repo = new InMemoryOpsCockpitRepository();
    const onNavigate = vi.fn();
    renderWithCockpit(<CreateConnectionPage initialVendor="kafka" onNavigate={onNavigate} />, {
      repository: repo,
    });

    await waitFor(() => {
      expect(screen.getByLabelText('Bootstrap Servers')).toHaveValue('redpanda:9092');
    });
    expect(screen.getByLabelText('Bootstrap Servers')).toHaveAttribute('type', 'text');

    const user = userEvent.setup();
    await user.clear(screen.getByLabelText('Bootstrap Servers'));
    await user.type(screen.getByLabelText('Bootstrap Servers'), 'broker-1:9092,broker-2:9092');
    await user.type(screen.getByLabelText('Secret Reference Key'), 'kafka_prod_sasl');
    await user.click(screen.getByRole('button', { name: 'Save & Continue' }));

    await waitFor(() => {
      expect(onNavigate).toHaveBeenCalledWith(
        expect.objectContaining({ to: '/connections/$connectionId' }),
      );
    });
  });

  it('allows creating an SFTP connection with BASIC secret_ref and text endpoint input', async () => {
    const repo = new InMemoryOpsCockpitRepository();
    const onNavigate = vi.fn();
    renderWithCockpit(<CreateConnectionPage initialVendor="sftp" onNavigate={onNavigate} />, {
      repository: repo,
    });

    await waitFor(() => {
      expect(screen.getByLabelText('SFTP Endpoint')).toHaveValue(
        'sftp://files.utility.internal:22/drops',
      );
    });
    expect(screen.getByLabelText('SFTP Endpoint')).toHaveAttribute('type', 'text');

    const user = userEvent.setup();
    await user.type(screen.getByLabelText('Secret Reference Key'), 'sftp_cis_creds');
    await user.click(screen.getByRole('button', { name: 'Save & Continue' }));

    await waitFor(() => {
      expect(onNavigate).toHaveBeenCalledWith(
        expect.objectContaining({ to: '/connections/$connectionId' }),
      );
    });
  });

  it('hides Discover Entities on Kafka connections and preserves dirty edits across refetches', async () => {
    const repo = new InMemoryOpsCockpitRepository();
    const created = await repo.createConnection({
      slug: 'kafka-hes-bus',
      name: 'HES Kafka Bus',
      category: ConnectionCategory.MESSAGING,
      vendor: 'kafka',
      protocol: ConnectionProtocol.KAFKA,
      endpointUrl: 'redpanda:9092',
      authType: ConnectionAuthType.SASL_SSL,
      secretRef: 'kafka_hes_sasl',
      mtlsCertPath: null,
    });
    expect(created.ok).toBe(true);
    if (!created.ok) return;

    const onNavigate = vi.fn();
    renderWithCockpit(
      <ConnectionDetailPage connectionId={created.value.id} onNavigate={onNavigate} />,
      { repository: repo },
    );

    expect(await screen.findByText('HES Kafka Bus')).toBeInTheDocument();
    expect(screen.getByLabelText('Bootstrap Servers')).toHaveAttribute('type', 'text');

    const user = userEvent.setup();
    const nameInput = screen.getByLabelText('Connection Name');
    await user.clear(nameInput);
    await user.type(nameInput, 'Unsaved Kafka Rename');

    expect(screen.queryByTitle('HEALTHY')).not.toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: 'Test Connection' }));
    await screen.findByTitle('HEALTHY');
    expect(nameInput).toHaveValue('Unsaved Kafka Rename');

    await user.click(screen.getByRole('tab', { name: /Entities/ }));
    expect(screen.queryByRole('button', { name: 'Discover Entities' })).not.toBeInTheDocument();
    expect(
      screen.getByText('KAFKA connections do not use pull entity discovery'),
    ).toBeInTheDocument();
  });
});
