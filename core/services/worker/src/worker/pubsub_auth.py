"""Kafka security configuration and distributed OAuth2 token provider for worker Pub/Sub."""

from __future__ import annotations

import os
import time
from collections.abc import Mapping

from config import RuntimeEnvironment, RuntimeSettings
from http_client import DistributedOAuth2Config, OAuth2TokenManagerPort
from pubsub import (
    KafkaSaslMechanism,
    KafkaSecurityConfig,
    KafkaSecurityProtocol,
    OAuthBearerToken,
    OAuthTokenProviderPort,
)


def build_kafka_security_config(
    settings: RuntimeSettings,
    *,
    environ: Mapping[str, str] | None = None,
) -> KafkaSecurityConfig:
    """Build validated Kafka TLS/mTLS + SASL config from environment variables."""
    env_map = os.environ if environ is None else environ
    default_proto = (
        KafkaSecurityProtocol.PLAINTEXT.value
        if settings.env is RuntimeEnvironment.LOCAL
        else KafkaSecurityProtocol.SSL.value
    )
    raw_proto = env_map.get("INTEGRENA_KAFKA_SECURITY_PROTOCOL", default_proto).strip().upper()
    protocol = KafkaSecurityProtocol(raw_proto or default_proto)
    raw_mech = env_map.get("INTEGRENA_KAFKA_SASL_MECHANISM", "").strip()
    sasl_mechanism = KafkaSaslMechanism(raw_mech.upper()) if raw_mech else None
    return KafkaSecurityConfig(
        protocol=protocol,
        sasl_mechanism=sasl_mechanism,
        sasl_username=env_map.get("INTEGRENA_KAFKA_SASL_USERNAME", "").strip() or None,
        sasl_password=env_map.get("INTEGRENA_KAFKA_SASL_PASSWORD", "").strip() or None,
        ca_file=env_map.get("INTEGRENA_KAFKA_CA_FILE", "").strip() or None,
        cert_file=env_map.get("INTEGRENA_KAFKA_CERT_FILE", "").strip() or None,
        key_file=env_map.get("INTEGRENA_KAFKA_KEY_FILE", "").strip() or None,
    )


class _DistributedOAuth2KafkaTokenProvider(OAuthTokenProviderPort):
    """Bridges platform OAuth2TokenManagerPort onto Kafka OAUTHBEARER token callbacks."""

    def __init__(
        self,
        token_manager: OAuth2TokenManagerPort,
        oauth2_config: DistributedOAuth2Config,
    ) -> None:
        self._token_manager = token_manager
        self._oauth2_config = oauth2_config
        self._last_access_token: str | None = None
        self._last_expires_at: float = 0.0

    async def token(self) -> OAuthBearerToken:
        now = time.time()
        # If librdkafka re-invokes oauth_cb while the previous token is still well inside its
        # validity window (either broker revocation or librdkafka's 80% proactive refresh window),
        # perform a CAS-guarded refresh_if_unchanged so pods never loop on a revoked token or
        # cause an IdP thundering herd.
        if (
            self._last_access_token is not None
            and now < self._last_expires_at - self._oauth2_config.proactive_buffer_seconds
        ):
            res = await self._token_manager.refresh_if_unchanged(
                self._oauth2_config,
                stale_access_token=self._last_access_token,
            )
        else:
            res = await self._token_manager.get_valid_token(self._oauth2_config)
        if res.is_err:
            err = res.unwrap_err()
            raise RuntimeError(f"OAuth2 token exchange failed ({err.code}): {err.message}")
        tok = res.unwrap()
        expires_epoch = tok.expires_at_utc.timestamp()
        self._last_access_token = tok.access_token
        self._last_expires_at = expires_epoch
        return OAuthBearerToken(
            access_token=tok.access_token,
            expires_at_epoch=expires_epoch,
        )


__all__ = ["_DistributedOAuth2KafkaTokenProvider", "build_kafka_security_config"]
