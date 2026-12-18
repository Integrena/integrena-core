"""SRP unit tests for platform/notification domain, SSTI renderer, compiler, channels, and retention."""

from __future__ import annotations

import ipaddress
import ssl
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from types import TracebackType

import httpx
import pytest

from notification import (
    AlertCategory,
    ChannelDeliveryContext,
    CompileNotificationCommand,
    CompileNotificationUseCase,
    CooldownBucketOutcome,
    DeliverNotificationChannelCommand,
    DeliverNotificationChannelUseCase,
    DeliveryStatus,
    Jinja2TemplateRenderer,
    LocalSinkChannelStrategy,
    NotificationAdminService,
    NotificationChannel,
    NotificationDelivery,
    NotificationInboxItem,
    NotificationPreferenceService,
    NotificationRecord,
    NotificationRetentionService,
    NotificationRoute,
    NotificationSeverity,
    NotificationTemplate,
    SignedWebhookChannelStrategy,
    SlackWebhookChannelStrategy,
    SmtpEmailChannelStrategy,
    TeamsWebhookChannelStrategy,
    UpdateUserPreferenceCommand,
    UpsertNotificationRouteCommand,
    UserNotificationPreference,
    compute_cooldown_bucket_epoch,
    meets_minimum_severity,
    validate_route_channel_config,
)
from security import IpAddress, SsrfPolicy
from seedwork import DomainError, JsonDict, NotFoundError, Result


class _InMemorySecretStore:
    def __init__(self, secrets: dict[str, str]) -> None:
        self._secrets = secrets

    def get_secret(self, secret_ref: str) -> Result[str, DomainError]:
        value = self._secrets.get(secret_ref)
        if value is None:
            return Result.fail(
                NotFoundError(code="SECRET_NOT_FOUND", message=f"Missing secret {secret_ref}")
            )
        return Result.ok(value)


class _StubDnsResolver:
    def __init__(self, ips: list[str]) -> None:
        self._ips = tuple(ipaddress.ip_address(ip) for ip in ips)

    async def resolve_ips(self, hostname: str) -> tuple[IpAddress, ...]:
        _ = hostname
        return self._ips


class _FakeNotificationStore:
    """In-memory backing state for pure application unit tests (zero external I/O)."""

    def __init__(self) -> None:
        self.routes: dict[str, NotificationRoute] = {}
        self.templates: dict[tuple[str, NotificationChannel], NotificationTemplate] = {}
        self.buckets: dict[tuple[str, str, int], tuple[str, int, datetime]] = {}
        self.records: dict[str, NotificationRecord] = {}
        self.deliveries: dict[str, NotificationDelivery] = {}
        self.preferences: dict[
            tuple[str, str, NotificationChannel], UserNotificationPreference
        ] = {}


class _FakeRouteRepo:
    def __init__(self, store: _FakeNotificationStore) -> None:
        self._store = store

    async def list_enabled_for_event(self, event_type: str) -> tuple[NotificationRoute, ...]:
        return tuple(
            r for r in self._store.routes.values() if r.event_type == event_type and r.enabled
        )

    async def list_all(self) -> tuple[NotificationRoute, ...]:
        return tuple(self._store.routes.values())

    async def get_by_id(self, route_id: str) -> NotificationRoute | None:
        return self._store.routes.get(route_id)

    async def upsert(self, route: NotificationRoute) -> NotificationRoute:
        self._store.routes[route.id] = route
        return route

    async def delete(self, route_id: str) -> bool:
        return self._store.routes.pop(route_id, None) is not None


class _FakeTemplateRepo:
    def __init__(self, store: _FakeNotificationStore) -> None:
        self._store = store

    async def get_template(
        self, event_type: str, channel: NotificationChannel
    ) -> NotificationTemplate | None:
        return self._store.templates.get((event_type, channel))

    async def upsert(self, template: NotificationTemplate) -> NotificationTemplate:
        self._store.templates[(template.event_type, template.channel)] = template
        return template


class _FakeCooldownRepo:
    def __init__(self, store: _FakeNotificationStore) -> None:
        self._store = store

    async def claim_or_suppress(
        self,
        *,
        route_id: str,
        dedup_key: str,
        bucket_epoch: int,
        candidate_notification_id: str,
        occurred_at: datetime,
    ) -> CooldownBucketOutcome:
        key = (route_id, dedup_key, bucket_epoch)
        existing = self._store.buckets.get(key)
        if existing is None:
            self._store.buckets[key] = (candidate_notification_id, 0, occurred_at)
            return CooldownBucketOutcome(
                is_fresh=True,
                first_notification_id=candidate_notification_id,
                suppressed_count=0,
            )
        first_id, count, _prev = existing
        self._store.buckets[key] = (first_id, count + 1, occurred_at)
        return CooldownBucketOutcome(
            is_fresh=False,
            first_notification_id=first_id,
            suppressed_count=count + 1,
        )

    async def delete_expired_batch(self, *, cutoff: datetime, limit: int) -> int:
        expired = [
            k for k, (_fid, _cnt, updated) in self._store.buckets.items() if updated < cutoff
        ][:limit]
        for key in expired:
            del self._store.buckets[key]
        return len(expired)


class _FakeRecordRepo:
    def __init__(self, store: _FakeNotificationStore) -> None:
        self._store = store

    async def get_by_id(self, notification_id: str) -> NotificationRecord | None:
        return self._store.records.get(notification_id)

    async def get_by_idempotency_key(self, idempotency_key: str) -> NotificationRecord | None:
        for rec in self._store.records.values():
            if rec.idempotency_key == idempotency_key:
                return rec
        return None

    async def insert(self, record: NotificationRecord) -> NotificationRecord:
        self._store.records[record.id] = record
        return record

    async def insert_if_absent(self, record: NotificationRecord) -> tuple[bool, NotificationRecord]:
        existing = await self.get_by_idempotency_key(record.idempotency_key)
        if existing is not None:
            return False, existing
        self._store.records[record.id] = record
        return True, record

    async def increment_suppressed_count(self, notification_id: str, delta: int = 1) -> None:
        rec = self._store.records.get(notification_id)
        if rec is not None:
            self._store.records[notification_id] = NotificationRecord(
                id=rec.id,
                event_type=rec.event_type,
                category=rec.category,
                severity=rec.severity,
                title=rec.title,
                body=rec.body,
                dedup_key=rec.dedup_key,
                idempotency_key=rec.idempotency_key,
                source_service=rec.source_service,
                correlation_id=rec.correlation_id,
                deep_link_path=rec.deep_link_path,
                payload=rec.payload,
                target_audiences=rec.target_audiences,
                recipient_subject=rec.recipient_subject,
                suppressed_count=rec.suppressed_count + delta,
                created_at=rec.created_at,
            )

    async def list_inbox(
        self,
        *,
        user_subject: str,
        user_audiences: Sequence[str],
        severity: NotificationSeverity | None = None,
        category: AlertCategory | None = None,
        unread_only: bool = False,
        search: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[tuple[NotificationInboxItem, ...], int]:
        _ = (user_subject, user_audiences, severity, category, unread_only, search, limit, offset)
        return (), 0

    async def count_unread(self, *, user_subject: str, user_audiences: Sequence[str]) -> int:
        _ = (user_subject, user_audiences)
        return 0

    async def mark_read(
        self,
        *,
        notification_id: str,
        user_subject: str,
        user_audiences: Sequence[str],
        read_at: datetime,
    ) -> bool:
        _ = (notification_id, user_subject, user_audiences, read_at)
        return True

    async def mark_all_read(
        self, *, user_subject: str, user_audiences: Sequence[str], read_at: datetime
    ) -> int:
        _ = (user_subject, user_audiences, read_at)
        return 0

    async def acknowledge(
        self,
        *,
        notification_id: str,
        user_subject: str,
        user_audiences: Sequence[str],
        acknowledged_at: datetime,
    ) -> bool:
        _ = (notification_id, user_subject, user_audiences, acknowledged_at)
        return True

    async def delete_expired_batch(self, *, cutoff: datetime, limit: int) -> int:
        expired = [nid for nid, rec in self._store.records.items() if rec.created_at < cutoff][
            :limit
        ]
        for nid in expired:
            del self._store.records[nid]
        return len(expired)


class _FakeDeliveryRepo:
    def __init__(self, store: _FakeNotificationStore) -> None:
        self._store = store

    async def get_by_id(self, delivery_id: str) -> NotificationDelivery | None:
        return self._store.deliveries.get(delivery_id)

    async def insert(self, delivery: NotificationDelivery) -> NotificationDelivery:
        self._store.deliveries[delivery.id] = delivery
        return delivery

    async def list_deliveries(
        self,
        *,
        status: DeliveryStatus | None = None,
        channel: NotificationChannel | None = None,
        notification_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[tuple[NotificationDelivery, ...], int]:
        items = [
            d
            for d in self._store.deliveries.values()
            if (status is None or d.status is status)
            and (channel is None or d.channel is channel)
            and (notification_id is None or d.notification_id == notification_id)
        ]
        return tuple(items[offset : offset + limit]), len(items)

    async def record_attempt_result(
        self,
        *,
        delivery_id: str,
        status: DeliveryStatus,
        http_status: int | None,
        error_code: str | None,
        error_message: str | None,
        external_message_id: str | None,
        attempted_at: datetime,
    ) -> NotificationDelivery | None:
        cur = self._store.deliveries.get(delivery_id)
        if cur is None:
            return None
        updated = NotificationDelivery(
            id=cur.id,
            notification_id=cur.notification_id,
            route_id=cur.route_id,
            route_name=cur.route_name,
            channel=cur.channel,
            status=status,
            attempt_count=cur.attempt_count + 1,
            http_status=http_status,
            error_code=error_code,
            error_message=error_message,
            external_message_id=external_message_id,
            last_attempt_at=attempted_at,
            delivered_at=attempted_at if status is DeliveryStatus.DELIVERED else cur.delivered_at,
            created_at=cur.created_at,
        )
        self._store.deliveries[delivery_id] = updated
        return updated


class _FakePreferenceRepo:
    def __init__(self, store: _FakeNotificationStore) -> None:
        self._store = store

    async def get_preference(
        self, *, user_subject: str, event_type: str, channel: NotificationChannel
    ) -> UserNotificationPreference | None:
        return self._store.preferences.get((user_subject, event_type, channel))

    async def list_for_user(self, user_subject: str) -> tuple[UserNotificationPreference, ...]:
        return tuple(p for p in self._store.preferences.values() if p.user_subject == user_subject)

    async def upsert(self, preference: UserNotificationPreference) -> UserNotificationPreference:
        self._store.preferences[
            (preference.user_subject, preference.event_type, preference.channel)
        ] = preference
        return preference


class _FakeNotificationUoW:
    def __init__(self, store: _FakeNotificationStore) -> None:
        self._routes = _FakeRouteRepo(store)
        self._templates = _FakeTemplateRepo(store)
        self._cooldowns = _FakeCooldownRepo(store)
        self._records = _FakeRecordRepo(store)
        self._deliveries = _FakeDeliveryRepo(store)
        self._preferences = _FakePreferenceRepo(store)

    @property
    def routes(self) -> _FakeRouteRepo:
        return self._routes

    @property
    def templates(self) -> _FakeTemplateRepo:
        return self._templates

    @property
    def cooldowns(self) -> _FakeCooldownRepo:
        return self._cooldowns

    @property
    def records(self) -> _FakeRecordRepo:
        return self._records

    @property
    def deliveries(self) -> _FakeDeliveryRepo:
        return self._deliveries

    @property
    def preferences(self) -> _FakePreferenceRepo:
        return self._preferences

    async def __aenter__(self) -> _FakeNotificationUoW:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        _ = (exc_type, exc_val, exc_tb)

    async def commit(self) -> None:
        pass

    async def rollback(self) -> None:
        pass


@pytest.mark.unit
def test_validate_route_rejects_slack_plaintext_endpoint_url() -> None:
    res = validate_route_channel_config(
        channel=NotificationChannel.SLACK,
        endpoint_url="https://hooks.slack.com/services/T00/B00/SECRET",
        secret_ref="SLACK_OPS_WEBHOOK",
        channel_config={},
        cooldown_seconds=300,
    )
    assert res.is_err
    assert res.unwrap_err().code == "SECRET_URL_FORBIDDEN_IN_DB"


@pytest.mark.unit
def test_validate_route_requires_webhook_hmac_secret_ref() -> None:
    res = validate_route_channel_config(
        channel=NotificationChannel.WEBHOOK,
        endpoint_url="https://ops.utility.example/webhook",
        secret_ref="",
        channel_config={},
        cooldown_seconds=300,
    )
    assert res.is_err
    assert res.unwrap_err().code == "MISSING_WEBHOOK_SIGNING_SECRET_REF"


@pytest.mark.unit
def test_severity_ranking_evaluates_minimum_threshold() -> None:
    assert meets_minimum_severity(NotificationSeverity.CRITICAL, NotificationSeverity.HIGH)
    assert not meets_minimum_severity(NotificationSeverity.INFO, NotificationSeverity.WARNING)


@pytest.mark.unit
def test_cooldown_bucket_epoch_groups_timestamps_within_window() -> None:
    t1 = datetime(2026, 12, 11, 10, 0, 10, tzinfo=UTC)
    t2 = datetime(2026, 12, 11, 10, 4, 50, tzinfo=UTC)
    t3 = datetime(2026, 12, 11, 10, 5, 1, tzinfo=UTC)
    assert compute_cooldown_bucket_epoch(t1, 300) == compute_cooldown_bucket_epoch(t2, 300)
    assert compute_cooldown_bucket_epoch(t1, 300) != compute_cooldown_bucket_epoch(t3, 300)


@pytest.mark.unit
def test_jinja2_renderer_blocks_ssti_expressions() -> None:
    renderer = Jinja2TemplateRenderer()
    ssti = renderer.render("{{ ''.__class__.__mro__[1].__subclasses__() }}", {})
    assert ssti.is_err
    assert ssti.unwrap_err().code == "NOTIFICATION_TEMPLATE_RENDER_FAILED"


@pytest.mark.unit
def test_jinja2_renderer_scrubs_secrets_with_silent_undefined() -> None:
    renderer = Jinja2TemplateRenderer()
    safe = renderer.render(
        "Alert {{ feeder }} token={{ api_key }} missing={{ nope }}",
        {"feeder": "FDR-04", "api_key": "super-secret"},
    )
    assert safe.is_ok
    rendered = safe.unwrap()
    assert "FDR-04" in rendered
    assert "super-secret" not in rendered


@pytest.mark.unit
async def test_compile_use_case_coalesces_burst_duplicates_atomically() -> None:
    store = _FakeNotificationStore()
    store.routes["nrt_inapp"] = NotificationRoute(
        id="nrt_inapp",
        name="Outage In-App",
        event_type="energy.outage.escalated",
        channel=NotificationChannel.IN_APP,
        min_severity=NotificationSeverity.HIGH,
        target_audiences=("ops:operator",),
        cooldown_seconds=300,
        non_suppressible=True,
    )
    store.routes["nrt_sink"] = NotificationRoute(
        id="nrt_sink",
        name="Outage Sink",
        event_type="energy.outage.escalated",
        channel=NotificationChannel.LOCAL_SINK,
        min_severity=NotificationSeverity.HIGH,
        target_audiences=("ops:operator",),
        cooldown_seconds=300,
        non_suppressible=True,
    )
    fixed_now = datetime(2026, 12, 11, 10, 1, 0, tzinfo=UTC)
    uc = CompileNotificationUseCase(
        uow_factory=lambda: _FakeNotificationUoW(store),
        renderer=Jinja2TemplateRenderer(),
        clock=lambda: fixed_now,
    )

    first = await uc.execute(
        CompileNotificationCommand(
            event_type="energy.outage.escalated",
            category=AlertCategory.OUTAGE,
            severity=NotificationSeverity.CRITICAL,
            title="Feeder FDR-04 Outage",
            summary="1200 meters offline",
            dedup_key="outage:FDR-04",
            idempotency_key="idem-1",
            source_service="outage-sweep",
        )
    )
    assert first.is_ok
    out1 = first.unwrap()
    assert out1.notification_id is not None
    assert out1.in_app_delivered is True
    assert len(out1.pending_delivery_ids) == 1

    # Duplicate outage burst wave within same 300s cooldown bucket must coalesce cleanly
    second = await uc.execute(
        CompileNotificationCommand(
            event_type="energy.outage.escalated",
            category=AlertCategory.OUTAGE,
            severity=NotificationSeverity.CRITICAL,
            title="Feeder FDR-04 Outage",
            summary="1205 meters offline",
            dedup_key="outage:FDR-04",
            idempotency_key="idem-2",
            source_service="outage-sweep",
        )
    )
    assert second.is_ok
    out2 = second.unwrap()
    assert out2.notification_id is None
    assert out2.pending_delivery_ids == ()
    assert out2.suppressed_route_count == 2
    assert store.records[out1.notification_id].suppressed_count == 1


@pytest.mark.unit
async def test_signed_webhook_strategy_enforces_delivery_time_ssrf_signing() -> None:
    captured_headers: dict[str, str] = {}

    def _handler(request: httpx.Request) -> httpx.Response:
        captured_headers.update(dict(request.headers))
        return httpx.Response(202, json={"accepted": True})

    transport = httpx.MockTransport(_handler)
    async with httpx.AsyncClient(transport=transport) as client:
        now = datetime(2026, 12, 11, 10, 0, 0, tzinfo=UTC)
        rec = NotificationRecord(
            id="ntf_1",
            event_type="energy.sync.failed",
            category=AlertCategory.SYNC,
            severity=NotificationSeverity.HIGH,
            title="Sync Failed",
            body="SAP sync failed",
            dedup_key="sync:sap",
            idempotency_key="idem-sync-1",
            source_service="energy",
            correlation_id="corr-1",
            deep_link_path="/connections",
            payload={},
            target_audiences=("*",),
            recipient_subject=None,
            suppressed_count=0,
            created_at=now,
        )
        route = NotificationRoute(
            id="nrt_wh",
            name="Ops Webhook",
            event_type="energy.sync.failed",
            channel=NotificationChannel.WEBHOOK,
            min_severity=NotificationSeverity.HIGH,
            target_audiences=("*",),
            endpoint_url="https://hooks.utility.example/notify",
            secret_ref="OPS_WH_SECRET",
        )
        delivery = NotificationDelivery(
            id="ndl_1",
            notification_id="ntf_1",
            route_id="nrt_wh",
            route_name="Ops Webhook",
            channel=NotificationChannel.WEBHOOK,
            status=DeliveryStatus.PENDING,
            attempt_count=0,
            http_status=None,
            error_code=None,
            error_message=None,
            external_message_id=None,
            last_attempt_at=None,
            delivered_at=None,
            created_at=now,
        )
        ctx = ChannelDeliveryContext(delivery=delivery, record=rec, route=route)

        # SSRF private IP blocked in prod policy
        ssrf_strategy = SignedWebhookChannelStrategy(
            secret_provider=_InMemorySecretStore({"OPS_WH_SECRET": "top-secret-hmac"}),
            ssrf_policy=SsrfPolicy(allow_http=False, allow_loopback=False),
            http_client=client,
            resolver=_StubDnsResolver(["169.254.169.254"]),
        )
        blocked = await ssrf_strategy.deliver(ctx)
        assert blocked.is_err
        assert blocked.unwrap_err().code == "NOTIFICATION_SSRF_BLOCKED"

        # Public IP succeeds with HMAC-SHA256 signature header
        ok_strategy = SignedWebhookChannelStrategy(
            secret_provider=_InMemorySecretStore({"OPS_WH_SECRET": "top-secret-hmac"}),
            ssrf_policy=SsrfPolicy(allow_http=False, allow_loopback=False),
            http_client=client,
            resolver=_StubDnsResolver(["93.184.216.34"]),
        )
        delivered = await ok_strategy.deliver(ctx)
        assert delivered.is_ok
        assert delivered.unwrap().http_status == 202
        assert captured_headers["x-notification-signature-256"].startswith("sha256=")


@pytest.mark.unit
async def test_slack_strategy_fails_closed_when_secret_missing() -> None:
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200))
    ) as client:
        now = datetime(2026, 12, 11, 10, 0, 0, tzinfo=UTC)
        strategy = SlackWebhookChannelStrategy(
            secret_provider=_InMemorySecretStore({}),
            ssrf_policy=SsrfPolicy(allow_http=False, allow_loopback=False),
            http_client=client,
        )
        ctx = ChannelDeliveryContext(
            delivery=NotificationDelivery(
                id="ndl_s1",
                notification_id="ntf_s1",
                route_id="nrt_s1",
                route_name="Slack",
                channel=NotificationChannel.SLACK,
                status=DeliveryStatus.PENDING,
                attempt_count=0,
                http_status=None,
                error_code=None,
                error_message=None,
                external_message_id=None,
                last_attempt_at=None,
                delivered_at=None,
                created_at=now,
            ),
            record=NotificationRecord(
                id="ntf_s1",
                event_type="energy.outage.escalated",
                category=AlertCategory.OUTAGE,
                severity=NotificationSeverity.CRITICAL,
                title="Outage",
                body="Body",
                dedup_key="d1",
                idempotency_key="i1",
                source_service="energy",
                correlation_id=None,
                deep_link_path=None,
                payload={},
                target_audiences=("*",),
                recipient_subject=None,
                suppressed_count=0,
                created_at=now,
            ),
            route=NotificationRoute(
                id="nrt_s1",
                name="Slack",
                event_type="energy.outage.escalated",
                channel=NotificationChannel.SLACK,
                min_severity=NotificationSeverity.HIGH,
                target_audiences=("*",),
                secret_ref="MISSING_SLACK_KEY",
            ),
        )
        res = await strategy.deliver(ctx)
        assert res.is_err
        assert res.unwrap_err().code == "SLACK_WEBHOOK_SECRET_NOT_FOUND"


@pytest.mark.unit
async def test_deliver_use_case_records_local_sink_success() -> None:
    store = _FakeNotificationStore()
    now = datetime(2026, 12, 11, 10, 0, 0, tzinfo=UTC)
    store.records["ntf_1"] = NotificationRecord(
        id="ntf_1",
        event_type="energy.replay.completed",
        category=AlertCategory.REPLAY,
        severity=NotificationSeverity.INFO,
        title="Replay Done",
        body="Completed cleanly",
        dedup_key="r1",
        idempotency_key="i1",
        source_service="energy",
        correlation_id=None,
        deep_link_path="/workflows",
        payload={},
        target_audiences=("*",),
        recipient_subject=None,
        suppressed_count=0,
        created_at=now,
    )
    store.deliveries["ndl_1"] = NotificationDelivery(
        id="ndl_1",
        notification_id="ntf_1",
        route_id=None,
        route_name="Local Sink",
        channel=NotificationChannel.LOCAL_SINK,
        status=DeliveryStatus.PENDING,
        attempt_count=0,
        http_status=None,
        error_code=None,
        error_message=None,
        external_message_id=None,
        last_attempt_at=None,
        delivered_at=None,
        created_at=now,
    )
    uc = DeliverNotificationChannelUseCase(
        uow_factory=lambda: _FakeNotificationUoW(store),
        strategies={NotificationChannel.LOCAL_SINK: LocalSinkChannelStrategy()},
        clock=lambda: now,
    )
    res = await uc.execute(DeliverNotificationChannelCommand(delivery_id="ndl_1"))
    assert res.is_ok
    assert res.unwrap().status is DeliveryStatus.DELIVERED
    assert store.deliveries["ndl_1"].attempt_count == 1


@pytest.mark.unit
async def test_retention_service_deletes_expired_records_in_chunks() -> None:
    store = _FakeNotificationStore()
    now = datetime(2026, 12, 11, 10, 0, 0, tzinfo=UTC)
    for idx in range(5):
        created = now - timedelta(days=120 if idx < 3 else 10)
        store.records[f"ntf_{idx}"] = NotificationRecord(
            id=f"ntf_{idx}",
            event_type="energy.replay.completed",
            category=AlertCategory.REPLAY,
            severity=NotificationSeverity.INFO,
            title="Old",
            body="Body",
            dedup_key=f"k{idx}",
            idempotency_key=f"i{idx}",
            source_service="energy",
            correlation_id=None,
            deep_link_path=None,
            payload={},
            target_audiences=("*",),
            recipient_subject=None,
            suppressed_count=0,
            created_at=created,
        )
    retention = NotificationRetentionService(
        uow_factory=lambda: _FakeNotificationUoW(store),
        clock=lambda: now,
    )
    purge_res = await retention.purge_expired(retention_days=90, batch_size=2, yield_seconds=0.0)
    assert purge_res.is_ok
    assert purge_res.unwrap().deleted_records == 3
    assert len(store.records) == 2


@pytest.mark.unit
async def test_slack_error_message_redacts_webhook_path_secret() -> None:
    now = datetime(2026, 12, 11, 10, 0, 0, tzinfo=UTC)
    secret_token = "T0001/B0002/SUPER_SECRET_SLACK_BEARER_XYZ"
    secrets = _InMemorySecretStore(
        {"slack_ops": f"https://hooks.slack.com/services/{secret_token}"}
    )

    async def _fail_handler(request: httpx.Request) -> httpx.Response:
        _ = request
        return httpx.Response(503, text="service unavailable")

    async with httpx.AsyncClient(transport=httpx.MockTransport(_fail_handler)) as client:
        strategy = SlackWebhookChannelStrategy(
            secret_provider=secrets,
            ssrf_policy=SsrfPolicy(),
            http_client=client,
            resolver=_StubDnsResolver(["93.184.216.34"]),
        )
        ctx = ChannelDeliveryContext(
            delivery=NotificationDelivery(
                id="ndl_sec_1",
                notification_id="ntf_sec_1",
                route_id="nrt_sec_1",
                route_name="Slack Ops",
                channel=NotificationChannel.SLACK,
                status=DeliveryStatus.PENDING,
                attempt_count=0,
                http_status=None,
                error_code=None,
                error_message=None,
                external_message_id=None,
                last_attempt_at=None,
                delivered_at=None,
                created_at=now,
            ),
            record=NotificationRecord(
                id="ntf_sec_1",
                event_type="energy.outage.escalated",
                category=AlertCategory.OUTAGE,
                severity=NotificationSeverity.CRITICAL,
                title="Feeder Outage",
                body="Escalated",
                dedup_key="f1",
                idempotency_key="ik1",
                source_service="energy",
                correlation_id=None,
                deep_link_path=None,
                payload={},
                target_audiences=(),
                recipient_subject=None,
                suppressed_count=0,
                created_at=now,
            ),
            route=NotificationRoute(
                id="nrt_sec_1",
                name="Slack Ops",
                event_type="energy.outage.escalated",
                channel=NotificationChannel.SLACK,
                min_severity=NotificationSeverity.HIGH,
                target_audiences=("*",),
                secret_ref="slack_ops",
            ),
        )
        res = await strategy.deliver(ctx)
        assert res.is_err
        err_msg = res.unwrap_err().message
        assert "SUPER_SECRET_SLACK_BEARER_XYZ" not in err_msg
        assert "hooks.slack.com" in err_msg


@pytest.mark.unit
async def test_teams_error_message_redacts_webhook_path_secret() -> None:
    now = datetime(2026, 12, 11, 10, 0, 0, tzinfo=UTC)
    secret_path = "IncomingWebhook/TEAMS_SECRET_CREDENTIAL_999/guid"
    secrets = _InMemorySecretStore(
        {"teams_ops": f"https://outlook.office.com/webhook/{secret_path}"}
    )

    async def _fail_handler(request: httpx.Request) -> httpx.Response:
        _ = request
        return httpx.Response(400, text="bad card")

    async with httpx.AsyncClient(transport=httpx.MockTransport(_fail_handler)) as client:
        strategy = TeamsWebhookChannelStrategy(
            secret_provider=secrets,
            ssrf_policy=SsrfPolicy(),
            http_client=client,
            resolver=_StubDnsResolver(["93.184.216.34"]),
        )
        ctx = ChannelDeliveryContext(
            delivery=NotificationDelivery(
                id="ndl_tm_1",
                notification_id="ntf_tm_1",
                route_id="nrt_tm_1",
                route_name="Teams Ops",
                channel=NotificationChannel.TEAMS,
                status=DeliveryStatus.PENDING,
                attempt_count=0,
                http_status=None,
                error_code=None,
                error_message=None,
                external_message_id=None,
                last_attempt_at=None,
                delivered_at=None,
                created_at=now,
            ),
            record=NotificationRecord(
                id="ntf_tm_1",
                event_type="energy.outage.escalated",
                category=AlertCategory.OUTAGE,
                severity=NotificationSeverity.CRITICAL,
                title="Feeder Outage",
                body="Escalated",
                dedup_key="f1",
                idempotency_key="ik1",
                source_service="energy",
                correlation_id=None,
                deep_link_path=None,
                payload={},
                target_audiences=(),
                recipient_subject=None,
                suppressed_count=0,
                created_at=now,
            ),
            route=NotificationRoute(
                id="nrt_tm_1",
                name="Teams Ops",
                event_type="energy.outage.escalated",
                channel=NotificationChannel.TEAMS,
                min_severity=NotificationSeverity.HIGH,
                target_audiences=("*",),
                secret_ref="teams_ops",
            ),
        )
        res = await strategy.deliver(ctx)
        assert res.is_err
        assert "TEAMS_SECRET_CREDENTIAL_999" not in res.unwrap_err().message


@pytest.mark.unit
async def test_compile_scrubs_payload_secrets_before_persistence() -> None:
    store = _FakeNotificationStore()
    now = datetime(2026, 12, 11, 10, 0, 0, tzinfo=UTC)
    store.routes["nrt_inapp"] = NotificationRoute(
        id="nrt_inapp",
        name="In-App",
        event_type="energy.sync.failed",
        channel=NotificationChannel.IN_APP,
        min_severity=NotificationSeverity.WARNING,
        target_audiences=("role_ops_operator",),
        cooldown_seconds=0,
    )
    uc = CompileNotificationUseCase(
        uow_factory=lambda: _FakeNotificationUoW(store),
        renderer=Jinja2TemplateRenderer(),
        clock=lambda: now,
    )
    res = await uc.execute(
        CompileNotificationCommand(
            event_type="energy.sync.failed",
            category=AlertCategory.SYNC,
            severity=NotificationSeverity.HIGH,
            title="Sync failed",
            summary="Bearer super-secret-jwt-token failed",
            dedup_key="sync:1",
            idempotency_key="idem-scrub-1",
            source_service="energy",
            payload={"api_key": "raw-secret-123", "feeder": "FDR-1"},
        )
    )
    assert res.is_ok
    saved = store.records[res.unwrap().notification_id or ""]
    assert saved.payload["api_key"] == "[REDACTED]"
    assert saved.payload["feeder"] == "FDR-1"
    assert "super-secret-jwt-token" not in saved.body


@pytest.mark.unit
async def test_compile_isolates_in_app_audiences_from_external_routes() -> None:
    store = _FakeNotificationStore()
    now = datetime(2026, 12, 11, 10, 0, 0, tzinfo=UTC)
    store.routes["nrt_slack_only"] = NotificationRoute(
        id="nrt_slack_only",
        name="Slack Only",
        event_type="energy.sync.failed",
        channel=NotificationChannel.SLACK,
        min_severity=NotificationSeverity.WARNING,
        target_audiences=("*",),
        secret_ref="slack_key",
        cooldown_seconds=0,
    )
    uc = CompileNotificationUseCase(
        uow_factory=lambda: _FakeNotificationUoW(store),
        renderer=Jinja2TemplateRenderer(),
        clock=lambda: now,
    )
    res = await uc.execute(
        CompileNotificationCommand(
            event_type="energy.sync.failed",
            category=AlertCategory.SYNC,
            severity=NotificationSeverity.HIGH,
            title="Sync failed",
            summary="Failed",
            dedup_key="sync:ext",
            idempotency_key="idem-ext-1",
            source_service="energy",
        )
    )
    assert res.is_ok
    saved = store.records[res.unwrap().notification_id or ""]
    assert saved.target_audiences == ()


@pytest.mark.unit
async def test_smtp_strategy_blocks_loopback_ssrf() -> None:
    now = datetime(2026, 12, 11, 10, 0, 0, tzinfo=UTC)
    strategy = SmtpEmailChannelStrategy(
        secret_provider=None,
        ssrf_policy=SsrfPolicy(),
        resolver=_StubDnsResolver(["127.0.0.1"]),
    )
    ctx = ChannelDeliveryContext(
        delivery=NotificationDelivery(
            id="ndl_smtp_1",
            notification_id="ntf_smtp_1",
            route_id="nrt_smtp_1",
            route_name="Email Ops",
            channel=NotificationChannel.EMAIL,
            status=DeliveryStatus.PENDING,
            attempt_count=0,
            http_status=None,
            error_code=None,
            error_message=None,
            external_message_id=None,
            last_attempt_at=None,
            delivered_at=None,
            created_at=now,
        ),
        record=NotificationRecord(
            id="ntf_smtp_1",
            event_type="energy.outage.escalated",
            category=AlertCategory.OUTAGE,
            severity=NotificationSeverity.HIGH,
            title="Outage",
            body="Body",
            dedup_key="d1",
            idempotency_key="ik1",
            source_service="energy",
            correlation_id=None,
            deep_link_path=None,
            payload={},
            target_audiences=(),
            recipient_subject=None,
            suppressed_count=0,
            created_at=now,
        ),
        route=NotificationRoute(
            id="nrt_smtp_1",
            name="Email Ops",
            event_type="energy.outage.escalated",
            channel=NotificationChannel.EMAIL,
            min_severity=NotificationSeverity.HIGH,
            target_audiences=("*",),
            channel_config={
                "smtp_host": "internal.smtp.local",
                "smtp_port": 587,
                "to_addresses": ["ops@example.com"],
            },
        ),
    )
    res = await strategy.deliver(ctx)
    assert res.is_err
    assert res.unwrap_err().code == "NOTIFICATION_SSRF_BLOCKED"


@pytest.mark.unit
def test_validate_route_channel_config_rejects_secret_keys_in_jsonb() -> None:
    res = validate_route_channel_config(
        channel=NotificationChannel.EMAIL,
        endpoint_url=None,
        secret_ref="smtp_pw_ref",
        channel_config={
            "smtp_host": "smtp.example.internal",
            "smtp_port": 587,
            "to_addresses": ["ops@example.com"],
            "smtp_password": "plaintext-password-leak",
        },
        cooldown_seconds=300,
    )
    assert res.is_err
    assert res.unwrap_err().code == "SECRET_KEY_FORBIDDEN_IN_CHANNEL_CONFIG"


@pytest.mark.unit
async def test_preference_service_blocks_muting_non_suppressible_route() -> None:
    store = _FakeNotificationStore()
    store.routes["nrt_crit"] = NotificationRoute(
        id="nrt_crit",
        name="Critical Outage",
        event_type="energy.outage.escalated",
        channel=NotificationChannel.IN_APP,
        min_severity=NotificationSeverity.CRITICAL,
        target_audiences=("*",),
        non_suppressible=True,
    )
    svc = NotificationPreferenceService(uow_factory=lambda: _FakeNotificationUoW(store))
    res = await svc.update_preference(
        UpdateUserPreferenceCommand(
            user_subject="op@example.com",
            event_type="energy.outage.escalated",
            channel=NotificationChannel.IN_APP,
            enabled=False,
        )
    )
    assert res.is_err
    assert res.unwrap_err().code == "NON_SUPPRESSIBLE_ALERT_LOCKED"


@pytest.mark.unit
async def test_admin_service_update_route_returns_not_found_for_unknown_id() -> None:
    store = _FakeNotificationStore()
    svc = NotificationAdminService(uow_factory=lambda: _FakeNotificationUoW(store))
    res = await svc.update_route(
        "nrt_missing",
        UpsertNotificationRouteCommand(
            name="Missing",
            event_type="energy.sync.failed",
            channel=NotificationChannel.IN_APP,
            min_severity=NotificationSeverity.WARNING,
        ),
    )
    assert res.is_err
    assert res.unwrap_err().code == "NOTIFICATION_ROUTE_NOT_FOUND"


@pytest.mark.unit
async def test_admin_service_retry_delivery_rejects_delivered_row() -> None:
    store = _FakeNotificationStore()
    now = datetime(2026, 12, 11, 10, 0, 0, tzinfo=UTC)
    store.deliveries["ndl_done"] = NotificationDelivery(
        id="ndl_done",
        notification_id="ntf_1",
        route_id=None,
        route_name="Slack",
        channel=NotificationChannel.SLACK,
        status=DeliveryStatus.DELIVERED,
        attempt_count=1,
        http_status=200,
        error_code=None,
        error_message=None,
        external_message_id="ok",
        last_attempt_at=now,
        delivered_at=now,
        created_at=now,
    )

    class _StubDispatcher:
        async def dispatch(
            self,
            *,
            event_type: str,
            category: AlertCategory,
            severity: NotificationSeverity,
            title: str,
            summary: str,
            dedup_key: str,
            idempotency_key: str,
            source_service: str,
            correlation_id: str | None = None,
            deep_link_path: str | None = None,
            payload: JsonDict | None = None,
            recipient_subject: str | None = None,
        ) -> Result[str, DomainError]:
            _ = (
                event_type,
                category,
                severity,
                title,
                summary,
                dedup_key,
                idempotency_key,
                source_service,
                correlation_id,
                deep_link_path,
                payload,
                recipient_subject,
            )
            return Result.ok("wf-test")

        async def dispatch_delivery_retry(
            self, *, delivery_id: str, severity: NotificationSeverity
        ) -> Result[str, DomainError]:
            _ = (delivery_id, severity)
            return Result.ok("wf-retry")

    svc = NotificationAdminService(
        uow_factory=lambda: _FakeNotificationUoW(store),
        dispatcher=_StubDispatcher(),
    )
    res = await svc.retry_delivery("ndl_done")
    assert res.is_err
    assert res.unwrap_err().code == "NOTIFICATION_DELIVERY_NOT_RETRYABLE"


@pytest.mark.unit
def test_route_validation_rejects_nested_forbidden_secret_key() -> None:
    res = validate_route_channel_config(
        channel=NotificationChannel.WEBHOOK,
        endpoint_url="https://hooks.example.com/alerts",
        secret_ref="webhook_hmac_secret",
        channel_config={"headers": {"Authorization": "Bearer leaked"}},
        cooldown_seconds=60,
    )
    assert res.is_err
    assert res.unwrap_err().code == "SECRET_KEY_FORBIDDEN_IN_CHANNEL_CONFIG"


@pytest.mark.unit
async def test_webhook_strategy_maps_ssl_cert_verification_error_to_terminal_failure() -> None:
    class _CertFailTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            _ = request
            raise ssl.SSLCertVerificationError(1, "certificate verify failed")

    now = datetime(2026, 12, 11, 10, 0, 0, tzinfo=UTC)
    route = NotificationRoute(
        id="nrt_tls",
        name="TLS Test",
        event_type="energy.test",
        channel=NotificationChannel.WEBHOOK,
        min_severity=NotificationSeverity.INFO,
        target_audiences=("*",),
        endpoint_url="https://hooks.example.com/alerts",
        secret_ref="wh_sec",
    )
    record = NotificationRecord(
        id="ntf_tls",
        event_type="energy.test",
        category=AlertCategory.SYSTEM,
        severity=NotificationSeverity.HIGH,
        title="TLS test",
        body="Body",
        dedup_key="k",
        idempotency_key="idem-tls",
        source_service="test",
        correlation_id=None,
        deep_link_path=None,
        payload={},
        target_audiences=("*",),
        recipient_subject=None,
        suppressed_count=0,
        created_at=now,
    )
    delivery = NotificationDelivery(
        id="ndl_tls",
        notification_id="ntf_tls",
        route_id="nrt_tls",
        route_name="TLS Test",
        channel=NotificationChannel.WEBHOOK,
        status=DeliveryStatus.PENDING,
        attempt_count=0,
        http_status=None,
        error_code=None,
        error_message=None,
        external_message_id=None,
        last_attempt_at=None,
        delivered_at=None,
        created_at=now,
    )
    async with httpx.AsyncClient(transport=_CertFailTransport()) as client:
        strategy = SignedWebhookChannelStrategy(
            secret_provider=_InMemorySecretStore({"wh_sec": "secret-val"}),
            ssrf_policy=SsrfPolicy(),
            http_client=client,
            resolver=_StubDnsResolver(["93.184.216.34"]),
        )
        res = await strategy.deliver(
            ChannelDeliveryContext(delivery=delivery, record=record, route=route)
        )
    assert res.is_err
    err = res.unwrap_err()
    assert err.code == "WEBHOOK_TLS_CERT_ERROR"
    assert err.retryable is False


@pytest.mark.unit
async def test_compile_clamps_long_rendered_title_to_256_chars() -> None:
    store = _FakeNotificationStore()
    now = datetime(2026, 12, 11, 10, 0, 0, tzinfo=UTC)
    store.routes["nrt_inapp"] = NotificationRoute(
        id="nrt_inapp",
        name="In-App",
        event_type="energy.long_title",
        channel=NotificationChannel.IN_APP,
        min_severity=NotificationSeverity.INFO,
        target_audiences=("*",),
        cooldown_seconds=0,
    )
    use_case = CompileNotificationUseCase(
        uow_factory=lambda: _FakeNotificationUoW(store),
        renderer=Jinja2TemplateRenderer(),
        clock=lambda: now,
    )
    res = await use_case.execute(
        CompileNotificationCommand(
            event_type="energy.long_title",
            category=AlertCategory.SYSTEM,
            severity=NotificationSeverity.INFO,
            title="A" * 400,
            summary="Summary",
            dedup_key="long:1",
            idempotency_key="idem-long-1",
            source_service="test",
        )
    )
    assert res.is_ok
    nid = res.unwrap().notification_id
    assert nid is not None
    assert len(store.records[nid].title) == 256


@pytest.mark.unit
def test_meets_minimum_severity_and_cooldown_bucket_boundaries() -> None:
    assert meets_minimum_severity(NotificationSeverity.CRITICAL, NotificationSeverity.WARNING)
    assert not meets_minimum_severity(NotificationSeverity.INFO, NotificationSeverity.WARNING)
    t = datetime(2026, 12, 11, 10, 5, 30, tzinfo=UTC)
    assert compute_cooldown_bucket_epoch(t, 0) == 0
    assert compute_cooldown_bucket_epoch(t, 60) > 0
    slack_ok = validate_route_channel_config(
        channel=NotificationChannel.SLACK,
        endpoint_url=None,
        secret_ref="slack_webhook_secret_ref",
        channel_config={},
        cooldown_seconds=300,
    )
    assert slack_ok.is_ok
    bad_cooldown = validate_route_channel_config(
        channel=NotificationChannel.SLACK,
        endpoint_url=None,
        secret_ref="slack_webhook_secret_ref",
        channel_config={},
        cooldown_seconds=-1,
    )
    assert bad_cooldown.is_err
