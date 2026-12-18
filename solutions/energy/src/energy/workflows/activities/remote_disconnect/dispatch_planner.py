"""Stage 3 handler: bulk meter safety/billing/outage eligibility screening & HES grouping."""

from __future__ import annotations

from datetime import datetime
from zoneinfo import ZoneInfo

import structlog

from energy.entities.models import (
    CommandResponseMode,
    Consumer,
    ConsumerRepositoryPort,
    DeviceCommand,
    DeviceCommandBatchStatus,
    DeviceCommandRepositoryPort,
    DeviceCommandStatus,
    DisconnectPolicy,
    DisconnectPolicyRepositoryPort,
    MeterAsset,
    MeterAssetRepositoryPort,
    MeterEventCategory,
    MeterEventRepositoryPort,
    MeterHesBindingRepositoryPort,
    ServicePointRepositoryPort,
)
from energy.logic.rules import MeterBillingStatusSnapshot
from energy.workflows.activities.remote_disconnect._common import (
    BATCH_PAGE_SIZE,
    MORATORIUM_KINDS,
    ensure_utc,
    heartbeat_if_active,
)
from energy.workflows.activities.remote_disconnect._dispatch_eval import evaluate_batch_commands
from energy.workflows.activities.remote_disconnect._support import RemoteDisconnectSupport
from energy.workflows.contracts import (
    DEFAULT_HES_DISPATCH_CHUNK_SIZE,
    HesDispatchGroupDto,
    PlanDispatchRequestDto,
    PlanDispatchResultDto,
)
from energy.workflows.gateways.ports import CisBillingPort
from temporal import raise_temporal_for_domain_error

logger = structlog.get_logger(__name__)


class DispatchPlanner:
    """Screens every pending meter for safety, live CIS payment, outages, and HES bindings."""

    def __init__(
        self,
        *,
        support: RemoteDisconnectSupport,
        policy_repo: DisconnectPolicyRepositoryPort,
        command_repo: DeviceCommandRepositoryPort,
        meter_asset_repo: MeterAssetRepositoryPort,
        meter_hes_binding_repo: MeterHesBindingRepositoryPort,
        service_point_repo: ServicePointRepositoryPort,
        consumer_repo: ConsumerRepositoryPort,
        meter_event_repo: MeterEventRepositoryPort,
        cis_billing_port: CisBillingPort,
    ) -> None:
        self._support = support
        self._policy_repo = policy_repo
        self._command_repo = command_repo
        self._meter_asset_repo = meter_asset_repo
        self._meter_hes_binding_repo = meter_hes_binding_repo
        self._service_point_repo = service_point_repo
        self._consumer_repo = consumer_repo
        self._meter_event_repo = meter_event_repo
        self._cis_billing_port = cis_billing_port

    async def _load_active_commands(self, batch_id: str) -> list[DeviceCommand]:
        active_commands: list[DeviceCommand] = []
        offset = 0
        while True:
            heartbeat_if_active(("plan_load", offset))
            page = await self._command_repo.list_commands_by_batch_and_status(
                batch_id,
                (DeviceCommandStatus.PENDING, DeviceCommandStatus.WAITING_WINDOW),
                limit=BATCH_PAGE_SIZE,
                offset=offset,
            )
            active_commands.extend(page)
            if len(page) < BATCH_PAGE_SIZE:
                break
            offset += len(page)
        return active_commands

    async def _resolve_accounts_and_billing(
        self,
        *,
        batch_id: str,
        active_commands: list[DeviceCommand],
        assets_by_serial: dict[str, MeterAsset],
        policy: DisconnectPolicy,
        correlation_id: str,
    ) -> tuple[
        dict[str, str | None],
        dict[str, str | None],
        dict[str, Consumer],
        dict[str, MeterBillingStatusSnapshot],
    ]:
        sp_codes_to_lookup: set[str] = set()
        for cmd in active_commands:
            if cmd.account_number is None:
                asset = assets_by_serial.get(cmd.meter_serial)
                sp_code = cmd.service_point_code or (asset.service_point_code if asset else None)
                if sp_code:
                    sp_codes_to_lookup.add(sp_code)
        sp_map = (
            await self._service_point_repo.get_by_codes(sorted(sp_codes_to_lookup))
            if sp_codes_to_lookup
            else {}
        )
        sp_account_map: dict[str, str] = {
            code: sp.account_number for code, sp in sp_map.items() if sp.account_number
        }

        resolved_accounts: dict[str, str | None] = {}
        resolved_sp_codes: dict[str, str | None] = {}
        for cmd in active_commands:
            asset = assets_by_serial.get(cmd.meter_serial)
            sp_code = cmd.service_point_code or (asset.service_point_code if asset else None)
            resolved_sp_codes[cmd.id] = sp_code
            resolved_accounts[cmd.id] = cmd.account_number or (
                sp_account_map.get(sp_code) if sp_code else None
            )

        unique_accounts = tuple(
            dict.fromkeys(acct for acct in resolved_accounts.values() if acct is not None)
        )
        consumers_by_account: dict[str, Consumer] = (
            dict(await self._consumer_repo.get_by_account_numbers(unique_accounts))
            if unique_accounts
            else {}
        )

        # Live CIS Billing re-check (Fail-Closed on any CIS error or missing account).
        billing_by_account: dict[str, MeterBillingStatusSnapshot] = {}
        if policy.require_payment_recheck and unique_accounts:
            heartbeat_if_active(("plan_cis_billing", len(unique_accounts)))
            cis_res = await self._cis_billing_port.fetch_billing_status(
                unique_accounts,
                correlation_id=correlation_id,
            )
            if cis_res.is_ok:
                billing_by_account = cis_res.unwrap()
            else:
                logger.error(
                    "disconnect_cis_billing_check_failed_closed",
                    batch_id=batch_id,
                    account_count=len(unique_accounts),
                    error_code=cis_res.unwrap_err().code,
                    error=cis_res.unwrap_err().message,
                )
        return resolved_accounts, resolved_sp_codes, consumers_by_account, billing_by_account

    async def _load_feeder_moratoriums(
        self,
        *,
        now_utc: datetime,
        policy: DisconnectPolicy,
    ) -> dict[str, str]:
        local_date = now_utc.astimezone(ZoneInfo(policy.iana_timezone)).date()
        calendar_events = await self._policy_repo.list_calendar_events(
            start_date=local_date,
            end_date=local_date,
            active_only=True,
        )
        return {
            ev.scope_feeder_id: ev.name
            for ev in calendar_events
            if ev.is_active
            and ev.event_date == local_date
            and ev.scope_feeder_id is not None
            and ev.kind in MORATORIUM_KINDS
        }

    async def execute(self, req: PlanDispatchRequestDto) -> PlanDispatchResultDto:
        batch = await self._support.load_batch_or_raise(
            req.batch_id,
            remediation_hint="Verify the batch exists before planning dispatch.",
        )
        now_utc = ensure_utc(req.now_utc)
        effective_policy_key = (req.policy_key.strip() or batch.policy_key).lower()
        policy = await self._support.load_active_policy(effective_policy_key)

        if not batch.is_terminal and batch.status is not DeviceCommandBatchStatus.PROCESSING:
            tr_res = batch.transition(status=DeviceCommandBatchStatus.PROCESSING)
            if tr_res.is_err:
                err = tr_res.unwrap_err()
                logger.error(
                    "disconnect_plan_batch_transition_failed",
                    batch_id=batch.id,
                    current_status=batch.status.value,
                    error_code=err.code,
                    error=err.message,
                )
                raise_temporal_for_domain_error(err)
            save_b = await self._command_repo.save_batch(tr_res.unwrap())
            if save_b.is_err:
                raise_temporal_for_domain_error(save_b.unwrap_err())
            batch = save_b.unwrap()

        active_commands = await self._load_active_commands(batch.id)
        if not active_commands:
            return PlanDispatchResultDto(groups=(), eligible_count=0, pre_terminal_count=0)

        meter_serials = tuple(dict.fromkeys(c.meter_serial for c in active_commands))
        heartbeat_if_active(("plan_master_data", len(meter_serials)))
        assets_by_serial = dict(await self._meter_asset_repo.get_current_by_serials(meter_serials))
        topologies_by_serial = await self._meter_asset_repo.get_current_topology_by_serials(
            meter_serials
        )
        bindings_by_serial = await self._meter_hes_binding_repo.get_by_serials(meter_serials)
        open_outage_serials = await self._meter_event_repo.list_open_event_meter_serials(
            meter_serials, event_category=MeterEventCategory.OUTAGE
        )

        (
            resolved_accounts,
            resolved_sp_codes,
            consumers_by_account,
            billing_by_account,
        ) = await self._resolve_accounts_and_billing(
            batch_id=batch.id,
            active_commands=active_commands,
            assets_by_serial=assets_by_serial,
            policy=policy,
            correlation_id=req.correlation_id,
        )
        feeder_moratoriums = await self._load_feeder_moratoriums(now_utc=now_utc, policy=policy)

        evaluated = evaluate_batch_commands(
            batch_id=batch.id,
            active_commands=active_commands,
            assets_by_serial=assets_by_serial,
            topologies_by_serial=topologies_by_serial,
            bindings_by_serial=bindings_by_serial,
            open_outage_serials=open_outage_serials,
            resolved_accounts=resolved_accounts,
            resolved_sp_codes=resolved_sp_codes,
            consumers_by_account=consumers_by_account,
            billing_by_account=billing_by_account,
            feeder_moratoriums=feeder_moratoriums,
            policy=policy,
            now_utc=now_utc,
        )

        if evaluated.updated_commands:
            for save_off in range(0, len(evaluated.updated_commands), BATCH_PAGE_SIZE):
                heartbeat_if_active(("plan_save", save_off))
                save_res = await self._command_repo.save_commands(
                    evaluated.updated_commands[save_off : save_off + BATCH_PAGE_SIZE]
                )
                if save_res.is_err:
                    raise_temporal_for_domain_error(save_res.unwrap_err())

        if batch.response_mode is CommandResponseMode.STREAMING:
            for idx, pre_cmd in enumerate(evaluated.pre_terminal_commands):
                if idx % 25 == 0:
                    heartbeat_if_active(("plan_stream_cb", idx))
                await self._support.deliver_streaming_command_callback(
                    batch=batch,
                    cmd=pre_cmd,
                    correlation_id=req.correlation_id,
                )

        groups = tuple(
            HesDispatchGroupDto(
                hes_vendor=hes_vendor,
                hes_connection_id=hes_conn_id,
                pending_count=cnt,
                max_commands_per_min=policy.max_commands_per_hes_per_min,
            )
            for (hes_vendor, hes_conn_id), cnt in sorted(
                evaluated.grouped_counts.items(),
                key=lambda item: (item[0][0], item[0][1] or ""),
            )
        )
        eligible_count = sum(g.pending_count for g in groups)
        logger.info(
            "disconnect_dispatch_planned",
            batch_id=batch.id,
            eligible_count=eligible_count,
            pre_terminal_count=len(evaluated.pre_terminal_commands),
            hes_group_count=len(groups),
        )
        return PlanDispatchResultDto(
            groups=groups,
            eligible_count=eligible_count,
            pre_terminal_count=len(evaluated.pre_terminal_commands),
            chunk_size=DEFAULT_HES_DISPATCH_CHUNK_SIZE,
        )
