"""Pure per-meter eligibility screening and command enrichment helper for DispatchPlanner."""

from __future__ import annotations

from collections.abc import Mapping
from collections.abc import Set as AbstractSet
from dataclasses import dataclass, replace
from datetime import datetime

import structlog

from energy.entities.models import (
    Consumer,
    DeviceCommand,
    DeviceCommandStatus,
    DisconnectPolicy,
    DisconnectReasonCode,
    MeterAsset,
    MeterHesBinding,
    MeterTopologySnapshot,
)
from energy.logic.rules import (
    MeterBillingStatusSnapshot,
    MeterEligibilityContext,
    evaluate_meter_eligibility,
)
from energy.workflows.activities.remote_disconnect._common import heartbeat_if_active

logger = structlog.get_logger(__name__)


@dataclass(frozen=True)
class EvaluatedBatchCommands:
    """Partitioned output from screening active disconnect commands against policy and safety."""

    updated_commands: tuple[DeviceCommand, ...]
    pre_terminal_commands: tuple[DeviceCommand, ...]
    grouped_counts: dict[tuple[str, str | None], int]


def evaluate_batch_commands(
    *,
    batch_id: str,
    active_commands: list[DeviceCommand],
    assets_by_serial: Mapping[str, MeterAsset],
    topologies_by_serial: Mapping[str, MeterTopologySnapshot],
    bindings_by_serial: Mapping[str, MeterHesBinding],
    open_outage_serials: AbstractSet[str],
    resolved_accounts: Mapping[str, str | None],
    resolved_sp_codes: Mapping[str, str | None],
    consumers_by_account: Mapping[str, Consumer],
    billing_by_account: Mapping[str, MeterBillingStatusSnapshot],
    feeder_moratoriums: Mapping[str, str],
    policy: DisconnectPolicy,
    now_utc: datetime,
) -> EvaluatedBatchCommands:
    """Screen each active DeviceCommand for safety, outage, billing, and HES routing eligibility."""
    updated_commands: list[DeviceCommand] = []
    pre_terminal_commands: list[DeviceCommand] = []
    grouped_counts: dict[tuple[str, str | None], int] = {}

    for idx, cmd in enumerate(active_commands):
        if idx % 500 == 0:
            heartbeat_if_active(("plan_eval", idx))
        asset = assets_by_serial.get(cmd.meter_serial)
        topo = topologies_by_serial.get(cmd.meter_serial)
        binding: MeterHesBinding | None = bindings_by_serial.get(cmd.meter_serial)
        acct = resolved_accounts[cmd.id]
        sp_code = resolved_sp_codes[cmd.id]
        consumer = consumers_by_account.get(acct) if acct is not None else None
        feeder_id = topo.feeder_id if topo is not None else None
        billing_snap = billing_by_account.get(acct) if acct is not None else None

        if asset is None:
            completed_at = max(now_utc, cmd.dispatched_at_utc) if cmd.dispatched_at_utc else now_utc
            term_res = cmd.mark_terminal(
                status=DeviceCommandStatus.SKIPPED,
                reason_code=DisconnectReasonCode.SKIPPED_METER_NOT_ENERGIZED,
                detail=(
                    f"Skipped: meter '{cmd.meter_serial}' not found in canonical MeterAsset directory."
                ),
                completed_at_utc=completed_at,
                rule_evaluation_json={
                    "meter_serial": cmd.meter_serial,
                    "policy_key": policy.policy_key,
                    "meter_asset_found": False,
                },
            )
            if term_res.is_err:
                err = term_res.unwrap_err()
                logger.error(
                    "disconnect_plan_missing_asset_transition_failed",
                    batch_id=batch_id,
                    command_id=cmd.id,
                    current_status=cmd.status.value,
                    error_code=err.code,
                    error=err.message,
                )
                continue
            term_cmd = term_res.unwrap()
            updated_commands.append(term_cmd)
            pre_terminal_commands.append(term_cmd)
            continue

        elig_ctx = MeterEligibilityContext(
            meter_serial=cmd.meter_serial,
            meter_lifecycle_status=asset.lifecycle_status,
            has_disconnect_relay=asset.has_disconnect_relay,
            canonical_is_life_support=consumer.is_life_support if consumer else False,
            canonical_is_critical_infrastructure=(
                consumer.is_critical_infrastructure if consumer else False
            ),
            has_active_outage=cmd.meter_serial in open_outage_serials,
            has_hes_binding=binding is not None,
            feeder_id=feeder_id,
            feeder_moratorium_name=(
                feeder_moratoriums.get(feeder_id) if feeder_id is not None else None
            ),
            billing_snapshot=billing_snap,
        )
        elig = evaluate_meter_eligibility(context=elig_ctx, policy=policy)
        if not elig.eligible:
            terminal_status = elig.terminal_status or DeviceCommandStatus.FAILED
            completed_at = max(now_utc, cmd.dispatched_at_utc) if cmd.dispatched_at_utc else now_utc
            term_res = cmd.mark_terminal(
                status=terminal_status,
                reason_code=elig.reason_code,
                detail=elig.detail,
                completed_at_utc=completed_at,
                rule_evaluation_json=elig.rule_snapshot,
            )
            if term_res.is_err:
                err = term_res.unwrap_err()
                logger.error(
                    "disconnect_plan_ineligible_transition_failed",
                    batch_id=batch_id,
                    command_id=cmd.id,
                    current_status=cmd.status.value,
                    target_status=terminal_status.value,
                    error_code=err.code,
                    error=err.message,
                )
                continue
            term_cmd = term_res.unwrap()
            updated_commands.append(term_cmd)
            pre_terminal_commands.append(term_cmd)
            continue

        if binding is None:
            continue
        enriched = replace(
            cmd,
            service_point_code=sp_code,
            account_number=acct,
            hes_vendor=binding.hes_vendor,
            hes_connection_id=binding.source_connection_id,
            hes_device_id=binding.hes_device_id,
            outcome_reason_code=elig.reason_code,
            outcome_detail=elig.detail,
            rule_evaluation_json=elig.rule_snapshot,
        )
        updated_commands.append(enriched)
        group_key = (binding.hes_vendor, binding.source_connection_id)
        grouped_counts[group_key] = grouped_counts.get(group_key, 0) + 1

    return EvaluatedBatchCommands(
        updated_commands=tuple(updated_commands),
        pre_terminal_commands=tuple(pre_terminal_commands),
        grouped_counts=grouped_counts,
    )
