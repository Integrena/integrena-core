"""Shared CLI option parsing and environment merging for ``python -m worker``."""

from __future__ import annotations

import argparse
import math
import os
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum

from temporal import egress_task_queue


class WorkerMode(StrEnum):
    """Top-level worker execution mode."""

    TEMPORAL = "temporal"
    STREAM = "stream"


class WorkerTierOption(StrEnum):
    """Supported execution tiers for Temporal workers."""

    ALL = "all"
    CRITICAL = "critical"
    DEFAULT = "default"
    BATCH = "batch"


@dataclass(frozen=True)
class WorkerCliOptions:
    """Validated CLI & environment bootstrap options for any worker container process."""

    mode: WorkerMode = WorkerMode.TEMPORAL
    check_config: bool = False
    tier: WorkerTierOption = WorkerTierOption.DEFAULT
    egress_slug: str | None = None
    max_rps: float | None = None
    stream_trigger: str | None = None
    stream_topic: str | None = None
    stream_consumer_group: str | None = None
    enable_critical_worker: bool = False


def _add_shared_check_config_arg(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--check-config",
        action="store_true",
        help="Validate RuntimeSettings and exit 0 without opening external sockets.",
    )


def parse_worker_cli_args(
    argv: Sequence[str] | None = None,
    *,
    environ: Mapping[str, str] | None = None,
) -> WorkerCliOptions:
    """Parse ``python -m worker`` CLI flags merged cleanly with environment defaults."""
    env_map = os.environ if environ is None else environ
    parser = argparse.ArgumentParser(prog="python -m worker", add_help=True)
    subparsers = parser.add_subparsers(dest="mode", required=True)

    temporal_p = subparsers.add_parser(
        "temporal", help="Run Temporal tier or egress worker pool(s)."
    )
    _add_shared_check_config_arg(temporal_p)
    temporal_p.add_argument(
        "--tier",
        choices=[t.value for t in WorkerTierOption],
        default=None,
        help="Workload execution tier (all, critical, default, batch); overrides INTEGRENA_WORKER_TIER.",
    )
    temporal_p.add_argument(
        "--egress",
        default=None,
        help="Rate-limited egress worker for a connection slug; overrides INTEGRENA_EGRESS_SLUG.",
    )
    temporal_p.add_argument(
        "--max-rps",
        type=float,
        default=None,
        help="Optional egress activity rate limit (requests/sec); overrides INTEGRENA_EGRESS_MAX_RPS.",
    )

    stream_p = subparsers.add_parser(
        "stream",
        help="Run generic Pub/Sub bridge(s) for registered ModuleManifest stream triggers.",
    )
    _add_shared_check_config_arg(stream_p)
    stream_p.add_argument(
        "--trigger",
        default=env_map.get("INTEGRENA_STREAM_TRIGGER", "").strip() or None,
        help="Specific stream trigger name to run (omit to run all registered triggers).",
    )
    stream_p.add_argument(
        "--topic",
        default=env_map.get("INTEGRENA_STREAM_TOPIC", "").strip() or None,
        help="Optional override for the subscribed stream topic (requires single trigger).",
    )
    stream_p.add_argument(
        "--consumer-group",
        default=env_map.get("INTEGRENA_STREAM_CONSUMER_GROUP", "").strip() or None,
        help="Optional override for the Kafka consumer group ID (requires single trigger).",
    )
    stream_p.add_argument(
        "--enable-critical-worker",
        action="store_true",
        help="Optionally co-host a Temporal critical-tier worker alongside the stream bridge.",
    )

    args = parser.parse_args(list(argv) if argv is not None else None)
    mode = WorkerMode(str(args.mode))

    if mode is WorkerMode.STREAM:
        raw_trigger = args.trigger
        trigger_name = (
            raw_trigger.strip().lower()
            if isinstance(raw_trigger, str) and raw_trigger.strip()
            else None
        )
        topic_override = (
            args.topic.strip() if isinstance(args.topic, str) and args.topic.strip() else None
        )
        group_override = (
            args.consumer_group.strip()
            if isinstance(args.consumer_group, str) and args.consumer_group.strip()
            else None
        )
        return WorkerCliOptions(
            mode=WorkerMode.STREAM,
            check_config=bool(args.check_config),
            stream_trigger=trigger_name,
            stream_topic=topic_override,
            stream_consumer_group=group_override,
            enable_critical_worker=bool(args.enable_critical_worker),
        )

    explicit_tier = args.tier is not None
    explicit_egress = args.egress is not None
    if explicit_tier and explicit_egress:
        raise ValueError("Cannot specify both --tier and --egress on the same worker process.")

    egress_slug: str | None = None
    tier: WorkerTierOption = WorkerTierOption.DEFAULT

    if explicit_tier:
        tier = WorkerTierOption(str(args.tier).strip().lower())
    elif explicit_egress:
        raw_egress = str(args.egress).strip().lower()
        egress_task_queue(raw_egress)
        egress_slug = raw_egress
    else:
        raw_env_tier = env_map.get("INTEGRENA_WORKER_TIER", "").strip().lower()
        raw_env_egress = env_map.get("INTEGRENA_EGRESS_SLUG", "").strip().lower()
        if raw_env_tier and raw_env_egress:
            raise ValueError(
                "Cannot set both INTEGRENA_WORKER_TIER and INTEGRENA_EGRESS_SLUG in the "
                "environment; pass --tier or --egress explicitly or unset one."
            )
        if raw_env_egress:
            egress_task_queue(raw_env_egress)
            egress_slug = raw_env_egress
        elif raw_env_tier:
            tier = WorkerTierOption(raw_env_tier)

    max_rps: float | None = args.max_rps
    if max_rps is None:
        raw_rps = env_map.get("INTEGRENA_EGRESS_MAX_RPS", "").strip()
        if raw_rps:
            max_rps = float(raw_rps)
    if max_rps is not None and (not math.isfinite(max_rps) or max_rps <= 0):
        raise ValueError("max_rps must be a finite number > 0 when specified.")

    return WorkerCliOptions(
        mode=WorkerMode.TEMPORAL,
        check_config=bool(args.check_config),
        tier=tier,
        egress_slug=egress_slug,
        max_rps=max_rps,
    )


__all__ = [
    "WorkerCliOptions",
    "WorkerMode",
    "WorkerTierOption",
    "parse_worker_cli_args",
]
