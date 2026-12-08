"""CLI entrypoint for running Integrena Storm Chaos & AMI Scale certifications."""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from collections.abc import Sequence
from pathlib import Path

from simulators.storm_chaos_bench.models import StormChaosConfig, StormChaosPreset
from simulators.storm_chaos_bench.runner import StormChaosBenchmarkRunner


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="integrena-storm-bench",
        description="Run Integrena concurrent Storm Outage + AMI Backfill chaos certification.",
    )
    parser.add_argument(
        "--preset",
        choices=[p.value for p in StormChaosPreset],
        default=StormChaosPreset.CI_FAST.value,
        help="Benchmark scale preset (default: ci).",
    )
    parser.add_argument(
        "--storm-events",
        type=int,
        default=None,
        help="Override number of synthetic Last-Gasp storm events.",
    )
    parser.add_argument(
        "--ami-meters",
        type=int,
        default=None,
        help="Override number of meters in simultaneous AMI backfill.",
    )
    parser.add_argument(
        "--ami-meters-per-batch",
        type=int,
        default=None,
        help="Override shard size (meters per Bronze drop) for bounded-RAM streaming.",
    )
    parser.add_argument(
        "--output-json",
        type=Path,
        default=None,
        help="Optional file path to write the certification JSON report.",
    )
    return parser


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    return _build_parser().parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    preset = StormChaosPreset(args.preset)
    base = StormChaosConfig.for_preset(preset)
    storm_events = args.storm_events if args.storm_events is not None else base.storm_event_count
    try:
        cfg = StormChaosConfig(
            storm_event_count=storm_events,
            storm_feeder_count=base.storm_feeder_count,
            storm_batch_size=base.storm_batch_size,
            storm_poison_pill_count=min(base.storm_poison_pill_count, max(0, storm_events)),
            storm_duplicate_count=min(base.storm_duplicate_count, max(0, storm_events)),
            ami_meter_count=args.ami_meters
            if args.ami_meters is not None
            else base.ami_meter_count,
            ami_meters_per_batch=(
                args.ami_meters_per_batch
                if args.ami_meters_per_batch is not None
                else base.ami_meters_per_batch
            ),
            ami_intervals_per_meter=base.ami_intervals_per_meter,
            ami_corrupt_rows=base.ami_corrupt_rows,
            ami_unknown_meter_rows=base.ami_unknown_meter_rows,
            ami_negative_non_solar_rows=base.ami_negative_non_solar_rows,
            ami_chunk_size=base.ami_chunk_size,
            storm_sla_p99_ms=base.storm_sla_p99_ms,
            max_peak_ram_mb=base.max_peak_ram_mb,
            verify_crash_recovery=base.verify_crash_recovery,
        )
    except ValueError as exc:
        parser.error(str(exc))

    report = asyncio.run(StormChaosBenchmarkRunner(cfg).run())
    payload = json.dumps(report.to_json_dict(), indent=2)
    if args.output_json is not None:
        args.output_json.parent.mkdir(parents=True, exist_ok=True)
        args.output_json.write_text(payload + "\n", encoding="utf-8")
    sys.stdout.write(payload + "\n")
    return 0 if report.sla_passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
