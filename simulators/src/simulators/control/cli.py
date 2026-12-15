"""CLI entrypoint for inspecting and controlling running Integrena utility component simulators."""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Sequence
from urllib.parse import quote

import httpx

from simulators.common.operating_mode import ComponentPreset, HealthProfile, LoadProfile


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="integrena-sim-ctl",
        description="Control and inspect Integrena Utility Component Simulators over HTTP.",
    )
    parser.add_argument(
        "--base-url",
        default="http://127.0.0.1:9100",
        help="Base URL of the local simulator server (default: http://127.0.0.1:9100).",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("status", help="List status snapshots for all simulator components.")
    sub.add_parser(
        "reconcile", help="Fetch the zero-loss and idempotency reconciliation scorecard."
    )
    sub.add_parser(
        "reset", help="Deterministically reset all simulator components and asset world."
    )

    set_cmd = sub.add_parser("set", help="Update LoadProfile/HealthProfile for one component.")
    set_cmd.add_argument(
        "component_id",
        help="Component ID (e.g. hes_landis_gyr, cis_sap_isu, oms_core).",
    )
    set_cmd.add_argument("--load", choices=[p.value for p in LoadProfile], default=None)
    set_cmd.add_argument("--health", choices=[p.value for p in HealthProfile], default=None)
    set_cmd.add_argument("--preset", choices=[p.value for p in ComponentPreset], default=None)
    set_cmd.add_argument("--events-per-minute", type=int, default=None)
    set_cmd.add_argument("--batch-size", type=int, default=None)
    set_cmd.add_argument("--page-size", type=int, default=None)
    set_cmd.add_argument("--webhook-url", default=None)
    set_cmd.add_argument(
        "--webhook-secret-env",
        default=None,
        help="Name of environment variable holding the HMAC webhook signing secret (avoids argv exposure).",
    )

    tick_cmd = sub.add_parser("tick", help="Execute one deterministic emit_tick() on a component.")
    tick_cmd.add_argument("component_id", help="Component ID to tick.")
    return parser


def main(
    argv: Sequence[str] | None = None,
    *,
    transport: httpx.BaseTransport | None = None,
) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    base = str(args.base_url).rstrip("/")

    try:
        with httpx.Client(base_url=base, timeout=15.0, transport=transport) as client:
            if args.command == "status":
                resp = client.get("/sim/components")
            elif args.command == "reconcile":
                resp = client.get("/sim/reconcile")
            elif args.command == "reset":
                resp = client.post("/sim/reset")
            elif args.command == "tick":
                safe_id = quote(str(args.component_id), safe="")
                resp = client.post(f"/sim/components/{safe_id}/tick")
            else:
                safe_id = quote(str(args.component_id), safe="")
                body: dict[str, object] = {}
                if args.load is not None:
                    body["load_profile"] = args.load
                if args.health is not None:
                    body["health_profile"] = args.health
                if args.preset is not None:
                    body["preset"] = args.preset
                if args.events_per_minute is not None:
                    body["events_per_minute"] = args.events_per_minute
                if args.batch_size is not None:
                    body["batch_size"] = args.batch_size
                if args.page_size is not None:
                    body["page_size"] = args.page_size
                if args.webhook_url is not None:
                    body["target_webhook_url"] = args.webhook_url
                if args.webhook_secret_env is not None:
                    env_name = str(args.webhook_secret_env).strip()
                    secret_val = os.environ.get(env_name)
                    if not secret_val:
                        parser.error(f"Environment variable '{env_name}' is not set or empty.")
                    body["webhook_secret"] = secret_val
                resp = client.patch(f"/sim/components/{safe_id}", json=body)
    except httpx.HTTPError as exc:
        sys.stderr.write(f"error: request to {base} failed: {exc}\n")
        return 1

    try:
        rendered = json.dumps(resp.json(), indent=2)
    except ValueError:
        rendered = resp.text
    sys.stdout.write(rendered + "\n")
    return 0 if 200 <= resp.status_code < 300 else 1


if __name__ == "__main__":
    raise SystemExit(main())
