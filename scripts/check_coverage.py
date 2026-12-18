"""Enforces per-package branch + statement coverage (>=90% pure domain, >=80% all packages)."""

from __future__ import annotations

import json
import sys
from dataclasses import dataclass
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[1]


@dataclass(frozen=True)
class PackageCoverageTarget:
    """Per-package minimum combined statement + branch coverage threshold."""

    name: str
    src_prefix: str
    min_percent: float


_TARGETS: tuple[PackageCoverageTarget, ...] = (
    PackageCoverageTarget("seedwork", "core/platform/seedwork/src/", 90.0),
    PackageCoverageTarget("config", "core/platform/config/src/", 80.0),
    PackageCoverageTarget("observability", "core/platform/observability/src/", 80.0),
    PackageCoverageTarget("secret-store", "core/platform/secret_store/src/", 80.0),
    PackageCoverageTarget("security", "core/platform/security/src/", 80.0),
    PackageCoverageTarget("authz-domain", "core/platform/authz/src/authz/domain/", 90.0),
    PackageCoverageTarget("authz", "core/platform/authz/src/", 80.0),
    PackageCoverageTarget("database", "core/platform/database/src/", 80.0),
    PackageCoverageTarget("pubsub", "core/platform/pubsub/src/", 80.0),
    PackageCoverageTarget("temporal", "core/platform/temporal/src/", 80.0),
    PackageCoverageTarget("strace", "core/platform/strace/src/", 80.0),
    PackageCoverageTarget("replay", "core/platform/replay/src/", 80.0),
    # Ratchet floor for core/platform/notification (tracked in TECHNICAL_DEBT.md to raise to 90%/80%)
    PackageCoverageTarget(
        "notification-domain", "core/platform/notification/src/notification/domain/", 85.0
    ),
    PackageCoverageTarget("notification", "core/platform/notification/src/", 65.0),
    PackageCoverageTarget("audit", "core/platform/audit/src/", 80.0),
    PackageCoverageTarget("connections", "core/platform/connections/src/", 80.0),
    PackageCoverageTarget("delivery-ledger", "core/platform/delivery_ledger/src/", 80.0),
    PackageCoverageTarget("entity-map", "core/platform/entity_map/src/", 80.0),
    PackageCoverageTarget("webhooks", "core/platform/webhooks/src/", 80.0),
    PackageCoverageTarget("policies", "core/platform/policies/src/", 80.0),
    PackageCoverageTarget("plugins", "core/platform/plugins/src/", 80.0),
    PackageCoverageTarget("http-api", "core/platform/http_api/src/", 80.0),
    PackageCoverageTarget("storage", "core/platform/storage/src/", 80.0),
    PackageCoverageTarget("sftp", "core/platform/sftp/src/", 80.0),
    PackageCoverageTarget("http-client", "core/platform/http_client/src/", 80.0),
    PackageCoverageTarget("olap", "core/platform/olap/src/", 80.0),
    PackageCoverageTarget("energy-canonical", "solutions/energy/canonical/src/", 90.0),
    PackageCoverageTarget("energy-store", "solutions/energy/store/src/", 80.0),
    PackageCoverageTarget("energy-ami", "solutions/energy/ami/src/", 80.0),
    PackageCoverageTarget("energy-connectors", "solutions/energy/connectors/src/", 80.0),
    PackageCoverageTarget("energy-workflows", "solutions/energy/workflows/src/", 80.0),
    PackageCoverageTarget("energy-api-plugin", "solutions/energy/api_plugin/src/", 80.0),
    PackageCoverageTarget("energy-worker-plugin", "solutions/energy/worker_plugin/src/", 80.0),
    PackageCoverageTarget("api", "core/services/api/src/", 80.0),
    PackageCoverageTarget("worker", "core/services/worker/src/", 80.0),
    PackageCoverageTarget("simulators", "simulators/src/", 80.0),
)


def main() -> int:
    report_path = _REPO_ROOT / "coverage.json"
    if not report_path.is_file():
        sys.stderr.write(
            "ERROR: coverage.json not found. Run pytest with --cov-report=json first.\n"
        )
        return 1

    raw = json.loads(report_path.read_text(encoding="utf-8"))
    files_data: dict[str, dict[str, dict[str, int]]] = raw.get("files", {})
    failed = False

    for target in _TARGETS:
        covered_units = 0
        total_units = 0
        for rel_path, metrics in files_data.items():
            normalized = rel_path.replace("\\", "/")
            if normalized.startswith(target.src_prefix):
                summary = metrics["summary"]
                covered_units += int(summary["covered_lines"]) + int(
                    summary.get("covered_branches", 0)
                )
                total_units += int(summary["num_statements"]) + int(summary.get("num_branches", 0))

        if total_units == 0:
            sys.stdout.write(
                f"[FAIL] {target.name}: 0 statements/branches measured "
                f"(prefix '{target.src_prefix}' matched no files in coverage.json)\n"
            )
            failed = True
            continue

        pct = (covered_units / total_units) * 100.0
        status = "PASS" if pct >= target.min_percent else "FAIL"
        sys.stdout.write(
            f"[{status}] {target.name}: {pct:.1f}% "
            f"({covered_units}/{total_units} lines+branches; min {target.min_percent:.0f}%)\n"
        )
        if pct < target.min_percent:
            failed = True

    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
