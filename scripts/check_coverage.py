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
    PackageCoverageTarget("seedwork", "platform/seedwork/src/", 90.0),
    PackageCoverageTarget("canonical", "packages/canonical/src/", 90.0),
    PackageCoverageTarget("energy-store", "packages/energy_store/src/", 80.0),
    PackageCoverageTarget("ami", "packages/ami/src/", 80.0),
    PackageCoverageTarget("connectors", "packages/connectors/src/", 80.0),
    PackageCoverageTarget("energy", "solutions/energy/src/", 80.0),
    PackageCoverageTarget("config", "platform/config/src/", 80.0),
    PackageCoverageTarget("observability", "platform/observability/src/", 80.0),
    PackageCoverageTarget("secret-store", "platform/secret_store/src/", 80.0),
    PackageCoverageTarget("security", "platform/security/src/", 80.0),
    PackageCoverageTarget("authz-domain", "platform/authz/src/authz/domain/", 90.0),
    PackageCoverageTarget("authz", "platform/authz/src/", 80.0),
    PackageCoverageTarget("database", "platform/database/src/", 80.0),
    PackageCoverageTarget("pubsub", "platform/pubsub/src/", 80.0),
    PackageCoverageTarget("temporal", "platform/temporal/src/", 80.0),
    PackageCoverageTarget("strace", "platform/strace/src/", 80.0),
    PackageCoverageTarget("replay", "platform/replay/src/", 80.0),
    PackageCoverageTarget("api", "apps/api/src/", 80.0),
    PackageCoverageTarget("worker", "apps/worker/src/", 80.0),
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
