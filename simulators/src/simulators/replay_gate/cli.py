"""CLI entrypoint for the Temporal Replay Non-Determinism CI Gate."""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from collections.abc import Sequence
from pathlib import Path

from simulators.replay_gate.verifier import verify_history_directory


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="integrena-replay-gate",
        description="Replay archived golden Temporal workflow histories to detect non-determinism.",
    )
    parser.add_argument(
        "--history-dir",
        type=Path,
        required=True,
        help="Directory containing archived *.json Temporal workflow histories.",
    )
    parser.add_argument(
        "--require-all-workflows",
        action="store_true",
        help="Fail if any built-in Energy workflow lacks a passing golden history fixture.",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    res = asyncio.run(
        verify_history_directory(
            args.history_dir,
            require_all_workflows=bool(args.require_all_workflows),
        )
    )
    if res.is_err:
        err = res.unwrap_err()
        sys.stdout.write(
            json.dumps(
                {"all_passed": False, "error_code": err.code, "error_message": err.message},
                indent=2,
            )
            + "\n"
        )
        return 1
    report = res.unwrap()
    sys.stdout.write(json.dumps(report.to_json_dict(), indent=2) + "\n")
    return 0 if report.all_passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
