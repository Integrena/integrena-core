"""Enterprise local developer DX helper CLI (ensure-env, wait-infra, preflight, status, summary).

Zero shell=True, zero stdlib logging, zero print(); derives local probe endpoints directly from
``.env`` (Single Source of Truth) so ``pnpm infra:up`` blocks until every container and OIDC realm
is live and ``pnpm dev`` fails fast in <1s with clear remediation when local prerequisites are down.
"""

from __future__ import annotations

import argparse
import shutil
import socket
import sys
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from urllib.parse import ParseResult, urlparse

import httpx

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_ENV_PATH = REPO_ROOT / ".env"
DEFAULT_ENV_EXAMPLE_PATH = REPO_ROOT / ".env.example"
DEFAULT_VENV_PYTHON_PATH = REPO_ROOT / ".venv" / "bin" / "python"
DEFAULT_SECRETS_DIR = "/tmp/integrena-secrets"
_LOOPBACK_HOST = "127.0.0.1"


class LocalDevCommand(StrEnum):
    """Supported subcommands for the Integrena local developer CLI."""

    ENSURE_ENV = "ensure-env"
    WAIT_INFRA = "wait-infra"
    PREFLIGHT = "preflight"
    STATUS = "status"
    SUMMARY = "summary"


class ProbeKind(StrEnum):
    """Supported local service readiness probe mechanisms."""

    TCP = "TCP"
    HTTP_OK = "HTTP_OK"


class EnvEnsureStatus(StrEnum):
    """First-class outcome of ensuring a local ``.env`` file exists."""

    CREATED = "CREATED"
    ALREADY_EXISTS = "ALREADY_EXISTS"
    TEMPLATE_MISSING = "TEMPLATE_MISSING"


@dataclass(frozen=True)
class LocalDevCliArgs:
    """Strictly typed parsed CLI arguments for ``local_dev.py``."""

    command: LocalDevCommand
    timeout_seconds: float


@dataclass(frozen=True)
class LocalServiceProbe:
    """Declarative readiness probe for a local Docker infra or dev application endpoint."""

    name: str
    kind: ProbeKind
    host: str
    port: int
    scheme: str = "http"
    http_path: str | None = None
    required_for_dev: bool = True
    display_url: str = ""


type ProbeEvaluator = Callable[[LocalServiceProbe, float], bool]


def load_env_file(env_path: Path) -> dict[str, str]:
    """Parse a standard ``KEY=VALUE`` ``.env`` file without importing external libraries."""
    if not env_path.is_file():
        return {}
    parsed: dict[str, str] = {}
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        clean_key = key.strip()
        clean_value = value.strip()
        if (
            len(clean_value) >= 2
            and clean_value[0] == clean_value[-1]
            and clean_value[0] in {"'", '"'}
        ):
            clean_value = clean_value[1:-1]
        if clean_key:
            parsed[clean_key] = clean_value
    return parsed


def _probe_host(raw_host: str | None) -> str:
    if not raw_host or raw_host == "localhost":
        return _LOOPBACK_HOST
    return raw_host


def _safe_port(parsed: ParseResult, default_port: int) -> int:
    try:
        return parsed.port if parsed.port is not None else default_port
    except ValueError:
        return default_port


def _display_host_port(host: str, port: int) -> str:
    shown_host = "localhost" if host == _LOOPBACK_HOST else host
    return f"{shown_host}:{port}"


def _parse_host_port(
    raw_value: str | None,
    *,
    default_host: str = _LOOPBACK_HOST,
    default_port: int,
) -> tuple[str, int]:
    if not raw_value:
        return default_host, default_port
    candidate = raw_value.split(",", 1)[0].strip()
    parsed = urlparse(candidate if "://" in candidate else f"tcp://{candidate}")
    host = _probe_host(parsed.hostname) if parsed.hostname else default_host
    port = _safe_port(parsed, default_port)
    return host, port


def _parse_http_endpoint(
    raw_url: str | None,
    *,
    default_url: str,
    suffix_path: str,
) -> tuple[str, str, int, str, str]:
    base = (raw_url or default_url).strip().rstrip("/")
    parsed = urlparse(base if "://" in base else f"http://{base}")
    scheme = parsed.scheme if parsed.scheme in {"http", "https"} else "http"
    host = _probe_host(parsed.hostname)
    default_port = 443 if scheme == "https" else 80
    port = _safe_port(parsed, default_port)
    base_path = parsed.path.rstrip("/")
    full_path = f"{base_path}{suffix_path}" if suffix_path.startswith("/") else suffix_path
    return scheme, host, port, full_path, base


def build_local_probes(
    env_vars: Mapping[str, str],
) -> tuple[tuple[LocalServiceProbe, ...], tuple[LocalServiceProbe, ...]]:
    """Derive infrastructure and dev-application readiness probes from ``.env``."""
    pg_host, pg_port = _parse_host_port(env_vars.get("INTEGRENA_DATABASE_URL"), default_port=5432)
    temporal_host, temporal_port = _parse_host_port(
        env_vars.get("INTEGRENA_TEMPORAL_ADDRESS"), default_port=7233
    )
    rustfs_scheme, rustfs_host, rustfs_port, rustfs_path, rustfs_base = _parse_http_endpoint(
        env_vars.get("INTEGRENA_OBJECT_STORE_ENDPOINT"),
        default_url="http://localhost:9000",
        suffix_path="/health",
    )
    oidc_scheme, oidc_host, oidc_port, oidc_path, oidc_base = _parse_http_endpoint(
        env_vars.get("INTEGRENA_OIDC_ISSUER_URL"),
        default_url="http://localhost:8088/realms/integrena",
        suffix_path="/.well-known/openid-configuration",
    )
    kafka_host, kafka_port = _parse_host_port(
        env_vars.get("INTEGRENA_KAFKA_BOOTSTRAP_SERVERS"), default_port=19092
    )
    api_scheme, api_host, api_port, api_path, api_base = _parse_http_endpoint(
        env_vars.get("VITE_API_PROXY_TARGET"),
        default_url="http://127.0.0.1:8000",
        suffix_path="/healthz",
    )
    web_host, web_port = _parse_host_port(env_vars.get("VITE_OIDC_REDIRECT_URI"), default_port=5173)
    web_display = (env_vars.get("VITE_OIDC_REDIRECT_URI") or "http://localhost:5173").rstrip("/")

    infra_probes: tuple[LocalServiceProbe, ...] = (
        LocalServiceProbe(
            name="PostgreSQL 16",
            kind=ProbeKind.TCP,
            host=pg_host,
            port=pg_port,
            required_for_dev=True,
            display_url=_display_host_port(pg_host, pg_port),
        ),
        LocalServiceProbe(
            name="Temporal Server",
            kind=ProbeKind.TCP,
            host=temporal_host,
            port=temporal_port,
            required_for_dev=True,
            display_url=_display_host_port(temporal_host, temporal_port),
        ),
        LocalServiceProbe(
            name="RustFS (S3)",
            kind=ProbeKind.HTTP_OK,
            scheme=rustfs_scheme,
            host=rustfs_host,
            port=rustfs_port,
            http_path=rustfs_path,
            required_for_dev=True,
            display_url=f"{rustfs_base} (console :9001)",
        ),
        LocalServiceProbe(
            name="Keycloak OIDC",
            kind=ProbeKind.HTTP_OK,
            scheme=oidc_scheme,
            host=oidc_host,
            port=oidc_port,
            http_path=oidc_path,
            required_for_dev=True,
            display_url=oidc_base,
        ),
        LocalServiceProbe(
            name="Redpanda (Kafka)",
            kind=ProbeKind.TCP,
            host=kafka_host,
            port=kafka_port,
            required_for_dev=False,
            display_url=_display_host_port(kafka_host, kafka_port),
        ),
        LocalServiceProbe(
            name="SFTPGo (Local)",
            kind=ProbeKind.TCP,
            host=_LOOPBACK_HOST,
            port=2022,
            required_for_dev=False,
            display_url="localhost:2022 (admin :8085)",
        ),
    )

    app_probes: tuple[LocalServiceProbe, ...] = (
        LocalServiceProbe(
            name="Operations API",
            kind=ProbeKind.HTTP_OK,
            scheme=api_scheme,
            host=api_host,
            port=api_port,
            http_path=api_path,
            required_for_dev=False,
            display_url=f"{api_base}/docs",
        ),
        LocalServiceProbe(
            name="Utility Simulators",
            kind=ProbeKind.HTTP_OK,
            host=_LOOPBACK_HOST,
            port=9100,
            http_path="/health",
            required_for_dev=False,
            display_url="http://127.0.0.1:9100",
        ),
        LocalServiceProbe(
            name="Cockpit Web UI",
            kind=ProbeKind.TCP,
            host=web_host,
            port=web_port,
            required_for_dev=False,
            display_url=web_display,
        ),
    )
    return infra_probes, app_probes


CORE_INFRA_PROBES, DEV_APP_PROBES = build_local_probes({})


def ensure_env_file(
    *,
    env_path: Path = DEFAULT_ENV_PATH,
    example_path: Path = DEFAULT_ENV_EXAMPLE_PATH,
) -> EnvEnsureStatus:
    """Create ``.env`` from ``.env.example`` when missing without raising on expected absence."""
    if env_path.is_file():
        return EnvEnsureStatus.ALREADY_EXISTS
    if not example_path.is_file():
        return EnvEnsureStatus.TEMPLATE_MISSING
    shutil.copyfile(example_path, env_path)
    return EnvEnsureStatus.CREATED


def evaluate_probe(probe: LocalServiceProbe, timeout_seconds: float = 1.0) -> bool:
    """Execute a bounded local TCP or HTTP(S) 2xx probe."""
    if probe.kind is ProbeKind.TCP:
        try:
            with socket.create_connection((probe.host, probe.port), timeout=timeout_seconds):
                return True
        except OSError:
            return False

    path = probe.http_path or "/"
    url = f"{probe.scheme}://{probe.host}:{probe.port}{path}"
    try:
        resp = httpx.get(url, timeout=timeout_seconds, follow_redirects=False)
        return 200 <= resp.status_code < 300
    except (httpx.HTTPError, TimeoutError, OSError):
        return False


def wait_for_probes(
    probes: Sequence[LocalServiceProbe],
    *,
    timeout_seconds: float = 90.0,
    poll_interval_seconds: float = 1.5,
    evaluator: ProbeEvaluator = evaluate_probe,
    clock_fn: Callable[[], float] = time.monotonic,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> tuple[bool, tuple[str, ...]]:
    """Block until every probe succeeds or ``timeout_seconds`` elapses."""
    deadline = clock_fn() + timeout_seconds
    pending: list[LocalServiceProbe] = list(probes)
    while pending:
        still_waiting = [p for p in pending if not evaluator(p, 1.5)]
        if not still_waiting:
            return True, ()
        if clock_fn() >= deadline:
            return False, tuple(p.name for p in still_waiting)
        pending = still_waiting
        sleep_fn(poll_interval_seconds)
    return True, ()


def run_preflight(
    *,
    env_path: Path = DEFAULT_ENV_PATH,
    venv_python_path: Path = DEFAULT_VENV_PYTHON_PATH,
    env_vars: Mapping[str, str] | None = None,
    probes: Sequence[LocalServiceProbe] | None = None,
    evaluator: ProbeEvaluator = evaluate_probe,
) -> tuple[bool, tuple[str, ...]]:
    """Fast (<1s) preflight check executed before launching Turborepo dev servers."""
    issues: list[str] = []
    if not venv_python_path.is_file():
        issues.append("Python virtual environment (.venv) is missing (run: pnpm setup)")

    resolved_env = env_vars if env_vars is not None else load_env_file(env_path)
    if not env_path.is_file():
        issues.append(".env file is missing (run: pnpm infra:up)")

    secrets_dir = Path(resolved_env.get("INTEGRENA_SECRETS_DIR") or DEFAULT_SECRETS_DIR)
    if not secrets_dir.is_dir():
        issues.append(
            f"Local secrets directory ({secrets_dir}) is missing (run: pnpm infra:up or pnpm db:seed)"
        )

    effective_probes = probes if probes is not None else build_local_probes(resolved_env)[0]
    for probe in effective_probes:
        if not probe.required_for_dev:
            continue
        if not evaluator(probe, 0.75):
            issues.append(f"{probe.name} ({probe.display_url}) is not reachable")
    return len(issues) == 0, tuple(issues)


def format_status_table(
    *,
    infra_probes: Sequence[LocalServiceProbe] = CORE_INFRA_PROBES,
    app_probes: Sequence[LocalServiceProbe] = DEV_APP_PROBES,
    evaluator: ProbeEvaluator = evaluate_probe,
) -> str:
    """Render a clean human-readable local stack status table."""
    lines = ["Integrena Local Utility Cell Status", "=" * 68]
    for section_label, probes in (("Infrastructure", infra_probes), ("Dev Services", app_probes)):
        lines.append(f"\n[{section_label}]")
        for probe in probes:
            up = evaluator(probe, 0.5)
            marker = "UP  " if up else "DOWN"
            lines.append(f"  {marker}  {probe.name:<20} {probe.display_url}")
    lines.append("")
    return "\n".join(lines)


def format_ready_summary(env_vars: Mapping[str, str] | None = None) -> str:
    """Render the post-bootstrap / post-infra:up developer quick reference."""
    resolved = env_vars or {}
    web_url = (resolved.get("VITE_OIDC_REDIRECT_URI") or "http://localhost:5173").rstrip("/")
    api_url = (resolved.get("VITE_API_PROXY_TARGET") or "http://127.0.0.1:8000").rstrip("/")
    oidc_url = (resolved.get("INTEGRENA_OIDC_ISSUER_URL") or "http://localhost:8088").rstrip("/")
    return "\n".join(
        [
            "",
            "Integrena Local Utility Cell Ready",
            "=" * 68,
            "  Start all dev servers:  pnpm dev",
            "  Start Cockpit UI only:  pnpm ui",
            "  Check local ports:      pnpm status",
            "  Debug Temporal Web UI:  pnpm debug:temporal  (http://localhost:8233)",
            "",
            f"  Cockpit Web UI:         {web_url}",
            f"  Operations API Docs:    {api_url}/docs",
            "  Utility Simulators:     http://127.0.0.1:9100",
            "  RustFS Console:         http://localhost:9001  (rustfsadmin / rustfsadmin)",
            f"  Keycloak OIDC (Local):  {oidc_url}  (admin / admin_local)",
            "",
            "  Dev Cockpit Accounts (password: integrena123):",
            "    - admin@utility.local     (Admin + Auditor + Operator + Viewer)",
            "    - operator@utility.local  (Operator + Viewer, div_north)",
            "    - viewer@utility.local    (Read-Only Viewer, div_south)",
            "=" * 68,
            "",
        ]
    )


def parse_cli_args(argv: Sequence[str] | None = None) -> LocalDevCliArgs:
    """Parse CLI arguments into a strictly typed frozen DTO."""
    parser = argparse.ArgumentParser(
        prog="integrena-local-dev",
        description="Integrena local development lifecycle helper.",
    )
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser(
        LocalDevCommand.ENSURE_ENV.value,
        help="Copy .env.example to .env if missing.",
    )
    wait_parser = sub.add_parser(
        LocalDevCommand.WAIT_INFRA.value,
        help="Wait for Postgres, Temporal, RustFS, and Keycloak OIDC realm.",
    )
    wait_parser.add_argument("--timeout", type=float, default=90.0)
    sub.add_parser(
        LocalDevCommand.PREFLIGHT.value,
        help="Fast <1s check verifying local infra before pnpm dev.",
    )
    sub.add_parser(
        LocalDevCommand.STATUS.value,
        help="Display live UP/DOWN status for local infra and dev ports.",
    )
    sub.add_parser(
        LocalDevCommand.SUMMARY.value,
        help="Print local URLs and dev operator credentials.",
    )
    namespace = parser.parse_args(argv)
    command = LocalDevCommand(str(namespace.command))
    timeout_raw = namespace.timeout if command is LocalDevCommand.WAIT_INFRA else 90.0
    return LocalDevCliArgs(command=command, timeout_seconds=float(timeout_raw))


def main(
    argv: Sequence[str] | None = None,
    *,
    env_path: Path = DEFAULT_ENV_PATH,
    example_path: Path = DEFAULT_ENV_EXAMPLE_PATH,
    venv_python_path: Path = DEFAULT_VENV_PYTHON_PATH,
    evaluator: ProbeEvaluator = evaluate_probe,
) -> int:
    cli_args = parse_cli_args(argv)
    if cli_args.command is LocalDevCommand.ENSURE_ENV:
        status = ensure_env_file(env_path=env_path, example_path=example_path)
        if status is EnvEnsureStatus.CREATED:
            sys.stdout.write("Created .env from .env.example\n")
            return 0
        if status is EnvEnsureStatus.ALREADY_EXISTS:
            return 0
        sys.stderr.write(f"Missing template configuration file: {example_path}\n")
        return 1

    env_vars = load_env_file(env_path)
    infra_probes, app_probes = build_local_probes(env_vars)

    if cli_args.command is LocalDevCommand.WAIT_INFRA:
        required = tuple(p for p in infra_probes if p.required_for_dev)
        ok, missing = wait_for_probes(
            required,
            timeout_seconds=cli_args.timeout_seconds,
            evaluator=evaluator,
        )
        if not ok:
            sys.stderr.write(
                f"Timed out waiting for local infrastructure: {', '.join(missing)}.\n"
                "Inspect container logs with: pnpm infra:logs\n"
            )
            return 1
        sys.stdout.write("Core local infrastructure is healthy and ready.\n")
        return 0

    if cli_args.command is LocalDevCommand.PREFLIGHT:
        ok, issues = run_preflight(
            env_path=env_path,
            venv_python_path=venv_python_path,
            env_vars=env_vars,
            probes=infra_probes,
            evaluator=evaluator,
        )
        if not ok:
            sys.stderr.write("Local Utility Cell preflight failed:\n")
            for issue in issues:
                sys.stderr.write(f"  - {issue}\n")
            sys.stderr.write("\nStart local infrastructure first:\n  pnpm infra:up\n")
            return 1
        return 0

    if cli_args.command is LocalDevCommand.STATUS:
        sys.stdout.write(
            format_status_table(
                infra_probes=infra_probes,
                app_probes=app_probes,
                evaluator=evaluator,
            )
        )
        return 0

    sys.stdout.write(format_ready_summary(env_vars))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
