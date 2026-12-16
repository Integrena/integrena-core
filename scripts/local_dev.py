"""Enterprise local developer DX helper CLI (ensure-env, infra-up, infra-restart, wait-infra, preflight, status, summary).

Zero shell=True, zero stdlib logging, zero print(); derives local probe endpoints and required
host ports directly from ``.env`` (Single Source of Truth) so ``pnpm infra:up`` is strictly
idempotent (instant no-op when containers, probes, secrets, and DB schema are already ready,
automatic orphan cleanup, clear foreign-container and local-host port-conflict diagnostics)
and ``pnpm dev`` fails fast in <1s when local prerequisites are down.
"""

from __future__ import annotations

import argparse
import re
import shutil
import socket
import subprocess
import sys
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from urllib.parse import ParseResult, urlparse

import httpx

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_COMPOSE_FILE = REPO_ROOT / "docker" / "docker-compose.local.yml"
DEFAULT_ENV_PATH = REPO_ROOT / ".env"
DEFAULT_ENV_EXAMPLE_PATH = REPO_ROOT / ".env.example"
DEFAULT_VENV_PYTHON_PATH = REPO_ROOT / ".venv" / "bin" / "python"
DEFAULT_SECRETS_DIR = "/tmp/integrena-secrets"
_LOOPBACK_HOST = "127.0.0.1"
_PROBE_TIMEOUT_SECONDS = 2.0
_HOST_PORT_RE = re.compile(r"(?:[0-9a-fA-F.:*\[\]]+):(\d+)(?:-(\d+))?->")

CORE_COMPOSE_SERVICES: frozenset[str] = frozenset(
    {"postgres", "temporal", "redpanda", "rustfs", "sftpgo", "keycloak"}
)
ANALYTICS_COMPOSE_SERVICES: frozenset[str] = frozenset({"polaris", "clickhouse"})
OBSERVABILITY_COMPOSE_SERVICES: frozenset[str] = frozenset({"openobserve", "otel-collector"})
FULL_COMPOSE_SERVICES: frozenset[str] = (
    CORE_COMPOSE_SERVICES
    | ANALYTICS_COMPOSE_SERVICES
    | OBSERVABILITY_COMPOSE_SERVICES
    | frozenset({"temporal-ui"})
)
_FULL_ONLY_AUXILIARY_PORTS: tuple[int, ...] = (8233,)
REQUIRED_SCHEMA_TABLES: tuple[str, ...] = (
    "alembic_version",
    "connections",
    "connection_entities",
    "connection_oauth_tokens",
    "sync_runs",
    "raw_event_audit",
    "delivery_ledger",
    "consumers",
    "premises",
    "service_points",
    "meter_assets",
    "meter_hes_bindings",
    "grid_topology",
    "batch_manifests",
    "outages",
    "notification_routes",
    "notification_records",
    "notification_deliveries",
    "webhook_endpoints",
    "webhook_event_routes",
    "disconnect_policies",
    "utility_calendar_events",
    "device_command_batches",
    "device_commands",
)


class LocalDevCommand(StrEnum):
    """Supported subcommands for the Integrena local developer CLI."""

    ENSURE_ENV = "ensure-env"
    INFRA_UP = "infra-up"
    INFRA_RESTART = "infra-restart"
    WAIT_INFRA = "wait-infra"
    PREFLIGHT = "preflight"
    STATUS = "status"
    SUMMARY = "summary"


class ProbeKind(StrEnum):
    """Supported local service readiness probe mechanisms."""

    TCP = "TCP"
    HTTP_OK = "HTTP_OK"


class InfraProfile(StrEnum):
    """Workload-oriented Docker Compose infrastructure profile for the local Utility Cell."""

    CORE = "core"
    ANALYTICS = "analytics"
    OBSERVABILITY = "observability"
    FULL = "full"


def expected_services_for_profile(profile: InfraProfile) -> frozenset[str]:
    """Return the exact Docker Compose services required for ``profile``."""
    if profile is InfraProfile.ANALYTICS:
        return CORE_COMPOSE_SERVICES | ANALYTICS_COMPOSE_SERVICES
    if profile is InfraProfile.OBSERVABILITY:
        return CORE_COMPOSE_SERVICES | OBSERVABILITY_COMPOSE_SERVICES
    if profile is InfraProfile.FULL:
        return FULL_COMPOSE_SERVICES
    return CORE_COMPOSE_SERVICES


class ProbeTier(StrEnum):
    """Declarative readiness tier determining when a probe is mandatory."""

    CORE = "CORE"
    ANALYTICS = "ANALYTICS"
    OBSERVABILITY = "OBSERVABILITY"
    OPTIONAL = "OPTIONAL"


class EnvEnsureStatus(StrEnum):
    """First-class outcome of ensuring a local ``.env`` file exists."""

    CREATED = "CREATED"
    ALREADY_EXISTS = "ALREADY_EXISTS"
    TEMPLATE_MISSING = "TEMPLATE_MISSING"


class SchemaReadinessStatus(StrEnum):
    """First-class outcome of checking whether local PostgreSQL matches required tables."""

    READY = "READY"
    STALE_SCHEMA = "STALE_SCHEMA"
    UNREACHABLE = "UNREACHABLE"


@dataclass(frozen=True)
class LocalDevCliArgs:
    """Strictly typed parsed CLI arguments for ``local_dev.py``."""

    command: LocalDevCommand
    timeout_seconds: float
    profile: InfraProfile = InfraProfile.CORE


@dataclass(frozen=True)
class LocalServiceProbe:
    """Declarative readiness probe for a local Docker infra or dev application endpoint."""

    name: str
    kind: ProbeKind
    host: str
    port: int
    tier: ProbeTier = ProbeTier.CORE
    scheme: str = "http"
    http_path: str | None = None
    auxiliary_ports: tuple[int, ...] = ()
    display_url: str = ""

    def is_required(self, *, profile: InfraProfile = InfraProfile.CORE) -> bool:
        """Return True if this probe is required for the requested workload profile."""
        if self.tier is ProbeTier.CORE:
            return True
        if self.tier is ProbeTier.ANALYTICS:
            return profile in {InfraProfile.ANALYTICS, InfraProfile.FULL}
        if self.tier is ProbeTier.OBSERVABILITY:
            return profile in {InfraProfile.OBSERVABILITY, InfraProfile.FULL}
        return False


@dataclass(frozen=True)
class DockerContainerRecord:
    """Typed snapshot of a running Docker container inspected via ``docker ps``."""

    name: str
    compose_project: str
    compose_service: str
    compose_config_files: str
    status: str
    host_ports: tuple[int, ...]


@dataclass(frozen=True)
class CommandResult:
    """Structured exit status and output for subprocess invocations."""

    returncode: int
    stdout: str
    stderr: str


type ProbeEvaluator = Callable[[LocalServiceProbe, float], bool]
type CommandRunner = Callable[[Sequence[str], bool], CommandResult]
type PortInUseChecker = Callable[[int], bool]
type SchemaReadinessChecker = Callable[[Sequence[DockerContainerRecord]], SchemaReadinessStatus]


def run_subprocess(argv: Sequence[str], capture: bool) -> CommandResult:
    """Execute a command using an explicit argument vector (never ``shell=True``)."""
    try:
        completed = subprocess.run(
            list(argv),
            cwd=REPO_ROOT,
            check=False,
            capture_output=capture,
            text=True,
        )
    except OSError as exc:
        return CommandResult(returncode=127, stdout="", stderr=str(exc))
    return CommandResult(
        returncode=completed.returncode,
        stdout=completed.stdout or "",
        stderr=completed.stderr or "",
    )


def is_local_port_in_use(port: int, timeout_seconds: float = 0.25) -> bool:
    """Return True if any process is actively listening on ``127.0.0.1:<port>``."""
    try:
        with socket.create_connection((_LOOPBACK_HOST, port), timeout=timeout_seconds):
            return True
    except OSError:
        return False


def parse_published_host_ports(ports_spec: str) -> tuple[int, ...]:
    """Extract all published host TCP/UDP port numbers from a ``docker ps`` ``Ports`` column."""
    ports: set[int] = set()
    for match in _HOST_PORT_RE.finditer(ports_spec):
        start_port = int(match.group(1))
        end_port = int(match.group(2)) if match.group(2) is not None else start_port
        if end_port >= start_port and (end_port - start_port) <= 100:
            ports.update(range(start_port, end_port + 1))
        else:
            ports.add(start_port)
    return tuple(sorted(ports))


def list_running_docker_containers(
    runner: CommandRunner = run_subprocess,
) -> tuple[bool, tuple[DockerContainerRecord, ...], str]:
    """Inspect currently running Docker containers without shell interpolation."""
    fmt = (
        "{{.Names}}\t"
        '{{.Label "com.docker.compose.project"}}\t'
        '{{.Label "com.docker.compose.service"}}\t'
        '{{.Label "com.docker.compose.project.config_files"}}\t'
        "{{.Status}}\t"
        "{{.Ports}}"
    )
    res = runner(["docker", "ps", "--format", fmt], True)
    if res.returncode != 0:
        detail = res.stderr.strip() or "Docker daemon is not reachable."
        return False, (), detail

    records: list[DockerContainerRecord] = []
    for raw_line in res.stdout.splitlines():
        if not raw_line.strip():
            continue
        parts = raw_line.split("\t")
        while len(parts) < 6:
            parts.append("")
        records.append(
            DockerContainerRecord(
                name=parts[0].strip(),
                compose_project=parts[1].strip(),
                compose_service=parts[2].strip(),
                compose_config_files=parts[3].strip(),
                status=parts[4].strip(),
                host_ports=parse_published_host_ports(parts[5]),
            )
        )
    return True, tuple(records), ""


def _belongs_to_compose_file(container: DockerContainerRecord, compose_file: Path) -> bool:
    if not container.compose_config_files:
        return False
    target = str(compose_file.resolve())
    for raw_path in container.compose_config_files.split(","):
        candidate = raw_path.strip()
        if candidate and str(Path(candidate).resolve()) == target:
            return True
    return False


def derive_required_host_ports(
    infra_probes: Sequence[LocalServiceProbe],
    *,
    profile: InfraProfile = InfraProfile.CORE,
) -> tuple[int, ...]:
    """Derive all required Docker host ports from ``.env``-backed probes without duplicating constants."""
    ports: set[int] = set()
    for probe in infra_probes:
        if probe.tier is ProbeTier.ANALYTICS and profile not in {
            InfraProfile.ANALYTICS,
            InfraProfile.FULL,
        }:
            continue
        if probe.tier is ProbeTier.OBSERVABILITY and profile not in {
            InfraProfile.OBSERVABILITY,
            InfraProfile.FULL,
        }:
            continue
        ports.add(probe.port)
        ports.update(probe.auxiliary_ports)
    if profile is InfraProfile.FULL:
        ports.update(_FULL_ONLY_AUXILIARY_PORTS)
    return tuple(sorted(ports))


def detect_port_conflicts(
    containers: Sequence[DockerContainerRecord],
    *,
    compose_file: Path,
    required_ports: Sequence[int],
    port_in_use_fn: PortInUseChecker = is_local_port_in_use,
) -> tuple[str, ...]:
    """Detect required host ports occupied by foreign Docker containers or native host processes."""
    required_set = set(required_ports)
    own_ports: set[int] = set()
    foreign_port_owners: dict[int, str] = {}

    for container in containers:
        if _belongs_to_compose_file(container, compose_file):
            own_ports.update(container.host_ports)
            continue
        for port in required_set.intersection(container.host_ports):
            foreign_port_owners[port] = container.name

    conflicts: list[str] = []
    for port in sorted(required_set):
        if port in foreign_port_owners:
            conflicts.append(
                f"Port {port} is already allocated by container '{foreign_port_owners[port]}'. "
                "Stop that container before running pnpm infra:up."
            )
        elif port not in own_ports and port_in_use_fn(port):
            conflicts.append(
                f"Port {port} is already in use by a local host process (e.g., Homebrew service). "
                "Stop that process before running pnpm infra:up."
            )
    return tuple(conflicts)


def verify_db_schema_ready(
    containers: Sequence[DockerContainerRecord],
    *,
    compose_file: Path = DEFAULT_COMPOSE_FILE,
    env_vars: Mapping[str, str] | None = None,
    runner: CommandRunner = run_subprocess,
) -> SchemaReadinessStatus:
    """Verify the running local PostgreSQL container has all required Utility Cell tables."""
    db_url = (env_vars or {}).get("INTEGRENA_DATABASE_URL", "")
    parsed = urlparse(db_url) if db_url else None
    if parsed and parsed.hostname and _probe_host(parsed.hostname) != _LOOPBACK_HOST:
        return SchemaReadinessStatus.READY

    pg_container = next(
        (
            c
            for c in containers
            if _belongs_to_compose_file(c, compose_file) and c.compose_service == "postgres"
        ),
        None,
    )
    if pg_container is None:
        return SchemaReadinessStatus.UNREACHABLE

    pg_user = (parsed.username if parsed and parsed.username else None) or "integrena"
    pg_db = (parsed.path.lstrip("/") if parsed and parsed.path else None) or "integrena"
    table_list = ", ".join(f"'{t}'" for t in REQUIRED_SCHEMA_TABLES)
    sql = f"SELECT count(*) FROM pg_tables WHERE schemaname = 'public' AND tablename IN ({table_list});"
    res = runner(
        ["docker", "exec", pg_container.name, "psql", "-U", pg_user, "-d", pg_db, "-tAc", sql],
        True,
    )
    if res.returncode != 0:
        return SchemaReadinessStatus.UNREACHABLE
    try:
        found = int(res.stdout.strip())
    except ValueError:
        return SchemaReadinessStatus.UNREACHABLE
    if found < len(REQUIRED_SCHEMA_TABLES):
        return SchemaReadinessStatus.STALE_SCHEMA
    return SchemaReadinessStatus.READY


def is_stack_already_healthy(
    containers: Sequence[DockerContainerRecord],
    *,
    compose_file: Path,
    profile: InfraProfile = InfraProfile.CORE,
    probes: Sequence[LocalServiceProbe],
    secrets_dir: Path,
    evaluator: ProbeEvaluator,
    schema_checker: SchemaReadinessChecker,
) -> bool:
    """Return True iff target services are running, healthy, seeded, schema-current, and orphan-free."""
    own_containers = [c for c in containers if _belongs_to_compose_file(c, compose_file)]
    expected_services = expected_services_for_profile(profile)

    running_services: set[str] = set()
    for container in own_containers:
        service = container.compose_service
        if not service or service not in FULL_COMPOSE_SERVICES:
            return False
        lowered = container.status.lower()
        if "unhealthy" in lowered or "starting" in lowered or not lowered.startswith("up"):
            return False
        running_services.add(service)

    if not expected_services.issubset(running_services):
        return False
    if not secrets_dir.is_dir():
        return False
    if schema_checker(containers) is not SchemaReadinessStatus.READY:
        return False

    return all(
        evaluator(probe, _PROBE_TIMEOUT_SECONDS)
        for probe in probes
        if probe.is_required(profile=profile)
    )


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
    polaris_host, polaris_port = _parse_host_port(
        env_vars.get("INTEGRENA_ICEBERG_REST_URI"), default_port=8181
    )
    ch_scheme, ch_host, ch_port, ch_path, ch_base = _parse_http_endpoint(
        env_vars.get("INTEGRENA_CLICKHOUSE_URL"),
        default_url="http://localhost:8123",
        suffix_path="/ping",
    )
    oo_scheme, oo_host, oo_port, oo_path, oo_base = _parse_http_endpoint(
        env_vars.get("OPENOBSERVE_UI_URL"),
        default_url="http://localhost:5080",
        suffix_path="/healthz",
    )
    otlp_host, otlp_port = _parse_host_port(
        env_vars.get("OTEL_EXPORTER_OTLP_ENDPOINT"), default_port=4317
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
            tier=ProbeTier.CORE,
            display_url=_display_host_port(pg_host, pg_port),
        ),
        LocalServiceProbe(
            name="Temporal Server",
            kind=ProbeKind.TCP,
            host=temporal_host,
            port=temporal_port,
            tier=ProbeTier.CORE,
            display_url=_display_host_port(temporal_host, temporal_port),
        ),
        LocalServiceProbe(
            name="RustFS (S3)",
            kind=ProbeKind.HTTP_OK,
            scheme=rustfs_scheme,
            host=rustfs_host,
            port=rustfs_port,
            http_path=rustfs_path,
            tier=ProbeTier.CORE,
            auxiliary_ports=(9001,),
            display_url=f"{rustfs_base} (console :9001)",
        ),
        LocalServiceProbe(
            name="Keycloak OIDC",
            kind=ProbeKind.HTTP_OK,
            scheme=oidc_scheme,
            host=oidc_host,
            port=oidc_port,
            http_path=oidc_path,
            tier=ProbeTier.CORE,
            display_url=oidc_base,
        ),
        LocalServiceProbe(
            name="Redpanda (Kafka)",
            kind=ProbeKind.TCP,
            host=kafka_host,
            port=kafka_port,
            tier=ProbeTier.CORE,
            auxiliary_ports=(18081,),
            display_url=_display_host_port(kafka_host, kafka_port),
        ),
        LocalServiceProbe(
            name="SFTPGo (Local)",
            kind=ProbeKind.TCP,
            host=_LOOPBACK_HOST,
            port=2022,
            tier=ProbeTier.CORE,
            auxiliary_ports=(8085,),
            display_url="localhost:2022 (admin :8085)",
        ),
        LocalServiceProbe(
            name="Polaris (Iceberg)",
            kind=ProbeKind.TCP,
            host=polaris_host,
            port=polaris_port,
            tier=ProbeTier.ANALYTICS,
            auxiliary_ports=(8182,),
            display_url=f"{_display_host_port(polaris_host, polaris_port)} (optional :analytics)",
        ),
        LocalServiceProbe(
            name="ClickHouse",
            kind=ProbeKind.HTTP_OK,
            scheme=ch_scheme,
            host=ch_host,
            port=ch_port,
            http_path=ch_path,
            tier=ProbeTier.ANALYTICS,
            auxiliary_ports=(9009,),
            display_url=f"{ch_base} (optional :analytics)",
        ),
        LocalServiceProbe(
            name="OpenObserve",
            kind=ProbeKind.HTTP_OK,
            scheme=oo_scheme,
            host=oo_host,
            port=oo_port,
            http_path=oo_path,
            tier=ProbeTier.OBSERVABILITY,
            auxiliary_ports=(5081,),
            display_url=f"{oo_base} (optional :obs)",
        ),
        LocalServiceProbe(
            name="OTel Collector",
            kind=ProbeKind.HTTP_OK,
            host=otlp_host,
            port=13133,
            http_path="/",
            tier=ProbeTier.OBSERVABILITY,
            auxiliary_ports=(otlp_port, 4318),
            display_url=f"{_display_host_port(otlp_host, otlp_port)} (OTLP :obs)",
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
            tier=ProbeTier.OPTIONAL,
            display_url=f"{api_base}/docs",
        ),
        LocalServiceProbe(
            name="Utility Simulators",
            kind=ProbeKind.HTTP_OK,
            host=_LOOPBACK_HOST,
            port=9100,
            http_path="/health",
            tier=ProbeTier.OPTIONAL,
            display_url="http://127.0.0.1:9100",
        ),
        LocalServiceProbe(
            name="Cockpit Web UI",
            kind=ProbeKind.TCP,
            host=web_host,
            port=web_port,
            tier=ProbeTier.OPTIONAL,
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
        still_waiting = [p for p in pending if not evaluator(p, _PROBE_TIMEOUT_SECONDS)]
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
        if not probe.is_required(profile=InfraProfile.CORE):
            continue
        if not evaluator(probe, _PROBE_TIMEOUT_SECONDS):
            issues.append(f"{probe.name} ({probe.display_url}) is not reachable")
    return len(issues) == 0, tuple(issues)


def run_infra_up(
    *,
    profile: InfraProfile = InfraProfile.CORE,
    timeout_seconds: float,
    compose_file: Path = DEFAULT_COMPOSE_FILE,
    env_path: Path = DEFAULT_ENV_PATH,
    example_path: Path = DEFAULT_ENV_EXAMPLE_PATH,
    venv_python_path: Path = DEFAULT_VENV_PYTHON_PATH,
    evaluator: ProbeEvaluator = evaluate_probe,
    runner: CommandRunner = run_subprocess,
    port_in_use_fn: PortInUseChecker = is_local_port_in_use,
    schema_checker: SchemaReadinessChecker | None = None,
) -> int:
    """Idempotently start local infra, reconcile orphans, migrate, verify schema, and seed."""
    if not venv_python_path.is_file():
        sys.stderr.write("Python virtual environment (.venv) is missing (run: pnpm setup)\n")
        return 1

    env_status = ensure_env_file(env_path=env_path, example_path=example_path)
    if env_status is EnvEnsureStatus.TEMPLATE_MISSING:
        sys.stderr.write(f"Missing template configuration file: {example_path}\n")
        return 1
    if env_status is EnvEnsureStatus.CREATED:
        sys.stdout.write("Created .env from .env.example\n")

    env_vars = load_env_file(env_path)
    infra_probes, app_probes = build_local_probes(env_vars)
    secrets_dir = Path(env_vars.get("INTEGRENA_SECRETS_DIR") or DEFAULT_SECRETS_DIR)
    effective_schema_checker: SchemaReadinessChecker = (
        schema_checker
        if schema_checker is not None
        else lambda cs: verify_db_schema_ready(
            cs, compose_file=compose_file, env_vars=env_vars, runner=runner
        )
    )

    docker_ok, containers, docker_err = list_running_docker_containers(runner=runner)
    if not docker_ok:
        sys.stderr.write(f"Unable to reach Docker daemon: {docker_err}\n")
        return 1

    if is_stack_already_healthy(
        containers,
        compose_file=compose_file,
        profile=profile,
        probes=infra_probes,
        secrets_dir=secrets_dir,
        evaluator=evaluator,
        schema_checker=effective_schema_checker,
    ):
        sys.stdout.write(
            "Integrena Local Utility Cell is already running and healthy. Nothing to do.\n\n"
        )
        sys.stdout.write(
            format_status_table(
                infra_probes=infra_probes,
                app_probes=app_probes,
                evaluator=evaluator,
            )
        )
        return 0

    required_ports = derive_required_host_ports(infra_probes, profile=profile)
    conflicts = detect_port_conflicts(
        containers,
        compose_file=compose_file,
        required_ports=required_ports,
        port_in_use_fn=port_in_use_fn,
    )
    if conflicts:
        sys.stderr.write("Cannot start Integrena local infrastructure due to port conflicts:\n")
        for conflict in conflicts:
            sys.stderr.write(f"  - {conflict}\n")
        return 1

    compose_cmd: list[str] = ["docker", "compose", "-f", str(compose_file)]
    if profile is not InfraProfile.CORE:
        compose_cmd.extend(["--profile", profile.value])
    compose_cmd.extend(["up", "-d", "--wait", "--remove-orphans"])
    if runner(compose_cmd, False).returncode != 0:
        sys.stderr.write("Docker Compose failed to start local infrastructure.\n")
        return 1

    required_probes = tuple(p for p in infra_probes if p.is_required(profile=profile))
    ok, missing = wait_for_probes(
        required_probes,
        timeout_seconds=timeout_seconds,
        evaluator=evaluator,
    )
    if not ok:
        sys.stderr.write(
            f"Timed out waiting for local infrastructure: {', '.join(missing)}.\n"
            "Inspect container logs with: pnpm infra:logs\n"
        )
        return 1

    migrate_cmd = [
        "uv",
        "run",
        "--no-sync",
        "--env-file",
        str(env_path),
        "alembic",
        "-c",
        "migrations/alembic.ini",
        "upgrade",
        "head",
    ]
    if runner(migrate_cmd, False).returncode != 0:
        sys.stderr.write("Database migration failed (pnpm db:migrate).\n")
        return 1

    _, updated_containers, _ = list_running_docker_containers(runner=runner)
    if effective_schema_checker(updated_containers) is SchemaReadinessStatus.STALE_SCHEMA:
        sys.stderr.write(
            "Local PostgreSQL schema is behind the amended development migration.\n"
            "Reset your local dev volume once to apply the latest schema cleanly:\n"
            "  pnpm bootstrap\n"
        )
        return 1

    bootstrap_config_cmd = [
        "uv",
        "run",
        "--no-sync",
        "--env-file",
        str(env_path),
        "python",
        "scripts/seed_local_cell.py",
        "--mode",
        "config",
    ]
    if runner(bootstrap_config_cmd, False).returncode != 0:
        sys.stderr.write("Local Utility Cell Day-0 config bootstrap failed.\n")
        return 1

    sys.stdout.write(format_ready_summary(env_vars))
    return 0


def run_infra_restart(
    *,
    profile: InfraProfile = InfraProfile.CORE,
    timeout_seconds: float,
    compose_file: Path = DEFAULT_COMPOSE_FILE,
    env_path: Path = DEFAULT_ENV_PATH,
    example_path: Path = DEFAULT_ENV_EXAMPLE_PATH,
    evaluator: ProbeEvaluator = evaluate_probe,
    runner: CommandRunner = run_subprocess,
    port_in_use_fn: PortInUseChecker = is_local_port_in_use,
) -> int:
    """Cleanly restart local Docker infrastructure (preserving volumes) and wait until healthy."""
    env_status = ensure_env_file(env_path=env_path, example_path=example_path)
    if env_status is EnvEnsureStatus.TEMPLATE_MISSING:
        sys.stderr.write(f"Missing template configuration file: {example_path}\n")
        return 1

    docker_ok, _, docker_err = list_running_docker_containers(runner=runner)
    if not docker_ok:
        sys.stderr.write(f"Unable to reach Docker daemon: {docker_err}\n")
        return 1

    down_cmd = [
        "docker",
        "compose",
        "-f",
        str(compose_file),
        "--profile",
        "full",
        "down",
        "--remove-orphans",
    ]
    if runner(down_cmd, False).returncode != 0:
        sys.stderr.write("Failed to stop existing local infrastructure containers.\n")
        return 1

    docker_ok, containers, docker_err = list_running_docker_containers(runner=runner)
    if not docker_ok:
        sys.stderr.write(f"Unable to reach Docker daemon: {docker_err}\n")
        return 1

    env_vars = load_env_file(env_path)
    infra_probes, app_probes = build_local_probes(env_vars)
    required_ports = derive_required_host_ports(infra_probes, profile=profile)
    conflicts = detect_port_conflicts(
        containers,
        compose_file=compose_file,
        required_ports=required_ports,
        port_in_use_fn=port_in_use_fn,
    )
    if conflicts:
        sys.stderr.write("Cannot restart Integrena local infrastructure due to port conflicts:\n")
        for conflict in conflicts:
            sys.stderr.write(f"  - {conflict}\n")
        return 1

    up_cmd: list[str] = ["docker", "compose", "-f", str(compose_file)]
    if profile is not InfraProfile.CORE:
        up_cmd.extend(["--profile", profile.value])
    up_cmd.extend(["up", "-d", "--wait", "--remove-orphans"])
    if runner(up_cmd, False).returncode != 0:
        sys.stderr.write("Docker Compose failed to restart local infrastructure.\n")
        return 1

    required_probes = tuple(p for p in infra_probes if p.is_required(profile=profile))
    ok, missing = wait_for_probes(
        required_probes,
        timeout_seconds=timeout_seconds,
        evaluator=evaluator,
    )
    if not ok:
        sys.stderr.write(
            f"Timed out waiting for restarted infrastructure: {', '.join(missing)}.\n"
            "Inspect container logs with: pnpm infra:logs\n"
        )
        return 1

    sys.stdout.write("Integrena Local Utility Cell restarted and healthy.\n\n")
    sys.stdout.write(
        format_status_table(
            infra_probes=infra_probes,
            app_probes=app_probes,
            evaluator=evaluator,
        )
    )
    return 0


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
            up = evaluator(probe, _PROBE_TIMEOUT_SECONDS)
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
    oo_url = (resolved.get("OPENOBSERVE_UI_URL") or "http://localhost:5080").rstrip("/")
    return "\n".join(
        [
            "",
            "Integrena Local Utility Cell Ready",
            "=" * 68,
            "  Start all dev servers:  pnpm dev",
            "  Seed demo data (opt):   pnpm db:seed",
            "  Start Analytics stack:  pnpm infra:up:analytics  (Polaris + ClickHouse)",
            "  Start Obs stack:        pnpm infra:up:obs        (OpenObserve + OTel)",
            "  Start Cockpit UI only:  pnpm ui",
            "  Check local ports:      pnpm status",
            "  Restart local infra:    pnpm infra:restart",
            "  Debug Temporal Web UI:  pnpm debug:temporal  (http://localhost:8233)",
            "",
            f"  Cockpit Web UI:         {web_url}",
            f"  Operations API Docs:    {api_url}/docs",
            "  Utility Simulators:     http://127.0.0.1:9100",
            "  RustFS Console:         http://localhost:9001  (rustfsadmin / rustfsadmin)",
            f"  Keycloak OIDC (Local):  {oidc_url}  (admin / admin_local)",
            f"  OpenObserve (:obs):     {oo_url}  (root@integrena.local / integrena_local)",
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
    profile_choices = [p.value for p in InfraProfile]
    up_parser = sub.add_parser(
        LocalDevCommand.INFRA_UP.value,
        help="Idempotently start local infra, reconcile orphans, migrate, and seed.",
    )
    up_parser.add_argument(
        "--profile",
        choices=profile_choices,
        default=InfraProfile.CORE.value,
        help="Workload profile: core (default), analytics, observability, or full.",
    )
    up_parser.add_argument("--timeout", type=float, default=90.0)

    restart_parser = sub.add_parser(
        LocalDevCommand.INFRA_RESTART.value,
        help="Cleanly restart local Docker infrastructure without wiping volumes.",
    )
    restart_parser.add_argument(
        "--profile",
        choices=profile_choices,
        default=InfraProfile.CORE.value,
        help="Workload profile: core (default), analytics, observability, or full.",
    )
    restart_parser.add_argument("--timeout", type=float, default=90.0)

    wait_parser = sub.add_parser(
        LocalDevCommand.WAIT_INFRA.value,
        help="Wait for Postgres, Temporal, Redpanda, RustFS, SFTPGo, and Keycloak OIDC realm.",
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
    has_timeout = command in {
        LocalDevCommand.WAIT_INFRA,
        LocalDevCommand.INFRA_UP,
        LocalDevCommand.INFRA_RESTART,
    }
    has_profile = command in {LocalDevCommand.INFRA_UP, LocalDevCommand.INFRA_RESTART}
    timeout_raw = namespace.timeout if has_timeout else 90.0
    profile = InfraProfile(str(namespace.profile)) if has_profile else InfraProfile.CORE
    return LocalDevCliArgs(
        command=command,
        timeout_seconds=float(timeout_raw),
        profile=profile,
    )


def main(
    argv: Sequence[str] | None = None,
    *,
    compose_file: Path = DEFAULT_COMPOSE_FILE,
    env_path: Path = DEFAULT_ENV_PATH,
    example_path: Path = DEFAULT_ENV_EXAMPLE_PATH,
    venv_python_path: Path = DEFAULT_VENV_PYTHON_PATH,
    evaluator: ProbeEvaluator = evaluate_probe,
    runner: CommandRunner = run_subprocess,
    port_in_use_fn: PortInUseChecker = is_local_port_in_use,
    schema_checker: SchemaReadinessChecker | None = None,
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

    if cli_args.command is LocalDevCommand.INFRA_UP:
        return run_infra_up(
            profile=cli_args.profile,
            timeout_seconds=cli_args.timeout_seconds,
            compose_file=compose_file,
            env_path=env_path,
            example_path=example_path,
            venv_python_path=venv_python_path,
            evaluator=evaluator,
            runner=runner,
            port_in_use_fn=port_in_use_fn,
            schema_checker=schema_checker,
        )

    if cli_args.command is LocalDevCommand.INFRA_RESTART:
        return run_infra_restart(
            profile=cli_args.profile,
            timeout_seconds=cli_args.timeout_seconds,
            compose_file=compose_file,
            env_path=env_path,
            example_path=example_path,
            evaluator=evaluator,
            runner=runner,
            port_in_use_fn=port_in_use_fn,
        )

    env_vars = load_env_file(env_path)
    infra_probes, app_probes = build_local_probes(env_vars)

    if cli_args.command is LocalDevCommand.WAIT_INFRA:
        required = tuple(p for p in infra_probes if p.is_required(profile=InfraProfile.CORE))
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
