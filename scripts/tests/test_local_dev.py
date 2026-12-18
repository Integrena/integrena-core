"""Pure unit tests for ``scripts/local_dev.py`` local DX lifecycle CLI."""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path

import pytest

from scripts.local_dev import (
    CORE_COMPOSE_SERVICES,
    CORE_INFRA_PROBES,
    DEV_APP_PROBES,
    REQUIRED_SCHEMA_TABLES,
    CommandResult,
    DockerContainerRecord,
    EnvEnsureStatus,
    InfraProfile,
    LocalDevCommand,
    LocalServiceProbe,
    ProbeKind,
    ProbeTier,
    SchemaReadinessStatus,
    build_local_probes,
    derive_required_host_ports,
    detect_port_conflicts,
    ensure_env_file,
    expected_services_for_profile,
    format_ready_summary,
    format_status_table,
    is_stack_already_healthy,
    load_env_file,
    main,
    parse_cli_args,
    parse_published_host_ports,
    run_infra_restart,
    run_infra_up,
    run_preflight,
    verify_db_schema_ready,
    wait_for_probes,
)


def _sample_probe(name: str, *, tier: ProbeTier = ProbeTier.CORE) -> LocalServiceProbe:
    return LocalServiceProbe(
        name=name,
        kind=ProbeKind.TCP,
        host="127.0.0.1",
        port=5432,
        tier=tier,
        display_url="localhost:5432",
    )


def _create_fake_venv_and_secrets(tmp_path: Path) -> tuple[Path, Path]:
    venv_python = tmp_path / ".venv" / "bin" / "python"
    venv_python.parent.mkdir(parents=True)
    venv_python.write_text("", encoding="utf-8")
    secrets_dir = tmp_path / "secrets"
    secrets_dir.mkdir()
    return venv_python, secrets_dir


def _healthy_core_containers(compose_file: Path) -> tuple[DockerContainerRecord, ...]:
    resolved = str(compose_file.resolve())
    return tuple(
        DockerContainerRecord(
            name=f"docker-{service}-1",
            compose_project="docker",
            compose_service=service,
            compose_config_files=resolved,
            status="Up 10 minutes (healthy)",
            host_ports=(),
        )
        for service in sorted(CORE_COMPOSE_SERVICES)
    )


def _docker_ps_tsv(containers: Sequence[DockerContainerRecord]) -> str:
    lines: list[str] = []
    for c in containers:
        ports_str = ", ".join(f"0.0.0.0:{p}->{p}/tcp" for p in c.host_ports)
        lines.append(
            f"{c.name}\t{c.compose_project}\t{c.compose_service}\t"
            f"{c.compose_config_files}\t{c.status}\t{ports_str}"
        )
    return "\n".join(lines) + ("\n" if lines else "")


@pytest.mark.unit
def test_parse_published_host_ports_handles_ranges() -> None:
    ports = parse_published_host_ports(
        "6933/tcp, 0.0.0.0:9000-9001->9000-9001/tcp, 127.0.0.1:5432->5432/tcp, [::]:8088->8080/tcp"
    )

    assert ports == (5432, 8088, 9000, 9001)


@pytest.mark.unit
def test_derive_required_host_ports_tracks_profile_tiers() -> None:
    infra, _ = build_local_probes(
        {"INTEGRENA_DATABASE_URL": "postgresql+asyncpg://u:p@localhost:5444/db"}
    )
    core_ports = derive_required_host_ports(infra, profile=InfraProfile.CORE)
    analytics_ports = derive_required_host_ports(infra, profile=InfraProfile.ANALYTICS)
    obs_ports = derive_required_host_ports(infra, profile=InfraProfile.OBSERVABILITY)
    full_ports = derive_required_host_ports(infra, profile=InfraProfile.FULL)

    assert 5444 in core_ports
    assert 8181 not in core_ports
    assert 8123 not in core_ports
    assert 5080 not in core_ports
    assert 4317 not in core_ports

    assert 8181 in analytics_ports
    assert 8123 in analytics_ports
    assert 5080 not in analytics_ports
    assert 4317 not in analytics_ports

    assert 5080 in obs_ports
    assert 4317 in obs_ports
    assert 13133 in obs_ports
    assert 8181 not in obs_ports
    assert 8123 not in obs_ports

    assert 8181 in full_ports
    assert 8123 in full_ports
    assert 8233 in full_ports
    assert 5080 in full_ports
    assert 4317 in full_ports
    assert 13133 in full_ports


@pytest.mark.unit
def test_detect_port_conflicts_flags_foreign_containers_only(tmp_path: Path) -> None:
    compose = tmp_path / "docker-compose.local.yml"
    compose.write_text("", encoding="utf-8")
    own = DockerContainerRecord(
        name="docker-rustfs-1",
        compose_project="docker",
        compose_service="rustfs",
        compose_config_files=str(compose.resolve()),
        status="Up 1 hour (healthy)",
        host_ports=(9000, 9001),
    )
    foreign = DockerContainerRecord(
        name="other-postgres-1",
        compose_project="other",
        compose_service="postgres",
        compose_config_files="/other/docker-compose.yml",
        status="Up 2 hours",
        host_ports=(5432,),
    )

    conflicts = detect_port_conflicts(
        (own, foreign),
        compose_file=compose,
        required_ports=(5432, 9000),
        port_in_use_fn=lambda _port: False,
    )

    assert len(conflicts) == 1
    assert "Port 5432" in conflicts[0]
    assert "other-postgres-1" in conflicts[0]


@pytest.mark.unit
def test_detect_port_conflicts_flags_native_host_process(tmp_path: Path) -> None:
    compose = tmp_path / "docker-compose.local.yml"
    compose.write_text("", encoding="utf-8")

    conflicts = detect_port_conflicts(
        (),
        compose_file=compose,
        required_ports=(5432, 9000),
        port_in_use_fn=lambda port: port == 5432,
    )

    assert len(conflicts) == 1
    assert "Port 5432" in conflicts[0]
    assert "local host process" in conflicts[0]


@pytest.mark.unit
def test_verify_db_schema_ready_reports_ready_status(tmp_path: Path) -> None:
    compose = tmp_path / "docker-compose.local.yml"
    compose.write_text("", encoding="utf-8")
    containers = _healthy_core_containers(compose)

    status = verify_db_schema_ready(
        containers,
        compose_file=compose,
        runner=lambda _argv, _cap: CommandResult(
            returncode=0, stdout=f"{len(REQUIRED_SCHEMA_TABLES)}\n", stderr=""
        ),
    )

    assert status is SchemaReadinessStatus.READY


@pytest.mark.unit
def test_verify_db_schema_ready_reports_stale_schema(tmp_path: Path) -> None:
    compose = tmp_path / "docker-compose.local.yml"
    compose.write_text("", encoding="utf-8")
    containers = _healthy_core_containers(compose)

    status = verify_db_schema_ready(
        containers,
        compose_file=compose,
        runner=lambda _argv, _cap: CommandResult(returncode=0, stdout="3\n", stderr=""),
    )

    assert status is SchemaReadinessStatus.STALE_SCHEMA


@pytest.mark.unit
def test_verify_db_schema_ready_reports_unreachable_without_postgres(tmp_path: Path) -> None:
    compose = tmp_path / "docker-compose.local.yml"
    compose.write_text("", encoding="utf-8")

    status = verify_db_schema_ready((), compose_file=compose)

    assert status is SchemaReadinessStatus.UNREACHABLE


@pytest.mark.unit
def test_verify_db_schema_ready_skips_local_exec_for_remote_database(tmp_path: Path) -> None:
    compose = tmp_path / "docker-compose.local.yml"
    compose.write_text("", encoding="utf-8")

    status = verify_db_schema_ready(
        (),
        compose_file=compose,
        env_vars={"INTEGRENA_DATABASE_URL": "postgresql+asyncpg://u:p@10.0.0.5:5432/integrena"},
    )

    assert status is SchemaReadinessStatus.READY


@pytest.mark.unit
def test_is_stack_already_healthy_allows_optional_observability_containers(tmp_path: Path) -> None:
    compose = tmp_path / "docker-compose.local.yml"
    compose.write_text("", encoding="utf-8")
    _, secrets_dir = _create_fake_venv_and_secrets(tmp_path)
    openobserve = DockerContainerRecord(
        name="docker-openobserve-1",
        compose_project="docker",
        compose_service="openobserve",
        compose_config_files=str(compose.resolve()),
        status="Up 5 minutes (healthy)",
        host_ports=(5080, 5081),
    )

    healthy = is_stack_already_healthy(
        (*_healthy_core_containers(compose), openobserve),
        compose_file=compose,
        profile=InfraProfile.CORE,
        probes=CORE_INFRA_PROBES,
        secrets_dir=secrets_dir,
        evaluator=lambda _p, _t: True,
        schema_checker=lambda _cs: SchemaReadinessStatus.READY,
    )

    assert healthy is True


@pytest.mark.unit
def test_is_stack_already_healthy_rejects_orphaned_container(tmp_path: Path) -> None:
    compose = tmp_path / "docker-compose.local.yml"
    compose.write_text("", encoding="utf-8")
    _, secrets_dir = _create_fake_venv_and_secrets(tmp_path)
    orphan = DockerContainerRecord(
        name="docker-minio-1",
        compose_project="docker",
        compose_service="minio",
        compose_config_files=str(compose.resolve()),
        status="Up 10 hours (healthy)",
        host_ports=(9000, 9001),
    )
    containers = (*_healthy_core_containers(compose), orphan)

    healthy = is_stack_already_healthy(
        containers,
        compose_file=compose,
        profile=InfraProfile.CORE,
        probes=CORE_INFRA_PROBES,
        secrets_dir=secrets_dir,
        evaluator=lambda _p, _t: True,
        schema_checker=lambda _cs: SchemaReadinessStatus.READY,
    )

    assert healthy is False


@pytest.mark.unit
def test_is_stack_already_healthy_rejects_stale_schema(tmp_path: Path) -> None:
    compose = tmp_path / "docker-compose.local.yml"
    compose.write_text("", encoding="utf-8")
    _, secrets_dir = _create_fake_venv_and_secrets(tmp_path)

    healthy = is_stack_already_healthy(
        _healthy_core_containers(compose),
        compose_file=compose,
        profile=InfraProfile.CORE,
        probes=CORE_INFRA_PROBES,
        secrets_dir=secrets_dir,
        evaluator=lambda _p, _t: True,
        schema_checker=lambda _cs: SchemaReadinessStatus.STALE_SCHEMA,
    )

    assert healthy is False


@pytest.mark.unit
def test_is_stack_already_healthy_returns_true_when_all_core_ready(tmp_path: Path) -> None:
    compose = tmp_path / "docker-compose.local.yml"
    compose.write_text("", encoding="utf-8")
    _, secrets_dir = _create_fake_venv_and_secrets(tmp_path)

    healthy = is_stack_already_healthy(
        _healthy_core_containers(compose),
        compose_file=compose,
        profile=InfraProfile.CORE,
        probes=CORE_INFRA_PROBES,
        secrets_dir=secrets_dir,
        evaluator=lambda _p, _t: True,
        schema_checker=lambda _cs: SchemaReadinessStatus.READY,
    )

    assert healthy is True


@pytest.mark.unit
def test_run_infra_up_fails_fast_when_venv_missing(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code = run_infra_up(
        profile=InfraProfile.CORE,
        timeout_seconds=5.0,
        compose_file=tmp_path / "docker-compose.local.yml",
        env_path=tmp_path / ".env",
        example_path=tmp_path / ".env.example",
        venv_python_path=tmp_path / "missing-venv" / "python",
    )

    captured = capsys.readouterr()
    assert code == 1
    assert "pnpm setup" in captured.err


@pytest.mark.unit
def test_run_infra_up_exits_early_when_stack_already_healthy(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    compose = tmp_path / "docker-compose.local.yml"
    compose.write_text("", encoding="utf-8")
    venv_python, secrets_dir = _create_fake_venv_and_secrets(tmp_path)
    env = tmp_path / ".env"
    env.write_text(f"INTEGRENA_SECRETS_DIR={secrets_dir}\n", encoding="utf-8")
    invoked: list[tuple[str, ...]] = []

    def fake_runner(argv: Sequence[str], _capture: bool) -> CommandResult:
        invoked.append(tuple(argv))
        return CommandResult(
            returncode=0,
            stdout=_docker_ps_tsv(_healthy_core_containers(compose)),
            stderr="",
        )

    code = run_infra_up(
        profile=InfraProfile.CORE,
        timeout_seconds=10.0,
        compose_file=compose,
        env_path=env,
        example_path=tmp_path / ".env.example",
        venv_python_path=venv_python,
        evaluator=lambda _p, _t: True,
        runner=fake_runner,
        port_in_use_fn=lambda _port: False,
        schema_checker=lambda _cs: SchemaReadinessStatus.READY,
    )

    captured = capsys.readouterr()
    assert code == 0
    assert "already running and healthy" in captured.out
    assert len(invoked) == 1
    assert invoked[0][:2] == ("docker", "ps")


@pytest.mark.unit
def test_run_infra_up_aborts_on_foreign_port_conflict(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    compose = tmp_path / "docker-compose.local.yml"
    compose.write_text("", encoding="utf-8")
    venv_python, _ = _create_fake_venv_and_secrets(tmp_path)
    env = tmp_path / ".env"
    env.write_text("INTEGRENA_ENV=local\n", encoding="utf-8")
    foreign = DockerContainerRecord(
        name="other-app-postgres-1",
        compose_project="other_app",
        compose_service="postgres_global",
        compose_config_files="/srv/other-app/docker-compose.yml",
        status="Up 1 hour",
        host_ports=(5432,),
    )
    invoked: list[tuple[str, ...]] = []

    def fake_runner(argv: Sequence[str], _capture: bool) -> CommandResult:
        invoked.append(tuple(argv))
        return CommandResult(returncode=0, stdout=_docker_ps_tsv((foreign,)), stderr="")

    code = run_infra_up(
        profile=InfraProfile.CORE,
        timeout_seconds=10.0,
        compose_file=compose,
        env_path=env,
        example_path=tmp_path / ".env.example",
        venv_python_path=venv_python,
        evaluator=lambda _p, _t: True,
        runner=fake_runner,
        port_in_use_fn=lambda _port: False,
        schema_checker=lambda _cs: SchemaReadinessStatus.UNREACHABLE,
    )

    captured = capsys.readouterr()
    assert code == 1
    assert "Port 5432" in captured.err
    assert "other-app-postgres-1" in captured.err
    assert len(invoked) == 1


@pytest.mark.unit
def test_run_infra_up_guides_bootstrap_on_stale_schema(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    compose = tmp_path / "docker-compose.local.yml"
    compose.write_text("", encoding="utf-8")
    venv_python, _ = _create_fake_venv_and_secrets(tmp_path)
    env = tmp_path / ".env"
    env.write_text("INTEGRENA_ENV=local\n", encoding="utf-8")
    invoked: list[tuple[str, ...]] = []

    def fake_runner(argv: Sequence[str], _capture: bool) -> CommandResult:
        invoked.append(tuple(argv))
        return CommandResult(returncode=0, stdout="", stderr="")

    code = run_infra_up(
        profile=InfraProfile.CORE,
        timeout_seconds=5.0,
        compose_file=compose,
        env_path=env,
        example_path=tmp_path / ".env.example",
        venv_python_path=venv_python,
        evaluator=lambda _p, _t: True,
        runner=fake_runner,
        port_in_use_fn=lambda _port: False,
        schema_checker=lambda _cs: SchemaReadinessStatus.STALE_SCHEMA,
    )

    captured = capsys.readouterr()
    assert code == 1
    assert "pnpm bootstrap" in captured.err
    assert not any("seed_local_cell.py" in cmd for cmd in invoked)


@pytest.mark.unit
def test_run_infra_up_cold_start_passes_remove_orphans(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    compose = tmp_path / "docker-compose.local.yml"
    compose.write_text("", encoding="utf-8")
    venv_python, _ = _create_fake_venv_and_secrets(tmp_path)
    env = tmp_path / ".env"
    env.write_text("INTEGRENA_ENV=local\n", encoding="utf-8")
    invoked: list[tuple[str, ...]] = []

    def fake_runner(argv: Sequence[str], _capture: bool) -> CommandResult:
        invoked.append(tuple(argv))
        return CommandResult(returncode=0, stdout="", stderr="")

    code = run_infra_up(
        profile=InfraProfile.CORE,
        timeout_seconds=5.0,
        compose_file=compose,
        env_path=env,
        example_path=tmp_path / ".env.example",
        venv_python_path=venv_python,
        evaluator=lambda _p, _t: True,
        runner=fake_runner,
        port_in_use_fn=lambda _port: False,
        schema_checker=lambda _cs: SchemaReadinessStatus.READY,
    )

    captured = capsys.readouterr()
    assert code == 0
    assert "Integrena Local Utility Cell Ready" in captured.out
    assert "--remove-orphans" in invoked[1]
    assert "runtime.migrate" in invoked[2]
    assert "scripts/seed_local_cell.py" in invoked[4]


@pytest.mark.unit
def test_run_infra_restart_stops_then_starts_with_remove_orphans(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    compose = tmp_path / "docker-compose.local.yml"
    compose.write_text("", encoding="utf-8")
    env = tmp_path / ".env"
    env.write_text("INTEGRENA_ENV=local\n", encoding="utf-8")
    invoked: list[tuple[str, ...]] = []

    def fake_runner(argv: Sequence[str], _capture: bool) -> CommandResult:
        invoked.append(tuple(argv))
        return CommandResult(returncode=0, stdout="", stderr="")

    code = run_infra_restart(
        profile=InfraProfile.FULL,
        timeout_seconds=5.0,
        compose_file=compose,
        env_path=env,
        example_path=tmp_path / ".env.example",
        evaluator=lambda _p, _t: True,
        runner=fake_runner,
        port_in_use_fn=lambda _port: False,
    )

    captured = capsys.readouterr()
    assert code == 0
    assert "restarted and healthy" in captured.out
    assert invoked[0][:2] == ("docker", "ps")
    assert "down" in invoked[1] and "--remove-orphans" in invoked[1]
    assert invoked[2][:2] == ("docker", "ps")
    assert "up" in invoked[3] and "--profile" in invoked[3] and "--remove-orphans" in invoked[3]


@pytest.mark.unit
def test_run_infra_restart_reports_unreachable_docker_before_down(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    compose = tmp_path / "docker-compose.local.yml"
    compose.write_text("", encoding="utf-8")
    env = tmp_path / ".env"
    env.write_text("INTEGRENA_ENV=local\n", encoding="utf-8")
    invoked: list[tuple[str, ...]] = []

    def fake_runner(argv: Sequence[str], _capture: bool) -> CommandResult:
        invoked.append(tuple(argv))
        return CommandResult(returncode=1, stdout="", stderr="Cannot connect to the Docker daemon")

    code = run_infra_restart(
        profile=InfraProfile.CORE,
        timeout_seconds=5.0,
        compose_file=compose,
        env_path=env,
        example_path=tmp_path / ".env.example",
        runner=fake_runner,
    )

    captured = capsys.readouterr()
    assert code == 1
    assert "Unable to reach Docker daemon" in captured.err
    assert len(invoked) == 1


@pytest.mark.unit
def test_cli_infra_up_dispatches_idempotent_fast_path(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    compose = tmp_path / "docker-compose.local.yml"
    compose.write_text("", encoding="utf-8")
    venv_python, secrets_dir = _create_fake_venv_and_secrets(tmp_path)
    env = tmp_path / ".env"
    env.write_text(f"INTEGRENA_SECRETS_DIR={secrets_dir}\n", encoding="utf-8")

    code = main(
        ["infra-up"],
        compose_file=compose,
        env_path=env,
        example_path=tmp_path / ".env.example",
        venv_python_path=venv_python,
        evaluator=lambda _p, _t: True,
        runner=lambda _argv, _cap: CommandResult(
            returncode=0, stdout=_docker_ps_tsv(_healthy_core_containers(compose)), stderr=""
        ),
        port_in_use_fn=lambda _port: False,
        schema_checker=lambda _cs: SchemaReadinessStatus.READY,
    )

    captured = capsys.readouterr()
    assert code == 0
    assert "already running and healthy" in captured.out


@pytest.mark.unit
def test_cli_infra_restart_dispatches_restart(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    compose = tmp_path / "docker-compose.local.yml"
    compose.write_text("", encoding="utf-8")
    env = tmp_path / ".env"
    env.write_text("INTEGRENA_ENV=local\n", encoding="utf-8")

    code = main(
        ["infra-restart"],
        compose_file=compose,
        env_path=env,
        example_path=tmp_path / ".env.example",
        evaluator=lambda _p, _t: True,
        runner=lambda _argv, _cap: CommandResult(returncode=0, stdout="", stderr=""),
        port_in_use_fn=lambda _port: False,
    )

    captured = capsys.readouterr()
    assert code == 0
    assert "restarted and healthy" in captured.out


@pytest.mark.unit
def test_load_env_file_parses_quoted_values(tmp_path: Path) -> None:
    env = tmp_path / ".env"
    env.write_text(
        '# comment\nINTEGRENA_TEMPORAL_ADDRESS=localhost:7244\nVITE_OIDC_SCOPE="openid profile"\n',
        encoding="utf-8",
    )

    loaded = load_env_file(env)

    assert loaded["INTEGRENA_TEMPORAL_ADDRESS"] == "localhost:7244"
    assert loaded["VITE_OIDC_SCOPE"] == "openid profile"


@pytest.mark.unit
def test_build_local_probes_honors_env_overrides() -> None:
    infra, apps = build_local_probes(
        {
            "INTEGRENA_DATABASE_URL": "postgresql+asyncpg://u:p@localhost:5439/db",
            "INTEGRENA_TEMPORAL_ADDRESS": "localhost:7299",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "http://localhost:9055",
            "INTEGRENA_OIDC_ISSUER_URL": "http://localhost:8099/realms/custom",
            "OPENOBSERVE_UI_URL": "http://localhost:5088",
            "VITE_API_PROXY_TARGET": "http://127.0.0.1:8010",
            "VITE_OIDC_REDIRECT_URI": "http://localhost:5199/",
        }
    )

    infra_by_name = {probe.name: probe for probe in infra}
    apps_by_name = {probe.name: probe for probe in apps}

    assert infra_by_name["PostgreSQL 16"].port == 5439
    assert infra_by_name["Temporal Server"].port == 7299
    assert infra_by_name["RustFS (S3)"].port == 9055
    assert infra_by_name["Keycloak OIDC"].port == 8099
    assert (
        infra_by_name["Keycloak OIDC"].http_path
        == "/realms/custom/.well-known/openid-configuration"
    )
    assert "SFTPGo (Local)" in infra_by_name
    assert infra_by_name["Polaris (Iceberg)"].tier is ProbeTier.ANALYTICS
    assert infra_by_name["Polaris (Iceberg)"].port == 8181
    assert infra_by_name["ClickHouse"].tier is ProbeTier.ANALYTICS
    assert infra_by_name["ClickHouse"].port == 8123
    assert infra_by_name["OpenObserve"].tier is ProbeTier.OBSERVABILITY
    assert infra_by_name["OpenObserve"].port == 5088
    assert infra_by_name["OTel Collector"].tier is ProbeTier.OBSERVABILITY
    assert infra_by_name["OTel Collector"].port == 13133
    assert apps_by_name["Operations API"].port == 8010
    assert apps_by_name["Utility Simulators"].kind is ProbeKind.HTTP_OK
    assert apps_by_name["Utility Simulators"].http_path == "/health"
    assert apps_by_name["Cockpit Web UI"].port == 5199


@pytest.mark.unit
def test_build_local_probes_preserves_https_scheme() -> None:
    infra, _ = build_local_probes(
        {
            "INTEGRENA_OIDC_ISSUER_URL": "https://auth.utility.internal/realms/prod",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "https://s3.utility.internal:9443",
        }
    )
    infra_by_name = {probe.name: probe for probe in infra}

    assert infra_by_name["Keycloak OIDC"].scheme == "https"
    assert infra_by_name["Keycloak OIDC"].port == 443
    assert infra_by_name["RustFS (S3)"].scheme == "https"
    assert infra_by_name["RustFS (S3)"].port == 9443


@pytest.mark.unit
def test_build_local_probes_falls_back_on_malformed_port() -> None:
    infra, _ = build_local_probes(
        {
            "INTEGRENA_TEMPORAL_ADDRESS": "localhost:notaport",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "http://localhost:badport",
        }
    )
    infra_by_name = {probe.name: probe for probe in infra}

    assert infra_by_name["Temporal Server"].port == 7233
    assert infra_by_name["RustFS (S3)"].port == 80


@pytest.mark.unit
def test_build_local_probes_displays_non_loopback_host() -> None:
    infra, _ = build_local_probes(
        {
            "INTEGRENA_DATABASE_URL": "postgresql+asyncpg://u:p@192.168.1.50:5432/integrena",
            "INTEGRENA_TEMPORAL_ADDRESS": "10.0.0.12:7233",
        }
    )
    infra_by_name = {probe.name: probe for probe in infra}

    assert infra_by_name["PostgreSQL 16"].display_url == "192.168.1.50:5432"
    assert infra_by_name["Temporal Server"].display_url == "10.0.0.12:7233"


@pytest.mark.unit
def test_parse_cli_args_returns_typed_dto() -> None:
    parsed = parse_cli_args(["infra-up", "--profile", "full", "--timeout", "45"])

    assert parsed.command is LocalDevCommand.INFRA_UP
    assert parsed.profile is InfraProfile.FULL
    assert parsed.timeout_seconds == 45.0


@pytest.mark.unit
def test_parse_cli_args_accepts_analytics_profile() -> None:
    parsed = parse_cli_args(["infra-up", "--profile", "analytics"])

    assert parsed.command is LocalDevCommand.INFRA_UP
    assert parsed.profile is InfraProfile.ANALYTICS
    assert expected_services_for_profile(parsed.profile) == CORE_COMPOSE_SERVICES | {
        "polaris",
        "clickhouse",
    }


@pytest.mark.unit
def test_run_infra_up_bootstraps_day0_config_without_demo_seed(
    tmp_path: Path,
) -> None:
    compose = tmp_path / "docker-compose.local.yml"
    compose.write_text("", encoding="utf-8")
    venv_python, _ = _create_fake_venv_and_secrets(tmp_path)
    env = tmp_path / ".env"
    env.write_text("INTEGRENA_ENV=local\n", encoding="utf-8")
    invoked: list[tuple[str, ...]] = []

    def fake_runner(argv: Sequence[str], _capture: bool) -> CommandResult:
        invoked.append(tuple(argv))
        return CommandResult(returncode=0, stdout="", stderr="")

    code = run_infra_up(
        profile=InfraProfile.CORE,
        timeout_seconds=5.0,
        compose_file=compose,
        env_path=env,
        example_path=tmp_path / ".env.example",
        venv_python_path=venv_python,
        evaluator=lambda _p, _t: True,
        runner=fake_runner,
        port_in_use_fn=lambda _port: False,
        schema_checker=lambda _cs: SchemaReadinessStatus.READY,
    )

    assert code == 0
    assert invoked[4][-3:] == ("scripts/seed_local_cell.py", "--mode", "config")


@pytest.mark.unit
def test_run_infra_up_analytics_passes_analytics_compose_profile(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    compose = tmp_path / "docker-compose.local.yml"
    compose.write_text("", encoding="utf-8")
    venv_python, _ = _create_fake_venv_and_secrets(tmp_path)
    env = tmp_path / ".env"
    env.write_text("INTEGRENA_ENV=local\n", encoding="utf-8")
    invoked: list[tuple[str, ...]] = []

    def fake_runner(argv: Sequence[str], _capture: bool) -> CommandResult:
        invoked.append(tuple(argv))
        return CommandResult(returncode=0, stdout="", stderr="")

    code = run_infra_up(
        profile=InfraProfile.ANALYTICS,
        timeout_seconds=5.0,
        compose_file=compose,
        env_path=env,
        example_path=tmp_path / ".env.example",
        venv_python_path=venv_python,
        evaluator=lambda _p, _t: True,
        runner=fake_runner,
        port_in_use_fn=lambda _port: False,
        schema_checker=lambda _cs: SchemaReadinessStatus.READY,
    )

    assert code == 0
    assert "--profile" in invoked[1]
    assert "analytics" in invoked[1]
    assert "Integrena Local Utility Cell Ready" in capsys.readouterr().out


@pytest.mark.unit
def test_ensure_env_file_copies_template_when_missing(tmp_path: Path) -> None:
    example = tmp_path / ".env.example"
    env = tmp_path / ".env"
    example.write_text("CELL_ENV=local\n", encoding="utf-8")

    status = ensure_env_file(env_path=env, example_path=example)

    assert status is EnvEnsureStatus.CREATED
    assert env.read_text(encoding="utf-8") == "CELL_ENV=local\n"


@pytest.mark.unit
def test_ensure_env_file_preserves_existing_env(tmp_path: Path) -> None:
    example = tmp_path / ".env.example"
    env = tmp_path / ".env"
    example.write_text("CELL_ENV=example\n", encoding="utf-8")
    env.write_text("CELL_ENV=custom\n", encoding="utf-8")

    status = ensure_env_file(env_path=env, example_path=example)

    assert status is EnvEnsureStatus.ALREADY_EXISTS
    assert env.read_text(encoding="utf-8") == "CELL_ENV=custom\n"


@pytest.mark.unit
def test_ensure_env_file_reports_missing_template(tmp_path: Path) -> None:
    status = ensure_env_file(
        env_path=tmp_path / ".env",
        example_path=tmp_path / ".env.example",
    )

    assert status is EnvEnsureStatus.TEMPLATE_MISSING


@pytest.mark.unit
def test_wait_for_probes_succeeds_after_transient_retries() -> None:
    probe = _sample_probe("PostgreSQL 16")
    attempts = {"count": 0}
    sleeps: list[float] = []
    now = {"t": 0.0}

    def evaluator(_probe: LocalServiceProbe, _timeout: float) -> bool:
        attempts["count"] += 1
        return attempts["count"] >= 3

    def sleep_fn(seconds: float) -> None:
        sleeps.append(seconds)
        now["t"] += seconds

    ok, missing = wait_for_probes(
        (probe,),
        timeout_seconds=10.0,
        poll_interval_seconds=1.0,
        evaluator=evaluator,
        clock_fn=lambda: now["t"],
        sleep_fn=sleep_fn,
    )

    assert ok is True
    assert missing == ()
    assert len(sleeps) == 2


@pytest.mark.unit
def test_wait_for_probes_returns_missing_names_on_timeout() -> None:
    probe = _sample_probe("Keycloak OIDC")
    now = {"t": 0.0}

    def sleep_fn(seconds: float) -> None:
        now["t"] += seconds

    ok, missing = wait_for_probes(
        (probe,),
        timeout_seconds=2.0,
        poll_interval_seconds=1.0,
        evaluator=lambda _p, _t: False,
        clock_fn=lambda: now["t"],
        sleep_fn=sleep_fn,
    )

    assert ok is False
    assert missing == ("Keycloak OIDC",)


@pytest.mark.unit
def test_run_preflight_reports_missing_venv(tmp_path: Path) -> None:
    _, secrets_dir = _create_fake_venv_and_secrets(tmp_path)
    env = tmp_path / ".env"
    env.write_text(f"INTEGRENA_SECRETS_DIR={secrets_dir}\n", encoding="utf-8")

    ok, issues = run_preflight(
        env_path=env,
        venv_python_path=tmp_path / "missing-venv" / "python",
        probes=(_sample_probe("PostgreSQL 16"),),
        evaluator=lambda _p, _t: True,
    )

    assert ok is False
    assert issues == ("Python virtual environment (.venv) is missing (run: pnpm setup)",)


@pytest.mark.unit
def test_run_preflight_reports_missing_secrets_dir(tmp_path: Path) -> None:
    venv_python, _ = _create_fake_venv_and_secrets(tmp_path)
    missing_secrets = tmp_path / "missing-secrets"
    env = tmp_path / ".env"
    env.write_text(f"INTEGRENA_SECRETS_DIR={missing_secrets}\n", encoding="utf-8")

    ok, issues = run_preflight(
        env_path=env,
        venv_python_path=venv_python,
        probes=(_sample_probe("PostgreSQL 16"),),
        evaluator=lambda _p, _t: True,
    )

    assert ok is False
    assert any("Local secrets directory" in issue for issue in issues)


@pytest.mark.unit
def test_run_preflight_ignores_optional_services(tmp_path: Path) -> None:
    venv_python, secrets_dir = _create_fake_venv_and_secrets(tmp_path)
    env = tmp_path / ".env"
    env.write_text(f"INTEGRENA_SECRETS_DIR={secrets_dir}\n", encoding="utf-8")
    probes = (
        _sample_probe("PostgreSQL 16", tier=ProbeTier.CORE),
        _sample_probe("Redpanda (Kafka)", tier=ProbeTier.OPTIONAL),
        _sample_probe("ClickHouse", tier=ProbeTier.ANALYTICS),
        _sample_probe("OpenObserve", tier=ProbeTier.OBSERVABILITY),
    )

    ok, issues = run_preflight(
        env_path=env,
        venv_python_path=venv_python,
        probes=probes,
        evaluator=lambda p, _t: p.name == "PostgreSQL 16",
    )

    assert ok is True
    assert issues == ()


@pytest.mark.unit
def test_format_status_table_lists_up_down_probes() -> None:
    table = format_status_table(
        infra_probes=CORE_INFRA_PROBES[:2],
        app_probes=DEV_APP_PROBES[:1],
        evaluator=lambda p, _t: p.name == "PostgreSQL 16",
    )

    assert "UP    PostgreSQL 16" in table
    assert "DOWN  Temporal Server" in table
    assert "DOWN  Operations API" in table


@pytest.mark.unit
def test_format_ready_summary_includes_primary_commands() -> None:
    summary = format_ready_summary()

    assert "pnpm dev" in summary
    assert "pnpm infra:restart" in summary
    assert "OpenObserve" in summary
    assert "admin@utility.local" in summary


@pytest.mark.unit
def test_cli_ensure_env_creates_file(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    example = tmp_path / ".env.example"
    env = tmp_path / ".env"
    example.write_text("INTEGRENA_ENV=local\n", encoding="utf-8")

    code = main(["ensure-env"], env_path=env, example_path=example)

    captured = capsys.readouterr()
    assert code == 0
    assert "Created .env" in captured.out


@pytest.mark.unit
def test_cli_ensure_env_exits_nonzero_when_template_missing(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code = main(
        ["ensure-env"],
        env_path=tmp_path / ".env",
        example_path=tmp_path / ".env.example",
    )

    captured = capsys.readouterr()
    assert code == 1
    assert "Missing template configuration file" in captured.err


@pytest.mark.unit
def test_cli_wait_infra_exits_zero_when_healthy(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code = main(
        ["wait-infra", "--timeout", "1"],
        env_path=tmp_path / ".env",
        evaluator=lambda _p, _t: True,
    )

    captured = capsys.readouterr()
    assert code == 0
    assert "healthy and ready" in captured.out


@pytest.mark.unit
def test_cli_wait_infra_exits_nonzero_on_timeout(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code = main(
        ["wait-infra", "--timeout", "0"],
        env_path=tmp_path / ".env",
        evaluator=lambda _p, _t: False,
    )

    captured = capsys.readouterr()
    assert code == 1
    assert "Timed out waiting" in captured.err


@pytest.mark.unit
def test_cli_preflight_exits_zero_when_healthy(tmp_path: Path) -> None:
    venv_python, secrets_dir = _create_fake_venv_and_secrets(tmp_path)
    env = tmp_path / ".env"
    env.write_text(f"INTEGRENA_SECRETS_DIR={secrets_dir}\n", encoding="utf-8")

    code = main(
        ["preflight"],
        env_path=env,
        venv_python_path=venv_python,
        evaluator=lambda _p, _t: True,
    )

    assert code == 0


@pytest.mark.unit
def test_cli_preflight_exits_nonzero_when_infra_down(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    venv_python, secrets_dir = _create_fake_venv_and_secrets(tmp_path)
    env = tmp_path / ".env"
    env.write_text(f"INTEGRENA_SECRETS_DIR={secrets_dir}\n", encoding="utf-8")

    code = main(
        ["preflight"],
        env_path=env,
        venv_python_path=venv_python,
        evaluator=lambda _p, _t: False,
    )

    captured = capsys.readouterr()
    assert code == 1
    assert "pnpm infra:up" in captured.err


@pytest.mark.unit
def test_cli_status_renders_all_sections(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code = main(
        ["status"],
        env_path=tmp_path / ".env",
        evaluator=lambda _p, _t: True,
    )

    captured = capsys.readouterr()
    assert code == 0
    assert "[Infrastructure]" in captured.out
    assert "[Dev Services]" in captured.out
    assert "OpenObserve" in captured.out
    assert "OTel Collector" in captured.out


@pytest.mark.unit
def test_cli_summary_exits_zero(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    code = main(["summary"], env_path=tmp_path / ".env")

    captured = capsys.readouterr()
    assert code == 0
    assert "Integrena Local Utility Cell Ready" in captured.out
