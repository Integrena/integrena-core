"""Pure unit tests for ``scripts/local_dev.py`` local DX lifecycle CLI."""

from __future__ import annotations

from pathlib import Path

import pytest

from scripts.local_dev import (
    CORE_INFRA_PROBES,
    DEV_APP_PROBES,
    EnvEnsureStatus,
    LocalDevCommand,
    LocalServiceProbe,
    ProbeKind,
    build_local_probes,
    ensure_env_file,
    format_ready_summary,
    format_status_table,
    load_env_file,
    main,
    parse_cli_args,
    run_preflight,
    wait_for_probes,
)


def _sample_probe(name: str, *, required: bool = True) -> LocalServiceProbe:
    return LocalServiceProbe(
        name=name,
        kind=ProbeKind.TCP,
        host="127.0.0.1",
        port=5432,
        required_for_dev=required,
        display_url="localhost:5432",
    )


def _create_fake_venv_and_secrets(tmp_path: Path) -> tuple[Path, Path]:
    venv_python = tmp_path / ".venv" / "bin" / "python"
    venv_python.parent.mkdir(parents=True)
    venv_python.write_text("", encoding="utf-8")
    secrets_dir = tmp_path / "secrets"
    secrets_dir.mkdir()
    return venv_python, secrets_dir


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
    parsed = parse_cli_args(["wait-infra", "--timeout", "45"])

    assert parsed.command is LocalDevCommand.WAIT_INFRA
    assert parsed.timeout_seconds == 45.0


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
        _sample_probe("PostgreSQL 16", required=True),
        _sample_probe("Redpanda (Kafka)", required=False),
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
    assert "pnpm status" in summary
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
    assert "SFTPGo (Local)" in captured.out


@pytest.mark.unit
def test_cli_summary_exits_zero(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    code = main(["summary"], env_path=tmp_path / ".env")

    captured = capsys.readouterr()
    assert code == 0
    assert "Integrena Local Utility Cell Ready" in captured.out
