"""Unit tests for domain-agnostic temporal runtime, payload guards, errors, and Replayer."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path

import pytest
from temporalio.exceptions import ApplicationError

from temporal import (
    HARD_TEMPORAL_GRPC_PAYLOAD_BYTES,
    TemporalConnectionConfig,
    TemporalTlsConfig,
    WorkerPoolSpec,
    build_activity_retry_policy,
    build_sandbox_runner,
    load_temporal_tls_config,
    raise_temporal_non_retryable_error,
    raise_temporal_rate_limit_error,
    raise_temporal_retryable_error,
    replay_workflow_history_json,
    validate_temporal_payload_size,
)


@dataclass(frozen=True)
class _SampleDto:
    name: str
    blob: str


class _UnserializableObject:
    pass


@pytest.mark.unit
def test_validate_temporal_payload_size_accepts_small_dto() -> None:
    res = validate_temporal_payload_size(_SampleDto(name="ok", blob="abc"))
    assert res.is_ok
    assert res.unwrap() < 100


@pytest.mark.unit
def test_validate_temporal_payload_size_blocks_oversized_dto() -> None:
    res = validate_temporal_payload_size(_SampleDto(name="big", blob="x" * 2048), max_bytes=128)
    assert res.is_err
    assert res.unwrap_err().code == "TEMPORAL_PAYLOAD_TOO_LARGE"


@pytest.mark.unit
def test_validate_temporal_payload_size_rejects_unserializable_payload() -> None:
    res = validate_temporal_payload_size(_UnserializableObject())
    assert res.is_err
    assert res.unwrap_err().code == "TEMPORAL_PAYLOAD_NOT_SERIALIZABLE"


@pytest.mark.unit
def test_validate_temporal_payload_size_rejects_invalid_limits() -> None:
    with pytest.raises(ValueError, match="max_bytes"):
        validate_temporal_payload_size({"a": 1}, max_bytes=0)
    with pytest.raises(ValueError, match="max_bytes"):
        validate_temporal_payload_size({"a": 1}, max_bytes=True)
    with pytest.raises(ValueError, match="max_bytes"):
        validate_temporal_payload_size(
            {"a": 1},
            max_bytes=HARD_TEMPORAL_GRPC_PAYLOAD_BYTES + 1,
        )


@pytest.mark.unit
def test_load_temporal_tls_config_reads_pem_files(tmp_path: Path) -> None:
    ca = tmp_path / "ca.pem"
    cert = tmp_path / "client.pem"
    key = tmp_path / "client.key"
    ca.write_bytes(b"CA-PEM")
    cert.write_bytes(b"CERT-PEM")
    key.write_bytes(b"KEY-PEM")

    tls = TemporalTlsConfig(
        ca_cert_path=str(ca),
        client_cert_path=str(cert),
        client_key_path=str(key),
        domain="temporal.cell.internal",
    )
    sdk_tls = load_temporal_tls_config(tls)
    assert sdk_tls.server_root_ca_cert == b"CA-PEM"
    assert sdk_tls.client_cert == b"CERT-PEM"
    assert sdk_tls.client_private_key == b"KEY-PEM"
    assert sdk_tls.domain == "temporal.cell.internal"


@pytest.mark.unit
def test_temporal_tls_config_requires_matching_cert_key() -> None:
    with pytest.raises(ValueError, match="client_cert_path and client_key_path"):
        TemporalTlsConfig(client_cert_path="/tmp/only-cert.pem")


@pytest.mark.unit
def test_temporal_connection_config_validates_host_namespace() -> None:
    cfg = TemporalConnectionConfig(target_host="localhost:7233", namespace="utility-cell")
    assert cfg.target_host == "localhost:7233"

    with pytest.raises(ValueError, match="target_host"):
        TemporalConnectionConfig(target_host=" ")
    with pytest.raises(ValueError, match="namespace"):
        TemporalConnectionConfig(target_host="localhost:7233", namespace=" ")


@pytest.mark.unit
def test_worker_pool_spec_enforces_configuration_bounds() -> None:
    spec = WorkerPoolSpec(
        task_queue="hes-itron",
        max_concurrent_activities=16,
        max_task_queue_activities_per_second=10.0,
        graceful_shutdown_timeout_seconds=45.0,
        max_cached_workflows=500,
        build_id="energy-v1.0.0",
        identity="worker-pod-1",
    )
    assert spec.max_task_queue_activities_per_second == 10.0
    assert spec.graceful_shutdown_timeout_seconds == 45.0

    with pytest.raises(ValueError, match="task_queue"):
        WorkerPoolSpec(task_queue=" ")
    with pytest.raises(ValueError, match="max_concurrent_activities"):
        WorkerPoolSpec(task_queue="q1", max_concurrent_activities=0)
    with pytest.raises(ValueError, match="max_task_queue_activities_per_second"):
        WorkerPoolSpec(task_queue="q1", max_task_queue_activities_per_second=0.0)
    with pytest.raises(ValueError, match="max_activities_per_second"):
        WorkerPoolSpec(task_queue="q1", max_activities_per_second=float("nan"))
    with pytest.raises(ValueError, match="graceful_shutdown_timeout_seconds"):
        WorkerPoolSpec(task_queue="q1", graceful_shutdown_timeout_seconds=-1.0)
    with pytest.raises(ValueError, match="max_cached_workflows"):
        WorkerPoolSpec(task_queue="q1", max_cached_workflows=-1)
    with pytest.raises(ValueError, match="build_id"):
        WorkerPoolSpec(task_queue="q1", build_id="  ")
    with pytest.raises(ValueError, match="identity"):
        WorkerPoolSpec(task_queue="q1", identity="  ")


@pytest.mark.unit
def test_raise_temporal_rate_limit_error_clamps_retry_after() -> None:
    with pytest.raises(ApplicationError) as exc_info:
        raise_temporal_rate_limit_error(
            code="HTTP_429",
            message="Rate limited bearer secret_token_abc",
            retry_after_seconds=45.0,
        )
    err = exc_info.value
    assert not err.non_retryable
    assert err.type == "HTTP_429"
    assert err.next_retry_delay == timedelta(seconds=45.0)
    assert "secret_token_abc" not in str(err)

    with pytest.raises(ApplicationError) as nan_exc:
        raise_temporal_rate_limit_error(
            code="",
            message="invalid delay",
            retry_after_seconds=float("nan"),
        )
    assert nan_exc.value.type == "RATE_LIMITED"
    assert nan_exc.value.next_retry_delay == timedelta(seconds=1.0)


@pytest.mark.unit
def test_raise_temporal_retryable_non_retryable_helpers() -> None:
    with pytest.raises(ApplicationError) as retry_exc:
        raise_temporal_retryable_error(code="HTTP_503", message="Upstream unavailable")
    assert not retry_exc.value.non_retryable
    assert retry_exc.value.type == "HTTP_503"

    with pytest.raises(ApplicationError) as fatal_exc:
        raise_temporal_non_retryable_error(code="HTTP_400", message="Bad schema")
    assert fatal_exc.value.non_retryable
    assert fatal_exc.value.type == "HTTP_400"


@pytest.mark.unit
def test_build_activity_retry_policy_enforces_finite_bounds() -> None:
    policy = build_activity_retry_policy(
        initial_interval_seconds=1.0,
        backoff_coefficient=2.0,
        maximum_interval_seconds=60.0,
        maximum_attempts=4,
        non_retryable_error_types=("HTTP_400",),
    )
    assert policy.maximum_attempts == 4
    assert policy.non_retryable_error_types == ["HTTP_400"]

    with pytest.raises(ValueError, match="initial_interval_seconds"):
        build_activity_retry_policy(initial_interval_seconds=0.0)
    with pytest.raises(ValueError, match="initial_interval_seconds"):
        build_activity_retry_policy(initial_interval_seconds=float("nan"))
    with pytest.raises(ValueError, match="backoff_coefficient"):
        build_activity_retry_policy(backoff_coefficient=0.5)
    with pytest.raises(ValueError, match="maximum_interval_seconds"):
        build_activity_retry_policy(maximum_interval_seconds=float("inf"))
    with pytest.raises(ValueError, match="maximum_attempts"):
        build_activity_retry_policy(maximum_attempts=-1)


@pytest.mark.unit
def test_build_sandbox_runner_narrows_passthrough_modules() -> None:
    runner = build_sandbox_runner(passthrough_modules=("energy.contracts",))
    assert "seedwork" in runner.restrictions.passthrough_modules
    assert "canonical" not in runner.restrictions.passthrough_modules
    assert "temporal.contracts" in runner.restrictions.passthrough_modules
    assert "temporal.errors" in runner.restrictions.passthrough_modules
    assert "temporal.runtime" not in runner.restrictions.passthrough_modules
    assert "energy.contracts" in runner.restrictions.passthrough_modules


@pytest.mark.unit
async def test_replay_workflow_history_json_rejects_empty_workflows() -> None:
    res = await replay_workflow_history_json(
        workflows=(),
        workflow_id="wf-1",
        history_json="{}",
    )
    assert res.is_err
    assert res.unwrap_err().code == "EMPTY_REPLAY_WORKFLOWS"


@pytest.mark.unit
async def test_replay_workflow_history_json_distinguishes_corrupt_json() -> None:
    class _DummyWorkflow:
        pass

    res = await replay_workflow_history_json(
        workflows=(_DummyWorkflow,),
        workflow_id="wf-corrupt",
        history_json="not-valid-json",
    )
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_WORKFLOW_HISTORY_JSON"

    # Structurally invalid protobuf JSON triggers google.protobuf.json_format.ParseError
    proto_bad = await replay_workflow_history_json(
        workflows=(_DummyWorkflow,),
        workflow_id="wf-proto-bad",
        history_json='{"events": [{"eventId": "not-a-number"}]}',
    )
    assert proto_bad.is_err
    assert proto_bad.unwrap_err().code == "INVALID_WORKFLOW_HISTORY_JSON"


@pytest.mark.unit
def test_raise_temporal_rate_limit_error_clamps_positive_infinity_to_max_delay() -> None:
    with pytest.raises(ApplicationError) as inf_exc:
        raise_temporal_rate_limit_error(
            code="HTTP_429",
            message="Infinite delay",
            retry_after_seconds=float("inf"),
            max_delay_seconds=300.0,
        )
    assert inf_exc.value.next_retry_delay == timedelta(seconds=300.0)
