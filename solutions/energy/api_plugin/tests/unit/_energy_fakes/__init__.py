"""Shared typed in-memory fakes and FastAPI test fixtures for Energy API plugin unit tests."""

from ._cockpit_fixture_helpers import (
    CockpitSampleData,
    build_cockpit_sample_data,
    make_quarantine_parquet_bytes,
    silver_parquet_bytes,
)
from ._data_explorer_fixtures import build_explorer_app
from ._energy_adapters import (
    InMemoryDeviceCommandRepo,
    InMemoryDisconnectPolicyRepo,
    StubIngressDispatcher,
)
from ._energy_app_fixture import (
    EnergyCockpitEnv,
    build_energy_cockpit_app,
    build_energy_operations_client,
    build_energy_test_app,
)
from ._energy_store import InMemoryEnergyOpsStore
from ._energy_temporal_fakes import (
    DispatchedStageReplay,
    FakeEnergyTemporalOps,
    FakeReplayDispatcherPort,
    FakeWorkflowQueryPort,
    InMemoryReplayLedger,
    sample_replay_records,
)
from ._oidc_harness import OidcTestHarness
from ._platform_fakes import FakeObjectStorage, InMemoryConnectionRepo, InMemoryPlatformOpsStore

__all__ = [
    "CockpitSampleData",
    "DispatchedStageReplay",
    "EnergyCockpitEnv",
    "FakeEnergyTemporalOps",
    "FakeObjectStorage",
    "FakeReplayDispatcherPort",
    "FakeWorkflowQueryPort",
    "InMemoryConnectionRepo",
    "InMemoryDeviceCommandRepo",
    "InMemoryDisconnectPolicyRepo",
    "InMemoryEnergyOpsStore",
    "InMemoryPlatformOpsStore",
    "InMemoryReplayLedger",
    "OidcTestHarness",
    "StubIngressDispatcher",
    "build_cockpit_sample_data",
    "build_energy_cockpit_app",
    "build_energy_operations_client",
    "build_energy_test_app",
    "build_explorer_app",
    "make_quarantine_parquet_bytes",
    "sample_replay_records",
    "silver_parquet_bytes",
]
