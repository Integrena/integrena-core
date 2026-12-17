---
name: testing
description: Enterprise QA & Testing Engineer for Integrena — enforces TDD (Red-Green-Refactor), 5-layer Hexagonal Energy testing pyramid, anti-GOD-test SRP file/function discipline, DST/OBIS pure unit tests, Temporal time-skipping & Replayer gates, Postgres SAVEPOINT narrow integration tests, Vitest UI tests, and 10M-meter scale benchmarks.
---

# Integrena QA & Testing Playbook

All global laws in `.agents/AGENTS.md` apply automatically. Tests are first-class architecture: never write monolithic god test files, brittle mock-heavy unit tests, or conjoined multi-invariant test functions.

## Mandatory 5-Layer Hexagonal Testing Pyramid

1. **Layer 1 — Pure Domain, Policy, Validation & Helper Unit Tests (Zero Mocks — Base of Pyramid):**
   - Test `Result[T, E]`, IEC 62056 OBIS parsing, DST Spring-Forward (23h / 92 intervals), DST Fall-Back (25h / 100 intervals & ambiguous offset quarantine), CT/PT multipliers, solar bi-directional vs. negative consumption, 5/6-digit rollovers, PII maskers, SSRF/CIDR validators, `EntityHandlerRegistry`, and `remediation_hint` completeness directly with real inputs — **zero mocks**.
   - Maintain automated AST architectural guards (`test_architecture_guards.py`) proving zero cloud SDK imports, zero stdlib `logging`, strict 2-layer `platform/*` purity, `tach.toml` DAG compliance, API/Worker container isolation (`Dockerfile.api`), and pure `energy_canonical`.
2. **Layer 2 — Contract & Golden-File Adapter Tests:**
   - Validate Polars/PyArrow HES parsers against anonymized Landis CMEP, Itron MultiSpeak XML, ZONOS OBIS JSON, and Siemens EnergyIP fixtures.
   - Validate HTTP/Zod wire schemas, FastAPI OpenAPI route-surface parity (`(method, path, tags, operationId)`), static-before-parameterized route precedence, and fail-closed platform-only API/Worker boot contracts.
3. **Layer 3 — Temporal Time-Skipping & `Replayer` Determinism Gates:**
   - Use `WorkflowEnvironment.start_time_skipping()` to test multi-hour SLA timeouts, continue-as-new, cancellation, and per-HES Child Workflows in milliseconds.
   - Run `simulators.replay_gate.cli` (`temporalio.worker.Replayer`) against all archived workflow histories in CI to guarantee zero `NonDeterminismError` regressions.
4. **Layer 4 — Narrow Integration Tests (Real Local PostgreSQL + Nested `SAVEPOINT`s):**
   - Test SQLAlchemy repositories, CQRS query ports, and end-to-end API/store flows against real local PostgreSQL 16 inside nested `SAVEPOINT` rollbacks (`connection.begin_nested()` / `join_transaction_mode="create_savepoint"`), Redpanda, RustFS, Polaris Iceberg REST, and optional ClickHouse.
   - Zero physical writes left behind, zero `DELETE` cleanup workarounds, and zero dependence on global `seed.py` state — every fixture is self-contained.
5. **Layer 5 — Scale, Outage Burst & Frontend Behavior Verification:**
   - Run `simulators/outage_burst_bench` proving 10M-meter / 1B-interval throughput (`< 2 GB` RAM/pod) and `< 5s` Outage Burst SLA during simultaneous historical backfill.
   - Test React UI user-visible flows, form validation, error states, and capability gating in `vitest` using Testing Library accessible queries (`getByRole`, `getByLabelText`) — never brittle CSS selectors.

## Strict Test Architecture & Anti-GOD-Test Rules

- **Red-Green-Refactor:** Write failing tests first, implement cleanly to pass, then refactor.
- **Anti-GOD-Test File Discipline:** Keep every test file focused on **1 domain, module, or router** and target `<= 350` LOC. Never bundle unrelated domains (e.g., Data Explorer + Webhooks + Connections Router) into one test file.
- **SRP Test Function Naming (Review-Enforced):** Each test function verifies **one focused behavioral invariant**. Never write conjoined `_and_` test function names — split multi-invariant tests into separate functions.
- **Zero Mocks & Zero Monkeypatching:** Never use `MagicMock`, `AsyncMock`, `unittest.mock.patch`, or `monkeypatch` to reach inside module internals or bypass types. Test pure domain/helpers directly, inject **typed in-memory Port Fakes** implementing the real `Protocol` via Constructor DI (plus `httpx.MockTransport` for outbound HTTP and `CellSettings.from_env({...})` for config), and test repositories/workflows against real local PostgreSQL (`SAVEPOINT` rollbacks) and Temporal.
- **Deterministic Clocks (Zero Wall-Clock Flakes):** Inject deterministic `clock: Callable[[], datetime]` fixtures and Temporal time-skipping — never use `time.sleep` or wall-clock waits in unit tests.
- **Behavioral Assertions Over Call Counts:** Assert state transitions, returned `Result` values, persisted rows, emitted audit/domain events, or rendered UI — never write hollow `mock.assert_called_once()` coverage padding.
- **Strict Test/Prod Separation:** Production code MUST never import test tools or branch on `if env == "test":`; fakes live strictly in `tests/` or `testing/`. Use `__test__ = False` on production classes whose names start with `Test*` (e.g. `TestConnectionUseCase`).
- **Zero Warnings & Full Coverage:** Run `pytest -W error::ResourceWarning --cov=platform --cov=solutions --cov=apps --cov=simulators --cov-report=json:coverage.json` and `uv run python scripts/check_coverage.py` (all 35 package thresholds green).
