# Technical Debt Register — `integrena-core`

> Single source of truth for intentionally deferred architectural refactors, non-blocking cleanups, and verification follow-ups identified during Principal Architect & Principal Code Reviewer audits on `development`.
>
> **Policy:** Active V1 development — eliminate legacy paths cleanly when addressing each item (no shims or dual architectures).

---

## P1 — Structural Decomposition (2-Layer Topology, God-File Splits & DRY)

0. **Collapse 3-Layer Layout (`platform/` + `packages/` + `solutions/`) into Strict 2-Layer Architecture (`platform/` + `solutions/`) — DONE (PR #18 + Platform Independence)**
   - **Completed (PR #18)**: Deleted `packages/` completely; extracted 10 single-capability industry-agnostic platform packages (`platform/{audit,connections,delivery_ledger,entity_map,policies,webhooks,storage,sftp,http_client,olap}`) plus moved `@integrena/ui` to `platform/ui/`; consolidated all 5 Energy vertical packages under `solutions/energy/{canonical,store,ami,connectors,workflows}/` with `tach.toml`, AST cross-package DAG enforcement in `test_architecture_guards.py`, and `Dockerfile.api` enforcing strict 2-layer and API/Worker isolation.
   - **Completed (Platform Independence & Solution Plugins)**:
     - Generalized `platform/authz` + `apps/web` to Layer-1 `PlatformCapability` / `StandardPlatformRole` / `PLATFORM_CAPABILITY_CATALOG` / `BUILTIN_PLATFORM_ROLES` with fail-closed `merge_capability_catalog` & `merge_role_definitions` and widened string capability guards.
     - Promoted `StreamSignalTarget`, `StreamCorrelationResolverPort`, `WorkflowCategory`, `WorkflowTriggerKind`, `WorkflowCatalogEntryDto` (`contains_pii: bool = True`) to `platform/temporal`, `JsonMessagePublisherPort`, `PlatformConnectionCategory`, `ConnectorCatalogItemDto`, `PLATFORM_CONNECTOR_CATALOG` to `platform/connections`, and `CellSettings.enabled_solutions` to `platform/config`.
     - Created `platform/plugins` (pure-stdlib entry-point loader, zero `pubsub`/`fastapi` deps) and container-isolated `solutions/energy/api_plugin` (`integrena.api_plugins`) + `solutions/energy/worker_plugin` (`integrena.worker_plugins`).
     - Inverted `apps/worker` to **zero `energy_*` imports** (all 9 `energy_*` edges removed from `tach.toml` & `apps/worker/pyproject.toml`; empty tiers skipped cleanly in platform-only `--tier all` mode) and wired `apps/api` catalogs, pipelines, discovery, policies, allowed connection categories, supported canonical entity types, non-PII delivery source ref types, webhook allowlists, OpenAPI title, and authz catalogs through `ApiPluginBundle` (with `energy-api-plugin` owning `EnergyDiscoveryCatalog` and zero `energy-connectors`/`duckdb`/`pyiceberg` dependencies in `Dockerfile.api`).
   - **Remaining API verticalization follow-up (tracked alongside P1 #4)**: Complete Energy Data Explorer / Energy router pluginization (`EntityHandlerRegistry`, vertical FastAPI router mounting, webhook `CommandCorrelationResolverPort` inversion out of `webhooks/_dispatch_command.py`, and plugin-owned pipeline stage metric projections in `DeclarativePipelineCatalogAdapter`) so `apps/api` can drop its remaining `energy_canonical` / `energy_store` / `energy_ami` dependencies.

1. **Split Platform vs. Energy Read Queries (`ops_read_repository.py`) — DONE**
   - **Completed**: Added CQRS query ports (`RawEventAuditQueryPort`, `DeliveryLedgerQueryPort` with partial-GIN containment + bounded query/pattern guards, `SyncRunQueryPort`) on `platform/{audit,delivery_ledger,connections}`, extracted `EnergyHealthMetricsSnapshot`, deleted all platform table reads from `solutions/energy/store/src/energy_store/repositories/ops_read_repository.py`, composed `OpsHealthMetricsSnapshot` atomically inside `SqlAlchemyOpsStore`'s `REPEATABLE READ READ ONLY` snapshot session, and split `tach.toml` into `energy_store.models` (FK metadata only) vs `energy_store.repositories` (zero platform ORM imports).

2. **Persistence Follow-up (`audit`) — DONE**
   - **Completed**: Added `DatabaseProviderAuditLogRepository(AuditLogRepositoryPort)` in `platform/audit` with narrow PostgreSQL integration coverage alongside `DatabaseProviderRawEventRepository`, `DatabaseProviderDeliveryLedgerRepository`, and `DatabaseProviderSyncRunRepository`.

3. **Split Frontend God Pages, Mutations & HTTP Layer (`<= 250` LOC React components, `<= 350` LOC modules, localized tab/dialog state) — DONE (PR 3B)**
   - **Completed (PR 3B):**
     - Replaced `apps/web/src/adapters/http/schemas.ts` (1,149 LOC) with 9 strict star-DAG domain schema files under `apps/web/src/adapters/http/schemas/` (`<= 290` LOC each, all shared wire schemas in `common.ts`) and `http-ops-repository.ts` (2,491 LOC) with 11 focused HTTP sub-clients/mappers under `apps/web/src/adapters/http/clients/` (`<= 341` LOC each) plus a thin 153-LOC prototype-method `HttpOpsCockpitRepository` composer.
     - Replaced `apps/web/src/application/use-ops-mutations.ts` (1,609 LOC) with 7 domain mutation modules under `apps/web/src/application/mutations/` (`<= 320` LOC each) and `apps/web/src/testing/in-memory-ops-repository.ts` (2,634 LOC) with 12 focused stores/fixtures under `apps/web/src/testing/in-memory/` plus a thin 164-LOC prototype-method `InMemoryOpsCockpitRepository` composer.
     - Decomposed `ConnectionDetailPage.tsx` (2,525 → 189 LOC shell) into `pages/connections/` (`ConnectionSettingsTab`, `ConnectionMetadataHealthSection`, `use-connection-settings-form`, `ConnectionEntitiesTab`, `ConnectionEntitiesSummaryBar`, `EntitySyncTableSection`, `use-connection-entity-actions`, `DiscoverEntitiesSheet`, `DiscoveredEntityCard`, `use-discover-entities`, `InitialSyncSheet`, `OngoingSyncSheet`, `OngoingEntityActionsCell`, `ResetEntityCheckpointDialog`, `RemoveEntityDialog`, `entity-columns-common`, `initial-entity-columns`, `ongoing-entity-columns`, `entity-sync-helpers`) and `EntityDetailPage.tsx` (1,499 → 218 LOC shell) into `pages/connections/entity/` (`EntityDetailHeader`, `EntityDataTab`, `EntitySchemaTab`, `EntityRunsTab`, `InitialSyncRunCard`, `entity-run-columns`, `EntitySettingsTab`, `EntitySyncConfigForm`, `use-entity-settings-form`, `EntityMaintenanceSection`, `use-entity-detail-actions`, `entity-helpers`) — all React components `<= 239` LOC.
     - Decomposed `WorkflowsPage.tsx` (990 → 148 LOC shell) into localized `pages/workflows/` (`WorkflowRunsTab`, `workflow-run-columns`, `WorkflowCatalogTab`, `WorkflowSchedulesTab`, `workflow-schedule-columns`, `TriggerScheduleDialog`, `workflow-helpers`) and `NotificationsPage.tsx` (869 → 110 LOC shell) + `AlertRuleSheet.tsx` (547 → 233 LOC) into localized `pages/notifications/` (`NotificationInboxTab`, `NotificationInboxCard`, `NotificationDeliveriesTab`, `notification-delivery-columns`, `AlertRulesTab`, `alert-rule-columns`, `NotificationPreferencesTab`, `AlertRuleTransportSection`, `alert-rule-validation`, `notification-constants`), plus shared `CursorPaginationBar` and `OffsetPaginationBar` in `presentation/shared/`.
   - **Remaining Untouched Frontend Large Files (Follow-up):**
     - `apps/web/src/application/use-ops-queries.ts` (746 LOC), `apps/web/src/presentation/pages/LineageSearchPage.tsx` (728 LOC), `apps/web/src/presentation/pages/QuarantineWorkbenchPage.tsx` (511 LOC), `apps/web/src/presentation/pages/RecordDetailPage.tsx` (479 LOC), `apps/web/src/presentation/pages/ConnectionsHealthPage.tsx` (451 LOC), `apps/web/src/presentation/pages/HealthOverviewPage.tsx` (443 LOC).

4. **Split Backend Application & Router God Files + Declarative `EntityHandlerRegistry` — DONE (PR 3A)**
   - **Completed (PR 3A):**
     - Replaced `apps/api/src/api/application/data_explorer.py` (1,669 LOC) with co-located `apps/api/src/api/application/data_explorer/` backed by an immutable `MappingProxyType` `EntityHandlerRegistry` and reusable `_PostgresEntityHandler[TRecord]` + `IntervalReadingEntityHandler`, eliminating all three 11-way `if/elif` chains and unifying pre-DB fail-closed PII list/detail auditing across `CONSUMERS`, `PREMISES`, and `DEVICE_COMMANDS`.
     - Replaced `apps/api/src/api/application/connections.py` (2,129 LOC) with 17 focused co-located CQRS modules under `apps/api/src/api/application/connections/` (plus shared `api/application/_shared.py`, injectable `ConnectionProbeStrategy` registry, timeout-guarded `_tcp_probe.py`, `TestConnectionUseCase.__test__ = False`, and `seedwork.normalize_optional_utc` clock validation).
     - Replaced `apps/api/src/api/application/webhooks.py` (1,608 LOC) with strictly acyclic `apps/api/src/api/application/webhooks/` (`responses.py`, `_shared.py`, `auth.py`, `_dispatch_data.py`, `_dispatch_command.py`, `receive_ingress.py`, `endpoints.py`, `routes.py`), eliminating the duplicate `_UnsetType`/`UNSET` sentinel in favor of `seedwork.UNSET` and normalizing all admin use cases to `NAIVE_TIMESTAMP` clock guards.
     - Replaced `apps/api/src/api/routers/connections.py` (1,041 LOC) with `apps/api/src/api/routers/connections/` (`schemas.py`, `connections_routes.py`, `entities_routes.py`, `entity_records_routes.py`, `__init__.py`) and `apps/api/src/api/routers/webhooks.py` (464 LOC) with `apps/api/src/api/routers/webhooks/` (`schemas.py`, `ingress_routes.py`, `admin_routes.py`, `__init__.py`), preserving 83/83 exact OpenAPI `(method, path, tags, operationId)` parity and static route precedence.
   - **Remaining Backend Adapter & Energy Solution God Files (PR 3C):**
     - `solutions/energy/connectors/src/energy_connectors/enterprise/disconnect_commands.py` (~1,476 LOC)
     - `solutions/energy/workflows/src/energy_workflows/activities/remote_disconnect_activities.py` (~1,767 LOC)
     - `solutions/energy/store/src/energy_store/repositories/ops_read_repository.py` (~1,620 LOC)
     - `apps/api/src/api/adapters/sqlalchemy_ops_store.py` (~1,453 LOC)

5. **Canonical Model & Arrow Schema Clean V1 Alignment**
   - `solutions/energy/ami/src/energy_ami/schemas/arrow_schemas.py`: rename Arrow columns `service_point_id`/`premise_id` -> `service_point_code`/`premise_code` and update Parquet readers/writers/seeds together.
   - `solutions/energy/canonical/src/energy_canonical/models/meter_hes_binding.py` + `solutions/energy/store/src/energy_store/models.py` + `0001_initial_utility_cell_schema.py`: replace raw string `MeterHesBinding.protocol` (`"REST"`) with a `StrEnum` + PostgreSQL `CheckConstraint`.
   - `solutions/energy/canonical/src/energy_canonical/models/meter_asset.py`: add invariant validation on `MeterAssetVeeSnapshot` and extract shared `_clean()` / pagination validator helpers across canonical models & repositories.
   - *(Resolved/superseded: `DiscoveredEntitySchema.to_schema_json()` handles `canonical_entity_type=None` cleanly in `platform/connections/src/connections/discovery.py`, and `EntityConfigInputRequest.canonical_entity_type` stays `str | None` so API discovery payloads are vertical-agnostic while `SaveConnectionEntitiesUseCase` strictly validates against `ApiPluginBundle.supported_canonical_entity_types` with `422 UNSUPPORTED_ENTITY`.)*

6. **Multi-Industry Connector & Multi-Broker Platform Generalization — DONE**
   - **Completed**:
     - **Broker-Agnostic `ack_token` (`platform/pubsub` + `platform/temporal` + `apps/worker`):** Generalized `PublishReceipt` (`broker_ref`), `ReceivedMessage`, `BatchDisposition`, `build_dlq_envelope` (`x-dlq-source-ack-token`), `StreamMessageCoordinateDto`, `StreamBatchMessageDto`, `TemporalStreamBridge` (all 3 dispatch modes, `stream:<topic>:<message_id>` stable dedup + hashed S3 keys, configurable `source_transport`), `OutageBatchActivities`, and `outage_burst_bench` to opaque `ack_token: str`, with non-optional internal `_FetchedPartitionRecord` wrappers in Kafka and InMemory consumers.
     - **Connection-Driven External Broker Factory (`platform/pubsub` + `platform/connections` + `apps/worker` + `apps/api`):** Added `BrokerConnectionProfile`, `BrokerConnectionBuilderPort`, `KafkaConnectionBuilder`, and ref-counted `ConnectionBrokerPool` (cancellation-safe async `acquire_publisher` leases, worker-side SSRF/DNS validation via `SsrfPolicy.from_cell_config`, idle-first LRU eviction, CAS `invalidate`, non-pooled `build_consumer`), `resolve_broker_connection_auth` (plaintext broker guard, file-and-directory `mtls_dir` symlink jail, SASL/OAUTHBEARER validation) wired into API `TestConnectionUseCase` Kafka preflight with `mtls_dir` parity, fail-closed `MdmCommandCallbackAdapter` & `KafkaHesDeviceCommandAdapter` external routing, and `ConnectionBackedCommandMessagePublisher` with default-bus and external-pool `KAFKA_PRODUCER_FATAL` auto-recovery. *(External inbound consumer wiring in `apps/worker/src/worker/runner.py` and non-Kafka broker builders AMQP/MQTT/JMS are clean Open-Closed follow-ups.)*
     - **Horizontal REST Discovery Promoted to `platform/connections`:** Moved `GenericRestDiscoveryConnector`, `EntityDiscoveryPort`, `DiscoveredEntitySchema` (`canonical_entity_type: str | None`), `EntityDiscoveryCatalogPort`, fail-closed `EmptyDiscoveryCatalog`, and `_CANONICAL_ENTITY_TOKEN_RE` guard into `platform/connections/src/connections/discovery.py`, with `EnergyDiscoveryCatalog` owned by `solutions/energy/api_plugin/src/energy_api_plugin/discovery.py` and injected at Composition Roots.
     - **Horizontal App Connector Rule:** Cross-industry enterprise connectors (Salesforce, QuickBooks, SAP S/4HANA Core, ServiceNow, EDI) belong in `platform/` returning generic records, while vertical solutions (`solutions/energy/connectors/`) own only industry-specific systems (Itron, Landis+Gyr, Sensus, ZONOS, Siemens EnergyIP, SAP IS-U) and thin canonical mappers.

7. **Replace Dedicated `OutageRecord` / `outage_repository.py` with Canonical IEC 61968-9 `MeterEvent` (`meter_events` / `meter_event_repository.py`) — DONE**
   - **Completed**: Replaced `OutageRecord` / `OutageEvent` / `OutageSeverity` / `OutageStatus` / `OutageRepositoryPort` / `outage_repository.py` / `outages` table / `/api/v1/outages` cleanly with canonical IEC 61968-9 `MeterEvent` (`ig_mev_*`, `MeterEventCategory`, `MeterEventSeverity`, `MeterEventStatus`), `meter_events` table (in `0001_initial_utility_cell_schema.py`), `MeterEventRepositoryPort`, `meter_event_repository.py`, `/api/v1/meter-events`, Data Explorer `meter_events` entity, Web Cockpit UI, simulators, seed scripts, and docs — with zero legacy shims or facades. `"outage"` remains strictly scoped to UC-01 workflows (`OutageBatchWorkflow`, `OutageEscalationSweepWorkflow`), OMS HTTP wire payloads, HES Last-Gasp Kafka ACL, notification alert category, and UC-02 disconnect policy key.

---

## P2 — Performance, Schema & Operational Hardening

1. **Migration & Index Alignment (`0001_initial_utility_cell_schema.py` & `models.py`)**
   - Align explicit `fk_*` constraint names between `0001_initial_utility_cell_schema.py` and `solutions/energy/store/src/energy_store/models.py`.
   - Add `(effective_from_utc DESC, meter_serial)` index on `meter_assets` to support default Data Explorer sorting (`ops_read_repository.py:850`).
2. **Worker & Ingestor Cleanups**
   - Remove unused legacy silent-fallback parsing helpers (`parse_decimal`, `parse_strenum`, `parse_optional_strenum`, `parse_datetime`) from `solutions/energy/workflows/src/energy_workflows/activities/ingestors/base.py`.
   - Deduplicate terminal failure handling in `connection_entity_sync_activities.py:282-304` via `self._fail_run_and_raise(...)`.
   - *(Resolved: `_deterministic_batch_id` now hashes JSON-serialized sorted `ack_token`s, `plan_stream_batch_chunks` recursively bisects on `validate_temporal_payload_size`, and `simulators/fixtures/temporal_histories/outage_batch_v1.json` was regenerated with `heartbeatTimeout=10s` and `ack_token` frames.)*
3. **Minor Backend Polish**
   - Include `service_point`, `hes_binding`, and `grid_topology` in `has_any` check in `apps/api/src/api/application/lineage.py:160-170`.
   - Replace magic status tuple in `ops_read_repository.py` with `MeterLifecycleStatus`.
   - Map `updated_at_utc` in `meter_asset_to_record` (`meter_asset_repository.py:52-70`).
   - Raise `platform/notification/src/` coverage floor in `scripts/check_coverage.py` from 65% ratchet floor to 80% as adapter tests expand.
   - Tighten `OpsStorePort.get_record_detail_snapshot` typing *(resolved: `TestConnectionUseCase.__test__ = False` added in PR 3A)*.

---

## P3 — Frontend Design System, Polish & Documentation

1. **Theme & Styling Token Cleanup**
   - Move `localStorage.setItem` side effect out of `setThemeState` updater in `apps/web/src/application/theme.tsx:85-91` and update `apps/web/index.html:6` to `<meta name="color-scheme" content="light dark" />`.
   - Replace remaining non-semantic Tailwind palette colors (`OidcProviderRuntime.tsx:85`, `ConnectorIcon.tsx:10,150,164`) and arbitrary pixel classes (`max-w-[1600px]`, `max-w-[210px]`, `w-[108px]`, `min-h-[220px]`, `rounded-[2px]`, etc.) across `apps/web` and `platform/ui` with design-system scale tokens.
   - Remove duplicate `iconSm` size variant in `platform/ui/src/components/ui/button.tsx:32` (keep `icon-sm`).
2. **Accessibility Polish**
   - Add `aria-pressed` on template buttons (`CreateConnectionPage.tsx:169-178`) and heatmap cells (`activity-heatmap.tsx:75-110`); add `role="img"` + `aria-hidden="true"` on tooltip icon (`form-layout.tsx:45-51`); add `aria-hidden="true"` on decorative status dots (`HealthOverviewPage.tsx:339-357`; `WorkflowsPage.tsx` fixed in PR 3B) and legend swatches.
   - Add client-side `secretRef` / `mtlsCertPath` required validation on `ConnectionSettingsTab.tsx` edit form to match `CreateConnectionPage.tsx`.
3. **Architecture Documentation Sync**
   - `docs/00_*.md`–`docs/11_*.md`: replace legacy `storm` / `hurricane` terminology and `storm_chaos_bench` references with cause-agnostic `outage_burst` / `outage_burst_bench` naming.
   - `docs/07_infrastructure_security_and_utility_cells.md:59`: fix dangling Mermaid node `GRAF` -> `OO`.
   - `scripts/seed_local_cell.py:217`: update docstring from `29-column` to `30-column`.

---

## P4 — Testing & Live-Database Verification Debt

1. **Live PostgreSQL Integration Suite (59 tests across 8 integration directories + 3 in `test_sqlalchemy_adapters_pg.py` = 62 total)**
   - Live-PG integration suites (`platform/{database,replay,strace,notification,audit,delivery_ledger,connections}/tests/integration`, `solutions/energy/store/tests/integration`) all use nested `SAVEPOINT` rollbacks; refactor `apps/api/tests/api_tests/test_sqlalchemy_adapters_pg.py` (3 tests) to also use nested `SAVEPOINT` rollbacks instead of live commits + `finally: DELETE` cleanup, and mark with `@pytest.mark.integration`.
2. **SRP Test Naming & Missing Regression Coverage**
   - Split remaining conjoined `_and_` test functions across `test_worker_entrypoints.py`, `test_workflow_registry.py`, `test_outage_batch_activities.py`, and `test_connection_entity_sync_workflow.py` *(completed in PR 3A: decomposed the 4 legacy API god test files into focused `<= 350`-LOC SRP test modules; completed in PR 3B: decomposed all frontend god and multi-domain `-and-` test files — `http-ops-repository.test.ts`, `http-ops-repository-uc02.test.ts`, `fetch-http-client.test.ts`, `disconnect-policies.test.tsx`, `architect-remediation-regressions.test.tsx`, `workflows-and-notifications.test.tsx`, `connections-hub.test.tsx`, `pipeline-and-delivery-detail.test.tsx`, and `observability-and-http-telemetry.test.ts` — into single-domain test files all `<= 283` LOC with zero `vi.spyOn` monkeypatching across `@integrena/ui` and `@integrena/web`)*.
   - Add backend security regression tests for: (a) `resource_id` propagation to Local PDP on all 7 entity-scoped connection routes, (b) `premises` PII masking over HTTP, and (c) `source_entity_name` path traversal rejection.
   - Add frontend unit/component tests for: `AppThemeProvider`, `OidcProviderRuntime` 401 silent-renew failure recovery, `resolveConnectionStatusBadge` (`DISABLED` + `HEALTHY`), `EntityDetailPage` paused-entity retry / `CUSTOM` sync window, `DataExplorerPage` entity-switch isolation, and `CodeBlockViewer`.
   - **Mechanical AST Architecture Guards:** Add fast AST checks to `test_architecture_guards.py` (with a shrinking legacy allowlist) enforcing backend `<= 450` LOC / test `<= 350` LOC ceilings, zero `_and_` test function names, zero `MagicMock`/`AsyncMock`/`unittest.mock.patch`/`monkeypatch`, and zero silently discarded `Result` returns in CI.
