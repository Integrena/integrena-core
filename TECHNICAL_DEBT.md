# Technical Debt Register — `integrena-core`

> Single source of truth for intentionally deferred architectural refactors, non-blocking cleanups, and verification follow-ups identified during Principal Architect & Principal Code Reviewer audits on `development`.
>
> **Policy:** Active V1 development — eliminate legacy paths cleanly when addressing each item (no shims or dual architectures).

---

## P1 — Structural Decomposition (2-Layer Topology, God-File Splits & DRY)

0. **Strict 3-Root Capability DAG (`core/platform/*` + `core/connectors/` + `solutions/<vertical>/` + `core/services/*`) — DONE (PR #18 + PR 3 + PR 4A)**
   - **Completed (PR #18)**: Deleted legacy `packages/` root; extracted single-capability industry-agnostic platform packages (`core/platform/{audit,connections,delivery_ledger,entity_map,policies,webhooks,storage,sftp,http_client,olap}`) and moved `@integrena/ui` to `core/ui/`; consolidated Energy packages under `solutions/energy/` with `tach.toml`, AST cross-package DAG enforcement, and `docker/Dockerfile.api` enforcing runtime and API/Worker isolation.
   - **Completed (Platform Independence & Solution Consolidation — PR 3 & PR 4A)**:
     - Generalized `core/platform/authz` + `core/services/web` to Layer-1 `PlatformCapability` / `StandardPlatformRole` / `PLATFORM_CAPABILITY_CATALOG` / `BUILTIN_PLATFORM_ROLES` with fail-closed `merge_capability_catalog` & `merge_role_definitions` and widened string capability guards.
     - Promoted connector-owned discovery manifests (`ConnectorCatalogItemDto.vendor_aliases` & `fallback_entities` + fail-closed `ManifestDiscoveryCatalog`) to `core/platform/connections/src/connections/manifests.py`, deleted `EnergyDiscoveryCatalog`, and isolated shared connectors under `core/connectors/`.
     - Created API-only Layer-1 `core/platform/http_api/` (`auth`, `pdp_runtime`, `errors`, `host`, `ports`, `extension_ports`, `plugin`, `composites`, `schemas`, `workflow_correlation`, `audit_helpers`) with single unified `app.state.api_host` and strongly-typed runtime plugin loading under `core/platform/runtime/`.
     - Inverted `core/services/worker` AND `core/services/api` to **100% zero `energy` imports** (all `energy` dependencies removed from `tach.toml`, `core/services/worker/pyproject.toml`, and `core/services/api/pyproject.toml`), moved all Energy routers, adapters, replay processors, and Data Explorer into `solutions/energy/src/energy/api/`, verified **83/83 exact OpenAPI route parity** + **platform-only zero-`energy` boot**, and enforced 0-byte parent `__init__.py` sandboxes in `test_architecture_v8_guards.py`.

1. **Split Platform vs. Energy Read Queries (`ops_read_repository.py`) — DONE**
   - **Completed**: Added CQRS query ports (`RawEventAuditQueryPort`, `DeliveryLedgerQueryPort` with partial-GIN containment + bounded query/pattern guards, `SyncRunQueryPort`) on `core/platform/{audit,delivery_ledger,connections}`, extracted `EnergyHealthMetricsSnapshot`, deleted all platform table reads from `solutions/energy/src/energy/entities/repositories/ops_read/`, composed `OpsHealthMetricsSnapshot` atomically inside `SqlAlchemyOpsReadRepository`'s `REPEATABLE READ READ ONLY` snapshot session, and split `tach.toml` boundaries.

2. **Persistence Follow-up (`audit`) — DONE**
   - **Completed**: Added `DatabaseProviderAuditLogRepository(AuditLogRepositoryPort)` in `core/platform/audit` with narrow PostgreSQL integration coverage alongside `DatabaseProviderRawEventRepository`, `DatabaseProviderDeliveryLedgerRepository`, and `DatabaseProviderSyncRunRepository`.

3. **Split Frontend God Pages, Mutations & HTTP Layer (`<= 250` LOC React components, `<= 350` LOC modules, localized tab/dialog state) — DONE (PR 3B + PR 4B)**
   - **Completed (PR 3B):**
     - Replaced `core/services/web/src/adapters/http/schemas.ts` (1,149 LOC) with 9 strict star-DAG domain schema files under `core/services/web/src/adapters/http/schemas/` (`<= 290` LOC each, all shared wire schemas in `common.ts`) and `http-ops-repository.ts` (2,491 LOC) with 11 focused HTTP sub-clients/mappers under `core/services/web/src/adapters/http/clients/` (`<= 341` LOC each) plus a thin 153-LOC prototype-method `HttpOpsCockpitRepository` composer.
     - Replaced `core/services/web/src/application/use-ops-mutations.ts` (1,609 LOC) with 7 domain mutation modules under `core/services/web/src/application/mutations/` (`<= 320` LOC each) and `core/services/web/src/testing/in-memory-ops-repository.ts` (2,634 LOC) with 12 focused stores/fixtures under `core/services/web/src/testing/in-memory/` plus a thin 164-LOC prototype-method `InMemoryOpsCockpitRepository` composer.
     - Decomposed `ConnectionDetailPage.tsx` (2,525 → 189 LOC shell) into `pages/connections/` (`ConnectionSettingsTab`, `ConnectionMetadataHealthSection`, `use-connection-settings-form`, `ConnectionEntitiesTab`, `ConnectionEntitiesSummaryBar`, `EntitySyncTableSection`, `use-connection-entity-actions`, `DiscoverEntitiesSheet`, `DiscoveredEntityCard`, `use-discover-entities`, `InitialSyncSheet`, `OngoingSyncSheet`, `OngoingEntityActionsCell`, `ResetEntityCheckpointDialog`, `RemoveEntityDialog`, `entity-columns-common`, `initial-entity-columns`, `ongoing-entity-columns`, `entity-sync-helpers`) and `EntityDetailPage.tsx` (1,499 → 218 LOC shell) into `pages/connections/entity/` (`EntityDetailHeader`, `EntityDataTab`, `EntitySchemaTab`, `EntityRunsTab`, `InitialSyncRunCard`, `entity-run-columns`, `EntitySettingsTab`, `EntitySyncConfigForm`, `use-entity-settings-form`, `EntityMaintenanceSection`, `use-entity-detail-actions`, `entity-helpers`) — all React components `<= 239` LOC.
     - Decomposed `WorkflowsPage.tsx` (990 → 148 LOC shell) into localized `pages/workflows/` (`WorkflowRunsTab`, `workflow-run-columns`, `WorkflowCatalogTab`, `WorkflowSchedulesTab`, `workflow-schedule-columns`, `TriggerScheduleDialog`, `workflow-helpers`) and `NotificationsPage.tsx` (869 → 110 LOC shell) + `AlertRuleSheet.tsx` (547 → 233 LOC) into localized `pages/notifications/` (`NotificationInboxTab`, `NotificationInboxCard`, `NotificationDeliveriesTab`, `notification-delivery-columns`, `AlertRulesTab`, `alert-rule-columns`, `NotificationPreferencesTab`, `AlertRuleTransportSection`, `alert-rule-validation`, `notification-constants`), plus shared `CursorPaginationBar` and `OffsetPaginationBar` in `presentation/shared/`.
   - **Completed (PR 4B):**
     - Relocated `@integrena/ui` out of `core/platform/ui` into `core/ui` so `core/platform/*` remains 100% pure Python infrastructure.
     - Replaced `core/services/web/src/application/use-ops-queries.ts` (746 LOC) with 5 focused domain query modules under `core/services/web/src/application/queries/` (`<= 231` LOC each) + `_helpers.ts`.
     - Decomposed `LineageSearchPage.tsx` (728 → 186 LOC shell + `pages/lineage/`), `QuarantineWorkbenchPage.tsx` (511 → 222 LOC shell + `pages/quarantine/`), `RecordDetailPage.tsx` (479 → 240 LOC shell + `pages/record-detail/`), `ConnectionsHealthPage.tsx` (451 → 222 LOC shell + `CatalogConnectionsPanel`/`ActiveConnectionsPanel`), and `HealthOverviewPage.tsx` (443 → 158 LOC shell + `pages/health/`).

4. **Split Backend Application, Router, Adapter & Energy Solution God Files + Declarative `EntityHandlerRegistry` — DONE (PR 3A + PR 3C + PR 4A)**
   - **Completed (PR 3A):**
     - Replaced monolithic Data Explorer module with co-located `solutions/energy/src/energy/api/application/data_explorer/` backed by an immutable `MappingProxyType` `EntityHandlerRegistry` and reusable `_PostgresEntityHandler[TRecord]` + `IntervalReadingEntityHandler`, eliminating all three 11-way `if/elif` chains and unifying pre-DB fail-closed PII list/detail auditing across `CONSUMERS`, `PREMISES`, and `DEVICE_COMMANDS`.
     - Replaced monolithic `connections` & `webhooks` application/router god files with focused co-located CQRS modules under `core/services/api/src/api/application/{connections,webhooks}/` and `core/services/api/src/api/routers/{connections,webhooks}/` (preserving 83/83 exact OpenAPI parity and static route precedence).
   - **Completed (PR 3C & PR 4A):**
     - Replaced monolithic HES disconnect command, remote-disconnect activity, `ops_read`, and `sqlalchemy_ops_store` god files with layered acyclic packages under `core/connectors/`, `solutions/energy/src/energy/workflows/activities/remote_disconnect/`, `solutions/energy/src/energy/entities/repositories/ops_read/`, and `core/services/api/src/api/adapters/sqlalchemy_ops_store/` + `api/ops_matchers.py`.
     - Split `master_data_repositories.py` (492 LOC) into 1 concrete repository per module (`consumer_repository.py`, `premise_repository.py`, `service_point_repository.py`, `meter_hes_binding_repository.py`, `grid_topology_repository.py`) backed by `_master_upsert.py`.

5. **Canonical Model & Arrow Schema Clean V1 Alignment — PARTIALLY DONE**
   - `solutions/energy/src/energy/logic/vee/schemas/arrow_schemas.py`: rename Arrow columns `service_point_id`/`premise_id` -> `service_point_code`/`premise_code` and update Parquet readers/writers/seeds together *(deferred until coordinated with simulator/sink column cutover)*.
   - *(DONE)* Replaced raw string `MeterHesBinding.protocol` (`"REST"`) with `HesProtocol(StrEnum)` + `ck_meter_hes_bindings_protocol` PostgreSQL `CheckConstraint` in `meter_hes_binding.py`, `tables/_master.py`, `0001_energy_schema.py`, and `meter_hes_binding_repository.py`.
   - *(DONE)* Added `MeterAssetVeeSnapshot.__post_init__` domain invariant validation in `meter_asset.py`.
   - *(Resolved/superseded: `DiscoveredEntitySchema.to_schema_json()` handles `canonical_entity_type=None` cleanly in `platform/connections/src/connections/discovery.py`, and `EntityConfigInputRequest.canonical_entity_type` stays `str | None` so API discovery payloads are vertical-agnostic while `SaveConnectionEntitiesUseCase` strictly validates against `ApiPluginBundle.supported_canonical_entity_types` with `422 UNSUPPORTED_ENTITY`.)*

6. **Multi-Industry Connector & Multi-Broker Platform Generalization — DONE**
   - **Completed**:
     - **Broker-Agnostic `ack_token` (`platform/pubsub` + `platform/temporal` + `apps/worker`):** Generalized `PublishReceipt` (`broker_ref`), `ReceivedMessage`, `BatchDisposition`, `build_dlq_envelope` (`x-dlq-source-ack-token`), `StreamMessageCoordinateDto`, `StreamBatchMessageDto`, `TemporalStreamBridge` (all 3 dispatch modes, `stream:<topic>:<message_id>` stable dedup + hashed S3 keys, configurable `source_transport`), `OutageBatchActivities`, and `outage_burst_bench` to opaque `ack_token: str`, with non-optional internal `_FetchedPartitionRecord` wrappers in Kafka and InMemory consumers.
     - **Connection-Driven External Broker Factory (`platform/pubsub` + `platform/connections` + `apps/worker` + `apps/api`):** Added `BrokerConnectionProfile`, `BrokerConnectionBuilderPort`, `KafkaConnectionBuilder`, and ref-counted `ConnectionBrokerPool` (cancellation-safe async `acquire_publisher` leases, worker-side SSRF/DNS validation via `SsrfPolicy.from_cell_config`, idle-first LRU eviction, CAS `invalidate`, non-pooled `build_consumer`), `resolve_broker_connection_auth` (plaintext broker guard, file-and-directory `mtls_dir` symlink jail, SASL/OAUTHBEARER validation) wired into API `TestConnectionUseCase` Kafka preflight with `mtls_dir` parity, fail-closed `MdmCommandCallbackAdapter` & `KafkaHesDeviceCommandAdapter` external routing, and `ConnectionBackedCommandMessagePublisher` with default-bus and external-pool `KAFKA_PRODUCER_FATAL` auto-recovery. *(External inbound consumer wiring in `apps/worker/src/worker/runner.py` and non-Kafka broker builders AMQP/MQTT/JMS are clean Open-Closed follow-ups.)*
     - **Horizontal REST Discovery Promoted to `platform/connections`:** Moved `GenericRestDiscoveryConnector`, `EntityDiscoveryPort`, `DiscoveredEntitySchema` (`canonical_entity_type: str | None`), `EntityDiscoveryCatalogPort`, fail-closed `EmptyDiscoveryCatalog`, `ManifestDiscoveryCatalog`, and `_CANONICAL_ENTITY_TOKEN_RE` guard into `platform/connections/src/connections/{discovery,manifests}.py`, with per-family Energy connector manifests (`solutions/energy/api_plugin/src/energy_api_plugin/manifests/{erp,gis,hes,mdm,oms}.py`) composed automatically into `ApiPluginBundle.discovery_catalog`.
     - **Horizontal App Connector Rule:** Cross-industry enterprise connectors (Salesforce, QuickBooks, SAP S/4HANA Core, ServiceNow, EDI) belong in `platform/` returning generic records, while vertical solutions (`solutions/energy/connectors/`) own only industry-specific systems (Itron, Landis+Gyr, Sensus, ZONOS, Siemens EnergyIP, SAP IS-U) and thin canonical mappers.

7. **Replace Dedicated `OutageRecord` / `outage_repository.py` with Canonical IEC 61968-9 `MeterEvent` (`meter_events` / `meter_event_repository.py`) — DONE**
   - **Completed**: Replaced `OutageRecord` / `OutageEvent` / `OutageSeverity` / `OutageStatus` / `OutageRepositoryPort` / `outage_repository.py` / `outages` table / `/api/v1/outages` cleanly with canonical IEC 61968-9 `MeterEvent` (`ig_mev_*`, `MeterEventCategory`, `MeterEventSeverity`, `MeterEventStatus`), `meter_events` table (in `0001_initial_utility_cell_schema.py`), `MeterEventRepositoryPort`, `meter_event_repository.py`, `/api/v1/meter-events`, Data Explorer `meter_events` entity, Web Cockpit UI, simulators, seed scripts, and docs — with zero legacy shims or facades. `"outage"` remains strictly scoped to UC-01 workflows (`OutageBatchWorkflow`, `OutageEscalationSweepWorkflow`), OMS HTTP wire payloads, HES Last-Gasp Kafka ACL, notification alert category, and UC-02 disconnect policy key.

---

## P2 — Performance, Schema & Operational Hardening — **MOSTLY DONE**

1. **Migration & Index Alignment (`0001_energy_schema.py` & `tables/`) — DONE**
   - Added `(effective_from_utc DESC, meter_serial)` index (`ix_meter_assets_updated_sort`) on `meter_assets` in `tables/_master.py` and `0001_energy_schema.py` (alongside explicit `fk_*` lineage constraint names in `_LINEAGE_FOREIGN_KEYS`).
2. **Worker & Ingestor Cleanups — DONE**
   - Unused silent-fallback parsing helpers removed from `ingestors/base.py` and duplicate failure handling deduplicated via `_fail_run_and_raise` in `connection_entity_sync_activities.py`.
3. **Minor Backend Polish — DONE (excl. notification coverage ratchet)**
   - `lineage.py` includes `service_point`, `hes_binding`, and `grid_topology` in `has_any`.
   - `meter_asset_to_record` maps `updated_at_utc` in `meter_asset_repository.py`.
   - Raise `core/platform/notification/src/` coverage floor in `scripts/check_coverage.py` from 65% ratchet floor to 80% as adapter tests expand *(open)*.

---

## P3 — Frontend Design System, Polish & Documentation — **MOSTLY DONE (PR 4B)**

1. **Theme & Styling Token Cleanup — DONE (PR 4B)**
   - Moved `localStorage.setItem` side effect out of `setThemeState` updater in `core/services/web/src/application/theme.tsx` and updated `core/services/web/index.html` to `<meta name="color-scheme" content="light dark" />`.
   - Replaced non-semantic Tailwind palette colors (`OidcProviderRuntime.tsx`, `ConnectorIcon.tsx`) and arbitrary pixel classes across `core/services/web` and `core/ui` with design-system scale tokens.
   - Removed duplicate `iconSm` size variant in `core/ui/src/components/ui/button.tsx` (standardized on `icon-sm`).
2. **Accessibility & Validation Polish — DONE (PR 4B)**
   - Verified `aria-pressed` on template buttons (`CreateConnectionPage.tsx`) and added `aria-pressed` on heatmap cells (`activity-heatmap.tsx`), `role="img"` + `aria-hidden="true"` on tooltip icon (`form-layout.tsx`), and `aria-hidden="true"` on decorative status dots (`RowReconciliationCard.tsx`) and legend swatches.
   - Added client-side `secretRef` / `mtlsCertPath` required validation on `ConnectionSettingsTab.tsx` + `use-connection-settings-form.ts` matching `CreateConnectionPage.tsx`.
3. **Architecture Documentation Sync**
   - `docs/00_*.md`–`docs/11_*.md`: replace legacy `storm` / `hurricane` terminology and `storm_chaos_bench` references with cause-agnostic `outage_burst` / `outage_burst_bench` naming.
   - `docs/07_infrastructure_security_and_utility_cells.md:59`: fix dangling Mermaid node `GRAF` -> `OO`.
   - `scripts/seed_local_cell.py:217`: update docstring from `29-column` to `30-column`.

---

## P4 — Testing & Live-Database Verification Debt

1. **Live PostgreSQL Integration Suite — DONE**
   - All PG narrow integration suites (`core/services/api/tests/api_tests/test_pg_{platform_ops_store,connection_stores,replay_ledger_adapter}.py` via shared `_pg_savepoint.py`, plus `solutions/energy/tests/energy_tests/integration/`) now use nested `SAVEPOINT` rollbacks with zero live commits or manual `DELETE` cleanups.
2. **SRP Test Naming & Regression Coverage**
   - Split remaining conjoined `_and_` test functions across legacy tests *(worker & architecture guard tests completed; backend security regression tests for `resource_id` propagation across entity-scoped connection routes, `premises` PII masking over HTTP, and `source_entity_name` path traversal rejection completed)*.
   - **Frontend Regression Suites — DONE (PR 4B):** Verified Vitest coverage for `AppThemeProvider`, `recoverOidcSessionAfterUnauthorized` 401 silent-renew recovery, `resolveConnectionStatusBadge` (`DISABLED` + `HEALTHY`), `EntityDetailPage` paused-entity resume / `CUSTOM` sync window, `DataExplorerPage` entity-switch isolation, and `CodeBlockViewer`.
   - **Mechanical AST Architecture Guards — DONE:** Added `test_architecture_v8_guards.py` enforcing 0-byte empty parent `__init__.py` sandboxes in `solutions/energy/`, zero `tenant_id`/`scope_id` leakage in `solutions/`, zero mocks/`monkeypatch`, and `<= 350` LOC ceilings across refactored modules/tests.
