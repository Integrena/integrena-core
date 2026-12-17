"""Application use case for aggregated 24-hour Grid Integration Health overview."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from api.ports import OpsStorePort


@dataclass(frozen=True)
class HealthOverviewDto:
    """24-hour KPI strip rendered on the Energy Operations Cockpit home screen."""

    utility_id: str
    env: str
    interval_completeness_pct: float | None
    raw_rows_24h: int
    valid_rows_24h: int
    quarantined_rows_24h: int
    duplicate_rows_24h: int
    active_extraction_jobs: int
    open_meter_events: int
    escalated_meter_events: int
    failed_deliveries_24h: int
    computed_at_utc: datetime


class GetHealthOverviewUseCase:
    """Computes aggregated 24-hour AMI completeness and operational backlog counters."""

    def __init__(
        self,
        *,
        ops_store: OpsStorePort,
        utility_id: str,
        env: str,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._ops_store = ops_store
        self._utility_id = utility_id
        self._env = env
        self._clock: Callable[[], datetime] = clock or (lambda: datetime.now(UTC))

    async def execute(self) -> HealthOverviewDto:
        now = self._clock()
        metrics = await self._ops_store.get_24h_health_metrics(since_utc=now - timedelta(hours=24))
        completeness: float | None
        if metrics.raw_rows_24h == 0:
            completeness = None
        else:
            unique_rows = metrics.valid_rows_24h + metrics.quarantined_rows_24h
            if unique_rows > 0:
                completeness = round((metrics.valid_rows_24h / unique_rows) * 100.0, 2)
            elif metrics.duplicate_rows_24h > 0:
                completeness = 100.0
            else:
                completeness = None
        return HealthOverviewDto(
            utility_id=self._utility_id,
            env=self._env,
            interval_completeness_pct=completeness,
            raw_rows_24h=metrics.raw_rows_24h,
            valid_rows_24h=metrics.valid_rows_24h,
            quarantined_rows_24h=metrics.quarantined_rows_24h,
            duplicate_rows_24h=metrics.duplicate_rows_24h,
            active_extraction_jobs=metrics.active_extraction_jobs,
            open_meter_events=metrics.open_meter_events,
            escalated_meter_events=metrics.escalated_meter_events,
            failed_deliveries_24h=metrics.failed_deliveries_24h,
            computed_at_utc=now,
        )
