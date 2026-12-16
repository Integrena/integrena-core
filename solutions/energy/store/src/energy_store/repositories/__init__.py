"""Explicit SQLAlchemy Data Mapper repositories for Energy vertical tables."""

from energy_store.repositories.batch_manifest_repository import (
    SqlAlchemyBatchManifestRepository,
    batch_manifest_to_domain,
    batch_manifest_to_record,
)
from energy_store.repositories.device_command_repository import (
    SqlAlchemyDeviceCommandRepository,
    device_command_batch_to_domain,
    device_command_batch_to_record,
    device_command_to_domain,
    device_command_to_record,
)
from energy_store.repositories.disconnect_policy_repository import (
    SqlAlchemyDisconnectPolicyRepository,
    calendar_event_to_domain,
    calendar_event_to_record,
    disconnect_policy_to_domain,
    disconnect_policy_to_record,
)
from energy_store.repositories.extraction_job_repository import (
    SqlAlchemyExtractionJobRepository,
    extraction_job_to_domain,
    extraction_job_to_record,
    extraction_slice_to_domain,
    extraction_slice_to_record,
)
from energy_store.repositories.master_data_repositories import (
    SqlAlchemyConsumerRepository,
    SqlAlchemyGridTopologyRepository,
    SqlAlchemyMeterHesBindingRepository,
    SqlAlchemyPremiseRepository,
    SqlAlchemyServicePointRepository,
    consumer_to_domain,
    grid_topology_to_domain,
    meter_hes_binding_to_domain,
    premise_to_domain,
    service_point_to_domain,
)
from energy_store.repositories.meter_asset_repository import (
    SqlAlchemyMeterAssetRepository,
    meter_asset_to_domain,
    meter_asset_to_record,
)
from energy_store.repositories.ops_read_repository import SqlAlchemyOpsReadRepository
from energy_store.repositories.outage_repository import (
    SqlAlchemyOutageRepository,
    outage_to_domain,
    outage_to_record,
)
from energy_store.repositories.transactional_repositories import (
    SqlAlchemyServiceOrderRepository,
    SqlAlchemyWorkOrderRepository,
    service_order_to_domain,
    service_order_to_record,
    work_order_to_domain,
    work_order_to_record,
)

__all__ = [
    "SqlAlchemyBatchManifestRepository",
    "SqlAlchemyConsumerRepository",
    "SqlAlchemyDeviceCommandRepository",
    "SqlAlchemyDisconnectPolicyRepository",
    "SqlAlchemyExtractionJobRepository",
    "SqlAlchemyGridTopologyRepository",
    "SqlAlchemyMeterAssetRepository",
    "SqlAlchemyMeterHesBindingRepository",
    "SqlAlchemyOpsReadRepository",
    "SqlAlchemyOutageRepository",
    "SqlAlchemyPremiseRepository",
    "SqlAlchemyServiceOrderRepository",
    "SqlAlchemyServicePointRepository",
    "SqlAlchemyWorkOrderRepository",
    "batch_manifest_to_domain",
    "batch_manifest_to_record",
    "calendar_event_to_domain",
    "calendar_event_to_record",
    "consumer_to_domain",
    "device_command_batch_to_domain",
    "device_command_batch_to_record",
    "device_command_to_domain",
    "device_command_to_record",
    "disconnect_policy_to_domain",
    "disconnect_policy_to_record",
    "extraction_job_to_domain",
    "extraction_job_to_record",
    "extraction_slice_to_domain",
    "extraction_slice_to_record",
    "grid_topology_to_domain",
    "meter_asset_to_domain",
    "meter_asset_to_record",
    "meter_hes_binding_to_domain",
    "outage_to_domain",
    "outage_to_record",
    "premise_to_domain",
    "service_order_to_domain",
    "service_order_to_record",
    "service_point_to_domain",
    "work_order_to_domain",
    "work_order_to_record",
]
