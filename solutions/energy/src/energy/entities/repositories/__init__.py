"""Explicit SQLAlchemy Data Mapper repositories for Energy vertical tables."""

from energy.entities.repositories.batch_manifest_repository import (
    SqlAlchemyBatchManifestRepository,
    batch_manifest_to_domain,
    batch_manifest_to_record,
)
from energy.entities.repositories.consumer_repository import (
    SqlAlchemyConsumerRepository,
    consumer_to_domain,
)
from energy.entities.repositories.db_provider import (
    DatabaseProviderBatchManifestRepository,
    DatabaseProviderConsumerRepository,
    DatabaseProviderDeviceCommandRepository,
    DatabaseProviderDisconnectPolicyRepository,
    DatabaseProviderExtractionJobRepository,
    DatabaseProviderGridTopologyRepository,
    DatabaseProviderMeterAssetRepository,
    DatabaseProviderMeterEventRepository,
    DatabaseProviderMeterHesBindingRepository,
    DatabaseProviderPremiseRepository,
    DatabaseProviderServiceOrderRepository,
    DatabaseProviderServicePointRepository,
    DatabaseProviderWorkOrderRepository,
)
from energy.entities.repositories.device_command_repository import (
    SqlAlchemyDeviceCommandRepository,
    device_command_batch_to_domain,
    device_command_batch_to_record,
    device_command_to_domain,
    device_command_to_record,
)
from energy.entities.repositories.disconnect_policy_repository import (
    SqlAlchemyDisconnectPolicyRepository,
    calendar_event_to_domain,
    calendar_event_to_record,
)
from energy.entities.repositories.extraction_job_repository import (
    SqlAlchemyExtractionJobRepository,
    extraction_job_to_domain,
    extraction_job_to_record,
    extraction_slice_to_domain,
    extraction_slice_to_record,
)
from energy.entities.repositories.grid_topology_repository import (
    SqlAlchemyGridTopologyRepository,
    grid_topology_to_domain,
)
from energy.entities.repositories.meter_asset_repository import (
    SqlAlchemyMeterAssetRepository,
    meter_asset_to_domain,
    meter_asset_to_record,
)
from energy.entities.repositories.meter_event_repository import (
    SqlAlchemyMeterEventRepository,
    meter_event_to_domain,
    meter_event_to_record,
)
from energy.entities.repositories.meter_hes_binding_repository import (
    SqlAlchemyMeterHesBindingRepository,
    meter_hes_binding_to_domain,
)
from energy.entities.repositories.ops_read import SqlAlchemyOpsReadRepository
from energy.entities.repositories.premise_repository import (
    SqlAlchemyPremiseRepository,
    premise_to_domain,
)
from energy.entities.repositories.service_point_repository import (
    SqlAlchemyServicePointRepository,
    service_point_to_domain,
)
from energy.entities.repositories.transactional_repositories import (
    SqlAlchemyServiceOrderRepository,
    SqlAlchemyWorkOrderRepository,
    service_order_to_domain,
    service_order_to_record,
    work_order_to_domain,
    work_order_to_record,
)

__all__ = [
    "DatabaseProviderBatchManifestRepository",
    "DatabaseProviderConsumerRepository",
    "DatabaseProviderDeviceCommandRepository",
    "DatabaseProviderDisconnectPolicyRepository",
    "DatabaseProviderExtractionJobRepository",
    "DatabaseProviderGridTopologyRepository",
    "DatabaseProviderMeterAssetRepository",
    "DatabaseProviderMeterEventRepository",
    "DatabaseProviderMeterHesBindingRepository",
    "DatabaseProviderPremiseRepository",
    "DatabaseProviderServiceOrderRepository",
    "DatabaseProviderServicePointRepository",
    "DatabaseProviderWorkOrderRepository",
    "SqlAlchemyBatchManifestRepository",
    "SqlAlchemyConsumerRepository",
    "SqlAlchemyDeviceCommandRepository",
    "SqlAlchemyDisconnectPolicyRepository",
    "SqlAlchemyExtractionJobRepository",
    "SqlAlchemyGridTopologyRepository",
    "SqlAlchemyMeterAssetRepository",
    "SqlAlchemyMeterEventRepository",
    "SqlAlchemyMeterHesBindingRepository",
    "SqlAlchemyOpsReadRepository",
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
    "extraction_job_to_domain",
    "extraction_job_to_record",
    "extraction_slice_to_domain",
    "extraction_slice_to_record",
    "grid_topology_to_domain",
    "meter_asset_to_domain",
    "meter_asset_to_record",
    "meter_event_to_domain",
    "meter_event_to_record",
    "meter_hes_binding_to_domain",
    "premise_to_domain",
    "service_order_to_domain",
    "service_order_to_record",
    "service_point_to_domain",
    "work_order_to_domain",
    "work_order_to_record",
]
