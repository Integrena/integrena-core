"""Pure IEC 62056-61 (OBIS) & IEC 61968-9 (CIM) domain enumerations."""

from __future__ import annotations

from enum import IntEnum, StrEnum


class HesVendor(StrEnum):
    """Built-in Head-End System vendor identifiers (extensible via runtime registries)."""

    LANDIS_GYR = "landis_gyr"
    ITRON = "itron"
    SIEMENS = "siemens"
    ZONOS = "zonos"
    SENSUS = "sensus"


class ProfileType(StrEnum):
    """Distinguishes interval load profiles from daily/monthly billing snapshots."""

    INTERVAL_LOAD = "INTERVAL_LOAD"
    DAILY_BILLING = "DAILY_BILLING"
    MONTHLY_BILLING = "MONTHLY_BILLING"
    INSTANTANEOUS = "INSTANTANEOUS"


class ReadingKind(StrEnum):
    """Normalized physical quantity mapped from DLMS/COSEM OBIS codes or MultiSpeak channels."""

    ACTIVE_ENERGY_IMPORT = "ACTIVE_ENERGY_IMPORT"
    ACTIVE_ENERGY_EXPORT = "ACTIVE_ENERGY_EXPORT"
    APPARENT_ENERGY_IMPORT = "APPARENT_ENERGY_IMPORT"
    REACTIVE_ENERGY_Q1_Q4 = "REACTIVE_ENERGY_Q1_Q4"
    MAX_DEMAND_ACTIVE = "MAX_DEMAND_ACTIVE"
    MAX_DEMAND_APPARENT = "MAX_DEMAND_APPARENT"
    POWER_FACTOR = "POWER_FACTOR"
    VOLTAGE_AVG = "VOLTAGE_AVG"
    POWER_ON_DURATION = "POWER_ON_DURATION"
    VENDOR_DIAGNOSTIC = "VENDOR_DIAGNOSTIC"


class QualityFlag(StrEnum):
    """Reading validation & lifecycle quality flags."""

    VALIDATED = "VALIDATED"
    ESTIMATED = "ESTIMATED"
    RAW_UNVALIDATED = "RAW_UNVALIDATED"
    POWER_FAIL_PARTIAL = "POWER_FAIL_PARTIAL"
    DST_AMBIGUOUS_RESOLVED = "DST_AMBIGUOUS_RESOLVED"
    REGISTER_ROLLOVER_ADJUSTED = "REGISTER_ROLLOVER_ADJUSTED"


class QuarantineReasonCode(StrEnum):
    """Typed Pre-VEE quarantine reason codes with customer-support remediation hints."""

    UNKNOWN_METER_ASSET = "UNKNOWN_METER_ASSET"
    INVALID_TIMESTAMP = "INVALID_TIMESTAMP"
    AMBIGUOUS_DST_MISSING_OFFSET = "AMBIGUOUS_DST_MISSING_OFFSET"
    NEGATIVE_CONSUMPTION_VALUE = "NEGATIVE_CONSUMPTION_VALUE"
    IMPLAUSIBLE_SPIKE_THRESHOLD = "IMPLAUSIBLE_SPIKE_THRESHOLD"
    UNSUPPORTED_UNIT_OR_OBIS = "UNSUPPORTED_UNIT_OR_OBIS"
    MALFORMED_RECORD_SCHEMA = "MALFORMED_RECORD_SCHEMA"

    @property
    def remediation_hint(self) -> str:
        hints: dict[QuarantineReasonCode, str] = {
            QuarantineReasonCode.UNKNOWN_METER_ASSET: (
                "Meter serial is missing from Meter Asset Directory. Sync MeterAsset from CIS, "
                "then click Reprocess Quarantine."
            ),
            QuarantineReasonCode.INVALID_TIMESTAMP: (
                "Timestamp is invalid or falls in a non-existent DST Spring-Forward gap. "
                "Verify HES timezone settings or apply an audited override."
            ),
            QuarantineReasonCode.AMBIGUOUS_DST_MISSING_OFFSET: (
                "DST Fall-Back timestamp lacks UTC offset. Confirm fold ordering policy and replay."
            ),
            QuarantineReasonCode.NEGATIVE_CONSUMPTION_VALUE: (
                "Negative reading on unidirectional meter. Verify if meter is solar bi-directional "
                "in MeterAsset or flag as tamper."
            ),
            QuarantineReasonCode.IMPLAUSIBLE_SPIKE_THRESHOLD: (
                "Reading exceeded configured plausibility threshold. Inspect raw payload snippet."
            ),
            QuarantineReasonCode.UNSUPPORTED_UNIT_OR_OBIS: (
                "Register OBIS code or unit is unmapped. Register mapping in utility OBIS registry "
                "and replay from raw payload."
            ),
            QuarantineReasonCode.MALFORMED_RECORD_SCHEMA: (
                "Source record failed schema parsing. Inspect raw payload snippet and contact source system."
            ),
        }
        return hints[self]


class MeterLifecycleStatus(StrEnum):
    """IEC 61968 CIM operational lifecycle state of an authoritative MeterAsset."""

    IN_STOCK = "IN_STOCK"
    INSTALLED = "INSTALLED"
    ENERGIZED = "ENERGIZED"
    DISCONNECTED = "DISCONNECTED"
    REMOVED = "REMOVED"
    RETIRED = "RETIRED"


class ConsumerType(StrEnum):
    """Utility customer account classification."""

    RESIDENTIAL = "RESIDENTIAL"
    COMMERCIAL = "COMMERCIAL"
    INDUSTRIAL = "INDUSTRIAL"
    MUNICIPAL = "MUNICIPAL"


class ConsumerLifecycleStatus(StrEnum):
    """Operational lifecycle state of a utility Consumer account."""

    PENDING = "PENDING"
    ACTIVE = "ACTIVE"
    MOVE_OUT = "MOVE_OUT"
    SUSPENDED = "SUSPENDED"
    CLOSED = "CLOSED"


class PremiseType(StrEnum):
    """Physical location classification for a utility Premise."""

    RESIDENTIAL = "RESIDENTIAL"
    COMMERCIAL = "COMMERCIAL"
    INDUSTRIAL = "INDUSTRIAL"
    SUBSTATION = "SUBSTATION"


class CommodityType(StrEnum):
    """Metered commodity delivered at a ServicePoint."""

    ELECTRIC = "ELECTRIC"
    GAS = "GAS"
    WATER = "WATER"


class ServicePointLifecycleStatus(StrEnum):
    """Operational energization lifecycle state of a utility ServicePoint."""

    PROVISIONED = "PROVISIONED"
    ENERGIZED = "ENERGIZED"
    DE_ENERGIZED = "DE_ENERGIZED"
    RETIRED = "RETIRED"


class PhaseConfiguration(StrEnum):
    """Electrical phase configuration for GIS GridTopology."""

    A = "A"
    B = "B"
    C = "C"
    AB = "AB"
    BC = "BC"
    CA = "CA"
    ABC = "ABC"


class BatchStatus(StrEnum):
    """Lifecycle status of an AMI Bronze-to-Silver batch manifest."""

    RECEIVED = "RECEIVED"
    PROCESSING = "PROCESSING"
    NORMALIZED = "NORMALIZED"
    DELIVERED = "DELIVERED"
    FAILED = "FAILED"


class DeliveryMode(StrEnum):
    """MDM multi-HES extraction delivery mode."""

    STREAMING = "STREAMING"
    CONSOLIDATED = "CONSOLIDATED"


class ExtractionJobStatus(StrEnum):
    """Status of a parent MDM multi-HES extraction job."""

    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    PARTIAL_SLA = "PARTIAL_SLA"
    FAILED = "FAILED"


class ExtractionSliceStatus(StrEnum):
    """Status of an individual per-HES extraction slice."""

    PENDING = "PENDING"
    DISPATCHED = "DISPATCHED"
    RECEIVED = "RECEIVED"
    DELIVERED = "DELIVERED"
    FAILED = "FAILED"


class DeliveryTransport(StrEnum):
    """Outbound wire protocol recorded in delivery_ledger."""

    KAFKA = "KAFKA"
    OBJECT_CLAIM_CHECK = "OBJECT_CLAIM_CHECK"
    SOAP = "SOAP"
    REST = "REST"
    SFTP = "SFTP"


class DeliverySourceRefType(StrEnum):
    """Source artifact kind delivered to an external utility system."""

    BATCH = "BATCH"
    METER_EVENT = "METER_EVENT"
    OUTAGE = "OUTAGE"
    OUTAGE_CLUSTER = "OUTAGE_CLUSTER"
    METER_ASSET = "METER_ASSET"
    SERVICE_ORDER = "SERVICE_ORDER"
    WORK_ORDER = "WORK_ORDER"
    EXTRACTION_SLICE = "EXTRACTION_SLICE"
    DEVICE_COMMAND = "DEVICE_COMMAND"


class DeliveryStatus(StrEnum):
    """Two-phase idempotent outbound delivery state."""

    IN_FLIGHT = "IN_FLIGHT"
    DELIVERED = "DELIVERED"
    RETRYING = "RETRYING"
    FAILED = "FAILED"


class DeliveryClaimOutcome(StrEnum):
    """Explicit outcome of a Phase 1 atomic Two-Phase Delivery Ledger claim."""

    CLAIMED_NEW = "CLAIMED_NEW"
    RECLAIMED_AFTER_FAILURE = "RECLAIMED_AFTER_FAILURE"
    STALE_IN_FLIGHT_REQUIRES_RECONCILIATION = "STALE_IN_FLIGHT_REQUIRES_RECONCILIATION"
    ALREADY_IN_FLIGHT = "ALREADY_IN_FLIGHT"
    ALREADY_DELIVERED = "ALREADY_DELIVERED"


class RawEventStatus(StrEnum):
    """Lifecycle status of an inbound transactional raw_event_audit record."""

    RECEIVED = "RECEIVED"
    NORMALIZED = "NORMALIZED"
    QUARANTINED = "QUARANTINED"
    FAILED = "FAILED"


class GemEntityType(StrEnum):
    """Canonical entity types tracked in the Global Entity Map (GEM) crosswalk table."""

    CONSUMER = "CONSUMER"
    PREMISE = "PREMISE"
    SERVICE_POINT = "SERVICE_POINT"
    METER_ASSET = "METER_ASSET"
    GRID_TOPOLOGY = "GRID_TOPOLOGY"
    SERVICE_ORDER = "SERVICE_ORDER"
    WORK_ORDER = "WORK_ORDER"
    OUTAGE = "OUTAGE"


class ServiceOrderType(StrEnum):
    """Utility CIS service order operations synchronized across CIS, MDM, ERP, and HES."""

    MOVE_IN = "MOVE_IN"
    MOVE_OUT = "MOVE_OUT"
    METER_INSTALL = "METER_INSTALL"
    METER_SWAP = "METER_SWAP"
    METER_RETIRE = "METER_RETIRE"
    REMOTE_CONNECT = "REMOTE_CONNECT"
    REMOTE_DISCONNECT = "REMOTE_DISCONNECT"


class ServiceOrderStatus(StrEnum):
    """Lifecycle status of a canonical utility ServiceOrder."""

    RECEIVED = "RECEIVED"
    VALIDATED = "VALIDATED"
    DISPATCHED = "DISPATCHED"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


class WorkOrderStatus(StrEnum):
    """Lifecycle status of a canonical field service WorkOrder."""

    OPEN = "OPEN"
    ASSIGNED = "ASSIGNED"
    IN_PROGRESS = "IN_PROGRESS"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


class WorkOrderPriority(IntEnum):
    """Standard utility field work-order urgency scale (1=Emergency .. 5=Routine)."""

    EMERGENCY = 1
    URGENT = 2
    NORMAL = 3
    LOW = 4
    ROUTINE = 5


class DeviceCommandType(StrEnum):
    """Remote smart-meter device control commands dispatched to Head-End Systems."""

    REMOTE_DISCONNECT = "REMOTE_DISCONNECT"
    REMOTE_RECONNECT = "REMOTE_RECONNECT"
    ON_DEMAND_READ = "ON_DEMAND_READ"
    PING = "PING"


class TargetSystem(StrEnum):
    """Well-known external utility systems for delivery ledger and GEM tracking."""

    SAP_ISU = "sap_isu"
    ORACLE_MDM = "oracle_mdm"
    ORACLE_CCB = "oracle_ccb"
    IBM_MAXIMO = "ibm_maximo"
    ESRI_GIS = "esri_gis"
    ITRON_EE = "itron_ee"
    OMS = "oms"
    LANDIS_GYR = "landis_gyr"
    ITRON = "itron"
    SIEMENS = "siemens"
    ZONOS = "zonos"
    SENSUS = "sensus"


class OutageSeverity(StrEnum):
    """Grid topology scope of a detected outage."""

    SINGLE_METER = "SINGLE_METER"
    TRANSFORMER = "TRANSFORMER"
    FEEDER = "FEEDER"


class OutageStatus(StrEnum):
    """Lifecycle status of a grid outage record (including two-phase escalation lease)."""

    OPEN = "OPEN"
    ESCALATING = "ESCALATING"
    ESCALATED = "ESCALATED"
    RESTORED = "RESTORED"


class ConnectionCategory(StrEnum):
    """High-level utility system category for self-service connection directory cards."""

    HES = "HES"
    MDM = "MDM"
    ERP = "ERP"
    GIS = "GIS"
    EAM = "EAM"
    OMS = "OMS"
    GENERIC = "GENERIC"


class ConnectionProtocol(StrEnum):
    """Wire transport protocol supported by a configured utility endpoint."""

    REST = "REST"
    SOAP = "SOAP"
    SFTP = "SFTP"
    WEBHOOK = "WEBHOOK"


class ConnectionAuthType(StrEnum):
    """Authentication mechanism for a configured utility endpoint (secret refs only, zero plaintext)."""

    NONE = "NONE"
    MTLS = "MTLS"
    OAUTH2_CC = "OAUTH2_CC"
    API_KEY = "API_KEY"
    HMAC = "HMAC"


class ConnectionStatus(StrEnum):
    """Lifecycle status of an operator-managed utility connection."""

    ACTIVE = "ACTIVE"
    DISABLED = "DISABLED"
    ERROR = "ERROR"


class ConnectionTestStatus(StrEnum):
    """Result of the latest live reachability/TLS preflight test."""

    HEALTHY = "HEALTHY"
    UNREACHABLE = "UNREACHABLE"
    CERT_ERROR = "CERT_ERROR"


class CanonicalSyncEntityType(StrEnum):
    """Target canonical entity type populated by a connection entity sync."""

    CONSUMER = "CONSUMER"
    PREMISE = "PREMISE"
    SERVICE_POINT = "SERVICE_POINT"
    METER_ASSET = "METER_ASSET"
    METER_HES_BINDING = "METER_HES_BINDING"
    GRID_TOPOLOGY = "GRID_TOPOLOGY"
    SERVICE_ORDER = "SERVICE_ORDER"
    WORK_ORDER = "WORK_ORDER"
    INTERVAL_READINGS = "INTERVAL_READINGS"


class SyncMode(StrEnum):
    """Execution trigger mode for a selected connection entity."""

    MANUAL = "MANUAL"
    SCHEDULED = "SCHEDULED"
    WEBHOOK = "WEBHOOK"


class SyncTriggerType(StrEnum):
    """What initiated a specific connection entity sync run."""

    MANUAL = "MANUAL"
    SCHEDULED = "SCHEDULED"
    WEBHOOK = "WEBHOOK"


class SyncStrategy(StrEnum):
    """Data extraction strategy for a connection entity sync."""

    INCREMENTAL = "INCREMENTAL"
    FULL_REFRESH = "FULL_REFRESH"


class SyncFromWindow(StrEnum):
    """Initial lookback boundary for entity synchronization."""

    ALL = "ALL"
    LAST_30D = "LAST_30D"
    LAST_7D = "LAST_7D"
    LAST_24H = "LAST_24H"
    CUSTOM = "CUSTOM"


class SyncRunStatus(StrEnum):
    """Lifecycle status of an individual connection entity sync run."""

    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    PARTIAL = "PARTIAL"
    FAILED = "FAILED"
    CANCELED = "CANCELED"
