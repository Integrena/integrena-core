"""Adapters exports for the platform Notification Engine."""

from notification.adapters.channels import (
    InAppChannelStrategy,
    LocalSinkChannelStrategy,
    PagerDutyEventsV2Strategy,
    SignedWebhookChannelStrategy,
    SlackWebhookChannelStrategy,
    SmtpEmailChannelStrategy,
    TeamsWebhookChannelStrategy,
    build_default_channel_strategies,
)
from notification.adapters.jinja2_renderer import Jinja2TemplateRenderer
from notification.adapters.sqlalchemy_repositories import (
    SqlAlchemyNotificationCooldownRepository,
    SqlAlchemyNotificationDeliveryRepository,
    SqlAlchemyNotificationRecordRepository,
    SqlAlchemyNotificationRouteRepository,
    SqlAlchemyNotificationTemplateRepository,
    SqlAlchemyNotificationUnitOfWork,
    SqlAlchemyUserNotificationPreferenceRepository,
)

__all__ = [
    "InAppChannelStrategy",
    "Jinja2TemplateRenderer",
    "LocalSinkChannelStrategy",
    "PagerDutyEventsV2Strategy",
    "SignedWebhookChannelStrategy",
    "SlackWebhookChannelStrategy",
    "SmtpEmailChannelStrategy",
    "SqlAlchemyNotificationCooldownRepository",
    "SqlAlchemyNotificationDeliveryRepository",
    "SqlAlchemyNotificationRecordRepository",
    "SqlAlchemyNotificationRouteRepository",
    "SqlAlchemyNotificationTemplateRepository",
    "SqlAlchemyNotificationUnitOfWork",
    "SqlAlchemyUserNotificationPreferenceRepository",
    "TeamsWebhookChannelStrategy",
    "build_default_channel_strategies",
]
