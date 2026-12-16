import pydantic

from datetime import datetime, timezone

from app.actions.core import PullActionConfiguration, InternalActionConfiguration
from app.services.errors import ConfigurationNotFound
from app.services.utils import find_config_for_action, FieldWithUIOptions, UIOptions


MAX_LOOKBACK_HOURS = 168  # 7 days

# The subject type Vectronic observations have always carried.
DEFAULT_SUBJECT_TYPE = "wildlife"

SUBJECT_TYPE_DESCRIPTION = (
    "The EarthRanger subject type given to animals seen for the first time, for example elephant "
    "or lion. Defaults to wildlife. Animals already in EarthRanger keep their type."
)


def _blank_subject_type_is_the_default(cls, value):
    if isinstance(value, str):
        value = value.strip()
    return value or DEFAULT_SUBJECT_TYPE


class PullObservationsConfig(PullActionConfiguration):
    # Holds every collar's key. Excluded from .dict() and repr so it stays out
    # of activity events (the decorator publishes action_config.dict()) and
    # log lines; writeOnly declares it secret to the activity-log redaction as
    # a second layer. The portal form is unaffected.
    # The file widget is what makes the portal draw the list of collar key
    # files with its Add button; it stores them in this field as a JSON string.
    # Registration replaces the ui_schema Gundi holds, so it must be declared here.
    files: str = FieldWithUIOptions(
        title="JSON String of Collars",
        description="A JSON string representing a list of collars to be processed",
        exclude=True,
        repr=False,
        writeOnly=True,
        ui_options=UIOptions(widget="file"),
    )
    default_lookback_hours: int = FieldWithUIOptions(
        title="Data Retrieval Period (Hours)",
        description="Number of hours to look back for observations (Max 168 hours = 7 days)",
        default=12,
        ge=1,
        le=MAX_LOOKBACK_HOURS
    )
    subject_type: str = FieldWithUIOptions(
        DEFAULT_SUBJECT_TYPE,
        title="Subject type",
        description=SUBJECT_TYPE_DESCRIPTION,
    )

    _subject_type = pydantic.validator("subject_type", pre=True, allow_reuse=True)(_blank_subject_type_is_the_default)


class PullCollarObservationsConfig(InternalActionConfiguration):
    # No collar key: it would travel in every PubSub message, activity event and
    # log line. The handler looks it up from the integration's pull config.
    # Messages published before this change still carry `collar_key`; pydantic
    # ignores the extra field.
    start: datetime
    collar_id: int
    subject_type: str = DEFAULT_SUBJECT_TYPE

    _subject_type = pydantic.validator("subject_type", pre=True, allow_reuse=True)(_blank_subject_type_is_the_default)

    @pydantic.validator('start', always=True)
    def parse_time_string(cls, v):
        if not v.tzinfo:
            return v.replace(tzinfo=timezone.utc)
        return v


def get_pull_config(integration):
    # Look for the login credentials, needed for any action
    pull_config = find_config_for_action(
        configurations=integration.configurations,
        action_id="pull_observations"
    )
    if not pull_config:
        raise ConfigurationNotFound(
            f"Authentication settings for integration {str(integration.id)} "
            f"are missing. Please fix the integration setup in the portal."
        )
    return PullObservationsConfig.parse_obj(pull_config.data)
