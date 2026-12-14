import asyncio
import json
import logging
import sys
import httpx
import pydantic

from typing import Optional

import app.actions.client as client

from gundi_core.schemas.v2 import LogLevel
from datetime import datetime, timedelta, timezone
from app.actions.configurations import DEFAULT_SUBJECT_TYPE, PullObservationsConfig, PullCollarObservationsConfig, get_pull_config
from app.services.action_scheduler import trigger_actions
from app.services.activity_logger import activity_logger, log_action_activity
from app.services.errors import source_status_code
from app.services.gundi import send_observations_to_gundi
from app.services.state import IntegrationStateManager
from app.services.utils import generate_batches
from gundi_client_v2.errors import AuthenticationError, GundiAPIError


logger = logging.getLogger(__name__)
state_manager = IntegrationStateManager()


VECTRONIC_BASE_URL = "https://api.vectronic-wildlife.com"

# A broken collar (bad key, unknown ID, upstream errors) fails the same way on
# every scheduled run, so its activity-log warning is published at most once
# per window per collar. The local application log still records every run.
COLLAR_WARNING_THROTTLE_SECONDS = 3600

# A timeout, dropped connection or Vectronic server error is a warning until
# the collar has gone this long without a successful pull, then an error, so a
# lasting outage still marks the integration unhealthy. Same rule as Lotek.
ESCALATION_AFTER = timedelta(hours=1)

# How many skipped observations to attach to the invalid-location summary.
INVALID_OBSERVATION_SAMPLE_SIZE = 3

# Max observations per request to Gundi; larger requests time out (HTTP 504).
OBSERVATION_BATCH_SIZE = 200


class GundiDeliveryError(Exception):
    """Gundi rejected a batch of observations or could not be reached. Kept
    apart from the collar API's httpx errors so it is not reported, or
    throttled, as Vectronic's."""

    def __init__(self, error: Exception, reason: str):
        self.reason = reason
        super().__init__(error_detail(error))


def error_reason(error: Exception) -> str:
    """The error's own text, never empty: timeouts have no text, so fall
    back to the exception type rather than a blank reason."""
    return str(error).strip() or type(error).__name__


def error_detail(error: Exception) -> str:
    """Technical detail for the application log."""
    return f"{type(error).__name__}: {error_reason(error)}"


def gundi_failure_reason(error: Exception) -> str:
    """Why Gundi didn't take a batch, as the end of a "because ..." sentence."""
    if isinstance(error, httpx.TimeoutException):
        return "the connection to Gundi timed out"
    if isinstance(error, httpx.TransportError) or getattr(error, "transport", False):
        # AuthenticationError.transport: the sign-in endpoint never answered.
        return "the connection to Gundi failed"
    if isinstance(error, AuthenticationError):
        return "Gundi didn't accept the integration's sign-in"
    status_code = source_status_code(error)
    return f"Gundi answered with error {status_code}" if status_code else "Gundi answered with an error"


class CollarData(pydantic.BaseModel):
    collar_id: str = pydantic.Field(..., alias="collarID")
    collar_type: str = pydantic.Field(..., alias="collarType")
    com_id: str = pydantic.Field(..., alias="comID")
    com_type: str = pydantic.Field(..., alias="comType")
    key: str = pydantic.Field(..., alias="key")

    class Config:
        allow_population_by_field_name = True


def transform(observation, subject_type: str = DEFAULT_SUBJECT_TYPE):
    additional_info = {
        key: value for key, value in observation.dict().items() if value and key not in ["id_collar", "acquisition_time", "scts", "latitude", "longitude"]
    }

    return {
        "source_name": observation.id_collar,
        "source": observation.id_collar,
        "type": "tracking-device",
        "subject_type": subject_type,
        "recorded_at": observation.acquisition_time,
        "location": {
            "lat": observation.latitude,
            "lon": observation.longitude
        },
        "additional": {
            **additional_info
        }
    }


async def log_throttled_collar_warning(integration_id, collar_id, kind: str, title: str, data: dict = None, level: LogLevel = LogLevel.WARNING):
    throttle_key = f"{kind}-warning-{collar_id}"
    reserved = False
    try:
        reserved = await state_manager.set_if_absent(
            integration_id=integration_id,
            action_id="fetch_collar_observations",
            source_id=throttle_key,
            ttl_seconds=COLLAR_WARNING_THROTTLE_SECONDS,
        )
        first_in_window = reserved
    except Exception as throttle_error:
        # The throttle is best-effort noise control. Fail open: surface the
        # warning this time rather than hiding it or failing the action.
        logger.warning(
            f"Collar warning throttle unavailable for collar {collar_id} "
            f"(integration '{integration_id}'): {throttle_error}. Publishing the warning."
        )
        first_in_window = True
    if first_in_window:
        try:
            await log_action_activity(
                integration_id=integration_id,
                action_id="fetch_collar_observations",
                level=level,
                title=title,
                data=data,
            )
        except Exception:
            # The warning never arrived, so release the window; otherwise the
            # next runs would stay silent for an hour about a warning nobody saw.
            if reserved:
                try:
                    await state_manager.delete_state(
                        integration_id=integration_id,
                        action_id="fetch_collar_observations",
                        source_id=throttle_key,
                    )
                except Exception as release_error:
                    logger.warning(
                        f"Could not release the collar warning throttle for collar {collar_id} "
                        f"(integration '{integration_id}'): {release_error}"
                    )
            raise


@activity_logger()
async def action_pull_observations(integration, action_config: PullObservationsConfig):
    logger.info(f"Executing 'pull_observations' action with integration ID {integration.id}...")

    collars_triggered = 0

    try:
        # Turn string JSON into list of dicts
        collars = json.loads(action_config.files)
    except json.JSONDecodeError as e:
        logger.error(f"Failed to decode collars JSON for integration ID {integration.id}: {e}")
        raise e

    if not collars:
        logger.warning(f"No valid collars found for integration ID {integration.id}")
        return {"status": "success", "collars_triggered": 0}

    try:
        collar_configs = []
        for collar in collars:
            parsed_collar = CollarData.parse_obj(collar["parsedData"])
            logger.info(f"Triggering 'action_fetch_collar_observations' action for collar {parsed_collar.collar_id} to extract observations...")
            now = datetime.now(timezone.utc)
            device_state = await state_manager.get_state(
                integration_id=integration.id,
                action_id="pull_observations",
                source_id=parsed_collar.collar_id
            )
            if not device_state:
                logger.info(f"Setting initial lookback hours for device {parsed_collar.collar_id} to {action_config.default_lookback_hours}")
                start = now - timedelta(hours=action_config.default_lookback_hours)
            else:
                logger.info(f"Setting begin time for device {parsed_collar.collar_id} to {device_state.get('updated_at')}")
                start = datetime.fromisoformat(device_state.get("updated_at")).replace(tzinfo=timezone.utc)

            collar_configs.append(PullCollarObservationsConfig(
                start=start,
                collar_id=int(parsed_collar.collar_id),
                subject_type=action_config.subject_type,
            ))
        # One batched publish for the whole list: one PubSub round trip per
        # collar (each with its own session and token) overran Cloud Run's
        # request timeout for the 100+ collar integrations.
        await trigger_actions(
            integration_id=integration.id,
            action_id="fetch_collar_observations",
            configs=collar_configs,
        )
        collars_triggered = len(collar_configs)

    except Exception as e:
        logger.error(f"Failed to process collars from integration ID {integration.id}")
        raise e

    return {"status": "success", "collars_triggered": collars_triggered}


def get_collar_key(integration, collar_id: int) -> Optional[str]:
    collars = json.loads(get_pull_config(integration).files)
    for collar in collars:
        parsed_collar = CollarData.parse_obj(collar["parsedData"])
        if parsed_collar.collar_id == str(collar_id):
            return parsed_collar.key
    return None


def receive_time(observation) -> datetime:
    # afterScts filters on scts, so the cursor and ordering use it too.
    return observation.scts or observation.acquisition_time


def checkpoints_by_receive_time(observations, size: int):
    """Yield groups of at least `size` observations (sorted by receive time),
    never splitting fixes that share one, so the cursor saved after a group
    never falls inside a partly processed set. A bulk upload can share one
    receive time across thousands of fixes, so a group can be far larger
    than `size`; callers must still send it in requests of at most `size`."""
    batch = []
    for ob in observations:
        if len(batch) >= size and receive_time(ob) != receive_time(batch[-1]):
            yield batch
            batch = []
        batch.append(ob)
    if batch:
        yield batch


async def get_saved_cursor(integration_id, collar_id: int) -> Optional[datetime]:
    state = await state_manager.get_state(
        integration_id=integration_id,
        action_id="pull_observations",
        source_id=str(collar_id)
    )
    if not state or not state.get("updated_at"):
        return None
    return datetime.fromisoformat(state["updated_at"]).replace(tzinfo=timezone.utc)


async def save_cursor(integration_id, collar_id: int, cursor: datetime):
    # Redeliveries of one collar's message can run concurrently. Never write a
    # cursor older than the saved one, so a slower run cannot rewind a faster
    # one. This is a read-then-write, not atomic; a lost race only replays
    # already-sent batches, it does not skip any.
    saved_cursor = await get_saved_cursor(integration_id, collar_id)
    if saved_cursor and saved_cursor >= cursor:
        return
    await state_manager.set_state(
        integration_id=integration_id,
        action_id="pull_observations",
        state={"updated_at": cursor.strftime("%Y-%m-%dT%H:%M:%S")},
        source_id=str(collar_id)
    )


async def log_sent_observations(integration_id, collar_id: int, count: int):
    # Best-effort: these observations are already in Gundi, so a lost activity
    # entry must not fail or retry the run. After a failure partway through a
    # checkpoint the cursor is not saved past them, so the redelivered run
    # sends them again and its entry counts them again.
    try:
        await log_action_activity(
            integration_id=integration_id,
            action_id="fetch_collar_observations",
            level=LogLevel.INFO,
            title=f"Collar ID {collar_id}: sent {count} observation(s) to Gundi.",
            data={"collar_id": collar_id, "observations_extracted": count},
        )
    except Exception as log_error:
        logger.warning(
            f"Could not publish the sent-observations entry for collar {collar_id} "
            f"(integration '{integration_id}'): {log_error}"
        )


async def log_collar_problem(integration, action_config, kind: str, title: str, level: LogLevel = LogLevel.WARNING, **extra):
    """Throttled entry for one collar. The title says in plain words what
    didn't happen and why; the message repeats it for the portal's detail view."""
    await log_throttled_collar_warning(
        integration_id=integration.id,
        collar_id=action_config.collar_id,
        kind=kind,
        title=title,
        data={"message": title, **extra, "data": action_config},
        level=level,
    )


async def save_last_pull(integration_id, collar_id: int, at: datetime):
    await state_manager.set_state(
        integration_id=integration_id,
        action_id="fetch_collar_observations",
        state={"at": at.isoformat()},
        source_id=f"last-pull-{collar_id}",
    )


async def mark_pull_succeeded(integration_id, collar_id: int):
    # Best-effort: losing this only delays an escalation, never fails the run.
    try:
        await save_last_pull(integration_id, collar_id, datetime.now(timezone.utc))
    except Exception as e:
        logger.warning(f"Could not save the last successful pull for collar {collar_id} (integration '{integration_id}'): {error_detail(e)}")


async def outage_is_escalated(integration_id, collar_id: int) -> bool:
    """True once the collar has gone ESCALATION_AFTER without a successful
    pull. A collar with no record yet (new, or from before this rule) starts
    its clock at this failure, so a collar that never succeeds still escalates."""
    try:
        state = await state_manager.get_state(
            integration_id=integration_id,
            action_id="fetch_collar_observations",
            source_id=f"last-pull-{collar_id}",
        )
        now = datetime.now(timezone.utc)
        if not state or not state.get("at"):
            await save_last_pull(integration_id, collar_id, now)
            return False
        return now - datetime.fromisoformat(state["at"]) >= ESCALATION_AFTER
    except Exception as e:
        logger.warning(f"Could not read the last successful pull for collar {collar_id} (integration '{integration_id}'): {error_detail(e)}")
        return False


async def log_vectronic_outage(integration, action_config, kind: str, warning_title: str, escalated_title: str):
    """A temporary Vectronic problem: a warning at first, an error once the
    collar has gone ESCALATION_AFTER without a successful pull."""
    if await outage_is_escalated(integration.id, action_config.collar_id):
        # One shared kind: at most one ERROR per collar per hour, whichever
        # mix of timeouts, connection failures and server errors caused it.
        await log_collar_problem(integration, action_config, kind="outage-escalated", title=escalated_title, level=LogLevel.ERROR)
    else:
        await log_collar_problem(integration, action_config, kind=kind, title=warning_title)


# No "started" or generic "completed" event: this runs once per collar per
# schedule tick, and an entry per collar per run flooded the activity log for
# large integrations. Nothing in Gundi reads the "completed" event (integration
# health counts ERROR entries), so dropping it only quiets the log. A run that
# sends observations logs its own entry naming the collar. Failures are caught
# below and log their own warning or error entry, so on_error rarely fires.
@activity_logger(on_start=False, on_completion=False)
async def action_fetch_collar_observations(integration, action_config: PullCollarObservationsConfig):
    logger.info(f"Executing 'fetch_collar_observations' action with integration ID {integration.id} and action_config {action_config}...")

    base_url = integration.base_url or VECTRONIC_BASE_URL
    observations_extracted = 0

    try:
        collar_key = get_collar_key(integration, action_config.collar_id)
        if not collar_key:
            logger.warning(
                f"Collar {action_config.collar_id} is no longer in the configuration of integration {integration.id}. Skipping."
            )
            return {"observations_extracted": 0}

        # A redelivered or long-queued message carries the start from when it
        # was published. Resume from the saved cursor if it has moved past it.
        start = action_config.start
        saved_cursor = await get_saved_cursor(integration.id, action_config.collar_id)
        if saved_cursor and saved_cursor > start:
            start = saved_cursor

        observations = await client.get_observations(
            base_url=base_url,
            collar_id=action_config.collar_id,
            collar_key=collar_key,
            after_scts=start,
        )
        await mark_pull_succeeded(integration.id, action_config.collar_id)
        # The cursor is the latest scts already processed. If afterScts is
        # inclusive, fixes received at exactly the cursor come back on every
        # run, so drop anything at or before it.
        observations = sorted(
            (ob for ob in observations if receive_time(ob) > start),
            key=receive_time,
        )
        if not observations:
            return {"observations_extracted": 0}

        logger.info(f"Extracted {len(observations)} observations for collar {action_config.collar_id}")

        invalid_observations = []
        batch_number = 0
        for checkpoint in checkpoints_by_receive_time(observations, OBSERVATION_BATCH_SIZE):
            transformed_data = []
            for ob in checkpoint:
                if ob.latitude is None or ob.longitude is None:
                    logger.warning(f"Collar ID {ob.id_collar} got an invalid observation (location is invalid). Skipping...")
                    invalid_observations.append(ob)
                    continue
                transformed_data.append(transform(ob, subject_type=action_config.subject_type))

            for batch in generate_batches(transformed_data, OBSERVATION_BATCH_SIZE):
                logger.info(f'Sending observations batch #{batch_number}: {len(batch)} observations. Collar: {action_config.collar_id}')
                try:
                    response = await send_observations_to_gundi(observations=batch, integration_id=integration.id)
                except (GundiAPIError, AuthenticationError, httpx.HTTPStatusError, httpx.TransportError) as e:
                    # gundi-client-v2 3.x wraps Gundi's 4xx/5xx in GundiAPIError.
                    raise GundiDeliveryError(e, gundi_failure_reason(e)) from e
                observations_extracted += len(response)
                batch_number += 1

            # Save progress after every checkpoint, skipped fixes included. A
            # run cut off by the request timeout then resumes here on
            # redelivery instead of re-sending everything from the old start.
            await save_cursor(integration.id, action_config.collar_id, max(receive_time(checkpoint[-1]), start))

        if invalid_observations:
            # One summary per collar per run rather than one entry per fix,
            # posted only once the cursor covers these fixes so an interrupted
            # attempt cannot post it again. Best-effort: each skip is already
            # in the application log.
            try:
                await log_action_activity(
                    integration_id=integration.id,
                    action_id="fetch_collar_observations",
                    level=LogLevel.WARNING,
                    title=f"Collar ID {action_config.collar_id}: skipped {len(invalid_observations)} observation(s) with an invalid location.",
                    data={
                        "skipped_count": len(invalid_observations),
                        "sample_observations": [ob.dict() for ob in invalid_observations[:INVALID_OBSERVATION_SAMPLE_SIZE]],
                    }
                )
            except Exception as log_error:
                logger.warning(
                    f"Could not publish the invalid-observation summary for collar {action_config.collar_id} "
                    f"(integration '{integration.id}'): {log_error}"
                )

        return {"observations_extracted": observations_extracted}
    except client.VectronicForbiddenException as e:
        logger.warning(f"Vectronic refused collar {action_config.collar_id} (integration {integration.id}): {error_detail(e)}")
        await log_collar_problem(
            integration, action_config, kind="unauthorized",
            title=f"Vectronic didn't send data for collar {action_config.collar_id} because it didn't accept the collar ID and key.",
        )
        return {"observations_extracted": observations_extracted}
    except client.VectronicNotFoundException as e:
        logger.warning(f"Vectronic doesn't know collar {action_config.collar_id} (integration {integration.id}): {error_detail(e)}")
        await log_collar_problem(
            integration, action_config, kind="not-found",
            title=f"Vectronic didn't send data for collar {action_config.collar_id} because it doesn't know this collar ID.",
        )
        return {"observations_extracted": observations_extracted}
    except GundiDeliveryError as e:
        logger.warning(
            f"Sending observations for collar {action_config.collar_id} to Gundi failed "
            f"(integration {integration.id}) after {observations_extracted} were sent: {e}"
        )
        await log_collar_problem(
            integration, action_config, kind="gundi-error",
            title=f"Observations for collar {action_config.collar_id} didn't reach Gundi because {e.reason}.",
            observations_sent=observations_extracted,
        )
        return {"observations_extracted": observations_extracted}
    except httpx.HTTPStatusError as e:
        # Other 4xx/5xx responses from the collar API (403/404 are handled above).
        status_code = e.response.status_code
        logger.warning(f"Vectronic returned HTTP {status_code} for collar {action_config.collar_id} (integration {integration.id}): {error_detail(e)}")
        if status_code >= 500 or status_code == 429:
            # Vectronic down or throttling: temporary, escalates like a timeout.
            await log_vectronic_outage(
                integration, action_config, kind="http-error",
                warning_title=f"Vectronic didn't send data for collar {action_config.collar_id} because its server answered with error {status_code}.",
                escalated_title=f"Vectronic hasn't sent data for collar {action_config.collar_id} for over 1 hour because its server keeps answering with errors (latest: {status_code}).",
            )
        else:
            # A rejected request, not an outage.
            await log_collar_problem(
                integration, action_config, kind="request-rejected",
                title=f"Vectronic didn't send data for collar {action_config.collar_id} because it rejected the request with error {status_code}.",
            )
        return {"observations_extracted": observations_extracted}
    except httpx.TimeoutException as e:
        logger.warning(f"Vectronic timed out for collar {action_config.collar_id} (integration {integration.id}): {error_detail(e)}")
        await log_vectronic_outage(
            integration, action_config, kind="timeout",
            warning_title=f"Vectronic didn't send data for collar {action_config.collar_id} because the connection timed out.",
            escalated_title=f"Vectronic hasn't sent data for collar {action_config.collar_id} for over 1 hour because the connection keeps timing out.",
        )
        return {"observations_extracted": observations_extracted}
    except httpx.TransportError as e:
        logger.warning(f"Connection to Vectronic failed for collar {action_config.collar_id} (integration {integration.id}): {error_detail(e)}")
        await log_vectronic_outage(
            integration, action_config, kind="connection",
            warning_title=f"Vectronic didn't send data for collar {action_config.collar_id} because the connection to Vectronic failed.",
            escalated_title=f"Vectronic hasn't sent data for collar {action_config.collar_id} for over 1 hour because the connection to Vectronic keeps failing.",
        )
        return {"observations_extracted": observations_extracted}
    except Exception as e:
        logger.exception(
            f"Failed to fetch observations for collar {action_config.collar_id} from integration ID {integration.id}: {error_detail(e)}"
        )
        title = f"Observations for collar {action_config.collar_id} didn't come through because of an unexpected problem."
        await log_action_activity(
            integration_id=integration.id,
            action_id="fetch_collar_observations",
            level=LogLevel.ERROR,
            title=title,
            data={"message": f"{title} Details: {error_reason(e)}", "data": action_config}
        )
        return {"observations_extracted": observations_extracted}
    finally:
        # Also after a failure: earlier checkpoints may already be in Gundi.
        # Not on cancellation (a timeout or shutdown): publishing retries with
        # backoff and would hold the worker past its deadline.
        cancelled = isinstance(sys.exc_info()[1], asyncio.CancelledError)
        if observations_extracted and not cancelled:
            await log_sent_observations(integration.id, action_config.collar_id, observations_extracted)
