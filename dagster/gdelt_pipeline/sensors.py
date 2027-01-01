"""GKG availability sensor: starts a gdelt_gkg_ingest run for every GKG slot once its file exists.

GKG files can be published late or, rarely, never. The design:

  * Every tick (60 s) the sensor looks at each 15-minute slot after the last one it has handled,
    up to the newest slot in GDELT's manifest. A slot whose file exists (HTTP 200) gets a run.
  * A slot whose file does not exist yet is PARKED: it is retried on every tick, but it does NOT
    block newer slots, which keep being ingested. (Blocking on one missing slot would stop all GKG
    ingestion, and Silver mentions / Gold mention counts with it, for as long as the wait lasts.)
  * A parked slot is retried until it is GKG_GIVE_UP_HOURS old (default 24). Then the sensor gives
    up on it, logs a warning and remembers it in the cursor. The slot-gap alert keeps reporting it
    until you backfill it or list it in ALERT_IGNORE_SLOTS.
  * Slots published while the sensor was not looking (an outage, or a long wait before this change)
    are caught up, newest MAX_CATCHUP_SLOTS (one day) at most; older ones are for scripts/backfill.py.

  * A run can still fail after the sensor saw the file: the run downloads the file again, and GDELT
    answers inconsistently (200 to the sensor, 404 to the run a minute later). The slot would then be
    lost, because the sensor had already counted it as handled. So every slot the sensor starts a run
    for is remembered in "requested" with the time of the request. Once RETRY_AFTER_MINUTES have
    passed and the file is still not in the landing bucket, the sensor starts another run for it (if
    GDELT serves it by then), until the slot is older than the give-up limit. A file that did land
    but failed to ingest is not covered: the asset's own retries and the daily verification are.

Cursor (JSON): {"processed": newest slot handled, "parked": [slots still waited for],
                "given_up": [last slots abandoned], "requested": {slot: epoch seconds of the last run
                request, only for slots whose file has not been seen in the landing bucket yet}}.
The older {"processed", "pending"} format and the bare-timestamp format are still understood.

The decision logic is evaluate_tick(), a pure function (HTTP and clock are passed in), so the
tests can play out each scenario. gkg_availability_sensor is only the wiring.
"""
import json
import os
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Callable, Dict, List, Optional, Tuple

import requests

from dagster import (
    sensor,
    RunRequest,
    SensorEvaluationContext,
    DefaultSensorStatus,
    SkipReason,
)

from .gdelt_fetch import BASE_URL, LANDING_BUCKET, get_latest_timestamps, s3_client

UTC = timezone.utc
TS_FORMAT = "%Y%m%d%H%M%S"
SLOT = timedelta(minutes=15)

DEFAULT_GIVE_UP_HOURS = 24
MAX_CATCHUP_SLOTS = 96        # one day of slots
MAX_NEW_PER_TICK = 12         # new slots examined per tick; the rest wait for the next tick
MAX_PARKED_CHECKS = 24        # parked slots re-checked per tick
TICK_BUDGET_SECONDS = 40      # stop checking after this long: Dagster cuts a sensor tick off at ~60 s
KEEP_GIVEN_UP = 50
RETRY_AFTER_MINUTES = 45      # a run that has not landed its file after this long is requested again
MAX_RETRY_CHECKS = 6          # slots checked for a retry per tick


def _now() -> datetime:
    return datetime.now(UTC)


def slot_time(ts: str) -> datetime:
    return datetime.strptime(ts, TS_FORMAT).replace(tzinfo=UTC)


def give_up_hours(env=None) -> float:
    env = os.environ if env is None else env
    try:
        value = float(env.get("GKG_GIVE_UP_HOURS", "") or DEFAULT_GIVE_UP_HOURS)
    except ValueError:
        return DEFAULT_GIVE_UP_HOURS
    return value if value > 0 else DEFAULT_GIVE_UP_HOURS


# --------------------------------------------------------------------------- state
@dataclass
class GkgState:
    processed: Optional[str] = None
    parked: List[str] = field(default_factory=list)
    given_up: List[str] = field(default_factory=list)
    requested: Dict[str, int] = field(default_factory=dict)


def load_state(raw: Optional[str]) -> GkgState:
    if not raw:
        return GkgState()
    try:
        data = json.loads(raw)
        if not isinstance(data, dict):
            raise ValueError("legacy cursor")
    except (json.JSONDecodeError, ValueError):
        return GkgState(processed=raw.removesuffix(":alerted"))     # bare timestamp, old format
    parked = list(data.get("parked") or [])
    if data.get("pending") and data["pending"] not in parked:       # {"processed", "pending"} format
        parked.append(data["pending"])
    requested = {}
    raw_requested = data.get("requested")
    if isinstance(raw_requested, dict):
        for slot, at in raw_requested.items():
            if isinstance(at, (int, float)):
                requested[str(slot)] = int(at)
    return GkgState(processed=data.get("processed"), parked=sorted(parked),
                    given_up=list(data.get("given_up") or []), requested=requested)


def dump_state(state: GkgState) -> str:
    data = {"processed": state.processed, "parked": sorted(state.parked),
            "given_up": state.given_up[-KEEP_GIVEN_UP:]}
    if state.requested:
        data["requested"] = dict(sorted(state.requested.items()))
    return json.dumps(data)


# --------------------------------------------------------------------------- decision logic
def slots_after(processed: Optional[str], latest: str,
                limit: int = MAX_CATCHUP_SLOTS) -> Tuple[List[str], int]:
    """The 15-minute slots in (processed, latest], oldest first. Returns (slots, skipped) where
    skipped counts slots dropped because more than `limit` were missing (the newest are kept)."""
    if processed is None:
        return [latest], 0
    current, end = slot_time(processed) + SLOT, slot_time(latest)
    slots = []
    while current <= end:
        slots.append(current.strftime(TS_FORMAT))
        current += SLOT
    skipped = max(len(slots) - limit, 0)
    return slots[skipped:], skipped


@dataclass
class TickResult:
    state: GkgState
    requests: List[str] = field(default_factory=list)
    newly_parked: List[str] = field(default_factory=list)
    gave_up: List[str] = field(default_factory=list)
    retries: List[str] = field(default_factory=list)       # slots whose earlier run never landed the file
    skipped_catchup: int = 0
    error: Optional[str] = None
    landing_error: Optional[str] = None                    # the landing bucket could not be checked


def evaluate_tick(state: GkgState, latest: Optional[str], now: datetime,
                  fetch_status: Callable[[str], int], give_up_after_hours: float = DEFAULT_GIVE_UP_HOURS,
                  clock: Callable[[], float] = time.monotonic,
                  budget_seconds: float = TICK_BUDGET_SECONDS,
                  is_landed: Optional[Callable[[str], bool]] = None,
                  retry_after_minutes: float = RETRY_AFTER_MINUTES) -> TickResult:
    """One sensor tick. fetch_status(slot) returns the HTTP status of that slot's GKG file and
    raises requests.RequestException when GDELT cannot be reached at all. is_landed(slot) says
    whether the slot's file is in the landing bucket; without it no run is ever requested twice."""
    st = GkgState(state.processed, list(state.parked), list(state.given_up), dict(state.requested))
    result = TickResult(state=st)
    limit = timedelta(hours=give_up_after_hours)
    started = clock()
    now_epoch = int(now.timestamp())

    def expired(slot: str) -> bool:
        return now - slot_time(slot) > limit

    def abandon(slot: str):
        st.given_up = (st.given_up + [slot])[-KEEP_GIVEN_UP:]
        result.gave_up.append(slot)

    def out_of_time() -> bool:
        return clock() - started > budget_seconds

    def request(slot: str):
        result.requests.append(slot)
        st.requested[slot] = now_epoch

    def scan():
        # 1. slots we are already waiting for (oldest first)
        for slot in sorted(st.parked)[:MAX_PARKED_CHECKS]:
            if out_of_time():
                return
            try:
                status = fetch_status(slot)
            except requests.RequestException as exc:
                result.error = str(exc)
                return
            if status == 200:
                request(slot)
                st.parked.remove(slot)
            elif expired(slot):
                st.parked.remove(slot)
                abandon(slot)

        # 2. slots we have not looked at yet
        if latest:
            slots, result.skipped_catchup = slots_after(st.processed, latest)
            if result.skipped_catchup:
                st.processed = _slot_before(slots[0])      # the skipped, older slots are for backfill
            for slot in slots[:MAX_NEW_PER_TICK]:
                if out_of_time():
                    return
                try:
                    status = fetch_status(slot)
                except requests.RequestException as exc:
                    result.error = str(exc)
                    return                                  # not advanced past this slot: retried next tick
                st.processed = slot
                if status == 200:
                    request(slot)
                elif expired(slot):
                    abandon(slot)
                else:
                    st.parked.append(slot)
                    result.newly_parked.append(slot)

    def reconcile():
        """3. slots we started a run for whose file never reached the landing bucket."""
        for slot in [s for s in st.requested if expired(s)]:
            del st.requested[slot]                          # too old to chase; the slot-gap alert reports it
        if is_landed is None or result.error:
            return
        due = [s for s in sorted(st.requested)
               if s not in result.requests and now_epoch - st.requested[s] >= retry_after_minutes * 60]
        for slot in due[:MAX_RETRY_CHECKS]:
            if out_of_time():
                return
            try:
                landed = is_landed(slot)
            except Exception as exc:  # noqa: BLE001 - a bucket problem must not stop the sensor
                result.landing_error = f"{type(exc).__name__}: {exc}"
                return
            if landed:
                del st.requested[slot]
                continue
            try:
                status = fetch_status(slot)
            except requests.RequestException as exc:
                result.error = str(exc)
                return
            if status == 200:                               # GDELT serves it now: try again
                st.requested[slot] = now_epoch
                result.retries.append(slot)

    scan()
    reconcile()
    return result


def _slot_before(slot: str) -> str:
    return (slot_time(slot) - SLOT).strftime(TS_FORMAT)


# --------------------------------------------------------------------------- Dagster wiring
def _fetch_status(slot: str) -> int:
    response = requests.get(f"{BASE_URL}/{slot}.gkg.csv.zip", stream=True,
                            allow_redirects=True, timeout=15)
    status = response.status_code
    response.close()
    return status


def _is_landed(slot: str) -> bool:
    """True when the slot's GKG file is in the landing bucket. Any answer other than 'not found'
    (MinIO down, bad credentials) raises, and the sensor then leaves the slot alone this tick."""
    from botocore.exceptions import ClientError            # boto3 is imported lazily, as in gdelt_fetch
    try:
        s3_client().head_object(Bucket=LANDING_BUCKET, Key=f"gkg/{slot}.csv")
        return True
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
            return False
        raise


@sensor(
    job_name="gdelt_gkg_ingest",
    minimum_interval_seconds=60,
    default_status=DefaultSensorStatus.RUNNING,
)
def gkg_availability_sensor(context: SensorEvaluationContext):
    state = load_state(context.cursor)
    hours = give_up_hours()

    latest: Optional[str] = None
    try:
        latest = get_latest_timestamps()["gkg"]
    except requests.RequestException as exc:
        context.log.warning(f"Could not reach GDELT manifest: {exc}")
    except KeyError:
        context.log.error("GDELT manifest did not contain a GKG timestamp")

    context.log.info(f"GKG sensor: processed={state.processed} parked={state.parked} "
                     f"latest={latest} give_up_after={hours}h")

    result = evaluate_tick(state, latest, _now(), _fetch_status, hours, is_landed=_is_landed)
    context.update_cursor(dump_state(result.state))

    if result.error:
        context.log.warning(f"Could not reach GDELT for GKG files: {result.error}; will retry")
    if result.landing_error:
        context.log.warning(f"Could not check the landing bucket for GKG retries: {result.landing_error}")
    for slot in result.retries:
        context.log.warning(
            f"GKG {slot}: a run was started {RETRY_AFTER_MINUTES} min ago but its file is not in the landing "
            f"bucket (the run could not download it); GDELT serves it now, starting another run")
    if result.skipped_catchup:
        context.log.warning(
            f"{result.skipped_catchup} GKG slot(s) older than {MAX_CATCHUP_SLOTS} slots were not "
            f"fetched; fill them with scripts/backfill.py --streams gkg")
    for slot in result.newly_parked:
        context.log.info(f"GKG {slot} not published yet; parked, will keep retrying")
    for slot in result.gave_up:
        context.log.warning(
            f"GKG {slot} was still not published {hours:g} h after its slot time: giving up on it. "
            f"If GDELT never published it, add it to ALERT_IGNORE_SLOTS; to fetch it later, run "
            f"scripts/backfill.py --start-date {slot[:8]} --end-date {slot[:8]} --streams gkg")

    if result.requests or result.retries:
        def config(slot):
            return {"ops": {"bronze_gkg": {"config": {"timestamp": slot}}}}
        # run_key dedupes: the first request of a slot keeps the plain slot key, a retry gets the time
        # of the retry appended so that Dagster does not drop it as a duplicate
        return ([RunRequest(run_key=slot, run_config=config(slot)) for slot in result.requests]
                + [RunRequest(run_key=f"{slot}@{result.state.requested[slot]}", run_config=config(slot))
                   for slot in result.retries])
    return SkipReason(
        f"no GKG file ready: {len(result.state.parked)} parked, {len(result.gave_up)} given up this tick"
        + (f", GDELT unreachable ({result.error})" if result.error else "")
    )
