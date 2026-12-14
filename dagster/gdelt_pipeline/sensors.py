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

Cursor (JSON): {"processed": newest slot handled, "parked": [slots still waited for],
                "given_up": [last slots abandoned]}. The older {"processed", "pending"} format and the
bare-timestamp format are still understood.

The decision logic is evaluate_tick(), a pure function (HTTP and clock are passed in), so the
tests can play out each scenario. gkg_availability_sensor is only the wiring.
"""
import json
import os
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Callable, List, Optional, Tuple

import requests

from dagster import (
    sensor,
    RunRequest,
    SensorEvaluationContext,
    DefaultSensorStatus,
    SkipReason,
)

from .gdelt_fetch import BASE_URL, get_latest_timestamps

UTC = timezone.utc
TS_FORMAT = "%Y%m%d%H%M%S"
SLOT = timedelta(minutes=15)

DEFAULT_GIVE_UP_HOURS = 24
MAX_CATCHUP_SLOTS = 96        # one day of slots
MAX_NEW_PER_TICK = 12         # new slots examined per tick; the rest wait for the next tick
MAX_PARKED_CHECKS = 24        # parked slots re-checked per tick
TICK_BUDGET_SECONDS = 40      # stop checking after this long: Dagster cuts a sensor tick off at ~60 s
KEEP_GIVEN_UP = 50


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
    return GkgState(processed=data.get("processed"), parked=sorted(parked),
                    given_up=list(data.get("given_up") or []))


def dump_state(state: GkgState) -> str:
    return json.dumps({"processed": state.processed, "parked": sorted(state.parked),
                       "given_up": state.given_up[-KEEP_GIVEN_UP:]})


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
    skipped_catchup: int = 0
    error: Optional[str] = None


def evaluate_tick(state: GkgState, latest: Optional[str], now: datetime,
                  fetch_status: Callable[[str], int], give_up_after_hours: float = DEFAULT_GIVE_UP_HOURS,
                  clock: Callable[[], float] = time.monotonic,
                  budget_seconds: float = TICK_BUDGET_SECONDS) -> TickResult:
    """One sensor tick. fetch_status(slot) returns the HTTP status of that slot's GKG file and
    raises requests.RequestException when GDELT cannot be reached at all."""
    st = GkgState(state.processed, list(state.parked), list(state.given_up))
    result = TickResult(state=st)
    limit = timedelta(hours=give_up_after_hours)
    started = clock()

    def expired(slot: str) -> bool:
        return now - slot_time(slot) > limit

    def abandon(slot: str):
        st.given_up = (st.given_up + [slot])[-KEEP_GIVEN_UP:]
        result.gave_up.append(slot)

    def out_of_time() -> bool:
        return clock() - started > budget_seconds

    # 1. slots we are already waiting for (oldest first)
    for slot in sorted(st.parked)[:MAX_PARKED_CHECKS]:
        if out_of_time():
            return result
        try:
            status = fetch_status(slot)
        except requests.RequestException as exc:
            result.error = str(exc)
            return result
        if status == 200:
            result.requests.append(slot)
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
                return result
            try:
                status = fetch_status(slot)
            except requests.RequestException as exc:
                result.error = str(exc)
                return result                           # not advanced past this slot: retried next tick
            st.processed = slot
            if status == 200:
                result.requests.append(slot)
            elif expired(slot):
                abandon(slot)
            else:
                st.parked.append(slot)
                result.newly_parked.append(slot)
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

    result = evaluate_tick(state, latest, _now(), _fetch_status, hours)
    context.update_cursor(dump_state(result.state))

    if result.error:
        context.log.warning(f"Could not reach GDELT for GKG files: {result.error}; will retry")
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

    if result.requests:
        return [
            RunRequest(run_key=slot, run_config={"ops": {"bronze_gkg": {"config": {"timestamp": slot}}}})
            for slot in result.requests
        ]
    return SkipReason(
        f"no GKG file ready: {len(result.state.parked)} parked, {len(result.gave_up)} given up this tick"
        + (f", GDELT unreachable ({result.error})" if result.error else "")
    )
