"""Self-healing intake for the events and mentions streams.

The 15-minute cycle used to fetch only the slot named by GDELT's lastupdate.txt. That
manifest can run ahead of the files (it named 11:00 at 10:54 UTC and every file returned
404), so the cycle failed after its retries and the slot was never fetched: the next cycle
only looked at the next slot.

Now each cycle looks at the last GDELT_CATCHUP_HOURS (default 24) and works on every 15-minute
slot that Bronze does not have yet:
  * the file is already in the landing bucket   -> ingest it (a download that was followed by
                                                   a failed ingest is picked up here)
  * not in the landing bucket                   -> try to download it once
  * GDELT answers 404                           -> leave it, it is tried again next cycle
At most GDELT_CATCHUP_MAX_SLOTS (default 8) slots are handled per cycle, newest first, so a
slot GDELT never published cannot hold back the fresh ones. Bigger gaps are for
scripts/backfill.py (the missing-slot alert reports them).

Bronze, not the landing bucket, decides what is missing: re-ingesting a slot is safe (the batch
ingest drops rows it already has), and a slot that has no rows in Bronze must be ingested.
"""
import os
import re
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Callable, Iterable, List, Optional, Set

from .gdelt_fetch import LANDING_BUCKET, fetch_and_upload

SLOT = timedelta(minutes=15)
SLOT_FORMAT = "%Y%m%d%H%M%S"
DEFAULT_HOURS = 24
DEFAULT_MAX_SLOTS = 8
MAX_HOURS = 48          # stay well inside the data retention window


def _env_number(name: str, default: int, minimum: int, maximum: Optional[int] = None) -> int:
    try:
        value = int(os.environ.get(name, "") or default)
    except ValueError:
        value = default
    value = max(value, minimum)
    return min(value, maximum) if maximum else value


def catchup_settings() -> tuple:
    """(hours to look back, slots to handle per cycle)."""
    return (_env_number("GDELT_CATCHUP_HOURS", DEFAULT_HOURS, 1, MAX_HOURS),
            _env_number("GDELT_CATCHUP_MAX_SLOTS", DEFAULT_MAX_SLOTS, 1))


def slot_time(ts: str) -> datetime:
    return datetime.strptime(ts, SLOT_FORMAT).replace(tzinfo=timezone.utc)


def slot_grid(latest: str, hours: float) -> List[str]:
    """Every 15-minute slot from `hours` before `latest` up to and including `latest`, oldest first."""
    end = slot_time(latest)
    count = int(hours * 4)
    return [(end - SLOT * i).strftime(SLOT_FORMAT) for i in range(count, -1, -1)]


def pending_slots(latest: str, ingested: Iterable[str], hours: float) -> List[str]:
    """The grid slots Bronze does not have, newest first."""
    have = set(ingested)
    return [ts for ts in reversed(slot_grid(latest, hours)) if ts not in have]


_KEY = re.compile(r"^(?:events|mentions|gkg)/(\d{14})\.csv$")


def landed_slots(client, stream: str, first_slot: str, bucket: str = LANDING_BUCKET) -> Set[str]:
    """The slots of `stream` that are in the landing bucket, from `first_slot` on."""
    found = set()
    just_before = (slot_time(first_slot) - timedelta(seconds=1)).strftime(SLOT_FORMAT)   # StartAfter is exclusive
    paginator = client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=f"{stream}/", StartAfter=f"{stream}/{just_before}.csv"):
        for obj in page.get("Contents", []):
            match = _KEY.match(obj["Key"])
            if match:
                found.add(match.group(1))
    return found


def ingested_slots(spark, table: str, ts_column: str, first_slot: str) -> Set[str]:
    """The slots Bronze already holds rows for, from `first_slot` on (digits only, so it is safe in SQL)."""
    if not re.fullmatch(r"\d{14}", first_slot):
        raise ValueError(f"not a slot timestamp: {first_slot!r}")
    rows = spark.sql(
        f"SELECT DISTINCT date_format({ts_column}, 'yyyyMMddHHmmss') AS slot FROM {table} "
        f"WHERE {ts_column} >= to_timestamp('{first_slot}', 'yyyyMMddHHmmss')").collect()
    return {r["slot"] for r in rows}


@dataclass
class CatchUpResult:
    ingested: List[str] = field(default_factory=list)
    skipped: List[str] = field(default_factory=list)       # GDELT answered 404, tried again next cycle
    deferred: int = 0                                      # still pending, beyond this cycle's limit
    new_rows: int = 0
    batch_rows: int = 0


def catch_up(spark, client, stream: str, latest: str, *, table: str, ts_column: str,
             ingest: Callable[[object, str], tuple], hours: float = DEFAULT_HOURS,
             max_slots: int = DEFAULT_MAX_SLOTS,
             fetch: Callable[..., bool] = fetch_and_upload) -> CatchUpResult:
    grid = slot_grid(latest, hours)
    pending = pending_slots(latest, ingested_slots(spark, table, ts_column, grid[0]), hours)
    result = CatchUpResult(deferred=max(len(pending) - max_slots, 0))
    todo = pending[:max_slots]
    if not todo:
        return result
    present = landed_slots(client, stream, grid[0])
    for ts in todo:
        if ts not in present and not fetch(ts, stream, client, max_retries=1):
            result.skipped.append(ts)
            continue
        new_rows, batch_rows = ingest(spark, f"s3a://{LANDING_BUCKET}/{stream}/{ts}.csv")
        result.ingested.append(ts)
        result.new_rows += new_rows
        result.batch_rows += batch_rows
    return result
