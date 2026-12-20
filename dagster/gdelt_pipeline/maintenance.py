"""Daily Iceberg housekeeping (job gdelt_maintenance_daily).

Why it matters for this pipeline:
  * Silver and Gold are fully recomputed every 15 minutes (overwrite).
    Each recompute writes a complete new set of data files and leaves the old set behind as an
    old snapshot. Until those snapshots are expired the files stay in MinIO, so storage grows
    by roughly a full copy of Silver + Gold per cycle (96 times a day).
  * Bronze appends one small file per 15-minute slot, so every day partition ends up with about
    96 files of ~100 KB per stream.

What it does, every day:
  0. retain      keep only the last MAINT_RETENTION_DAYS (default 3) of data; 0 switches it off.
                 The window is whole UTC days: today plus the previous N days, so between N and
                 N+1 days are kept. The cut-off is at least VERIFY_LOOKBACK_DAYS, so the daily
                 verification never sees a "missing" day that was removed on purpose.
                   * Bronze tables   DELETE rows older than the cut-off.
                   * landing bucket  remove events/mentions/gkg CSVs older than the cut-off.
                   * Silver/Gold     nothing to do except one table: Silver and the two daily Gold
                                     tables are rewritten in full from Bronze every cycle, so they
                                     follow Bronze by themselves. gold.india_event_mention_counts
                                     is upserted (MERGE) and never shrinks, so the events no
                                     longer in Silver mentions are deleted from it.
  Then, per table:
  1. compact     Bronze only: merge the small files of CLOSED days (before today, UTC) into
                 target-size files. Today's partition is left alone, so it cannot collide
                 with the live appends.
  2. expire      all tables: drop snapshots older than MAINT_SNAPSHOT_RETAIN_DAYS (default 1),
                 always keeping the last MAINT_RETAIN_LAST (default 10); this is what deletes
                 the data files nothing refers to any more. A DELETE only hides rows; the disk
                 space comes back when the snapshots from before the delete expire.
  3. orphans     optional (MAINT_REMOVE_ORPHANS=true): delete files in the table location that no
                 snapshot refers to (left by crashed writes). Off by default, see the runbook.

After that it reads the tables' metadata and reports a problem if expiry is not working (the
oldest snapshot is much older than the retention). Any failed step or problem fails the run,
which sends the usual failed-run e-mail.

Time travel only reaches back as far as the retention. Old snapshots are gone for good once
expired. Data is never lost: expiry only removes files that the retained snapshots do not need.

The logic that does not need Iceberg (building the statements, running them with error
isolation, judging the health) is in plain functions with an injectable Spark.
"""
import os
import re
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Callable, Dict, List, Mapping, Optional, Sequence

from dagster import (
    DefaultScheduleStatus,
    Failure,
    MetadataValue,
    OpExecutionContext,
    ScheduleDefinition,
    job,
    op,
)

from .resources import IcebergSparkResource

UTC = timezone.utc
CATALOG = "local"

TABLES = (
    "bronze.events", "bronze.mentions", "bronze.gkg",
    "silver.events_india", "silver.mentions_enriched",
    "gold.india_bilateral_sentiment_daily", "gold.india_state_conflict_daily",
    "gold.india_event_mention_counts",
)
# Append-only Bronze tables -> the timestamp column their day partitions are built from.
COMPACT_COLUMN = {
    "bronze.events": "date_added_ts",
    "bronze.mentions": "mention_ts",
    "bronze.gkg": "gkg_ts",
}
# Raw files the ingest job drops into the landing bucket: <stream>/<YYYYMMDDHHMMSS>.csv
LANDING_BUCKET = "gdelt-landing"
LANDING_KEY = re.compile(r"^(events|mentions|gkg)/(\d{14})\.csv$")
# Derived table that is upserted, not rewritten: rows whose event is gone from Silver are dropped.
MENTION_COUNTS = "gold.india_event_mention_counts"
# How long to wait before retrying a step that lost a commit race with a live Silver/Gold run.
RETRY_PAUSE_SECONDS = 120
# A table whose oldest snapshot is more than this many days past the retention is "not expiring".
EXPIRY_GRACE_DAYS = 2


def _int(value: Optional[str], default: int, minimum: int) -> int:
    try:
        return max(int(value), minimum) if value not in (None, "") else default
    except ValueError:
        return default


@dataclass(frozen=True)
class Settings:
    retain_days: int = 1
    retain_last: int = 10
    compact: bool = True
    remove_orphans: bool = False
    orphan_days: int = 3
    min_input_files: int = 5
    target_file_bytes: int = 134217728          # 128 MB, same as the Bronze tables' write target
    retention_days: int = 3                      # data window; 0 = keep everything

    @classmethod
    def from_env(cls, env: Optional[Mapping[str, str]] = None) -> "Settings":
        env = os.environ if env is None else env
        retention = _int(env.get("MAINT_RETENTION_DAYS"), 3, 0)
        if retention:
            # never cut deeper than the daily verification looks back
            retention = max(retention, _int(env.get("VERIFY_LOOKBACK_DAYS"), 3, 1))
        return cls(
            retention_days=retention,
            retain_days=_int(env.get("MAINT_SNAPSHOT_RETAIN_DAYS"), 1, 1),
            retain_last=_int(env.get("MAINT_RETAIN_LAST"), 10, 1),
            compact=(env.get("MAINT_COMPACT", "true").strip().lower() != "false"),
            remove_orphans=(env.get("MAINT_REMOVE_ORPHANS", "false").strip().lower() == "true"),
            orphan_days=_int(env.get("MAINT_ORPHAN_DAYS"), 3, 1),
        )


@dataclass(frozen=True)
class Step:
    table: str
    action: str          # "retain" | "compact" | "expire" | "orphans"
    sql: str
    attempts: int = 1    # >1: try again after RETRY_PAUSE_SECONDS (commit race with a live run)


@dataclass(frozen=True)
class StepResult:
    table: str
    action: str
    ok: bool
    detail: str


def utc_literal(moment: datetime) -> str:
    """A Spark timestamp literal with an explicit UTC offset, so the meaning does not depend on
    the session time zone of whichever container runs the job."""
    if moment.tzinfo is None:
        raise ValueError("utc_literal needs a timezone-aware datetime")
    return f"TIMESTAMP '{moment.astimezone(UTC):%Y-%m-%d %H:%M:%S}+00:00'"


def retention_cutoff(now: datetime, settings: Settings) -> Optional[datetime]:
    """Start (00:00 UTC) of the oldest day that is kept, or None when retention is off."""
    if settings.retention_days <= 0:
        return None
    start_of_today = now.astimezone(UTC).replace(hour=0, minute=0, second=0, microsecond=0)
    return start_of_today - timedelta(days=settings.retention_days)


def build_plan(now: datetime, settings: Settings) -> List[Step]:
    start_of_today = now.astimezone(UTC).replace(hour=0, minute=0, second=0, microsecond=0)
    cutoff = retention_cutoff(now, settings)
    steps: List[Step] = []
    for table in TABLES:
        column = COMPACT_COLUMN.get(table)
        if cutoff and column:
            # Old, closed days only, so it never touches the partition the live appends write to.
            steps.append(Step(table, "retain",
                              f"DELETE FROM {CATALOG}.{table} WHERE {column} < {utc_literal(cutoff)}"))
        if cutoff and table == MENTION_COUNTS:
            steps.append(Step(table, "retain", (
                f"DELETE FROM {CATALOG}.{table} t WHERE NOT EXISTS ("
                f"SELECT 1 FROM {CATALOG}.silver.mentions_enriched s "
                f"WHERE s.GLOBALEVENTID = t.GLOBALEVENTID)"), attempts=2))
        if settings.compact and column:
            steps.append(Step(table, "compact", (
                f"CALL {CATALOG}.system.rewrite_data_files(table => '{table}', "
                f"where => \"{column} < {utc_literal(start_of_today)}\", "
                f"options => map('min-input-files', '{settings.min_input_files}', "
                f"'target-file-size-bytes', '{settings.target_file_bytes}', "
                f"'partial-progress.enabled', 'true'))")))
        steps.append(Step(table, "expire", (
            f"CALL {CATALOG}.system.expire_snapshots(table => '{table}', "
            f"older_than => {utc_literal(now - timedelta(days=settings.retain_days))}, "
            f"retain_last => {settings.retain_last})")))
        if settings.remove_orphans:
            steps.append(Step(table, "orphans", (
                f"CALL {CATALOG}.system.remove_orphan_files(table => '{table}', "
                f"older_than => {utc_literal(now - timedelta(days=settings.orphan_days))})")))
    return steps


def _detail(rows) -> str:
    """The procedure's result row(s) as 'name=value, ...'. remove_orphan_files returns one row per
    file, so a long result is summarised."""
    if not rows:
        return "done"
    if len(rows) > 1:
        return f"{len(rows)} rows"
    return ", ".join(f"{k}={v}" for k, v in rows[0].asDict().items())


def run_plan(spark, steps: Sequence[Step],
             on_result: Optional[Callable[[StepResult], None]] = None,
             sleep: Callable[[float], None] = time.sleep) -> List[StepResult]:
    """Run every step. A failing step is recorded and the rest still run: one table that cannot
    be compacted must not stop snapshot expiry on the others."""
    results = []
    for step in steps:
        for attempt in range(1, max(step.attempts, 1) + 1):
            try:
                result = StepResult(step.table, step.action, True, _detail(spark.sql(step.sql).collect()))
            except Exception as exc:  # noqa: BLE001 - reported, not swallowed
                first_line = (str(exc).strip().splitlines() or [type(exc).__name__])[0][:300]
                result = StepResult(step.table, step.action, False, f"{type(exc).__name__}: {first_line}")
            if result.ok or attempt >= step.attempts:
                break
            sleep(RETRY_PAUSE_SECONDS)
        results.append(result)
        if on_result:
            on_result(result)
    return results


# --------------------------------------------------------------------------- landing bucket
def landing_keys_before(keys: Sequence[str], cutoff: datetime) -> List[str]:
    """The keys that are raw GDELT files from before the cut-off. Anything that does not look
    exactly like <stream>/<14 digits>.csv is left alone."""
    limit = f"{cutoff.astimezone(UTC):%Y%m%d%H%M%S}"
    old = []
    for key in keys:
        match = LANDING_KEY.match(key)
        if match and match.group(2) < limit:
            old.append(key)
    return old


def prune_landing(client, cutoff: datetime, bucket: str = LANDING_BUCKET) -> StepResult:
    """Delete landing CSVs older than the cut-off (boto3-style client, injectable)."""
    try:
        keys: List[str] = []
        paginator = client.get_paginator("list_objects_v2")
        for stream in ("events", "mentions", "gkg"):
            for page in paginator.paginate(Bucket=bucket, Prefix=f"{stream}/"):
                keys += [obj["Key"] for obj in page.get("Contents", [])]
        old = landing_keys_before(keys, cutoff)
        for i in range(0, len(old), 1000):
            resp = client.delete_objects(
                Bucket=bucket, Delete={"Objects": [{"Key": k} for k in old[i:i + 1000]], "Quiet": True})
            if resp.get("Errors"):
                raise RuntimeError(f"{len(resp['Errors'])} object(s) could not be deleted, "
                                   f"first: {resp['Errors'][0].get('Key')}: {resp['Errors'][0].get('Message')}")
        return StepResult(f"s3://{bucket}", "retain", True,
                          f"deleted {len(old)} of {len(keys)} files older than {cutoff:%Y-%m-%d %H:%M} UTC")
    except Exception as exc:  # noqa: BLE001 - reported, not swallowed
        first_line = (str(exc).strip().splitlines() or [type(exc).__name__])[0][:300]
        return StepResult(f"s3://{bucket}", "retain", False, f"{type(exc).__name__}: {first_line}")


# --------------------------------------------------------------------------- health
@dataclass(frozen=True)
class TableHealth:
    files: int
    bytes: int
    snapshots: int
    oldest_snapshot: Optional[datetime]

    @property
    def avg_file_mb(self) -> float:
        return (self.bytes / self.files / 1e6) if self.files else 0.0


def collect_health(spark, tables: Sequence[str] = TABLES) -> Dict[str, Optional[TableHealth]]:
    """File and snapshot statistics from Iceberg's metadata tables (cheap: no data is read).
    None for a table that cannot be read."""
    health: Dict[str, Optional[TableHealth]] = {}
    for table in tables:
        try:
            files = spark.sql(
                f"SELECT COUNT(*) AS n, COALESCE(SUM(file_size_in_bytes), 0) AS b "
                f"FROM {CATALOG}.{table}.files").first()
            snaps = spark.sql(
                f"SELECT COUNT(*) AS n, MIN(committed_at) AS oldest "
                f"FROM {CATALOG}.{table}.snapshots").first()
            oldest = snaps["oldest"]
            if oldest is not None and oldest.tzinfo is None:
                oldest = oldest.replace(tzinfo=UTC)
            health[table] = TableHealth(int(files["n"]), int(files["b"]), int(snaps["n"]), oldest)
        except Exception:  # noqa: BLE001
            health[table] = None
    return health


def evaluate_health(health: Mapping[str, Optional[TableHealth]], now: datetime,
                    settings: Settings) -> List[str]:
    """Problems that mean maintenance is not doing its job."""
    limit = timedelta(days=settings.retain_days + EXPIRY_GRACE_DAYS)
    problems = []
    for table, h in health.items():
        if h is None:
            problems.append(f"{table}: could not read file/snapshot metadata")
        elif (h.oldest_snapshot is not None and h.snapshots > settings.retain_last
              and now - h.oldest_snapshot > limit):
            age = (now - h.oldest_snapshot).days
            problems.append(f"{table}: oldest snapshot is {age} days old "
                            f"({h.snapshots} snapshots, retention {settings.retain_days} days): expiry is not working")
    return problems


@dataclass
class Report:
    results: List[StepResult]
    before: Dict[str, Optional[TableHealth]]
    after: Dict[str, Optional[TableHealth]]
    problems: List[str]

    @property
    def failed(self) -> List[StepResult]:
        return [r for r in self.results if not r.ok]


def format_result(r: StepResult) -> str:
    return f"{'OK  ' if r.ok else 'FAIL'}  {r.table:40s} {r.action:8s} {r.detail}"


def format_health_line(table: str, h: Optional[TableHealth]) -> str:
    if h is None:
        return f"{table:40s} unreadable"
    return (f"{table:40s} files={h.files:6d} avg_file_mb={h.avg_file_mb:7.2f} "
            f"size_mb={h.bytes / 1e6:9.1f} snapshots={h.snapshots:5d}")


def maintain(spark, now: datetime, settings: Settings,
             on_result: Optional[Callable[[StepResult], None]] = None) -> Report:
    before = collect_health(spark)
    results = run_plan(spark, build_plan(now, settings), on_result)
    after = collect_health(spark)
    return Report(results, before, after, evaluate_health(after, now, settings))


def failure_message(report: Report) -> Optional[str]:
    lines = [f"{r.table} {r.action}: {r.detail}" for r in report.failed] + report.problems
    if not lines:
        return None
    return f"Lakehouse maintenance found {len(lines)} problem(s):\n" + "\n".join(f"  {x}" for x in lines)


def _log_result(context: OpExecutionContext, result: StepResult) -> None:
    (context.log.info if result.ok else context.log.error)(format_result(result))


@op(description="Keep the last N days, compact closed Bronze days, expire old snapshots, check the result.")
def maintain_lakehouse(context: OpExecutionContext, spark: IcebergSparkResource) -> None:
    settings = Settings.from_env()
    now = datetime.now(UTC)
    session = spark.get_spark()
    try:
        report = maintain(session, now, settings, on_result=lambda r: _log_result(context, r))
    finally:
        session.stop()

    cutoff = retention_cutoff(now, settings)
    if cutoff:
        from .gdelt_fetch import s3_client      # lazy: boto3 and the MinIO credentials are only needed here
        landing = prune_landing(s3_client(), cutoff)
        _log_result(context, landing)
        report.results.append(landing)

    context.log.info("Table health after maintenance:")
    for table, h in report.after.items():
        context.log.info(format_health_line(table, h))

    message = failure_message(report)
    if message:
        raise Failure(description=message, metadata={
            "problems": MetadataValue.md("\n".join(f"- {line}" for line in message.splitlines()[1:]))})
    context.log.info(f"Maintenance finished: {len(report.results)} steps OK.")


@job(name="gdelt_maintenance_daily")
def maintenance_job():
    maintain_lakehouse()


# 03:41 UTC (09:11 IST), off the quarter hour and after the 02:11 verification job.
# It starts STOPPED on purpose: it deletes files, and its SQL has not run against your Iceberg
# yet. Launch it by hand once (see TESTING.md), then switch the schedule on in the UI.
maintenance_schedule = ScheduleDefinition(
    job=maintenance_job, cron_schedule="41 3 * * *", default_status=DefaultScheduleStatus.STOPPED)


if __name__ == "__main__":
    # `make maintenance-plan`: print what would run, touching nothing.
    for step in build_plan(datetime.now(UTC), Settings.from_env()):
        print(f"[{step.table} / {step.action}]\n  {step.sql}\n")
