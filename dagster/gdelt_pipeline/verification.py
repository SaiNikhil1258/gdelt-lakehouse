"""The verify_all acceptance checks as a daily Dagster job (gdelt_verify_daily).

What you get after each run:
  * the run log has one PASS/FAIL line per check, and the Failure message (if any) lists
    exactly which checks failed and why
  * each asset gets an observation event with its checks' results, so the asset's page shows
    when it was last verified and what failed
  * if any check fails the run is marked failed AFTER everything is recorded; that is what
    sends the e-mail (gdelt_health_sensor alerts on failed runs of monitored jobs)

Why a job and not Dagster "asset checks": Dagster runs an asset's checks in every run that
selects the asset. These checks read whole tables, so they would run inside the 15-minute main
cycle and inside the automation-driven runs of silver_mentions_enriched and gold_mention_counts
(which would fail to build, because one Spark pass produces all the results). A separate job
avoids touching those runs. tests/test_dagster_defs.py guards that every job still builds.

The logic that does not need Spark (which days to check, grouping results, the re-check) is
in plain functions so tests can cover it.
"""
import os
import time
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from typing import Callable, Dict, List, Mapping, Optional, Sequence

from dagster import (
    DefaultScheduleStatus,
    AssetKey,
    AssetObservation,
    Failure,
    MetadataValue,
    OpExecutionContext,
    ScheduleDefinition,
    job,
    op,
)

from verify_all import RECONCILIATION, CheckResult, day_range, run_checks

from .resources import IcebergSparkResource

UTC = timezone.utc

DEFAULT_LOOKBACK_DAYS = 3
RECHECK_WAIT_SECONDS = 300


def verification_days(today: date, lookback_days: int) -> List[str]:
    """The last `lookback_days` COMPLETE UTC days, ending yesterday. Today is left out: its
    slots are still arriving, so it would always look short."""
    end = datetime.combine(today - timedelta(days=1), datetime.min.time())
    start = end - timedelta(days=max(lookback_days, 1) - 1)
    return day_range(start, end)


def _int_env(name: str, default: int, env: Optional[Mapping[str, str]] = None) -> int:
    env = os.environ if env is None else env
    try:
        return int(env.get(name, "") or default)
    except ValueError:
        return default


def verification_settings(env: Optional[Mapping[str, str]] = None) -> dict:
    """Tunables, all optional environment variables (set on dagster-user-code)."""
    return {
        "lookback_days": _int_env("VERIFY_LOOKBACK_DAYS", DEFAULT_LOOKBACK_DAYS, env),
        "max_missing_slots": _int_env("VERIFY_MAX_MISSING_SLOTS", 0, env),
        "max_malformed_gkg": _int_env("VERIFY_MAX_MALFORMED_GKG", 10, env),
    }


def run_with_recheck(run: Callable[[], List[CheckResult]], *,
                     wait_seconds: int = RECHECK_WAIT_SECONDS,
                     sleep: Callable[[float], None] = time.sleep) -> List[CheckResult]:
    """Run the checks; if any RECONCILIATION check fails, wait and run them once more and keep
    the second answer for those checks.

    Bronze -> Silver -> Gold tie-outs compare whole tables, so a check that lands in the middle
    of a 15-minute cycle (Bronze updated, Silver not yet) fails for a few minutes and then
    passes by itself. A real mismatch is still there after the wait."""
    first = run()
    if not any(r.section == RECONCILIATION and not r.ok for r in first):
        return first
    sleep(wait_seconds)
    second = {r.check_id: r for r in run()}
    return [second[r.check_id] if r.section == RECONCILIATION and r.check_id in second else r
            for r in first]


def evaluate(spark, now: datetime, settings: Mapping[str, int], *,
             tables: Optional[Mapping[str, str]] = None, landing_counter=None,
             sleep: Callable[[float], None] = time.sleep,
             wait_seconds: int = RECHECK_WAIT_SECONDS) -> List[CheckResult]:
    days = verification_days(now.date(), settings["lookback_days"])
    return run_with_recheck(
        lambda: run_checks(
            spark, days, tables=dict(tables) if tables else None, landing_counter=landing_counter,
            max_missing_slots=settings["max_missing_slots"],
            max_malformed_gkg=settings["max_malformed_gkg"], echo=False,
        ),
        wait_seconds=wait_seconds, sleep=sleep,
    )


def format_line(r: CheckResult) -> str:
    return f"{'PASS' if r.ok else 'FAIL'}  {r.name}" + (f"  -- {r.detail}" if r.detail else "")


def observations_by_asset(results: Sequence[CheckResult], checked_at: datetime) -> List[AssetObservation]:
    """One observation per asset: every check on it as metadata, plus a pass/fail count."""
    grouped: Dict[str, List[CheckResult]] = defaultdict(list)
    for r in results:
        grouped[r.asset].append(r)
    events = []
    for asset in sorted(grouped):
        checks = grouped[asset]
        metadata = {
            "verified_at": checked_at.strftime("%Y-%m-%d %H:%M UTC"),
            "checks_failed": sum(not r.ok for r in checks),
            "checks_passed": sum(r.ok for r in checks),
        }
        metadata.update({f"check: {r.check_id}": ("PASS" if r.ok else "FAIL")
                         + (f" - {r.detail}" if r.detail else "") for r in checks})
        events.append(AssetObservation(asset_key=AssetKey(asset), metadata=metadata))
    return events


def failure_message(results: Sequence[CheckResult]) -> Optional[str]:
    failed = [r for r in results if not r.ok]
    if not failed:
        return None
    lines = [f"{len(failed)} of {len(results)} lakehouse checks failed:"]
    lines += [f"  {r.name} ({r.detail})" if r.detail else f"  {r.name}" for r in failed]
    return "\n".join(lines)


# A generator with no outputs: events that are yielded are emitted at once, so the observations
# are recorded even though the op ends by raising Failure. (context.log_event only emits when the
# op returns normally, which would lose them in exactly the failing case.)
@op(out={}, description="Run the lakehouse acceptance checks over the last complete days.")
def verify_lakehouse(context: OpExecutionContext, spark: IcebergSparkResource):
    now = datetime.now(UTC)
    session = spark.get_spark()
    try:
        results = evaluate(session, now, verification_settings())
    finally:
        session.stop()

    for r in results:
        (context.log.info if r.ok else context.log.error)(format_line(r))
    yield from observations_by_asset(results, now)

    message = failure_message(results)
    if message:
        raise Failure(
            description=message,
            metadata={"failed_checks": MetadataValue.md(
                "\n".join(f"- `{r.check_id}`: {r.detail}" for r in results if not r.ok))},
        )
    context.log.info(f"All {len(results)} lakehouse checks passed.")


@job(name="gdelt_verify_daily")
def verify_job():
    verify_lakehouse()


# 02:11 UTC (07:41 IST): after yesterday is complete, and 11 minutes past the quarter hour so
# it normally does not overlap the main cycle that starts at :00, :15, :30, :45.
# Starts ON: the checks only read data. (Dagster schedules are OFF unless default_status says
# otherwise, so without this the daily run never happened until someone switched it on by hand.)
verify_schedule = ScheduleDefinition(
    job=verify_job, cron_schedule="11 2 * * *", default_status=DefaultScheduleStatus.RUNNING)
