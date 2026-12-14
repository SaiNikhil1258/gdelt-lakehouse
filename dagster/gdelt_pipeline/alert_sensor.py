"""Dagster glue for the health checks in monitoring.py.

One sensor, evaluated every 5 minutes, does all of it: freshness, slot gaps, failed runs,
alert e-mails (with cooldown and "resolved" messages), the daily digest and the heartbeat ping.
A single sensor means a single cursor, so alert state cannot get out of sync between checks.

run_tick() holds the logic and takes everything it touches as arguments, so the tests can
drive it with fakes. gdelt_health_sensor is only the wiring.
"""
from __future__ import annotations

import os
from datetime import datetime, timezone
from typing import Callable, Dict, Mapping, Optional, Sequence, Tuple

from dagster import (
    DagsterRunStatus,
    DefaultSensorStatus,
    RunsFilter,
    SensorEvaluationContext,
    SkipReason,
    sensor,
)

from . import health_extras as extras
from . import monitoring as mon

UTC = timezone.utc

# Jobs whose latest finished run is watched. __ASSET_JOB is the implicit job Dagster uses
# for assets launched by an automation condition (silver_mentions_enriched, gold_mention_counts).
MONITORED_JOBS = ("gdelt_main_cycle", "gdelt_gkg_ingest", "gdelt_verify_daily",
                  "gdelt_maintenance_daily", "__ASSET_JOB")


def run_tick(
    cursor: Optional[str],
    now: datetime,
    settings: mon.Settings,
    notifier: mon.NotifierConfig,
    *,
    fetch_updated: Callable[[str], Optional[datetime]],
    list_slots: Callable[[str, list], set],
    runs: Mapping[str, mon.RunInfo],
    heartbeat_url: str = "",
    notify_fn=mon.notify,
    ping_fn=mon.ping_heartbeat,
    extra_alerts: Sequence[mon.Alert] = (),
) -> Tuple[str, str]:
    """One evaluation. Returns (new_cursor, one-line summary for the sensor log)."""
    state = mon.load_state(cursor)
    old_alerts = state["alerts"]

    report = mon.run_health_checks(now, settings, fetch_updated=fetch_updated,
                                   list_slots=list_slots, runs=runs)
    all_alerts = list(report.alerts) + list(extra_alerts)
    plan = mon.plan_notifications(all_alerts, old_alerts, now, settings.cooldown_hours)

    delivery_failures = []
    for alert in plan.to_send:
        results = notify_fn(alert.subject, alert.body, notifier, severity=alert.severity)
        if results and all(error for _, error in results):
            delivery_failures.append(alert.key)        # every channel failed: retry next tick

    for _key, subject in plan.resolved:
        notify_fn(f"RESOLVED: {subject}", "The condition that raised this alert has cleared.",
                  notifier)

    last_digest = state["last_digest"]
    today = now.date().isoformat()
    if settings.digest_hour_utc == now.hour and last_digest != today:
        digest = mon.build_digest(now, report, settings)
        results = notify_fn(digest.subject, digest.body, notifier)
        if not results or any(error is None for _, error in results):
            last_digest = today                        # sent somewhere (or nowhere to send)

    new_alerts = mon.finalize_state(plan, old_alerts, delivery_failures)
    has_high = any(a.severity == mon.HIGH for a in all_alerts)
    if heartbeat_url:
        ping_fn(heartbeat_url, not has_high)

    channels = [name for name, on in (("email", notifier.email_enabled),
                                      ("slack", notifier.slack_enabled)) if on]
    summary = (f"{len(all_alerts)} active alert(s), {len(plan.to_send)} sent, "
               f"{len(plan.resolved)} resolved, channels: {', '.join(channels) or 'NONE CONFIGURED'}")
    return mon.dump_state({"alerts": new_alerts, "last_digest": last_digest}), summary


def _latest_finished_runs(instance, jobs=MONITORED_JOBS) -> Dict[str, mon.RunInfo]:
    latest: Dict[str, mon.RunInfo] = {}
    finished = [DagsterRunStatus.SUCCESS, DagsterRunStatus.FAILURE]
    for job in jobs:
        found = instance.get_run_records(
            filters=RunsFilter(job_name=job, statuses=finished), limit=1)
        if not found:
            continue
        record = found[0]
        # RunRecord.end_time is epoch seconds (None while unfinished). It is NOT end_timestamp.
        ended = (datetime.fromtimestamp(record.end_time, tz=UTC)
                 if record.end_time else None)
        latest[job] = mon.RunInfo(job_name=job, run_id=record.dagster_run.run_id,
                                  status=record.dagster_run.status.value, ended_at=ended)
    return latest


@sensor(
    minimum_interval_seconds=300,
    default_status=DefaultSensorStatus.RUNNING,
    description="Freshness, slot-gap and failed-run checks; sends e-mail/Slack alerts.",
)
def gdelt_health_sensor(context: SensorEvaluationContext):
    # imported here so importing the module (and the unit tests) does not need boto3 config
    from .gdelt_fetch import s3_client

    settings = mon.Settings.from_env()
    notifier = mon.NotifierConfig.from_env()
    catalog_uri = os.environ["CATALOG_URI"]
    s3 = s3_client()
    now = datetime.now(UTC)

    # Volume / Spark / Iceberg-health checks. They must never break the core checks above.
    try:
        extra = extras.run_extra_checks(
            now, catalog_uri, os.environ.get("SPARK_MASTER_UI", "http://spark-master:8080"))
    except Exception as exc:  # noqa: BLE001
        context.log.warning(f"extra health checks failed: {type(exc).__name__}: {exc}")
        extra = []

    cursor, summary = run_tick(
        context.cursor,
        now,
        settings,
        notifier,
        fetch_updated=lambda table: mon.fetch_table_last_updated(catalog_uri, table),
        list_slots=lambda stream, days: mon.list_landing_slots(
            s3, settings.landing_bucket, stream, days),
        runs=_latest_finished_runs(context.instance),
        heartbeat_url=os.environ.get("HEARTBEAT_URL", ""),
        extra_alerts=extra,
    )
    context.update_cursor(cursor)
    context.log.info(summary)
    return SkipReason(summary)

