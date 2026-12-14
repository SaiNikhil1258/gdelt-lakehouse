"""Print what the alert sensor would see right now, and send nothing.

    docker compose exec -T dagster-user-code python -m gdelt_pipeline.health_cli     (make health)

Uses the same checks as gdelt_health_sensor, against the real catalog and MinIO, so it answers
"can the sensor reach everything, and what would it alert on?" without waiting for a tick.
"""
import os
import sys
from datetime import datetime, timezone
from typing import Optional

from . import monitoring as mon

UTC = timezone.utc


def format_report(report: mon.HealthReport, now: datetime, settings: mon.Settings,
                  runs_available: bool = True) -> str:
    lines = [f"GDELT health check, {now:%Y-%m-%d %H:%M} UTC  (nothing is sent)", ""]

    lines.append("Table freshness (last write):")
    if not report.last_updated:
        lines.append("  UNAVAILABLE: could not read the Iceberg catalog")
    for table in sorted(report.last_updated):
        written, limit = report.last_updated[table], settings.stale_minutes.get(table)
        if written is None:
            lines.append(f"  {table:40s} NO SNAPSHOT")
            continue
        age = int((now - written).total_seconds() // 60)
        flag = "OK   " if limit is None or age <= limit else "STALE"
        lines.append(f"  {table:40s} {flag} {age:5d} min ago (limit {limit} min)")

    lines += ["", f"Missing landing files, last {settings.gap_lookback_hours} h "
                  f"({report.expected_count} slots expected per stream):"]
    if not report.missing_by_stream:
        lines.append("  UNAVAILABLE: could not list the landing bucket")
    for stream in mon.STREAMS:
        if stream not in report.missing_by_stream:
            continue
        missing = report.missing_by_stream[stream]
        sample = f"  e.g. {', '.join(missing[:3])}" if missing else ""
        lines.append(f"  {stream:10s} {len(missing):4d} missing{sample}")

    lines += ["", "Latest finished run per monitored job:"]
    if not runs_available:
        lines.append("  UNAVAILABLE: could not read the Dagster instance")
    elif not report.runs:
        lines.append("  none yet")
    for job in sorted(report.runs):
        run = report.runs[job]
        ended = f"{run.ended_at:%Y-%m-%d %H:%M}" if run.ended_at else "?"
        lines.append(f"  {job:28s} {run.status:8s} ended {ended} UTC")

    lines += ["", "Alerts that would fire right now:"]
    if report.alerts:
        for a in report.alerts:
            lines.append(f"  [{a.severity}] {a.subject}")
    else:
        lines.append("  none")
    return "\n".join(lines)


def main(env: Optional[dict] = None) -> int:
    from .alert_sensor import _latest_finished_runs
    from .gdelt_fetch import s3_client

    env = os.environ if env is None else env
    settings = mon.Settings.from_env(env)
    now = datetime.now(UTC)
    s3 = s3_client()

    runs, runs_available = {}, True
    try:
        from dagster import DagsterInstance
        runs = _latest_finished_runs(DagsterInstance.get())
    except Exception as exc:  # noqa: BLE001
        runs_available = False
        print(f"(could not read Dagster runs: {type(exc).__name__}: {exc})", file=sys.stderr)

    catalog_uri = env["CATALOG_URI"]
    report = mon.run_health_checks(
        now, settings,
        fetch_updated=lambda table: mon.fetch_table_last_updated(catalog_uri, table),
        list_slots=lambda stream, days: mon.list_landing_slots(s3, settings.landing_bucket, stream, days),
        runs=runs,
    )
    print(format_report(report, now, settings, runs_available))
    notifier = mon.NotifierConfig.from_env(env)
    channels = [n for n, on in (("email", notifier.email_enabled), ("slack", notifier.slack_enabled)) if on]
    print(f"\nAlert channels configured: {', '.join(channels) or 'NONE (set SMTP_* / ALERT_EMAIL_TO)'}")
    return 1 if any(a.severity == mon.HIGH for a in report.alerts) else 0


if __name__ == "__main__":
    sys.exit(main())
