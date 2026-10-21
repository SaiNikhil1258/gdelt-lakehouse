"""Health checks and alerting for the GDELT lakehouse.

Everything here is plain Python (no Spark, no Dagster objects), so it can be unit-tested
without a cluster. The Dagster glue lives in alert_sensor.py.

What it checks, every few minutes, using only HTTP calls and a bucket listing:
  * freshness   last Iceberg snapshot per table, read from the REST catalog (no Spark job)
  * slot gaps   15-minute landing files missing from MinIO over a look-back window
  * run status  whether the latest run of each Dagster job failed

How alerts are sent:
  * email through SMTP (standard library) and/or a Slack incoming webhook; a channel with no
    configuration is skipped, so email-only works out of the box
  * each alert has a key; the same key is re-sent at most once per cooldown, and a
    "RESOLVED" message is sent when the condition clears
"""
from __future__ import annotations

import json
import os
import smtplib
import ssl
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from email.message import EmailMessage
from typing import Callable, Dict, Iterable, List, Mapping, Optional, Sequence, Set, Tuple

import requests

UTC = timezone.utc
HIGH = "high"
MEDIUM = "medium"
SLOT_MINUTES = 15
TS_FORMAT = "%Y%m%d%H%M%S"
STREAMS = ("events", "mentions", "gkg")

# Minutes after which a table with no new snapshot is considered stale. The main cycle runs
# every 15 minutes; GKG arrives later than the others, and silver_mentions_enriched waits for it.
DEFAULT_STALE_MINUTES: Dict[str, int] = {
    "bronze.events": 35,
    "bronze.mentions": 35,
    "bronze.gkg": 60,
    "silver.events_india": 45,
    "silver.mentions_enriched": 60,
    "gold.india_bilateral_sentiment_daily": 45,
    "gold.india_state_conflict_daily": 45,
    "gold.india_event_mention_counts": 60,
}
LAYER_SEVERITY = {"bronze": HIGH, "silver": MEDIUM, "gold": MEDIUM}


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
def _csv(value: Optional[str]) -> List[str]:
    return [part.strip() for part in (value or "").split(",") if part.strip()]


def _int_env(env: Mapping[str, str], name: str, default: int) -> int:
    try:
        return int(env.get(name, "") or default)
    except ValueError:
        return default


@dataclass(frozen=True)
class Settings:
    stale_minutes: Mapping[str, int] = field(default_factory=lambda: dict(DEFAULT_STALE_MINUTES))
    gap_lookback_hours: int = 48
    gap_grace_minutes: int = 60          # a slot younger than this may legitimately not be there yet
    ignore_slots: frozenset = frozenset()  # slots GDELT never published
    run_failure_max_age_hours: int = 24
    cooldown_hours: Mapping[str, float] = field(default_factory=lambda: {HIGH: 6.0, MEDIUM: 24.0})
    digest_hour_utc: int = 3             # 03:00 UTC = 08:30 IST. 24 disables the digest.
    dagster_base_url: str = "http://localhost:3000"
    landing_bucket: str = "gdelt-landing"

    @classmethod
    def from_env(cls, env: Optional[Mapping[str, str]] = None) -> "Settings":
        env = os.environ if env is None else env
        return cls(
            gap_lookback_hours=_int_env(env, "ALERT_GAP_LOOKBACK_HOURS", 48),
            gap_grace_minutes=_int_env(env, "ALERT_GAP_GRACE_MINUTES", 60),
            ignore_slots=frozenset(_csv(env.get("ALERT_IGNORE_SLOTS"))),
            digest_hour_utc=_int_env(env, "DIGEST_HOUR_UTC", 3),
            dagster_base_url=(env.get("DAGSTER_BASE_URL") or "http://localhost:3000").rstrip("/"),
            landing_bucket=env.get("GDELT_S3_BUCKET") or "gdelt-landing",
        )


@dataclass(frozen=True)
class NotifierConfig:
    smtp_host: str = ""
    smtp_port: int = 465
    smtp_user: str = ""
    smtp_password: str = ""
    email_to: Tuple[str, ...] = ()
    email_from: str = ""
    slack_webhook: str = ""

    @classmethod
    def from_env(cls, env: Optional[Mapping[str, str]] = None) -> "NotifierConfig":
        env = os.environ if env is None else env
        return cls(
            smtp_host=env.get("SMTP_HOST", ""),
            smtp_port=_int_env(env, "SMTP_PORT", 465),
            smtp_user=env.get("SMTP_USER", ""),
            smtp_password=env.get("SMTP_PASSWORD", ""),
            email_to=tuple(_csv(env.get("ALERT_EMAIL_TO"))),
            email_from=env.get("ALERT_EMAIL_FROM", ""),
            slack_webhook=env.get("SLACK_WEBHOOK_URL", ""),
        )

    @property
    def email_enabled(self) -> bool:
        return bool(self.smtp_host and self.smtp_user and self.smtp_password and self.email_to)

    @property
    def slack_enabled(self) -> bool:
        return bool(self.slack_webhook)


# ---------------------------------------------------------------------------
# Sending
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class Alert:
    key: str          # stable identity, used for the cooldown and for "resolved"
    severity: str     # HIGH | MEDIUM
    subject: str
    body: str


def send_email(config: NotifierConfig, subject: str, body: str, *,
               smtp_ssl=smtplib.SMTP_SSL, smtp=smtplib.SMTP) -> None:
    message = EmailMessage()
    message["Subject"] = subject
    message["From"] = config.email_from or config.smtp_user
    message["To"] = ", ".join(config.email_to)
    message.set_content(body)

    context = ssl.create_default_context()
    if config.smtp_port == 465:
        with smtp_ssl(config.smtp_host, config.smtp_port, timeout=20, context=context) as server:
            server.login(config.smtp_user, config.smtp_password)
            server.send_message(message)
    else:  # 587 and friends: upgrade the connection with STARTTLS before logging in
        with smtp(config.smtp_host, config.smtp_port, timeout=20) as server:
            server.starttls(context=context)
            server.login(config.smtp_user, config.smtp_password)
            server.send_message(message)


def send_slack(config: NotifierConfig, text: str, *, post=requests.post) -> None:
    response = post(config.slack_webhook, json={"text": text}, timeout=10)
    response.raise_for_status()


def notify(subject: str, body: str, config: NotifierConfig, *, severity: Optional[str] = None,
           email_sender=send_email, slack_sender=send_slack) -> List[Tuple[str, Optional[str]]]:
    """Send to every configured channel. Never raises: returns [(channel, error_or_None)].
    An empty list means no channel is configured."""
    tag = f"[GDELT][{severity.upper()}]" if severity else "[GDELT]"
    full_subject = f"{tag} {subject}"
    results: List[Tuple[str, Optional[str]]] = []
    if config.email_enabled:
        try:
            email_sender(config, full_subject, body)
            results.append(("email", None))
        except Exception as exc:  # noqa: BLE001 - alerting must not crash the sensor
            results.append(("email", f"{type(exc).__name__}: {exc}"))
    if config.slack_enabled:
        try:
            slack_sender(config, f"*{full_subject}*\n{body}")
            results.append(("slack", None))
        except Exception as exc:  # noqa: BLE001
            results.append(("slack", f"{type(exc).__name__}: {exc}"))
    return results


def ping_heartbeat(url: str, ok: bool, *, get=requests.get) -> bool:
    """Dead-man's switch (healthchecks.io style): GET url when healthy, url + /fail when not.
    The service emails you when the pings stop, which covers a dead Dagster daemon or host."""
    if not url:
        return False
    target = url if ok else url.rstrip("/") + "/fail"
    try:
        get(target, timeout=10)
        return True
    except Exception:  # noqa: BLE001
        return False


# ---------------------------------------------------------------------------
# Alert state: cooldown and "resolved"
# ---------------------------------------------------------------------------
def load_state(raw: Optional[str]) -> Dict:
    default = {"alerts": {}, "last_digest": None}
    if not raw:
        return default
    try:
        state = json.loads(raw)
    except (json.JSONDecodeError, TypeError):
        return default
    if not isinstance(state, dict):
        return default
    return {"alerts": state.get("alerts") or {}, "last_digest": state.get("last_digest")}


def dump_state(state: Mapping) -> str:
    return json.dumps(state, sort_keys=True)


def _parse_iso(value: Optional[str]) -> Optional[datetime]:
    if not value:
        return None
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        return None


@dataclass
class NotificationPlan:
    to_send: List[Alert]
    resolved: List[Tuple[str, str]]     # (key, subject it was raised with)
    state: Dict[str, dict]              # assumes every send succeeds; see finalize_state


def plan_notifications(active: Iterable[Alert], state: Mapping[str, dict], now: datetime,
                       cooldown_hours: Mapping[str, float]) -> NotificationPlan:
    active_by_key = {alert.key: alert for alert in active}
    to_send: List[Alert] = []
    new_state: Dict[str, dict] = {}
    for key, alert in active_by_key.items():
        previous = state.get(key)
        last_sent = _parse_iso(previous.get("last_sent")) if previous else None
        cooldown = timedelta(hours=cooldown_hours.get(alert.severity, 24.0))
        if last_sent is None or now - last_sent >= cooldown:
            to_send.append(alert)
            new_state[key] = {"last_sent": now.isoformat(), "subject": alert.subject}
        else:
            new_state[key] = dict(previous)
    resolved = [(key, entry.get("subject", key)) for key, entry in state.items()
                if key not in active_by_key]
    return NotificationPlan(to_send=to_send, resolved=resolved, state=new_state)


def finalize_state(plan: NotificationPlan, old_state: Mapping[str, dict],
                   failed_keys: Iterable[str]) -> Dict[str, dict]:
    """An alert that could not be delivered on any channel must be retried next tick, so it
    goes back to its previous state (or is forgotten if it was new)."""
    state = dict(plan.state)
    for key in failed_keys:
        if key in old_state:
            state[key] = dict(old_state[key])
        else:
            state.pop(key, None)
    return state


# ---------------------------------------------------------------------------
# Freshness
# ---------------------------------------------------------------------------
def _fmt_age(age: timedelta) -> str:
    minutes = int(age.total_seconds() // 60)
    hours, rest = divmod(minutes, 60)
    return f"{hours}h {rest}m" if hours else f"{rest}m"


def evaluate_freshness(last_updated: Mapping[str, Optional[datetime]], now: datetime,
                       stale_minutes: Mapping[str, int]) -> List[Alert]:
    """One alert per layer (bronze/silver/gold), so a full outage sends 3 messages, not 8."""
    problems: Dict[str, List[str]] = {}
    for table, limit in stale_minutes.items():
        if table not in last_updated:
            continue
        written = last_updated[table]
        if written is None:
            line = f"{table}: no snapshot found (table missing or empty)"
        else:
            age = now - written
            if age <= timedelta(minutes=limit):
                continue
            line = (f"{table}: last write {_fmt_age(age)} ago "
                    f"(limit {limit} min, at {written:%Y-%m-%d %H:%M} UTC)")
        problems.setdefault(table.split(".", 1)[0], []).append(line)

    alerts = []
    for layer in sorted(problems):
        body = "\n".join(problems[layer]) + (
            "\n\nCheck the Dagster UI (runs and sensors) and `docker compose ps`."
        )
        alerts.append(Alert(key=f"stale:{layer}", severity=LAYER_SEVERITY.get(layer, MEDIUM),
                            subject=f"{layer.capitalize()} data is stale", body=body))
    return alerts


# ---------------------------------------------------------------------------
# Slot gaps in the landing bucket
# ---------------------------------------------------------------------------
def _floor_slot(moment: datetime) -> datetime:
    return moment.replace(minute=moment.minute - moment.minute % SLOT_MINUTES, second=0, microsecond=0)


def expected_slots(now: datetime, lookback_hours: int, grace_minutes: int) -> List[str]:
    """Every 15-minute GDELT timestamp (UTC) from lookback_hours ago up to grace_minutes ago."""
    end = _floor_slot(now - timedelta(minutes=grace_minutes))
    current = _floor_slot(now - timedelta(hours=lookback_hours))
    slots = []
    while current <= end:
        slots.append(current.strftime(TS_FORMAT))
        current += timedelta(minutes=SLOT_MINUTES)
    return slots


def find_missing_slots(present: Set[str], expected: Sequence[str],
                       ignore: Iterable[str] = ()) -> List[str]:
    skip = set(ignore)
    return [slot for slot in expected if slot not in present and slot not in skip]


def missing_by_stream(present_by_stream: Mapping[str, Set[str]], expected: Sequence[str],
                      ignore: Iterable[str] = ()) -> Dict[str, List[str]]:
    return {stream: find_missing_slots(present, expected, ignore)
            for stream, present in present_by_stream.items()}


def evaluate_slot_gaps(missing: Mapping[str, List[str]], expected_count: int,
                       lookback_hours: int) -> List[Alert]:
    alerts = []
    for stream in STREAMS:
        slots = missing.get(stream) or []
        if not slots:
            continue
        shown = ", ".join(slots[:20]) + (f", ... and {len(slots) - 20} more" if len(slots) > 20 else "")
        body = (
            f"{len(slots)} of {expected_count} expected 15-minute files are missing from the "
            f"landing bucket for '{stream}' (last {lookback_hours} h).\n"
            f"Missing slots: {shown}\n\n"
            "Fill them (safe to re-run, finished work is skipped):\n"
            f"  python scripts/backfill.py --start-date {slots[0][:8]} --end-date {slots[-1][:8]} "
            f"--streams {stream}\n\n"
            "If GDELT never published a slot, add its timestamp to ALERT_IGNORE_SLOTS."
        )
        alerts.append(Alert(key=f"slot_gap:{stream}", severity=HIGH,
                            subject=f"{len(slots)} missing {stream} slot(s)", body=body))
    return alerts


# ---------------------------------------------------------------------------
# Dagster run status
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class RunInfo:
    job_name: str
    run_id: str
    status: str                       # "SUCCESS" | "FAILURE"
    ended_at: Optional[datetime]


def evaluate_runs(latest_by_job: Mapping[str, RunInfo], now: datetime, max_age_hours: int,
                  base_url: str) -> List[Alert]:
    """Alert while the most recent finished run of a job is a failure; it resolves by itself
    as soon as a later run succeeds. Old failures are ignored so a retired job cannot alert forever."""
    alerts = []
    for job in sorted(latest_by_job):
        run = latest_by_job[job]
        if run.status != "FAILURE":
            continue
        if run.ended_at is not None and now - run.ended_at > timedelta(hours=max_age_hours):
            continue
        when = f"{run.ended_at:%Y-%m-%d %H:%M} UTC" if run.ended_at else "unknown time"
        alerts.append(Alert(
            key=f"run_failed:{job}", severity=HIGH, subject=f"Run failed: {job}",
            body=(f"The latest run of '{job}' failed at {when}.\n"
                  f"Details: {base_url}/runs/{run.run_id}\n"
                  "This alert clears once a later run of the job succeeds."),
        ))
    return alerts


# ---------------------------------------------------------------------------
# I/O helpers (injected into run_health_checks so tests need no network)
# ---------------------------------------------------------------------------
def fetch_table_last_updated(catalog_uri: str, table: str, *, get=requests.get) -> Optional[datetime]:
    """Time of the newest snapshot, straight from the Iceberg REST catalog. None if the table
    does not exist or has no snapshot yet; raises if the catalog cannot be reached."""
    namespace, name = table.split(".", 1)
    response = get(f"{catalog_uri.rstrip('/')}/v1/namespaces/{namespace}/tables/{name}", timeout=10)
    if response.status_code == 404:
        return None
    response.raise_for_status()
    metadata = response.json().get("metadata") or {}
    stamps = [s["timestamp-ms"] for s in metadata.get("snapshots") or [] if "timestamp-ms" in s]
    if not stamps:
        return None
    return datetime.fromtimestamp(max(stamps) / 1000, tz=UTC)


def list_landing_slots(s3, bucket: str, stream: str, days: Iterable[str]) -> Set[str]:
    """Slot timestamps that have a file under <stream>/<YYYYMMDD>*.csv."""
    present: Set[str] = set()
    paginator = s3.get_paginator("list_objects_v2")
    for day in days:
        for page in paginator.paginate(Bucket=bucket, Prefix=f"{stream}/{day}"):
            for obj in page.get("Contents", []):
                name = obj["Key"].rsplit("/", 1)[-1]
                if name.endswith(".csv"):
                    present.add(name[:-4])
    return present


# ---------------------------------------------------------------------------
# Putting it together
# ---------------------------------------------------------------------------
@dataclass
class HealthReport:
    alerts: List[Alert]
    last_updated: Dict[str, Optional[datetime]]
    missing_by_stream: Dict[str, List[str]]
    runs: Dict[str, RunInfo]
    expected_count: int = 0


def run_health_checks(now: datetime, settings: Settings, *,
                      fetch_updated: Callable[[str], Optional[datetime]],
                      list_slots: Callable[[str, List[str]], Set[str]],
                      runs: Mapping[str, RunInfo]) -> HealthReport:
    alerts: List[Alert] = []

    last_updated: Dict[str, Optional[datetime]] = {}
    try:
        for table in settings.stale_minutes:
            last_updated[table] = fetch_updated(table)
    except Exception as exc:  # noqa: BLE001
        last_updated = {}
        alerts.append(Alert("catalog_unreachable", HIGH, "Iceberg catalog unreachable",
                            f"{type(exc).__name__}: {exc}\n"
                            "Freshness checks were skipped. Is iceberg-rest up?"))
    else:
        alerts += evaluate_freshness(last_updated, now, settings.stale_minutes)

    expected = expected_slots(now, settings.gap_lookback_hours, settings.gap_grace_minutes)
    days = sorted({slot[:8] for slot in expected})
    missing: Dict[str, List[str]] = {}
    try:
        present = {stream: list_slots(stream, days) for stream in STREAMS}
    except Exception as exc:  # noqa: BLE001
        alerts.append(Alert("minio_unreachable", HIGH, "Landing bucket unreachable",
                            f"{type(exc).__name__}: {exc}\nSlot-gap checks were skipped. Is minio up?"))
    else:
        missing = missing_by_stream(present, expected, settings.ignore_slots)
        alerts += evaluate_slot_gaps(missing, len(expected), settings.gap_lookback_hours)

    alerts += evaluate_runs(runs, now, settings.run_failure_max_age_hours, settings.dagster_base_url)
    return HealthReport(alerts=alerts, last_updated=last_updated, missing_by_stream=missing,
                        runs=dict(runs), expected_count=len(expected))


def build_digest(now: datetime, report: HealthReport, settings: Settings) -> Alert:
    lines = [f"GDELT lakehouse daily digest, {now:%Y-%m-%d %H:%M} UTC", ""]
    if report.alerts:
        lines.append("Active alerts:")
        lines += [f"  [{a.severity}] {a.subject}" for a in report.alerts]
    else:
        lines.append("Active alerts: none")

    lines += ["", "Table freshness (last write):"]
    if report.last_updated:
        for table in sorted(report.last_updated):
            written = report.last_updated[table]
            text = "never" if written is None else f"{_fmt_age(now - written)} ago"
            lines.append(f"  {table}: {text}")
    else:
        lines.append("  unavailable (catalog unreachable)")

    lines += ["", f"Missing landing slots (last {settings.gap_lookback_hours} h):"]
    if report.missing_by_stream:
        for stream in STREAMS:
            lines.append(f"  {stream}: {len(report.missing_by_stream.get(stream, []))}")
    else:
        lines.append("  unavailable (bucket unreachable)")

    lines += ["", "Latest Dagster runs:"]
    if report.runs:
        for job in sorted(report.runs):
            lines.append(f"  {job}: {report.runs[job].status}")
    else:
        lines.append("  none found")

    subject = ("Daily digest: all OK" if not report.alerts
               else f"Daily digest: {len(report.alerts)} active alert(s)")
    return Alert(key="digest", severity=MEDIUM, subject=subject, body="\n".join(lines))
