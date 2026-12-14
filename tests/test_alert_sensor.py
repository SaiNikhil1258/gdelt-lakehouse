"""Tests for run_tick() in dagster/gdelt_pipeline/alert_sensor.py: the whole alert cycle
(checks -> cooldown -> send -> resolved -> digest -> heartbeat) with every outside call faked."""
from datetime import datetime, timedelta, timezone

from gdelt_pipeline import monitoring as mon
from gdelt_pipeline.alert_sensor import run_tick

UTC = timezone.utc
NOW = datetime(2026, 10, 20, 12, 0, tzinfo=UTC)
SETTINGS = mon.Settings(stale_minutes={"bronze.events": 35}, gap_lookback_hours=2,
                        gap_grace_minutes=60, digest_hour_utc=24)   # 24 = digest off
EMAIL = mon.NotifierConfig(smtp_host="h", smtp_user="u", smtp_password="p", email_to=("me@x.com",))
ALL_SLOTS = set(mon.expected_slots(NOW, 2, 60))


class Outbox:
    """Stands in for notify(): records messages, can be told to fail."""

    def __init__(self, fail=False):
        self.sent, self.fail = [], fail

    def __call__(self, subject, body, config, severity=None):
        self.sent.append((severity, subject))
        return [("email", "smtp down")] if self.fail else [("email", None)]

    def subjects(self):
        return [s for _, s in self.sent]


def tick(cursor=None, now=NOW, outbox=None, updated_minutes_ago=5, settings=SETTINGS,
         notifier=EMAIL, heartbeat="", pings=None, runs=None):
    outbox = outbox if outbox is not None else Outbox()
    pings = pings if pings is not None else []
    cursor, summary = run_tick(
        cursor, now, settings, notifier,
        fetch_updated=lambda table: now - timedelta(minutes=updated_minutes_ago),
        list_slots=lambda stream, days: set(mon.expected_slots(now, 2, 60)),
        runs=runs or {},
        heartbeat_url=heartbeat,
        notify_fn=outbox,
        ping_fn=lambda url, ok: pings.append((url, ok)),
    )
    return cursor, summary, outbox, pings


def test_healthy_tick_sends_nothing():
    cursor, summary, outbox, _ = tick()
    assert outbox.sent == []
    assert "0 active alert(s)" in summary
    assert mon.load_state(cursor)["alerts"] == {}


def test_problem_is_mailed_once_then_stays_quiet_during_the_cooldown():
    cursor, _, outbox, _ = tick(updated_minutes_ago=90)
    assert outbox.subjects() == ["Bronze data is stale"]
    assert outbox.sent[0][0] == mon.HIGH

    # the same problem five minutes later: no second e-mail
    cursor, _, outbox2, _ = tick(cursor, now=NOW + timedelta(minutes=5), updated_minutes_ago=95)
    assert outbox2.sent == []


def test_problem_is_mailed_again_after_the_cooldown():
    cursor, *_ = tick(updated_minutes_ago=90)
    _, _, outbox, _ = tick(cursor, now=NOW + timedelta(hours=6), updated_minutes_ago=90)
    assert outbox.subjects() == ["Bronze data is stale"]


def test_recovery_sends_a_resolved_message_once():
    cursor, *_ = tick(updated_minutes_ago=90)
    cursor, _, outbox, _ = tick(cursor, now=NOW + timedelta(minutes=5), updated_minutes_ago=2)
    assert outbox.subjects() == ["RESOLVED: Bronze data is stale"]
    _, _, outbox2, _ = tick(cursor, now=NOW + timedelta(minutes=10), updated_minutes_ago=2)
    assert outbox2.sent == []


def test_alert_that_could_not_be_delivered_is_retried_on_the_next_tick():
    cursor, _, failing, _ = tick(outbox=Outbox(fail=True), updated_minutes_ago=90)
    assert failing.subjects() == ["Bronze data is stale"]
    assert mon.load_state(cursor)["alerts"] == {}              # not remembered as sent

    _, _, retry, _ = tick(cursor, now=NOW + timedelta(minutes=5), updated_minutes_ago=90)
    assert retry.subjects() == ["Bronze data is stale"]


def test_summary_warns_when_no_channel_is_configured():
    _, summary, outbox, _ = tick(notifier=mon.NotifierConfig(), updated_minutes_ago=90)
    assert "NONE CONFIGURED" in summary
    assert len(outbox.sent) == 1                               # notify() itself no-ops without channels


def test_digest_is_sent_once_per_day_at_the_configured_hour():
    digest_settings = mon.Settings(stale_minutes=SETTINGS.stale_minutes, gap_lookback_hours=2,
                                   gap_grace_minutes=60, digest_hour_utc=12)
    cursor, _, outbox, _ = tick(settings=digest_settings)
    assert outbox.subjects() == ["Daily digest: all OK"]

    _, _, again, _ = tick(cursor, now=NOW + timedelta(minutes=5), settings=digest_settings)
    assert again.sent == []                                    # same day

    _, _, next_day, _ = tick(cursor, now=NOW + timedelta(days=1), settings=digest_settings)
    assert next_day.subjects() == ["Daily digest: all OK"]


def test_digest_is_not_sent_at_other_hours():
    digest_settings = mon.Settings(stale_minutes=SETTINGS.stale_minutes, gap_lookback_hours=2,
                                   gap_grace_minutes=60, digest_hour_utc=3)
    _, _, outbox, _ = tick(settings=digest_settings)
    assert outbox.sent == []


def test_failed_digest_is_retried():
    digest_settings = mon.Settings(stale_minutes=SETTINGS.stale_minutes, gap_lookback_hours=2,
                                   gap_grace_minutes=60, digest_hour_utc=12)
    cursor, *_ = tick(settings=digest_settings, outbox=Outbox(fail=True))
    _, _, retry, _ = tick(cursor, now=NOW + timedelta(minutes=5), settings=digest_settings)
    assert retry.subjects() == ["Daily digest: all OK"]


def test_heartbeat_reports_ok_when_healthy_and_fail_on_a_high_alert():
    _, _, _, pings = tick(heartbeat="http://hc/x")
    assert pings == [("http://hc/x", True)]
    _, _, _, pings = tick(heartbeat="http://hc/x", updated_minutes_ago=90)
    assert pings == [("http://hc/x", False)]


def test_no_heartbeat_ping_without_a_url():
    _, _, _, pings = tick(heartbeat="")
    assert pings == []


def test_failed_run_is_alerted_through_the_same_path():
    failed = mon.RunInfo("gdelt_main_cycle", "abc", "FAILURE", NOW - timedelta(minutes=3))
    _, _, outbox, _ = tick(runs={"gdelt_main_cycle": failed})
    assert outbox.subjects() == ["Run failed: gdelt_main_cycle"]


def test_corrupt_cursor_is_treated_as_a_fresh_start():
    _, _, outbox, _ = tick("this is not json", updated_minutes_ago=90)
    assert outbox.subjects() == ["Bronze data is stale"]


# --------------------------------------------------------------------------- real Dagster runs
def test_latest_finished_runs_reads_real_run_records():
    """_latest_finished_runs touches Dagster's own RunRecord, which fakes cannot check: it once
    asked for a field that does not exist (end_timestamp) and crashed every sensor tick."""
    from dagster import DagsterInstance, job, op

    from gdelt_pipeline.alert_sensor import _latest_finished_runs

    @op
    def fine():
        return 1

    @op
    def broken():
        raise Exception("boom")

    @job(name="job_ok")
    def job_ok():
        fine()

    @job(name="job_bad")
    def job_bad():
        broken()

    instance = DagsterInstance.ephemeral()
    job_ok.execute_in_process(instance=instance)
    job_bad.execute_in_process(instance=instance, raise_on_error=False)

    latest = _latest_finished_runs(instance, jobs=("job_ok", "job_bad", "never_ran"))

    assert set(latest) == {"job_ok", "job_bad"}                 # a job that never ran is simply absent
    assert latest["job_ok"].status == "SUCCESS"
    assert latest["job_bad"].status == "FAILURE"
    for info in latest.values():
        assert info.ended_at is not None and info.ended_at.tzinfo is not None
        assert abs((datetime.now(UTC) - info.ended_at).total_seconds()) < 120
    assert latest["job_bad"].run_id


# --------------------------------------------------------------------------- the sensor itself
def _run_health_sensor(monkeypatch, instance, minutes_since_write=5):
    """Invoke gdelt_health_sensor for real (real Dagster context and instance); only the catalog
    and the bucket are faked."""
    from dagster import build_sensor_context

    from gdelt_pipeline import alert_sensor, gdelt_fetch

    # the volume/Spark/Iceberg checks have their own tests and would call the network here
    monkeypatch.setattr(alert_sensor.extras, "run_extra_checks", lambda *a, **k: [])
    monkeypatch.setenv("CATALOG_URI", "http://catalog.invalid")
    for name in ("SMTP_HOST", "SLACK_WEBHOOK_URL", "HEARTBEAT_URL", "ALERT_IGNORE_SLOTS"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(gdelt_fetch, "s3_client", lambda: object())
    monkeypatch.setattr(mon, "fetch_table_last_updated",
                        lambda uri, table: datetime.now(UTC) - timedelta(minutes=minutes_since_write))
    monkeypatch.setattr(mon, "list_landing_slots",
                        lambda s3, bucket, stream, days: set(mon.expected_slots(datetime.now(UTC), 48, 60)))
    ctx = build_sensor_context(instance=instance)
    result = alert_sensor.gdelt_health_sensor(ctx)
    return result, mon.load_state(ctx.cursor)


def test_health_sensor_tick_on_a_healthy_system(monkeypatch):
    from dagster import DagsterInstance, SkipReason

    result, state = _run_health_sensor(monkeypatch, DagsterInstance.ephemeral())
    assert isinstance(result, SkipReason)
    assert "0 active alert(s)" in result.skip_message
    assert state["alerts"] == {}


def test_health_sensor_tick_alerts_on_stale_tables(monkeypatch):
    from dagster import DagsterInstance

    result, state = _run_health_sensor(monkeypatch, DagsterInstance.ephemeral(), minutes_since_write=300)
    assert {"stale:bronze", "stale:silver", "stale:gold"} <= set(state["alerts"])
    assert "NONE CONFIGURED" in result.skip_message          # no channel in this test, and that is reported


def test_health_sensor_tick_alerts_on_a_failed_run_found_in_the_real_instance(monkeypatch):
    from dagster import DagsterInstance, job, op

    @op
    def broken():
        raise Exception("boom")

    @job(name="gdelt_main_cycle")
    def failing_main_cycle():
        broken()

    instance = DagsterInstance.ephemeral()
    failing_main_cycle.execute_in_process(instance=instance, raise_on_error=False)

    _, state = _run_health_sensor(monkeypatch, instance)
    assert "run_failed:gdelt_main_cycle" in state["alerts"]



# --------------------------------------------------------------------------- extra alerts
def test_extra_alerts_go_through_the_same_cooldown_path():
    extra = [mon.Alert("spark_no_workers", mon.HIGH, "Spark has no alive workers", "b")]

    def tick_with(cursor, now):
        outbox = Outbox()
        cursor, summary = run_tick(
            cursor, now, SETTINGS, EMAIL,
            fetch_updated=lambda table: now - timedelta(minutes=5),
            list_slots=lambda stream, days: set(mon.expected_slots(now, 2, 60)),
            runs={}, notify_fn=outbox, ping_fn=lambda url, ok: None, extra_alerts=extra)
        return cursor, summary, outbox

    cursor, summary, first = tick_with(None, NOW)
    assert first.subjects() == ["Spark has no alive workers"] and "1 active alert(s)" in summary
    cursor, _, second = tick_with(cursor, NOW + timedelta(minutes=5))
    assert second.sent == []                                    # cooldown


def test_a_high_extra_alert_turns_the_heartbeat_to_fail():
    pings = []
    run_tick(None, NOW, SETTINGS, EMAIL,
             fetch_updated=lambda table: NOW - timedelta(minutes=5),
             list_slots=lambda stream, days: set(mon.expected_slots(NOW, 2, 60)),
             runs={}, heartbeat_url="http://hc/x", notify_fn=Outbox(),
             ping_fn=lambda url, ok: pings.append(ok),
             extra_alerts=[mon.Alert("spark_unreachable", mon.HIGH, "Spark master unreachable", "b")])
    assert pings == [False]
