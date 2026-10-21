"""Tests for dagster/gdelt_pipeline/monitoring.py. No network, SMTP, MinIO, Spark or Dagster
instance: every outside call is replaced by a fake that is passed in."""
from datetime import datetime, timedelta, timezone

import pytest

from gdelt_pipeline import monitoring as mon

UTC = timezone.utc
NOW = datetime(2026, 10, 20, 12, 0, tzinfo=UTC)


def minutes_ago(n, base=NOW):
    return base - timedelta(minutes=n)


# --------------------------------------------------------------------------- settings
def test_settings_from_env_parses_values():
    s = mon.Settings.from_env({
        "ALERT_GAP_LOOKBACK_HOURS": "12",
        "ALERT_GAP_GRACE_MINUTES": "30",
        "ALERT_IGNORE_SLOTS": "20261001000000, 20261001001500",
        "DIGEST_HOUR_UTC": "5",
        "DAGSTER_BASE_URL": "http://host:3000/",
        "GDELT_S3_BUCKET": "my-bucket",
    })
    assert (s.gap_lookback_hours, s.gap_grace_minutes, s.digest_hour_utc) == (12, 30, 5)
    assert s.ignore_slots == {"20261001000000", "20261001001500"}
    assert s.dagster_base_url == "http://host:3000"
    assert s.landing_bucket == "my-bucket"


def test_settings_from_env_falls_back_on_garbage():
    s = mon.Settings.from_env({"ALERT_GAP_LOOKBACK_HOURS": "abc", "DIGEST_HOUR_UTC": ""})
    assert s.gap_lookback_hours == 48
    assert s.digest_hour_utc == 3


def test_notifier_config_enabled_flags():
    assert not mon.NotifierConfig().email_enabled
    assert not mon.NotifierConfig().slack_enabled
    partial = mon.NotifierConfig.from_env({"SMTP_HOST": "h", "SMTP_USER": "u"})
    assert not partial.email_enabled                      # no password, no recipient
    full = mon.NotifierConfig.from_env({
        "SMTP_HOST": "h", "SMTP_USER": "u", "SMTP_PASSWORD": "p",
        "ALERT_EMAIL_TO": "a@x.com, b@x.com", "SLACK_WEBHOOK_URL": "http://hook",
    })
    assert full.email_enabled and full.slack_enabled
    assert full.email_to == ("a@x.com", "b@x.com")


# --------------------------------------------------------------------------- sending
EMAIL_CFG = mon.NotifierConfig(smtp_host="smtp.example.com", smtp_port=465, smtp_user="bot@example.com",
                               smtp_password="pw", email_to=("me@example.com",))
SLACK_CFG = mon.NotifierConfig(slack_webhook="http://hook")
BOTH_CFG = mon.NotifierConfig(smtp_host="h", smtp_user="u", smtp_password="p",
                              email_to=("me@example.com",), slack_webhook="http://hook")


def test_notify_with_no_channels_does_nothing():
    assert mon.notify("s", "b", mon.NotifierConfig()) == []


def test_notify_sends_to_each_configured_channel_with_tagged_subject():
    sent = {}
    results = mon.notify(
        "Bronze data is stale", "details", BOTH_CFG, severity=mon.HIGH,
        email_sender=lambda cfg, subject, body: sent.update(email=(subject, body)),
        slack_sender=lambda cfg, text: sent.update(slack=text),
    )
    assert results == [("email", None), ("slack", None)]
    assert sent["email"] == ("[GDELT][HIGH] Bronze data is stale", "details")
    assert "[GDELT][HIGH] Bronze data is stale" in sent["slack"]


def test_notify_never_raises_and_reports_each_channel_error():
    def boom(*_a, **_k):
        raise ConnectionError("smtp down")

    results = mon.notify("s", "b", BOTH_CFG, email_sender=boom, slack_sender=lambda c, t: None)
    assert results[0][0] == "email" and "smtp down" in results[0][1]
    assert results[1] == ("slack", None)           # one channel failing does not block the other


class FakeSMTP:
    instances = []

    def __init__(self, host, port, timeout=None, context=None):
        self.host, self.port = host, port
        self.calls = []
        FakeSMTP.instances.append(self)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def starttls(self, context=None):
        self.calls.append("starttls")

    def login(self, user, password):
        self.calls.append(("login", user, password))

    def send_message(self, message):
        self.calls.append(("send", message))


def test_send_email_port_465_uses_implicit_tls():
    FakeSMTP.instances.clear()
    mon.send_email(EMAIL_CFG, "subj", "body", smtp_ssl=FakeSMTP, smtp=None)
    (server,) = FakeSMTP.instances
    assert server.calls[0] == ("login", "bot@example.com", "pw")
    message = server.calls[1][1]
    assert message["Subject"] == "subj"
    assert message["To"] == "me@example.com"
    assert message["From"] == "bot@example.com"
    assert "body" in message.get_content()


def test_send_email_other_ports_use_starttls_before_login():
    FakeSMTP.instances.clear()
    cfg = mon.NotifierConfig(smtp_host="h", smtp_port=587, smtp_user="u", smtp_password="p",
                             email_to=("me@example.com",), email_from="alerts@example.com")
    mon.send_email(cfg, "s", "b", smtp_ssl=None, smtp=FakeSMTP)
    (server,) = FakeSMTP.instances
    assert server.calls[0] == "starttls"
    assert server.calls[1][0] == "login"
    assert server.calls[2][1]["From"] == "alerts@example.com"


class FakeResponse:
    def __init__(self, status_code=200, payload=None):
        self.status_code = status_code
        self._payload = payload or {}

    def json(self):
        return self._payload

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


def test_send_slack_posts_json_and_raises_on_http_error():
    seen = {}

    def post(url, json, timeout):
        seen.update(url=url, json=json)
        return FakeResponse(200)

    mon.send_slack(SLACK_CFG, "hello", post=post)
    assert seen == {"url": "http://hook", "json": {"text": "hello"}}
    with pytest.raises(RuntimeError):
        mon.send_slack(SLACK_CFG, "x", post=lambda *a, **k: FakeResponse(500))


def test_ping_heartbeat_success_and_failure_urls():
    urls = []
    assert mon.ping_heartbeat("http://hc/abc", True, get=lambda u, timeout: urls.append(u))
    assert mon.ping_heartbeat("http://hc/abc/", False, get=lambda u, timeout: urls.append(u))
    assert urls == ["http://hc/abc", "http://hc/abc/fail"]


def test_ping_heartbeat_without_url_or_with_network_error_is_harmless():
    assert mon.ping_heartbeat("", True) is False

    def boom(*_a, **_k):
        raise ConnectionError

    assert mon.ping_heartbeat("http://hc/abc", True, get=boom) is False


# --------------------------------------------------------------------------- state / cooldown
@pytest.mark.parametrize("raw", [None, "", "not json", "[1, 2]", "42"])
def test_load_state_tolerates_bad_input(raw):
    assert mon.load_state(raw) == {"alerts": {}, "last_digest": None}


def test_state_round_trips():
    state = {"alerts": {"k": {"last_sent": NOW.isoformat(), "subject": "s"}}, "last_digest": "2026-10-20"}
    assert mon.load_state(mon.dump_state(state)) == state


COOLDOWN = {mon.HIGH: 6.0, mon.MEDIUM: 24.0}


def alert(key="stale:bronze", severity=mon.HIGH, subject="Bronze data is stale"):
    return mon.Alert(key, severity, subject, "body")


def test_new_alert_is_sent_and_remembered():
    plan = mon.plan_notifications([alert()], {}, NOW, COOLDOWN)
    assert [a.key for a in plan.to_send] == ["stale:bronze"]
    assert plan.state["stale:bronze"]["last_sent"] == NOW.isoformat()
    assert plan.resolved == []


def test_same_alert_is_not_resent_inside_the_cooldown():
    first = mon.plan_notifications([alert()], {}, NOW, COOLDOWN)
    later = NOW + timedelta(hours=5, minutes=59)
    plan = mon.plan_notifications([alert()], first.state, later, COOLDOWN)
    assert plan.to_send == []
    assert plan.state["stale:bronze"]["last_sent"] == NOW.isoformat()    # unchanged


def test_alert_is_resent_after_the_cooldown():
    first = mon.plan_notifications([alert()], {}, NOW, COOLDOWN)
    later = NOW + timedelta(hours=6)
    plan = mon.plan_notifications([alert()], first.state, later, COOLDOWN)
    assert len(plan.to_send) == 1
    assert plan.state["stale:bronze"]["last_sent"] == later.isoformat()


def test_cooldown_depends_on_severity():
    medium = alert("stale:silver", mon.MEDIUM, "Silver data is stale")
    first = mon.plan_notifications([medium], {}, NOW, COOLDOWN)
    assert mon.plan_notifications([medium], first.state, NOW + timedelta(hours=7), COOLDOWN).to_send == []
    assert len(mon.plan_notifications([medium], first.state, NOW + timedelta(hours=24), COOLDOWN).to_send) == 1


def test_cleared_alert_is_reported_resolved_and_forgotten():
    first = mon.plan_notifications([alert()], {}, NOW, COOLDOWN)
    plan = mon.plan_notifications([], first.state, NOW + timedelta(minutes=5), COOLDOWN)
    assert plan.resolved == [("stale:bronze", "Bronze data is stale")]
    assert plan.state == {}


def test_failed_delivery_is_retried_next_time():
    plan = mon.plan_notifications([alert()], {}, NOW, COOLDOWN)
    state = mon.finalize_state(plan, {}, ["stale:bronze"])
    assert state == {}
    retry = mon.plan_notifications([alert()], state, NOW + timedelta(minutes=5), COOLDOWN)
    assert len(retry.to_send) == 1


def test_failed_resend_keeps_the_previous_timestamp():
    old = {"stale:bronze": {"last_sent": NOW.isoformat(), "subject": "s"}}
    later = NOW + timedelta(hours=7)
    plan = mon.plan_notifications([alert()], old, later, COOLDOWN)
    assert mon.finalize_state(plan, old, ["stale:bronze"]) == old


# --------------------------------------------------------------------------- freshness
LIMITS = {"bronze.events": 35, "bronze.gkg": 60, "silver.events_india": 45}


def test_fresh_tables_raise_no_alert():
    updated = {t: minutes_ago(5) for t in LIMITS}
    assert mon.evaluate_freshness(updated, NOW, LIMITS) == []


def test_exactly_at_the_limit_is_not_stale_but_one_minute_over_is():
    assert mon.evaluate_freshness({"bronze.events": minutes_ago(35)}, NOW, LIMITS) == []
    out = mon.evaluate_freshness({"bronze.events": minutes_ago(36)}, NOW, LIMITS)
    assert [a.key for a in out] == ["stale:bronze"]


def test_stale_tables_are_grouped_per_layer_with_layer_severity():
    updated = {"bronze.events": minutes_ago(90), "bronze.gkg": minutes_ago(120),
               "silver.events_india": minutes_ago(90)}
    out = {a.key: a for a in mon.evaluate_freshness(updated, NOW, LIMITS)}
    assert set(out) == {"stale:bronze", "stale:silver"}
    assert out["stale:bronze"].severity == mon.HIGH
    assert out["stale:silver"].severity == mon.MEDIUM
    assert "bronze.events" in out["stale:bronze"].body and "bronze.gkg" in out["stale:bronze"].body


def test_missing_snapshot_is_reported_and_unlisted_tables_are_ignored():
    out = mon.evaluate_freshness({"bronze.events": None}, NOW, LIMITS)
    assert len(out) == 1 and "no snapshot" in out[0].body
    assert mon.evaluate_freshness({}, NOW, LIMITS) == []


# --------------------------------------------------------------------------- slot gaps
def test_expected_slots_window_and_count():
    slots = mon.expected_slots(NOW, lookback_hours=48, grace_minutes=60)
    assert slots[0] == "20261018120000"
    assert slots[-1] == "20261020110000"          # newest slot is one grace period old
    assert len(slots) == 47 * 4 + 1
    assert len(set(slots)) == len(slots)


def test_expected_slots_floor_to_the_quarter_hour():
    slots = mon.expected_slots(datetime(2026, 10, 20, 12, 7, 33, tzinfo=UTC), 2, 60)
    assert slots[0] == "20261020100000"
    assert slots[-1] == "20261020110000"


def test_find_missing_slots_honours_ignore_list():
    expected = ["a", "b", "c", "d"]
    assert mon.find_missing_slots({"a", "c"}, expected) == ["b", "d"]
    assert mon.find_missing_slots({"a", "c"}, expected, ignore=["d"]) == ["b"]


def test_slot_gap_alert_names_the_stream_and_gives_the_backfill_command():
    out = mon.evaluate_slot_gaps({"events": [], "mentions": ["20261019120000", "20261019121500"], "gkg": []},
                                 expected_count=189, lookback_hours=48)
    assert [a.key for a in out] == ["slot_gap:mentions"]
    assert out[0].severity == mon.HIGH
    assert "2 of 189" in out[0].body
    assert "--start-date 20261019 --end-date 20261019 --streams mentions" in out[0].body


def test_slot_gap_alert_truncates_long_lists():
    slots = [f"20261019{h:02d}{m:02d}00" for h in range(24) for m in (0, 15, 30, 45)]
    (a,) = mon.evaluate_slot_gaps({"gkg": slots}, 189, 48)
    assert "and 76 more" in a.body


# --------------------------------------------------------------------------- runs
def run(job="gdelt_main_cycle", status="FAILURE", ended=None):
    return mon.RunInfo(job, "abc123", status, ended if ended is not None else minutes_ago(10))


def test_failed_latest_run_alerts_with_a_link():
    (a,) = mon.evaluate_runs({"gdelt_main_cycle": run()}, NOW, 24, "http://dagster:3000")
    assert a.key == "run_failed:gdelt_main_cycle" and a.severity == mon.HIGH
    assert "http://dagster:3000/runs/abc123" in a.body


def test_successful_latest_run_does_not_alert():
    assert mon.evaluate_runs({"gdelt_main_cycle": run(status="SUCCESS")}, NOW, 24, "u") == []


def test_old_failures_are_ignored():
    old = run(ended=NOW - timedelta(hours=25))
    assert mon.evaluate_runs({"gdelt_main_cycle": old}, NOW, 24, "u") == []


def test_failure_without_end_time_still_alerts():
    r = mon.RunInfo("j", "id", "FAILURE", None)
    assert len(mon.evaluate_runs({"j": r}, NOW, 24, "u")) == 1


# --------------------------------------------------------------------------- catalog and bucket I/O
def test_fetch_table_last_updated_returns_newest_snapshot():
    payload = {"metadata": {"snapshots": [{"timestamp-ms": 1_000}, {"timestamp-ms": 5_000_000_000}]}}
    got = mon.fetch_table_last_updated("http://cat:8181/", "bronze.events",
                                       get=lambda url, timeout: FakeResponse(200, payload))
    assert got == datetime.fromtimestamp(5_000_000, tz=UTC)


def test_fetch_table_last_updated_uses_the_rest_path():
    seen = []
    mon.fetch_table_last_updated("http://cat:8181/", "silver.events_india",
                                 get=lambda url, timeout: seen.append(url) or FakeResponse(404))
    assert seen == ["http://cat:8181/v1/namespaces/silver/tables/events_india"]


def test_fetch_table_last_updated_none_for_missing_table_or_no_snapshots():
    assert mon.fetch_table_last_updated("http://c", "a.b", get=lambda u, timeout: FakeResponse(404)) is None
    empty = FakeResponse(200, {"metadata": {"snapshots": []}})
    assert mon.fetch_table_last_updated("http://c", "a.b", get=lambda u, timeout: empty) is None


def test_fetch_table_last_updated_raises_when_catalog_errors():
    with pytest.raises(RuntimeError):
        mon.fetch_table_last_updated("http://c", "a.b", get=lambda u, timeout: FakeResponse(500))


class FakePaginator:
    def __init__(self, keys_by_prefix):
        self.keys_by_prefix = keys_by_prefix

    def paginate(self, Bucket, Prefix):
        keys = [k for p, ks in self.keys_by_prefix.items() if k_startswith(p, Prefix) for k in ks]
        yield {"Contents": [{"Key": k} for k in keys if k.startswith(Prefix)]}


def k_startswith(_p, _prefix):
    return True


class FakeS3:
    def __init__(self, keys):
        self.keys = keys

    def get_paginator(self, name):
        assert name == "list_objects_v2"
        return FakePaginator({"all": self.keys})


def test_list_landing_slots_returns_timestamps_for_the_requested_days_only():
    s3 = FakeS3(["events/20261019000000.csv", "events/20261019001500.csv",
                 "events/20261020000000.csv", "events/20261018000000.csv", "events/notes.txt"])
    got = mon.list_landing_slots(s3, "gdelt-landing", "events", ["20261019", "20261020"])
    assert got == {"20261019000000", "20261019001500", "20261020000000"}


# --------------------------------------------------------------------------- run_health_checks
SETTINGS = mon.Settings(stale_minutes={"bronze.events": 35}, gap_lookback_hours=2, gap_grace_minutes=60)
EXPECTED = mon.expected_slots(NOW, 2, 60)


def check(**overrides):
    kwargs = dict(
        fetch_updated=lambda table: minutes_ago(5),
        list_slots=lambda stream, days: set(EXPECTED),
        runs={},
    )
    kwargs.update(overrides)
    return mon.run_health_checks(NOW, SETTINGS, **kwargs)


def test_healthy_system_has_no_alerts():
    report = check()
    assert report.alerts == []
    assert report.expected_count == len(EXPECTED)
    assert all(v == [] for v in report.missing_by_stream.values())


def test_stale_and_missing_slot_and_failed_run_are_all_reported():
    missing_one = set(EXPECTED) - {EXPECTED[2]}
    report = check(
        fetch_updated=lambda table: minutes_ago(90),
        list_slots=lambda stream, days: missing_one if stream == "gkg" else set(EXPECTED),
        runs={"gdelt_main_cycle": run()},
    )
    assert {a.key for a in report.alerts} == {"stale:bronze", "slot_gap:gkg", "run_failed:gdelt_main_cycle"}


def test_catalog_down_raises_one_alert_and_other_checks_still_run():
    def boom(_table):
        raise ConnectionError("refused")

    report = check(fetch_updated=boom, list_slots=lambda s, d: set())
    keys = {a.key for a in report.alerts}
    assert "catalog_unreachable" in keys
    assert {"slot_gap:events", "slot_gap:mentions", "slot_gap:gkg"} <= keys
    assert not any(k.startswith("stale:") for k in keys)


def test_bucket_down_raises_one_alert_instead_of_three_gap_alerts():
    def boom(_stream, _days):
        raise ConnectionError("refused")

    report = check(list_slots=boom)
    assert [a.key for a in report.alerts] == ["minio_unreachable"]


def test_ignored_slots_do_not_alert():
    s = mon.Settings(stale_minutes={}, gap_lookback_hours=2, gap_grace_minutes=60,
                     ignore_slots=frozenset([EXPECTED[0]]))
    report = mon.run_health_checks(NOW, s, fetch_updated=lambda t: None,
                                   list_slots=lambda stream, days: set(EXPECTED[1:]), runs={})
    assert report.alerts == []


# --------------------------------------------------------------------------- digest
def test_digest_says_all_ok_when_nothing_is_wrong():
    report = check(runs={"gdelt_main_cycle": run(status="SUCCESS")})
    digest = mon.build_digest(NOW, report, SETTINGS)
    assert digest.subject == "Daily digest: all OK"
    assert "Active alerts: none" in digest.body
    assert "bronze.events: 5m ago" in digest.body
    assert "gdelt_main_cycle: SUCCESS" in digest.body


def test_digest_lists_active_alerts():
    report = check(fetch_updated=lambda t: minutes_ago(90))
    digest = mon.build_digest(NOW, report, SETTINGS)
    assert digest.subject == "Daily digest: 1 active alert(s)"
    assert "[high] Bronze data is stale" in digest.body
