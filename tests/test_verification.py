"""Tests for the Dagster side of the lakehouse checks (dagster/gdelt_pipeline/verification.py):
which days are checked, mapping results to asset checks, the re-check, and the wiring."""
from datetime import date, datetime, timezone

import pytest
from dagster import ConfigurableResource, Definitions, DagsterEventType

from gdelt_pipeline import verification as ver
from gdelt_pipeline.definitions import defs
from verify_all import QUALITY, RECONCILIATION, CheckResult

UTC = timezone.utc


def result(check_id="events_key_unique", asset="bronze_events", section="INTEGRITY", ok=True, detail=""):
    return CheckResult(check_id, asset, section, f"name of {check_id}", ok, detail)


# --------------------------------------------------------------------------- days and settings
def test_checked_days_end_yesterday_and_never_include_today():
    assert ver.verification_days(date(2026, 10, 21), 3) == ["20261018", "20261019", "20261020"]


def test_checked_days_cross_month_and_year_boundaries():
    assert ver.verification_days(date(2027, 1, 2), 3) == ["20261230", "20261231", "20270101"]


@pytest.mark.parametrize("lookback", [0, -5])
def test_lookback_is_at_least_one_day(lookback):
    assert ver.verification_days(date(2026, 10, 21), lookback) == ["20261020"]


def test_settings_defaults_and_overrides_and_garbage():
    assert ver.verification_settings({}) == {"lookback_days": 3, "max_missing_slots": 0, "max_malformed_gkg": 10}
    got = ver.verification_settings({"VERIFY_LOOKBACK_DAYS": "7", "VERIFY_MAX_MISSING_SLOTS": "2",
                                     "VERIFY_MAX_MALFORMED_GKG": "x"})
    assert got == {"lookback_days": 7, "max_missing_slots": 2, "max_malformed_gkg": 10}


# --------------------------------------------------------------------------- reporting
CHECKED_AT = datetime(2026, 10, 21, 2, 11, tzinfo=UTC)


def test_observations_group_the_checks_by_asset():
    results = [result("events_key_unique", "bronze_events"),
               result("events_no_null_keys", "bronze_events", ok=False, detail="null_key_rows=3"),
               result("silver_gkg_match_rate", "silver_mentions_enriched", QUALITY)]
    events = {e.asset_key.to_user_string(): e.metadata for e in ver.observations_by_asset(results, CHECKED_AT)}
    assert set(events) == {"bronze_events", "silver_mentions_enriched"}
    bronze = events["bronze_events"]
    assert bronze["checks_passed"].value == 1 and bronze["checks_failed"].value == 1
    assert bronze["verified_at"].value == "2026-10-21 02:11 UTC"
    assert bronze["check: events_no_null_keys"].value == "FAIL - null_key_rows=3"
    assert bronze["check: events_key_unique"].value == "PASS"


def test_failure_message_lists_only_the_failed_checks():
    assert ver.failure_message([result(), result()]) is None
    message = ver.failure_message([result(), result("gold_one_row_per_event", ok=False, detail="gold_rows=2")])
    assert message.startswith("1 of 2 lakehouse checks failed:")
    assert "name of gold_one_row_per_event (gold_rows=2)" in message
    assert "name of events_key_unique" not in message


def test_log_line_format_matches_the_cli():
    assert ver.format_line(result(ok=True)) == "PASS  name of events_key_unique"
    assert ver.format_line(result(ok=False, detail="x=1")) == "FAIL  name of events_key_unique  -- x=1"


# --------------------------------------------------------------------------- re-check
class Runner:
    """Returns the scripted results one call at a time and records sleeps."""

    def __init__(self, *runs):
        self.runs, self.calls, self.sleeps = list(runs), 0, []

    def __call__(self):
        self.calls += 1
        return self.runs.pop(0)

    def sleep(self, seconds):
        self.sleeps.append(seconds)


def recon(check_id, ok):
    return result(check_id, "silver_events_india", RECONCILIATION, ok)


def test_all_green_runs_once_without_waiting():
    runner = Runner([result(), recon("silver_events_match_bronze", True)])
    ver.run_with_recheck(runner, sleep=runner.sleep)
    assert (runner.calls, runner.sleeps) == (1, [])


def test_failure_outside_reconciliation_is_not_rechecked():
    runner = Runner([result(ok=False), recon("silver_events_match_bronze", True)])
    out = ver.run_with_recheck(runner, sleep=runner.sleep)
    assert (runner.calls, [r.ok for r in out]) == (1, [False, True])


def test_reconciliation_failure_that_clears_after_the_wait_passes():
    """The check ran in the middle of a cycle: Bronze was ahead of Silver for a few minutes."""
    runner = Runner([result(), recon("silver_events_match_bronze", False)],
                    [result(), recon("silver_events_match_bronze", True)])
    out = ver.run_with_recheck(runner, wait_seconds=300, sleep=runner.sleep)
    assert (runner.calls, runner.sleeps) == (2, [300])
    assert all(r.ok for r in out)


def test_reconciliation_failure_that_persists_still_fails():
    runner = Runner([recon("silver_events_match_bronze", False)], [recon("silver_events_match_bronze", False)])
    out = ver.run_with_recheck(runner, sleep=runner.sleep)
    assert [r.ok for r in out] == [False]


def test_recheck_never_hides_a_non_reconciliation_failure():
    runner = Runner([result(ok=False), recon("silver_events_match_bronze", False)],
                    [result(ok=True), recon("silver_events_match_bronze", True)])
    out = ver.run_with_recheck(runner, sleep=runner.sleep)
    assert [r.ok for r in out] == [False, True]            # first answer kept for the integrity check


# --------------------------------------------------------------------------- the job, run for real
class FakeSpark(ConfigurableResource):
    """Stands in for IcebergSparkResource: no cluster, and evaluate() is replaced below."""

    def get_spark(self):
        return self

    def stop(self):
        pass


def run_job(monkeypatch, results):
    monkeypatch.setattr(ver, "evaluate", lambda spark, now, settings, **kw: results)
    test_defs = Definitions(jobs=[ver.verify_job], resources={"spark": FakeSpark()})
    return test_defs.get_job_def("gdelt_verify_daily").execute_in_process(raise_on_error=False)


def observed_assets(run_result):
    return {e.event_specific_data.asset_observation.asset_key.to_user_string()
            for e in run_result.all_events
            if e.event_type == DagsterEventType.ASSET_OBSERVATION}


def test_job_succeeds_and_records_observations_when_every_check_passes(monkeypatch):
    out = run_job(monkeypatch, [result("events_key_unique", "bronze_events"),
                                result("gold_one_row_per_event", "gold_mention_counts", RECONCILIATION)])
    assert out.success
    assert observed_assets(out) == {"bronze_events", "gold_mention_counts"}


def test_job_fails_after_recording_everything_when_a_check_fails(monkeypatch):
    """The failure is what sends the e-mail; the observations must already be recorded."""
    out = run_job(monkeypatch, [result("events_key_unique", "bronze_events"),
                                result("gold_one_row_per_event", "gold_mention_counts", RECONCILIATION,
                                       ok=False, detail="gold_rows=2")])
    assert not out.success
    assert observed_assets(out) == {"bronze_events", "gold_mention_counts"}
    failure = [e for e in out.all_events if e.event_type == DagsterEventType.STEP_FAILURE][0]
    assert "1 of 2 lakehouse checks failed" in failure.event_specific_data.error.message


# --------------------------------------------------------------------------- wiring
def test_daily_job_and_schedule_are_registered():
    repo = defs.get_repository_def()
    assert "gdelt_verify_daily" in repo.job_names
    assert repo.get_schedule_def(ver.verify_schedule.name).job_name == "gdelt_verify_daily"


def test_daily_schedule_runs_after_midnight_utc_off_the_quarter_hour():
    minute, hour, *_ = ver.verify_schedule.cron_schedule.split()
    assert int(hour) < 6 and int(minute) % 15 != 0


def test_failed_verification_run_triggers_the_failed_run_alert():
    from gdelt_pipeline.alert_sensor import MONITORED_JOBS
    assert "gdelt_verify_daily" in MONITORED_JOBS


def test_the_daily_verification_schedule_starts_switched_on():
    """Dagster schedules start OFF unless default_status says otherwise; this one was missed once and
    the daily run never happened."""
    assert ver.verify_schedule.default_status.value == "RUNNING"


def test_every_schedule_states_on_or_off_on_purpose():
    from gdelt_pipeline.definitions import defs
    status = {s.name: s.default_status.value for s in defs.get_repository_def().schedule_defs}
    assert status[ver.verify_schedule.name] == "RUNNING"
    assert status["gdelt_maintenance_daily_schedule"] == "STOPPED"      # deletes files: off until tested
