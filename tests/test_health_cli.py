"""Tests for the pure part of dagster/gdelt_pipeline/health_cli.py (the printed report)."""
import re
from datetime import datetime, timedelta, timezone

from gdelt_pipeline import health_cli, monitoring as mon

UTC = timezone.utc
NOW = datetime(2026, 10, 21, 12, 0, tzinfo=UTC)
SETTINGS = mon.Settings(stale_minutes={"bronze.events": 35, "silver.events_india": 45},
                        gap_lookback_hours=2, gap_grace_minutes=60)


def report(**overrides):
    base = dict(alerts=[], last_updated={"bronze.events": NOW - timedelta(minutes=5),
                                         "silver.events_india": NOW - timedelta(minutes=9)},
                missing_by_stream={s: [] for s in mon.STREAMS}, runs={}, expected_count=5)
    base.update(overrides)
    return mon.HealthReport(**base)


def test_healthy_report_says_ok_and_no_alerts():
    text = health_cli.format_report(report(), NOW, SETTINGS)
    assert "bronze.events" in text and "OK" in text and "STALE" not in text
    assert re.search(r"events\s+0 missing", text)
    assert "Alerts that would fire right now:\n  none" in text
    assert "nothing is sent" in text


def test_stale_table_is_flagged_with_its_age_and_limit():
    text = health_cli.format_report(report(last_updated={"bronze.events": NOW - timedelta(minutes=90)}), NOW, SETTINGS)
    assert "STALE    90 min ago (limit 35 min)" in text


def test_table_without_a_snapshot_is_flagged():
    assert "NO SNAPSHOT" in health_cli.format_report(report(last_updated={"bronze.events": None}), NOW, SETTINGS)


def test_missing_slots_show_a_count_and_examples():
    r = report(missing_by_stream={"events": [], "mentions": ["20261021100000", "20261021101500"], "gkg": []})
    assert re.search(r"mentions\s+2 missing  e.g. 20261021100000, 20261021101500", health_cli.format_report(r, NOW, SETTINGS))


def test_unreachable_sources_are_stated_not_shown_as_healthy():
    text = health_cli.format_report(report(last_updated={}, missing_by_stream={}), NOW, SETTINGS, runs_available=False)
    assert "could not read the Iceberg catalog" in text
    assert "could not list the landing bucket" in text
    assert "could not read the Dagster instance" in text


def test_runs_and_firing_alerts_are_listed():
    run = mon.RunInfo("gdelt_main_cycle", "abc", "FAILURE", NOW - timedelta(minutes=3))
    alert = mon.Alert("run_failed:gdelt_main_cycle", mon.HIGH, "Run failed: gdelt_main_cycle", "b")
    text = health_cli.format_report(report(runs={"gdelt_main_cycle": run}, alerts=[alert]), NOW, SETTINGS)
    assert "gdelt_main_cycle" in text and "FAILURE" in text and "ended 2026-10-21 11:57 UTC" in text
    assert "[high] Run failed: gdelt_main_cycle" in text


def test_no_runs_yet_is_stated():
    assert "none yet" in health_cli.format_report(report(runs={}), NOW, SETTINGS)
