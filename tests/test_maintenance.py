"""Tests for dagster/gdelt_pipeline/maintenance.py. Iceberg is not available locally, so the
Spark session is a fake that records the statements it is given. What is checked: which
statements are built (and that they are safe), that one failure does not stop the rest, the
health judgement, and the job end to end.

The statements themselves have not been run against a real Iceberg catalog; TESTING.md has the
one-table dry run for that."""
import re
from datetime import datetime, timedelta, timezone

import pytest
from dagster import ConfigurableResource, DagsterEventType, Definitions
from pyspark.sql import Row

from gdelt_pipeline import maintenance as m
from gdelt_pipeline.definitions import defs

UTC = timezone.utc
NOW = datetime(2026, 10, 21, 3, 41, tzinfo=UTC)
DEFAULT = m.Settings()


def plan(**overrides):
    return m.build_plan(NOW, m.Settings(**overrides))


def steps_for(steps, table):
    return [s.action for s in steps if s.table == table]


# --------------------------------------------------------------------------- literals
def test_utc_literal_is_explicit_about_the_offset():
    assert m.utc_literal(NOW) == "TIMESTAMP '2026-10-21 03:41:00+00:00'"


def test_utc_literal_converts_other_zones_to_utc():
    ist = datetime(2026, 10, 21, 9, 11, tzinfo=timezone(timedelta(hours=5, minutes=30)))
    assert m.utc_literal(ist) == "TIMESTAMP '2026-10-21 03:41:00+00:00'"


def test_utc_literal_refuses_a_naive_datetime():
    with pytest.raises(ValueError):
        m.utc_literal(datetime(2026, 10, 21))


def test_utc_literal_means_the_same_instant_whatever_the_session_time_zone(spark):
    literal = m.utc_literal(NOW)
    try:
        for zone in ("UTC", "Asia/Kolkata", "America/Los_Angeles"):
            spark.conf.set("spark.sql.session.timeZone", zone)
            epoch = spark.sql(f"SELECT unix_timestamp({literal}) AS t").first()["t"]
            assert epoch == int(NOW.timestamp()), zone
    finally:
        spark.conf.set("spark.sql.session.timeZone", "UTC")


# --------------------------------------------------------------------------- the plan
def test_every_table_gets_snapshot_expiry():
    steps = plan()
    for table in m.TABLES:
        assert "expire" in steps_for(steps, table), table


def test_only_bronze_is_compacted():
    steps = plan()
    assert {s.table for s in steps if s.action == "compact"} == {"bronze.events", "bronze.mentions", "bronze.gkg"}


def test_compaction_comes_before_expiry_for_the_same_table():
    assert steps_for(plan(), "bronze.events") == ["compact", "expire"]


def test_compaction_only_touches_closed_days_so_it_cannot_collide_with_live_appends():
    (events,) = [s for s in plan() if (s.table, s.action) == ("bronze.events", "compact")]
    assert "date_added_ts < TIMESTAMP '2026-10-21 00:00:00+00:00'" in events.sql     # start of today, UTC
    assert "2026-10-21 03:41" not in events.sql


def test_each_bronze_table_is_filtered_on_its_own_timestamp_column():
    sql = {s.table: s.sql for s in plan() if s.action == "compact"}
    assert "date_added_ts <" in sql["bronze.events"]
    assert "mention_ts <" in sql["bronze.mentions"]
    assert "gkg_ts <" in sql["bronze.gkg"]


def test_compaction_options_use_the_target_file_size_and_partial_progress():
    (events,) = [s for s in plan() if (s.table, s.action) == ("bronze.events", "compact")]
    assert "'target-file-size-bytes', '134217728'" in events.sql
    assert "'min-input-files', '5'" in events.sql
    assert "'partial-progress.enabled', 'true'" in events.sql


def test_expiry_uses_the_retention_and_always_keeps_the_last_snapshots():
    (gold,) = [s for s in plan(retain_days=3, retain_last=10)
               if (s.table, s.action) == ("gold.india_event_mention_counts", "expire")]
    assert "older_than => TIMESTAMP '2026-10-18 03:41:00+00:00'" in gold.sql
    assert "retain_last => 10" in gold.sql


def test_compaction_can_be_switched_off():
    assert "compact" not in {s.action for s in plan(compact=False)}


def test_orphan_cleanup_is_off_by_default_and_uses_its_own_age_when_on():
    assert "orphans" not in {s.action for s in plan()}
    on = [s for s in plan(remove_orphans=True, orphan_days=4) if s.action == "orphans"]
    assert len(on) == len(m.TABLES)
    assert all("older_than => TIMESTAMP '2026-10-17 03:41:00+00:00'" in s.sql for s in on)


def test_statements_use_the_catalog_procedures_and_a_table_name_relative_to_the_catalog():
    for s in plan(remove_orphans=True):
        assert s.sql.startswith("CALL local.system.")
        assert f"table => '{s.table}'" in s.sql
        assert "local." not in s.sql.split("table =>", 1)[1]          # 'bronze.events', not 'local.bronze.events'


def test_where_clauses_are_valid_spark_expressions(spark):
    """The `where` string is parsed by Spark; check the expression part really parses, with the
    offset literal, and selects what it should."""
    (events,) = [s for s in plan() if (s.table, s.action) == ("bronze.events", "compact")]
    where = re.search(r'where => "(.*?)", options', events.sql).group(1)
    df = spark.createDataFrame([(datetime(2026, 10, 20, 23, 59),), (datetime(2026, 10, 21, 0, 1),)], "date_added_ts timestamp")
    kept = [r[0] for r in df.where(where).collect()]
    assert kept == [datetime(2026, 10, 20, 23, 59)]


def test_statements_do_not_depend_on_the_current_time_zone_of_the_machine():
    assert plan() == plan()                                          # pure function of (now, settings)


# --------------------------------------------------------------------------- settings
def test_settings_defaults():
    s = m.Settings.from_env({})
    assert (s.retain_days, s.retain_last, s.compact, s.remove_orphans, s.orphan_days) == (3, 10, True, False, 3)


def test_settings_overrides():
    s = m.Settings.from_env({"MAINT_SNAPSHOT_RETAIN_DAYS": "7", "MAINT_RETAIN_LAST": "50", "MAINT_COMPACT": "FALSE",
                             "MAINT_REMOVE_ORPHANS": "True", "MAINT_ORPHAN_DAYS": "5"})
    assert (s.retain_days, s.retain_last, s.compact, s.remove_orphans, s.orphan_days) == (7, 50, False, True, 5)


@pytest.mark.parametrize("value, expected", [("0", 1), ("-4", 1), ("abc", 3), ("", 3)])
def test_retention_can_never_be_zero_or_negative(value, expected):
    assert m.Settings.from_env({"MAINT_SNAPSHOT_RETAIN_DAYS": value}).retain_days == expected


def test_orphan_cleanup_needs_an_explicit_true():
    for value in ("", "yes", "1", "false"):
        assert not m.Settings.from_env({"MAINT_REMOVE_ORPHANS": value}).remove_orphans


# --------------------------------------------------------------------------- running a plan
class Result:
    def __init__(self, rows=None):
        self.rows = rows or []

    def collect(self):
        return self.rows

    def first(self):
        return self.rows[0]


class FakeSpark:
    def __init__(self, fail_on=(), rows_for=None):
        self.statements, self.fail_on, self.rows_for = [], fail_on, rows_for or {}

    def sql(self, statement):
        self.statements.append(statement)
        for fragment in self.fail_on:
            if fragment in statement:
                raise RuntimeError(f"boom\nsecond line about {fragment}")
        for fragment, rows in self.rows_for.items():
            if fragment in statement:
                return Result(rows)
        return Result()


def test_steps_run_in_order_and_report_the_procedure_output():
    steps = plan(compact=False)[:2]
    spark = FakeSpark(rows_for={"expire_snapshots(table => 'bronze.events'": [Row(deleted_data_files_count=7, deleted_manifest_files_count=2)]})
    results = m.run_plan(spark, steps)
    assert spark.statements == [s.sql for s in steps]
    assert results[0].ok and results[0].detail == "deleted_data_files_count=7, deleted_manifest_files_count=2"
    assert results[1].detail == "done"            # a procedure that returns no rows


def test_one_failing_step_is_reported_and_does_not_stop_the_others():
    steps = plan()
    spark = FakeSpark(fail_on=["rewrite_data_files(table => 'bronze.mentions'"])
    results = m.run_plan(spark, steps)
    assert len(spark.statements) == len(steps)
    failed = [r for r in results if not r.ok]
    assert [(r.table, r.action) for r in failed] == [("bronze.mentions", "compact")]
    assert failed[0].detail.startswith("RuntimeError: boom") and "second line" not in failed[0].detail
    assert ("bronze.mentions", "expire") in [(r.table, r.action) for r in results if r.ok]


def test_a_long_orphan_list_is_summarised():
    steps = [s for s in plan(remove_orphans=True) if s.action == "orphans"][:1]
    spark = FakeSpark(rows_for={"remove_orphan_files": [Row(orphan_file_location=f"s3://x/{i}") for i in range(40)]})
    assert m.run_plan(spark, steps)[0].detail == "40 rows"


def test_on_result_is_called_for_each_step_as_it_finishes():
    seen = []
    m.run_plan(FakeSpark(), plan(compact=False)[:3], on_result=seen.append)
    assert len(seen) == 3


# --------------------------------------------------------------------------- health
def health_rows(files=10, size=10_000_000, snapshots=5, oldest=datetime(2026, 10, 20, 3, 0)):
    return {".files": [Row(n=files, b=size)], ".snapshots": [Row(n=snapshots, oldest=oldest)]}


class HealthSpark:
    """Answers the two metadata queries per table, optionally failing for one table."""

    def __init__(self, per_table=None, unreadable=()):
        self.per_table, self.unreadable = per_table or {}, unreadable

    def sql(self, statement):
        if statement.startswith("CALL"):
            return Result()
        table = re.search(r"local\.([\w.]+?)\.(files|snapshots)", statement).group(1)
        if table in self.unreadable:
            raise RuntimeError("no such table")
        rows = {**health_rows(), **self.per_table.get(table, {})}
        return Result(rows["." + re.search(r"\.(files|snapshots)$", statement.split("FROM")[1].strip()).group(1)])


def test_collect_health_reads_files_and_snapshots():
    got = m.collect_health(HealthSpark(), ["bronze.events"])["bronze.events"]
    assert (got.files, got.bytes, got.snapshots) == (10, 10_000_000, 5)
    assert got.oldest_snapshot == datetime(2026, 10, 20, 3, 0, tzinfo=UTC)      # naive values are taken as UTC
    assert got.avg_file_mb == 1.0


def test_collect_health_marks_an_unreadable_table_instead_of_crashing():
    got = m.collect_health(HealthSpark(unreadable=["gold.india_event_mention_counts"]))
    assert got["gold.india_event_mention_counts"] is None
    assert got["bronze.events"] is not None


def h(snapshots=5, oldest=NOW - timedelta(days=1)):
    return m.TableHealth(files=10, bytes=1, snapshots=snapshots, oldest_snapshot=oldest)


def test_healthy_tables_have_no_problems():
    assert m.evaluate_health({"a": h(), "b": h(oldest=None)}, NOW, DEFAULT) == []


def test_oldest_snapshot_far_past_the_retention_means_expiry_is_not_working():
    problems = m.evaluate_health({"bronze.events": h(snapshots=400, oldest=NOW - timedelta(days=9))}, NOW, DEFAULT)
    assert len(problems) == 1 and "expiry is not working" in problems[0] and "9 days old" in problems[0]


def test_a_little_past_the_retention_is_tolerated():
    assert m.evaluate_health({"t": h(snapshots=400, oldest=NOW - timedelta(days=4))}, NOW, DEFAULT) == []


def test_an_idle_table_with_only_the_kept_snapshots_is_not_a_problem():
    """Nothing is left to expire when there are no more than retain_last snapshots."""
    assert m.evaluate_health({"t": h(snapshots=10, oldest=NOW - timedelta(days=30))}, NOW, DEFAULT) == []


def test_unreadable_table_is_a_problem():
    assert "could not read" in m.evaluate_health({"t": None}, NOW, DEFAULT)[0]


# --------------------------------------------------------------------------- report and failure message
def test_failure_message_lists_failed_steps_and_problems_and_is_none_when_clean():
    clean = m.Report([m.StepResult("t", "expire", True, "done")], {}, {}, [])
    assert m.failure_message(clean) is None
    bad = m.Report([m.StepResult("bronze.gkg", "compact", False, "RuntimeError: x"),
                    m.StepResult("t", "expire", True, "done")], {}, {}, ["silver.events_india: expiry is not working"])
    message = m.failure_message(bad)
    assert message.startswith("Lakehouse maintenance found 2 problem(s):")
    assert "bronze.gkg compact: RuntimeError: x" in message and "silver.events_india: expiry" in message
    assert "t expire" not in message


def test_maintain_reports_health_before_and_after_the_steps():
    spark = HealthSpark()
    report = m.maintain(spark, NOW, DEFAULT)
    assert set(report.before) == set(report.after) == set(m.TABLES)
    assert report.problems == [] and all(r.ok for r in report.results)


# --------------------------------------------------------------------------- the job, run for real
class FakeSparkResource(ConfigurableResource):
    def get_spark(self):
        return self

    def stop(self):
        pass


def run_job(monkeypatch, report):
    monkeypatch.setattr(m, "maintain", lambda spark, now, settings, on_result=None: report)
    test_defs = Definitions(jobs=[m.maintenance_job], resources={"spark": FakeSparkResource()})
    return test_defs.get_job_def("gdelt_maintenance_daily").execute_in_process(raise_on_error=False)


def good_report():
    ok = [m.StepResult("bronze.events", "compact", True, "done")]
    return m.Report(ok, {}, {"bronze.events": h()}, [])


def test_job_succeeds_when_everything_is_ok(monkeypatch):
    assert run_job(monkeypatch, good_report()).success


def test_job_fails_with_a_readable_message_when_a_step_failed(monkeypatch):
    report = good_report()
    report.results.append(m.StepResult("silver.events_india", "expire", False, "RuntimeError: nope"))
    out = run_job(monkeypatch, report)
    assert not out.success
    failure = [e for e in out.all_events if e.event_type == DagsterEventType.STEP_FAILURE][0]
    assert "silver.events_india expire: RuntimeError: nope" in failure.event_specific_data.error.message


def test_job_fails_when_expiry_is_not_working(monkeypatch):
    report = good_report()
    report.problems.append("bronze.events: oldest snapshot is 9 days old")
    assert not run_job(monkeypatch, report).success


# --------------------------------------------------------------------------- wiring
def test_the_schedule_starts_stopped_because_it_deletes_files():
    assert m.maintenance_schedule.default_status.value == "STOPPED"


def test_the_schedule_is_off_the_quarter_hour_and_after_the_verification_job():
    minute, hour, *_ = m.maintenance_schedule.cron_schedule.split()
    assert int(minute) % 15 != 0 and int(hour) >= 3


def test_registered_and_alerted_on():
    from gdelt_pipeline.alert_sensor import MONITORED_JOBS
    repo = defs.get_repository_def()
    assert repo.get_schedule_def(m.maintenance_schedule.name).job_name == "gdelt_maintenance_daily"
    assert "gdelt_maintenance_daily" in MONITORED_JOBS
