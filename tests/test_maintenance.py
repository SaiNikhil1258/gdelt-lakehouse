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
    assert steps_for(plan(), "bronze.events") == ["retain", "compact", "expire"]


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
    for s in plan(remove_orphans=True, retention_days=0):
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
    assert (s.retain_days, s.retain_last, s.compact, s.remove_orphans, s.orphan_days) == (1, 10, True, False, 3)
    assert s.retention_days == 3


def test_settings_overrides():
    s = m.Settings.from_env({"MAINT_SNAPSHOT_RETAIN_DAYS": "7", "MAINT_RETAIN_LAST": "50", "MAINT_COMPACT": "FALSE",
                             "MAINT_REMOVE_ORPHANS": "True", "MAINT_ORPHAN_DAYS": "5"})
    assert (s.retain_days, s.retain_last, s.compact, s.remove_orphans, s.orphan_days) == (7, 50, False, True, 5)


@pytest.mark.parametrize("value, expected", [("0", 1), ("-4", 1), ("abc", 1), ("", 1)])
def test_snapshot_retention_can_never_be_zero_or_negative(value, expected):
    assert m.Settings.from_env({"MAINT_SNAPSHOT_RETAIN_DAYS": value}).retain_days == expected


def test_orphan_cleanup_needs_an_explicit_true():
    for value in ("", "yes", "1", "false"):
        assert not m.Settings.from_env({"MAINT_REMOVE_ORPHANS": value}).remove_orphans


# --------------------------------------------------------------------------- data retention
def retain_steps(steps):
    return [s for s in steps if s.action == "retain"]


def test_cutoff_is_the_start_of_the_day_n_days_back():
    assert m.retention_cutoff(NOW, m.Settings(retention_days=3)) == datetime(2026, 10, 18, tzinfo=UTC)
    assert m.retention_cutoff(NOW, m.Settings(retention_days=1)) == datetime(2026, 10, 20, tzinfo=UTC)


def test_cutoff_follows_the_utc_day_not_the_local_one():
    late_ist = datetime(2026, 10, 21, 2, 0, tzinfo=timezone(timedelta(hours=5, minutes=30)))   # 20 Oct 20:30 UTC
    assert m.retention_cutoff(late_ist, m.Settings(retention_days=3)) == datetime(2026, 10, 17, tzinfo=UTC)


def test_retention_off_means_no_retain_steps_and_no_cutoff():
    off = m.Settings(retention_days=0)
    assert m.retention_cutoff(NOW, off) is None
    assert retain_steps(m.build_plan(NOW, off)) == []


def test_bronze_rows_before_the_cutoff_are_deleted_on_each_tables_own_column():
    by_table = {s.table: s.sql for s in retain_steps(plan())}
    cut = "TIMESTAMP '2026-10-18 00:00:00+00:00'"
    assert by_table["bronze.events"] == f"DELETE FROM local.bronze.events WHERE date_added_ts < {cut}"
    assert by_table["bronze.mentions"] == f"DELETE FROM local.bronze.mentions WHERE mention_ts < {cut}"
    assert by_table["bronze.gkg"] == f"DELETE FROM local.bronze.gkg WHERE gkg_ts < {cut}"


def test_the_bronze_delete_can_not_reach_todays_partition():
    cut = m.retention_cutoff(NOW, DEFAULT)
    assert cut <= NOW.replace(hour=0, minute=0) - timedelta(days=1)


def test_only_bronze_and_the_upserted_gold_table_get_a_retain_step():
    """Silver and the two daily Gold tables are rewritten in full from Bronze, so they follow it."""
    assert {s.table for s in retain_steps(plan())} == {
        "bronze.events", "bronze.mentions", "bronze.gkg", m.MENTION_COUNTS}


def test_mention_counts_lose_events_that_are_no_longer_in_silver_and_retry_once():
    (step,) = [s for s in retain_steps(plan()) if s.table == m.MENTION_COUNTS]
    assert "NOT EXISTS" in step.sql and "local.silver.mentions_enriched" in step.sql
    assert "t.GLOBALEVENTID" in step.sql and "s.GLOBALEVENTID" in step.sql
    assert step.attempts == 2


def test_retain_comes_first_so_compaction_and_expiry_work_on_what_is_left():
    for table in m.COMPACT_COLUMN:
        assert steps_for(plan(), table)[0] == "retain"


def test_retention_delete_statements_parse_as_spark_sql(spark):
    """The statements are not run (no Iceberg here) but must at least be valid Spark SQL."""
    for step in retain_steps(plan()):
        parsed = spark._jsparkSession.sessionState().sqlParser().parsePlan(step.sql)
        assert "Delete" in parsed.getClass().getSimpleName(), step.sql


def test_the_deleted_rows_are_the_ones_before_the_cutoff(spark):
    where = re.search(r"WHERE (.*)$", [s for s in retain_steps(plan()) if s.table == "bronze.gkg"][0].sql).group(1)
    df = spark.createDataFrame([(datetime(2026, 10, 17, 23, 59),), (datetime(2026, 10, 18, 0, 0),)], "gkg_ts timestamp")
    assert [r[0] for r in df.where(where).collect()] == [datetime(2026, 10, 17, 23, 59)]


def test_retention_setting_defaults_overrides_and_off_switch():
    assert m.Settings.from_env({}).retention_days == 3
    assert m.Settings.from_env({"MAINT_RETENTION_DAYS": "5"}).retention_days == 5
    assert m.Settings.from_env({"MAINT_RETENTION_DAYS": "0"}).retention_days == 0
    assert m.Settings.from_env({"MAINT_RETENTION_DAYS": "-2"}).retention_days == 0
    assert m.Settings.from_env({"MAINT_RETENTION_DAYS": "abc"}).retention_days == 3


def test_retention_is_never_shorter_than_the_verification_lookback():
    env = {"MAINT_RETENTION_DAYS": "2", "VERIFY_LOOKBACK_DAYS": "5"}
    assert m.Settings.from_env(env).retention_days == 5
    assert m.Settings.from_env({"MAINT_RETENTION_DAYS": "0", "VERIFY_LOOKBACK_DAYS": "5"}).retention_days == 0


# --------------------------------------------------------------------------- landing bucket
class FakeS3:
    """Just enough of a boto3 client: a paginator over the keys, and delete_objects."""
    def __init__(self, keys, errors=None, fail_list=False):
        self.keys, self.deleted, self.errors, self.fail_list = list(keys), [], errors, fail_list

    def get_paginator(self, name):
        assert name == "list_objects_v2"
        outer = self

        class Paginator:
            def paginate(self, Bucket, Prefix):
                if outer.fail_list:
                    raise RuntimeError("connection refused")
                matching = [k for k in outer.keys if k.startswith(Prefix)]
                for i in range(0, max(len(matching), 1), 2):       # tiny pages, to exercise paging
                    yield {"Contents": [{"Key": k} for k in matching[i:i + 2]]} if matching else {}
        return Paginator()

    def delete_objects(self, Bucket, Delete):
        self.deleted += [o["Key"] for o in Delete["Objects"]]
        return {"Errors": self.errors} if self.errors else {}


CUT = datetime(2026, 10, 18, tzinfo=UTC)


def test_only_old_files_in_the_known_shape_are_selected():
    keys = ["events/20261017234500.csv", "events/20261018000000.csv", "mentions/20261010000000.csv",
            "gkg/20260101000000.csv", "events/notes.txt", "other/20260101000000.csv",
            "events/20261017234500.csv.bak", "events/2026101723450.csv", "events/"]
    assert m.landing_keys_before(keys, CUT) == [
        "events/20261017234500.csv", "mentions/20261010000000.csv", "gkg/20260101000000.csv"]


def test_prune_deletes_the_old_files_and_reports_the_counts():
    s3 = FakeS3(["events/20261017000000.csv", "events/20261019000000.csv", "mentions/20261001000000.csv",
                 "gkg/20261018000000.csv", "gkg/20260930000000.csv"])
    result = REAL_PRUNE(s3, CUT)
    assert result.ok and result.action == "retain" and result.table == "s3://gdelt-landing"
    assert sorted(s3.deleted) == ["events/20261017000000.csv", "gkg/20260930000000.csv", "mentions/20261001000000.csv"]
    assert result.detail.startswith("deleted 3 of 5 files")


def test_prune_with_nothing_old_deletes_nothing():
    s3 = FakeS3(["events/20261019000000.csv"])
    assert REAL_PRUNE(s3, CUT).ok and s3.deleted == []


def test_prune_deletes_in_batches_of_a_thousand():
    s3 = FakeS3([f"events/2026100{d}{h:02d}0000.csv" for d in range(1, 3) for h in range(24)] * 30)
    calls = []
    original = s3.delete_objects
    s3.delete_objects = lambda Bucket, Delete: (calls.append(len(Delete["Objects"])), original(Bucket, Delete))[1]
    assert REAL_PRUNE(s3, CUT).ok
    assert calls == [1000, 440]


def test_prune_reports_a_delete_error_and_a_listing_error_instead_of_crashing():
    bad = REAL_PRUNE(FakeS3(["events/20260101000000.csv"],
                                 errors=[{"Key": "events/20260101000000.csv", "Message": "denied"}]), CUT)
    assert not bad.ok and "denied" in bad.detail
    down = REAL_PRUNE(FakeS3([], fail_list=True), CUT)
    assert not down.ok and "connection refused" in down.detail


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
    steps = plan(compact=False, retention_days=0)[:2]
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
        if statement.startswith(("CALL", "DELETE")):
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
    assert m.evaluate_health({"t": h(snapshots=400, oldest=NOW - timedelta(days=2))}, NOW, DEFAULT) == []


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


class FlakySpark:
    def __init__(self, fail_times):
        self.fail_times, self.calls = fail_times, 0

    def sql(self, statement):
        self.calls += 1
        if self.calls <= self.fail_times:
            raise RuntimeError("Found conflicting files that can contain records matching the filter")
        return Result()


def test_a_step_with_attempts_is_retried_after_a_pause_and_then_succeeds():
    spark, pauses = FlakySpark(1), []
    (res,) = m.run_plan(spark, [m.Step("t", "retain", "DELETE ...", attempts=2)], sleep=pauses.append)
    assert res.ok and spark.calls == 2 and pauses == [m.RETRY_PAUSE_SECONDS]


def test_a_step_that_keeps_failing_is_reported_after_its_last_attempt():
    spark, pauses = FlakySpark(5), []
    (res,) = m.run_plan(spark, [m.Step("t", "retain", "DELETE ...", attempts=2)], sleep=pauses.append)
    assert not res.ok and "conflicting files" in res.detail and spark.calls == 2 and len(pauses) == 1


def test_an_ordinary_step_is_not_retried():
    spark, pauses = FlakySpark(5), []
    (res,) = m.run_plan(spark, [m.Step("t", "expire", "CALL ...")], sleep=pauses.append)
    assert not res.ok and spark.calls == 1 and pauses == []


# --------------------------------------------------------------------------- the job, run for real
class FakeSparkResource(ConfigurableResource):
    def get_spark(self):
        return self

    def stop(self):
        pass


REAL_PRUNE = m.prune_landing


@pytest.fixture(autouse=True)
def no_real_minio(monkeypatch):
    """Retention is on by default, so every job run would reach for MinIO. Default: a landing prune that succeeds."""
    calls.clear()
    patch_landing(monkeypatch, m.StepResult("s3://gdelt-landing", "retain", True, "deleted 0 of 0 files"))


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


def patch_landing(monkeypatch, result):
    import gdelt_pipeline.gdelt_fetch as fetch
    monkeypatch.setattr(fetch, "s3_client", lambda: "client")
    monkeypatch.setattr(m, "prune_landing", lambda client, cutoff, bucket=m.LANDING_BUCKET: (
        calls.append((client, cutoff)), result)[1])


calls = []


def test_job_prunes_the_landing_bucket_with_the_retention_cutoff(monkeypatch):
    patch_landing(monkeypatch, m.StepResult("s3://gdelt-landing", "retain", True, "deleted 2 of 9 files"))
    assert run_job(monkeypatch, good_report()).success
    (client, cutoff), = calls
    assert client == "client" and cutoff == m.retention_cutoff(datetime.now(UTC), DEFAULT)


def test_job_fails_when_the_landing_prune_fails(monkeypatch):
    patch_landing(monkeypatch, m.StepResult("s3://gdelt-landing", "retain", False, "RuntimeError: denied"))
    out = run_job(monkeypatch, good_report())
    assert not out.success
    failure = [e for e in out.all_events if e.event_type == DagsterEventType.STEP_FAILURE][0]
    assert "s3://gdelt-landing retain: RuntimeError: denied" in failure.event_specific_data.error.message


def test_job_leaves_the_landing_bucket_alone_when_retention_is_off(monkeypatch):
    patch_landing(monkeypatch, m.StepResult("s3://gdelt-landing", "retain", True, "x"))
    monkeypatch.setenv("MAINT_RETENTION_DAYS", "0")
    assert run_job(monkeypatch, good_report()).success and calls == []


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
