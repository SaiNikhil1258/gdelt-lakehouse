"""Tests for dagster/gdelt_pipeline/health_extras.py: volume anomalies, Spark health and Iceberg
table health. The catalog and the Spark master are faked; nothing touches the network."""
from datetime import datetime, timedelta, timezone

import pytest

from gdelt_pipeline import health_extras as ex
from gdelt_pipeline.monitoring import HIGH, MEDIUM

UTC = timezone.utc
NOW = datetime(2026, 11, 10, 12, 0, tzinfo=UTC)


def snap(minutes_ago, records, operation="append"):
    return ex.SnapshotInfo(NOW - timedelta(minutes=minutes_ago), operation, records)


def meta(latest, history=500, n=40, **kw):
    """n appends of `history` rows every 15 minutes, then one newest append of `latest` rows."""
    snaps = [snap(15 * (n - i) + 5, history) for i in range(n)] + [snap(5, latest)]
    return ex.TableMeta(snapshots=tuple(snaps), **kw)


# --------------------------------------------------------------------------- metadata parsing
def payload(snapshots, current=None):
    return {"metadata": {"current-snapshot-id": current, "snapshots": snapshots}}


def test_parse_table_metadata_reads_snapshots_in_time_order_and_current_totals():
    raw = payload([
        {"snapshot-id": 2, "timestamp-ms": 2_000_000, "summary": {
            "operation": "append", "added-records": "30", "total-records": "99",
            "total-data-files": "7", "total-files-size": "1234"}},
        {"snapshot-id": 1, "timestamp-ms": 1_000_000, "summary": {"operation": "append", "added-records": "10"}},
    ], current=2)
    got = ex.parse_table_metadata(raw)
    assert [s.added_records for s in got.snapshots] == [10, 30]
    assert (got.total_records, got.total_data_files, got.total_size_bytes) == (99, 7, 1234)
    assert got.last_snapshot == datetime.fromtimestamp(2000, tz=UTC)


def test_parse_table_metadata_tolerates_missing_fields_and_empty_tables():
    assert ex.parse_table_metadata({}).snapshots == ()
    got = ex.parse_table_metadata(payload([{"snapshot-id": 1, "timestamp-ms": 5, "summary": {"added-records": "x"}}]))
    assert got.snapshots[0].added_records is None and got.snapshots[0].operation == "unknown"
    assert ex.parse_table_metadata(payload([{"snapshot-id": 1}])).snapshots == ()


class Resp:
    def __init__(self, status=200, body=None):
        self.status_code, self._body = status, body or {}

    def json(self):
        return self._body

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


def test_fetch_table_meta_uses_the_rest_path_and_maps_404_to_none():
    seen = []
    assert ex.fetch_table_meta("http://cat:8181/", "bronze.events",
                               get=lambda url, timeout: seen.append(url) or Resp(404)) is None
    assert seen == ["http://cat:8181/v1/namespaces/bronze/tables/events"]
    with pytest.raises(RuntimeError):
        ex.fetch_table_meta("http://c", "a.b", get=lambda url, timeout: Resp(500))


# --------------------------------------------------------------------------- volume
def test_normal_volume_raises_nothing():
    assert ex.evaluate_volume({"bronze.events": meta(latest=480)}, NOW) == []


def test_a_slot_far_below_the_median_alerts():
    (a,) = ex.evaluate_volume({"bronze.events": meta(latest=40)}, NOW)
    assert a.key == "volume_low:bronze.events" and a.severity == MEDIUM
    assert "40 rows" in a.body and "500" in a.body


def test_a_slot_far_above_the_median_alerts():
    (a,) = ex.evaluate_volume({"bronze.events": meta(latest=3000)}, NOW)
    assert a.key == "volume_high:bronze.events"


def test_boundaries_are_inclusive_of_normal():
    assert ex.evaluate_volume({"t": meta(latest=100)}, NOW) == []      # exactly 20% of 500
    assert ex.evaluate_volume({"t": meta(latest=2500)}, NOW) == []     # exactly 5x


def test_too_little_history_is_not_judged():
    assert ex.evaluate_volume({"t": meta(latest=1, n=10)}, NOW) == []


def test_tiny_tables_are_ignored():
    assert ex.evaluate_volume({"t": meta(latest=0, history=20)}, NOW) == []


def test_an_old_latest_append_is_left_to_the_stale_check():
    old = ex.TableMeta(snapshots=tuple(snap(600 - 15 * i, 500) for i in range(40)) + (snap(300, 1),))
    assert ex.evaluate_volume({"t": old}, NOW) == []


def test_only_append_snapshots_count_and_missing_tables_are_skipped():
    snaps = [snap(15 * (40 - i) + 5, 500) for i in range(40)] + [snap(5, 1, operation="replace")]
    assert ex.evaluate_volume({"t": ex.TableMeta(snapshots=tuple(snaps)), "u": None}, NOW) == []


def test_median_is_not_thrown_off_by_one_earlier_spike():
    snaps = [snap(15 * (40 - i) + 5, 500) for i in range(40)]
    snaps[10] = snap(15 * 30 + 5, 90000)
    snaps.append(snap(5, 480))
    assert ex.evaluate_volume({"t": ex.TableMeta(snapshots=tuple(snaps))}, NOW) == []


# --------------------------------------------------------------------------- infra
def spark(workers=1, apps=()):
    return {"alive_workers": workers, "cores": 4, "cores_used": 0, "active_apps": list(apps)}


def test_healthy_spark_has_no_alerts():
    app = {"id": "app-1", "name": "gdelt-lakehouse", "started": NOW - timedelta(minutes=2)}
    assert ex.evaluate_infra(spark(apps=[app]), None, NOW) == []


def test_unreachable_master_is_high():
    (a,) = ex.evaluate_infra(None, "ConnectionError: refused", NOW)
    assert (a.key, a.severity) == ("spark_unreachable", HIGH) and "refused" in a.body


def test_no_workers_is_high():
    (a,) = ex.evaluate_infra(spark(workers=0), None, NOW)
    assert (a.key, a.severity) == ("spark_no_workers", HIGH)


def test_long_running_application_is_reported_by_name():
    stuck = {"id": "app-9", "name": "gdelt-backfill-ingest", "started": NOW - timedelta(hours=5)}
    fresh = {"id": "app-10", "name": "x", "started": NOW - timedelta(minutes=5)}
    (a,) = ex.evaluate_infra(spark(apps=[stuck, fresh]), None, NOW)
    assert a.key == "spark_long_running_app" and "gdelt-backfill-ingest" in a.body and "app-10" not in a.body


def test_fetch_spark_status_parses_the_master_json():
    body = {"aliveworkers": 1, "cores": 4, "coresused": 2,
            "activeapps": [{"id": "app-1", "name": "n", "starttime": 1_700_000_000_000}]}
    got = ex.fetch_spark_status("http://m:8080/", get=lambda url, timeout: Resp(200, body))
    assert got["alive_workers"] == 1 and got["active_apps"][0]["started"].year == 2023


# --------------------------------------------------------------------------- iceberg health
def test_iceberg_health_ok_and_over_limits():
    ok = {"t": ex.TableMeta(snapshots=(snap(5, 1),) * 10, total_data_files=100)}
    assert ex.evaluate_iceberg_health(ok) == []
    bad = {"bronze.events": ex.TableMeta(snapshots=(snap(5, 1),) * 301, total_data_files=6000), "x": None}
    (a,) = ex.evaluate_iceberg_health(bad)
    assert a.key == "iceberg_health" and "301 snapshots" in a.body and "6000 data files" in a.body


# --------------------------------------------------------------------------- run_extra_checks
def test_run_extra_checks_combines_everything():
    metas = {"bronze.events": meta(latest=10), "silver.events_india": None}
    alerts = ex.run_extra_checks(NOW, "http://c", "http://s", tables=list(metas),
                                 fetch_meta=lambda uri, t: metas[t], fetch_spark=lambda ui: spark(workers=0))
    assert {a.key for a in alerts} == {"volume_low:bronze.events", "spark_no_workers"}


def test_catalog_outage_skips_table_checks_but_still_checks_spark():
    def boom(uri, t):
        raise ConnectionError("down")

    alerts = ex.run_extra_checks(NOW, "http://c", "http://s", tables=["bronze.events"],
                                 fetch_meta=boom, fetch_spark=lambda ui: spark())
    assert alerts == []


def test_spark_outage_is_an_alert_not_an_exception():
    def boom(ui):
        raise ConnectionError("refused")

    alerts = ex.run_extra_checks(NOW, "http://c", "http://s", tables=[], fetch_meta=lambda u, t: None, fetch_spark=boom)
    assert [a.key for a in alerts] == ["spark_unreachable"]
