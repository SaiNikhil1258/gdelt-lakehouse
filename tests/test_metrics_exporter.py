"""Tests for dagster/gdelt_pipeline/metrics_exporter.py: rendering, per-source failure isolation,
caching and the HTTP endpoint. Everything outside is faked."""
import threading
import urllib.request
from datetime import datetime, timedelta, timezone
from http.server import ThreadingHTTPServer

from gdelt_pipeline import health_extras as ex
from gdelt_pipeline import metrics_exporter as me

UTC = timezone.utc
NOW = datetime(2026, 11, 10, 12, 0, tzinfo=UTC)


def meta():
    snaps = (ex.SnapshotInfo(NOW - timedelta(minutes=35), "append", 400),
             ex.SnapshotInfo(NOW - timedelta(minutes=20), "overwrite", None),
             ex.SnapshotInfo(NOW - timedelta(minutes=5), "append", 450))
    return ex.TableMeta(snaps, total_records=900, total_data_files=3, total_size_bytes=2048)


SPARK = {"alive_workers": 1, "cores": 4, "cores_used": 2,
         "active_apps": [{"id": "a", "name": "n", "started": NOW - timedelta(minutes=10)}]}


def run(fetch_meta=lambda t: meta(), list_missing=lambda: {"events": [], "mentions": ["x", "y"]},
        fetch_spark=lambda: SPARK, tables=("bronze.events",)):
    return me.collect(NOW, tables=tables, fetch_meta=fetch_meta, list_missing=list_missing,
                      fetch_spark=fetch_spark).render()


def test_render_has_help_type_and_labelled_samples():
    text = run()
    assert "# HELP gdelt_table_rows Total rows in the table.\n# TYPE gdelt_table_rows gauge\n" in text
    assert 'gdelt_table_rows{table="bronze.events"} 900' in text
    assert 'gdelt_table_last_snapshot_age_seconds{table="bronze.events"} 300' in text
    assert 'gdelt_table_last_append_rows{table="bronze.events"} 450' in text       # newest APPEND, not the overwrite
    assert 'gdelt_landing_missing_slots{stream="mentions"} 2' in text
    assert "gdelt_spark_alive_workers 1" in text and "gdelt_spark_oldest_app_age_seconds 600" in text
    assert text.count("# TYPE gdelt_exporter_source_up") == 1                        # one header, three samples
    assert 'gdelt_exporter_source_up{source="spark"} 1' in text


def test_a_missing_table_is_reported_not_skipped_silently():
    text = run(fetch_meta=lambda t: None)
    assert 'gdelt_table_exists{table="bronze.events"} 0' in text and "gdelt_table_rows" not in text


def test_each_failing_source_is_isolated():
    def boom(*a):
        raise ConnectionError("down")

    text = run(fetch_meta=boom, list_missing=boom, fetch_spark=boom)
    for source in ("catalog", "landing", "spark"):
        assert f'gdelt_exporter_source_up{{source="{source}"}} 0' in text
    assert "gdelt_exporter_last_scrape_timestamp_seconds" in text

    only_spark_down = run(fetch_spark=boom)
    assert 'gdelt_exporter_source_up{source="catalog"} 1' in only_spark_down
    assert 'gdelt_exporter_source_up{source="spark"} 0' in only_spark_down


def test_label_values_are_escaped():
    m = me.Metrics()
    m.add("x", "h", 1, {"l": 'a"b\\c'})
    assert 'x{l="a\\"b\\\\c"} 1' in m.render()


def test_collector_caches_until_the_ttl_expires():
    calls, clock = [], {"t": 0.0}

    def fake(now):
        calls.append(now)
        m = me.Metrics()
        m.add("n", "h", len(calls))
        return m

    c = me.CachedCollector(fake, ttl=30, clock=lambda: clock["t"])
    assert "n 1" in c.text() and "n 1" in c.text() and len(calls) == 1
    clock["t"] = 31
    assert "n 2" in c.text()


def test_http_endpoint_serves_metrics_health_and_404():
    c = me.CachedCollector(lambda now: me.collect(
        NOW, tables=["bronze.events"], fetch_meta=lambda t: meta(),
        list_missing=lambda: {}, fetch_spark=lambda: SPARK))
    server = ThreadingHTTPServer(("127.0.0.1", 0), me.make_handler(c))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        with urllib.request.urlopen(base + "/metrics") as r:
            assert r.status == 200 and "text/plain" in r.headers["Content-Type"]
            assert b"gdelt_table_rows" in r.read()
        with urllib.request.urlopen(base + "/healthz") as r:
            assert r.read() == b"ok\n"
        try:
            urllib.request.urlopen(base + "/nope")
            raise AssertionError("expected 404")
        except urllib.error.HTTPError as err:
            assert err.code == 404
    finally:
        server.shutdown()
