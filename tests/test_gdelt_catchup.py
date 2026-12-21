"""Tests for dagster/gdelt_pipeline/gdelt_catchup.py: every cycle ingests the slots Bronze is missing."""
from datetime import datetime

import pytest

from gdelt_pipeline import assets, gdelt_catchup as cu

LATEST = "20261221110000"


def slots_back(n, latest=LATEST):
    grid = cu.slot_grid(latest, 24)
    return grid[-1 - n]


# --------------------------------------------------------------------------- the 15-minute grid
def test_grid_is_every_fifteen_minutes_oldest_first_and_includes_the_latest():
    grid = cu.slot_grid("20261221110000", 1)
    assert grid == ["20261221100000", "20261221101500", "20261221103000", "20261221104500", "20261221110000"]


def test_grid_crosses_midnight_and_month_ends():
    grid = cu.slot_grid("20261201001500", 1)
    assert grid[0] == "20261130231500" and grid[-1] == "20261201001500" and len(grid) == 5


def test_a_day_back_is_97_slots():
    assert len(cu.slot_grid(LATEST, 24)) == 97


def test_pending_is_newest_first_and_skips_what_bronze_has():
    have = {"20261221103000", "20261221100000"}
    assert cu.pending_slots(LATEST, have, 1) == ["20261221110000", "20261221104500", "20261221101500"]


def test_nothing_is_pending_when_bronze_has_the_whole_window():
    assert cu.pending_slots(LATEST, set(cu.slot_grid(LATEST, 24)), 24) == []


# --------------------------------------------------------------------------- settings
@pytest.mark.parametrize("env,expected", [
    ({}, (24, 8)),
    ({"GDELT_CATCHUP_HOURS": "6", "GDELT_CATCHUP_MAX_SLOTS": "3"}, (6, 3)),
    ({"GDELT_CATCHUP_HOURS": "500"}, (cu.MAX_HOURS, 8)),             # never reaches into pruned data
    ({"GDELT_CATCHUP_HOURS": "0", "GDELT_CATCHUP_MAX_SLOTS": "-4"}, (1, 1)),
    ({"GDELT_CATCHUP_HOURS": "abc", "GDELT_CATCHUP_MAX_SLOTS": ""}, (24, 8)),
])
def test_settings(monkeypatch, env, expected):
    for name in ("GDELT_CATCHUP_HOURS", "GDELT_CATCHUP_MAX_SLOTS"):
        monkeypatch.delenv(name, raising=False)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    assert cu.catchup_settings() == expected


# --------------------------------------------------------------------------- reading the lakehouse and the bucket
def test_ingested_slots_reads_the_distinct_slots_in_the_window(spark):
    rows = [(datetime(2026, 12, 21, 10, 45), 1), (datetime(2026, 12, 21, 10, 45), 2),
            (datetime(2026, 12, 21, 10, 30), 3), (datetime(2026, 12, 20, 9, 0), 4)]
    spark.createDataFrame(rows, "ts timestamp, id int").createOrReplaceTempView("bronze_probe")
    assert cu.ingested_slots(spark, "bronze_probe", "ts", "20261221100000") == {"20261221104500", "20261221103000"}


def test_ingested_slots_refuses_anything_that_is_not_a_slot():
    with pytest.raises(ValueError):
        cu.ingested_slots(None, "t", "ts", "1' OR 1=1 --")


class FakeS3:
    def __init__(self, keys):
        self.keys = sorted(keys)

    def get_paginator(self, name):
        assert name == "list_objects_v2"
        keys = self.keys

        class Paginator:
            def paginate(self, Bucket, Prefix, StartAfter=""):
                hits = [k for k in keys if k.startswith(Prefix) and k > StartAfter]
                for i in range(0, max(len(hits), 1), 2):           # small pages, to exercise paging
                    yield {"Contents": [{"Key": k} for k in hits[i:i + 2]]} if hits else {}
        return Paginator()


def test_landed_slots_lists_one_stream_from_the_first_slot_on():
    s3 = FakeS3(["events/20261221095945.csv", "events/20261221100000.csv", "events/20261221101500.csv",
                 "mentions/20261221103000.csv", "events/readme.txt", "gkg/20261221100000.csv"])
    assert cu.landed_slots(s3, "events", "20261221100000") == {"20261221100000", "20261221101500"}


# --------------------------------------------------------------------------- one catch-up pass
class Spark:
    """Stands in for the Spark session: ingested_slots() asks it for rows."""
    def __init__(self, bronze):
        self.bronze = bronze

    def sql(self, statement):
        assert "DISTINCT" in statement
        outer = self

        class Rows:
            def collect(self):
                return [{"slot": s} for s in outer.bronze]
        return Rows()


class Pass:
    """Runs catch_up with fakes and records what it did."""
    def __init__(self, bronze, landed=(), published=None, hours=1, max_slots=8, ingest_error_on=None):
        self.fetched, self.ingested = [], []
        published = set(cu.slot_grid(LATEST, hours)) if published is None else set(published)
        self.landed = set(landed)

        def fetch(ts, stream, client, max_retries):
            assert max_retries == 1                                  # one try: no waiting inside the run
            self.fetched.append(ts)
            if ts in published:
                self.landed.add(ts)
                return True
            return False

        def ingest(spark, path):
            if path.endswith(f"/{ingest_error_on}.csv"):
                raise RuntimeError("spark exploded")
            self.ingested.append(path)
            return 10, 12

        client = FakeS3([f"events/{t}.csv" for t in self.landed])
        self.run = lambda: cu.catch_up(Spark(bronze), client, "events", LATEST, table="t", ts_column="ts",
                                       ingest=ingest, hours=hours, max_slots=max_slots, fetch=fetch)


def test_a_complete_bronze_does_nothing_and_does_not_even_list_the_bucket():
    p = Pass(bronze=set(cu.slot_grid(LATEST, 1)))
    result = p.run()
    assert (result.ingested, result.skipped, result.deferred) == ([], [], 0) and p.fetched == [] and p.ingested == []


def test_the_normal_cycle_downloads_and_ingests_only_the_new_slot():
    p = Pass(bronze=set(cu.slot_grid(LATEST, 1)) - {LATEST})
    result = p.run()
    assert result.ingested == [LATEST] and p.fetched == [LATEST]
    assert p.ingested == [f"s3a://gdelt-landing/events/{LATEST}.csv"]
    assert (result.new_rows, result.batch_rows) == (10, 12)


def test_a_slot_the_manifest_announced_but_gdelt_does_not_serve_is_skipped_not_failed():
    """Today's incident: the manifest named 11:00, every file was a 404."""
    p = Pass(bronze=set(cu.slot_grid(LATEST, 1)) - {LATEST}, published=set(cu.slot_grid(LATEST, 1)) - {LATEST})
    result = p.run()
    assert result.skipped == [LATEST] and result.ingested == [] and p.ingested == []


def test_the_skipped_slot_is_picked_up_by_the_next_cycle_once_it_is_published():
    bronze = set(cu.slot_grid(LATEST, 1)) - {LATEST}
    Pass(bronze=bronze, published=bronze).run()                       # cycle 1: 404
    result = Pass(bronze=bronze).run()                                # cycle 2: published
    assert result.ingested == [LATEST] and result.skipped == []


def test_an_earlier_hole_is_filled_along_with_the_newest_slot():
    hole = "20261221101500"
    p = Pass(bronze=set(cu.slot_grid(LATEST, 1)) - {LATEST, hole})
    result = p.run()
    assert result.ingested == [LATEST, hole]                          # newest first


def test_a_file_that_was_downloaded_but_never_ingested_is_not_downloaded_again():
    """A download followed by a failed ingest leaves the file in the bucket and nothing in Bronze."""
    stuck = "20261221103000"
    p = Pass(bronze=set(cu.slot_grid(LATEST, 1)) - {stuck}, landed={stuck})
    result = p.run()
    assert result.ingested == [stuck] and p.fetched == []


def test_a_failed_ingest_raises_so_dagster_retries_and_the_slot_stays_pending():
    p = Pass(bronze=set(cu.slot_grid(LATEST, 1)) - {LATEST}, ingest_error_on=LATEST)
    with pytest.raises(RuntimeError, match="spark exploded"):
        p.run()
    assert cu.pending_slots(LATEST, set(cu.slot_grid(LATEST, 1)) - {LATEST}, 1) == [LATEST]


def test_the_cap_handles_the_newest_slots_first_and_reports_the_rest():
    p = Pass(bronze=set(), hours=6, max_slots=3)
    result = p.run()
    assert result.ingested == cu.slot_grid(LATEST, 6)[::-1][:3] and result.deferred == 22          # 25 pending, 3 handled


def test_old_slots_gdelt_never_published_do_not_hold_back_the_fresh_ones():
    grid = cu.slot_grid(LATEST, 6)
    never = set(grid[:10])                                            # ten old holes GDELT will never fill
    bronze = set(grid) - never - {LATEST}
    result = Pass(bronze=bronze, published={LATEST}, hours=6, max_slots=3).run()
    assert result.ingested == [LATEST]                                # the fresh slot went first
    assert len(result.skipped) == 2 and set(result.skipped) <= never  # the cap's other two tries went to old holes
    assert result.deferred == 8


# --------------------------------------------------------------------------- the asset
class Context:
    def __init__(self):
        self.metadata, self.warnings = {}, []
        self.log = type("L", (), {"warning": lambda _s, m: self.warnings.append(m)})()

    def add_output_metadata(self, md):
        self.metadata.update(md)


class Resource:
    def __init__(self):
        self.stopped = False

    def get_spark(self):
        outer = self

        class Session:
            def stop(self):
                outer.stopped = True
        return Session()


def test_asset_reports_what_it_did_and_always_closes_the_spark_session(monkeypatch):
    monkeypatch.setattr(assets, "get_latest_timestamps", lambda: {"events": LATEST})
    monkeypatch.setattr(assets, "s3_client", lambda: "client")
    seen = {}

    def fake_catch_up(session, client, stream, latest, **kw):
        seen.update(stream=stream, latest=latest, client=client, **kw)
        return cu.CatchUpResult(ingested=["20261221104500"], skipped=[LATEST], deferred=2, new_rows=5, batch_rows=7)
    monkeypatch.setattr(assets, "catch_up", fake_catch_up)
    ctx, res = Context(), Resource()
    assets._ingest_stream(ctx, res, "events", "local.bronze.events", "date_added_ts", "INGEST")
    assert seen["stream"] == "events" and seen["latest"] == LATEST and seen["client"] == "client"
    assert seen["table"] == "local.bronze.events" and seen["ts_column"] == "date_added_ts" and seen["ingest"] == "INGEST"
    assert ctx.metadata["not_published_yet"] == LATEST and ctx.metadata["ingested_slots"] == "20261221104500"
    assert ctx.metadata["deferred_to_next_cycle"] == 2 and ctx.metadata["new_rows"] == 5
    assert res.stopped and len(ctx.warnings) == 1


def test_asset_closes_the_spark_session_when_the_catch_up_fails(monkeypatch):
    monkeypatch.setattr(assets, "get_latest_timestamps", lambda: {"mentions": LATEST})
    monkeypatch.setattr(assets, "s3_client", lambda: "client")
    monkeypatch.setattr(assets, "catch_up", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("boom")))
    res = Resource()
    with pytest.raises(RuntimeError):
        assets._ingest_stream(Context(), res, "mentions", "local.bronze.mentions", "mention_ts", None)
    assert res.stopped
