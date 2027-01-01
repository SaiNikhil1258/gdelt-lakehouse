"""Tests for the GKG availability sensor (dagster/gdelt_pipeline/sensors.py).

Design under test: every 15-minute slot gets its own run once its file exists; a missing slot is
PARKED (retried every tick) without blocking newer slots; a parked slot is abandoned once it is
older than the give-up limit (default 24 h). GDELT and its manifest are faked."""
import json
from datetime import datetime, timedelta, timezone

import pytest
import requests
from dagster import SkipReason, build_sensor_context

from gdelt_pipeline import sensors
from gdelt_pipeline.sensors import GkgState, evaluate_tick, load_state, dump_state, slots_after

UTC = timezone.utc
T0 = datetime(2026, 10, 20, 12, 0, tzinfo=UTC)


def slot(minutes_after_t0):
    return (T0 + timedelta(minutes=minutes_after_t0)).strftime("%Y%m%d%H%M%S")


class Gdelt:
    """Fake file server: `published` slots return 200, everything else 404."""

    def __init__(self, published=(), down=False, status=404):
        self.published, self.down, self.status, self.asked = set(published), down, status, []

    def __call__(self, s):
        self.asked.append(s)
        if self.down:
            raise requests.ConnectionError("gdelt down")
        return 200 if s in self.published else self.status


def tick(state, latest, now, gdelt, hours=24):
    return evaluate_tick(state, latest, now, gdelt, hours)


# --------------------------------------------------------------------------- slot arithmetic
def test_first_run_starts_at_the_latest_slot_only():
    assert slots_after(None, slot(0)) == ([slot(0)], 0)


def test_slots_after_lists_every_intermediate_slot_in_order():
    assert slots_after(slot(0), slot(60)) == ([slot(15), slot(30), slot(45), slot(60)], 0)


def test_catchup_is_capped_and_keeps_the_newest_slots():
    slots, skipped = slots_after(slot(0), slot(15 * 100), limit=96)
    assert len(slots) == 96 and slots[-1] == slot(15 * 100) and skipped == 4


# --------------------------------------------------------------------------- normal flow
def test_published_slot_gets_a_run_and_advances():
    r = tick(GkgState(processed=slot(-15)), slot(0), T0, Gdelt({slot(0)}))
    assert r.requests == [slot(0)] and r.state.processed == slot(0) and r.state.parked == []


def test_unpublished_slot_is_parked_not_requested():
    r = tick(GkgState(processed=slot(-15)), slot(0), T0, Gdelt())
    assert r.requests == [] and r.state.parked == [slot(0)] and r.newly_parked == [slot(0)]


def test_nothing_new_makes_no_requests():
    g = Gdelt()
    r = tick(GkgState(processed=slot(0)), slot(0), T0, g)
    assert g.asked == [] and r.requests == []


@pytest.mark.parametrize("status", [403, 500, 503])
def test_unexpected_http_status_is_treated_as_not_available_yet(status):
    r = tick(GkgState(processed=slot(-15)), slot(0), T0, Gdelt(status=status))
    assert r.state.parked == [slot(0)] and r.requests == []


# --------------------------------------------------------------------------- scenario D
def test_missing_slot_does_not_block_newer_slots():
    """The bug: one never-published slot used to stop all GKG ingestion."""
    state = GkgState(processed=slot(0), parked=[slot(0)])
    r = tick(state, slot(30), T0 + timedelta(minutes=30), Gdelt({slot(15), slot(30)}))
    assert r.requests == [slot(15), slot(30)]
    assert r.state.parked == [slot(0)] and r.state.processed == slot(30)


def test_parked_slot_is_requested_when_it_finally_arrives():
    state = GkgState(processed=slot(15), parked=[slot(0)])
    r = tick(state, slot(15), T0 + timedelta(hours=3), Gdelt({slot(0)}))
    assert r.requests == [slot(0)] and r.state.parked == []


def test_parked_slot_is_kept_until_the_give_up_limit():
    state = GkgState(processed=slot(0), parked=[slot(0)])
    r = tick(state, slot(0), T0 + timedelta(hours=23, minutes=59), Gdelt())
    assert r.state.parked == [slot(0)] and r.gave_up == []


def test_parked_slot_is_given_up_after_the_limit():
    state = GkgState(processed=slot(0), parked=[slot(0)])
    r = tick(state, slot(0), T0 + timedelta(hours=24, minutes=1), Gdelt())
    assert r.state.parked == [] and r.gave_up == [slot(0)] and r.state.given_up == [slot(0)]
    assert r.requests == []


def test_file_arriving_after_the_limit_is_still_ingested_if_seen_before_giving_up():
    """The file is checked before the age is: a late file is taken, not discarded."""
    state = GkgState(processed=slot(0), parked=[slot(0)])
    r = tick(state, slot(0), T0 + timedelta(hours=30), Gdelt({slot(0)}))
    assert r.requests == [slot(0)] and r.gave_up == []


def test_custom_give_up_limit_is_respected():
    state = GkgState(processed=slot(0), parked=[slot(0)])
    assert tick(state, slot(0), T0 + timedelta(hours=7), Gdelt(), hours=6).gave_up == [slot(0)]
    assert tick(state, slot(0), T0 + timedelta(hours=5), Gdelt(), hours=6).gave_up == []


def test_old_slot_seen_for_the_first_time_and_missing_is_given_up_at_once():
    """After an outage the sensor meets slots already past the limit: no point parking them."""
    r = tick(GkgState(processed=slot(-15)), slot(0), T0 + timedelta(hours=48), Gdelt())
    assert r.state.parked == [] and r.gave_up == [slot(0)]


# --------------------------------------------------------------------------- outages and limits
def test_catchup_after_downtime_requests_every_published_slot():
    published = {slot(15), slot(30), slot(45), slot(60)}
    r = tick(GkgState(processed=slot(0)), slot(60), T0 + timedelta(hours=1), Gdelt(published))
    assert r.requests == [slot(15), slot(30), slot(45), slot(60)]


def test_gdelt_unreachable_keeps_state_and_retries_the_same_slot():
    r = tick(GkgState(processed=slot(0)), slot(15), T0, Gdelt(down=True))
    assert r.error and r.state.processed == slot(0) and r.state.parked == []


def test_unreachable_gdelt_never_counts_towards_giving_up():
    state = GkgState(processed=slot(0), parked=[slot(0)])
    r = tick(state, slot(0), T0 + timedelta(hours=48), Gdelt(down=True))
    assert r.state.parked == [slot(0)] and r.gave_up == [] and r.error


def test_no_manifest_still_rechecks_parked_slots():
    state = GkgState(processed=slot(0), parked=[slot(0)])
    r = tick(state, None, T0 + timedelta(minutes=5), Gdelt({slot(0)}))
    assert r.requests == [slot(0)]


def test_per_tick_work_is_bounded():
    g = Gdelt()
    r = tick(GkgState(processed=slot(0)), slot(15 * 50), T0, g)
    assert len(g.asked) == sensors.MAX_NEW_PER_TICK
    assert r.state.processed == slot(15 * sensors.MAX_NEW_PER_TICK)      # the rest waits for the next tick


def test_time_budget_stops_the_tick_early():
    ticks = iter(range(0, 1000, 30))                         # every clock read is 30 s later
    g = Gdelt()
    r = evaluate_tick(GkgState(processed=slot(0)), slot(60), T0, g, 24, clock=lambda: next(ticks))
    assert g.asked == [slot(15)] and r.state.processed == slot(15)       # progress is kept, rest next tick


def test_tick_does_not_mutate_its_input_state():
    state = GkgState(processed=slot(-15))
    tick(state, slot(0), T0, Gdelt())
    assert state.parked == [] and state.processed == slot(-15)


# --------------------------------------------------------------------------- cursor formats
def test_state_round_trips():
    s = GkgState(processed=slot(0), parked=[slot(30), slot(15)], given_up=[slot(-15)])
    assert load_state(dump_state(s)) == GkgState(slot(0), [slot(15), slot(30)], [slot(-15)])


def test_previous_pending_cursor_format_is_migrated():
    s = load_state(json.dumps({"processed": slot(0), "pending": slot(15)}))
    assert s.processed == slot(0) and s.parked == [slot(15)]


def test_previous_pending_null_cursor_is_migrated():
    assert load_state(json.dumps({"processed": slot(0), "pending": None})).parked == []


@pytest.mark.parametrize("raw,expected", [(None, None), ("", None), ("20261020120000", "20261020120000"),
                                          ("20261020120000:alerted", "20261020120000")])
def test_bare_timestamp_cursors(raw, expected):
    assert load_state(raw).processed == expected


def test_given_up_list_is_bounded():
    s = GkgState(processed=slot(0), given_up=[str(i) for i in range(200)])
    assert len(json.loads(dump_state(s))["given_up"]) == sensors.KEEP_GIVEN_UP


@pytest.mark.parametrize("env,expected", [({}, 24), ({"GKG_GIVE_UP_HOURS": "6"}, 6), ({"GKG_GIVE_UP_HOURS": "x"}, 24),
                                          ({"GKG_GIVE_UP_HOURS": "0"}, 24), ({"GKG_GIVE_UP_HOURS": "-3"}, 24),
                                          ({"GKG_GIVE_UP_HOURS": "1.5"}, 1.5)])
def test_give_up_hours_setting(env, expected):
    assert sensors.give_up_hours(env) == expected


# --------------------------------------------------------------------------- the Dagster sensor
@pytest.fixture
def wired(monkeypatch):
    clock = {"t": T0, "latest": slot(0)}
    g = Gdelt()
    monkeypatch.setattr(sensors, "get_latest_timestamps", lambda: {"gkg": clock["latest"]})
    monkeypatch.setattr(sensors, "_now", lambda: clock["t"])
    monkeypatch.setattr(sensors, "_fetch_status", g)
    return clock, g


def run_sensor(cursor=None):
    ctx = build_sensor_context(cursor=cursor)
    result = sensors.gkg_availability_sensor(ctx)
    return result, json.loads(ctx.cursor)


def test_sensor_skips_and_parks_when_file_missing(wired):
    result, cursor = run_sensor()
    assert isinstance(result, SkipReason) and cursor["parked"] == [slot(0)]


def test_sensor_requests_published_slots_with_run_key_and_config(wired):
    _, g = wired
    g.published = {slot(0)}
    result, cursor = run_sensor()
    assert [r.run_key for r in result] == [slot(0)]
    assert result[0].run_config["ops"]["bronze_gkg"]["config"] == {"timestamp": slot(0)}
    assert cursor["parked"] == [] and cursor["processed"] == slot(0)


def test_sensor_gives_up_then_keeps_ingesting_newer_slots(wired):
    clock, g = wired
    _, cursor = run_sensor()                                  # slot(0) parked, never published
    clock["t"], clock["latest"] = T0 + timedelta(hours=25), slot(25 * 60)
    cursor["processed"] = slot(25 * 60 - 15)                  # the sensor kept up in the meantime
    g.published = {slot(25 * 60)}
    result, cursor = run_sensor(json.dumps(cursor))
    assert [r.run_key for r in result] == [slot(25 * 60)]
    assert slot(0) not in cursor["parked"] and slot(0) in cursor["given_up"]


def test_catchup_after_a_long_outage_proceeds_over_several_ticks(wired):
    clock, g = wired
    clock["latest"] = slot(15 * 40)
    g.published = {slot(15 * i) for i in range(1, 41)}
    seen, cursor = [], json.dumps({"processed": slot(0), "parked": [], "given_up": []})
    for _ in range(5):
        result, state = run_sensor(cursor)
        cursor = json.dumps(state)
        seen += [r.run_key for r in result] if not isinstance(result, SkipReason) else []
    assert seen == [slot(15 * i) for i in range(1, 41)]


def test_sensor_survives_manifest_outage(wired, monkeypatch):
    def boom():
        raise requests.ConnectionError("no manifest")
    monkeypatch.setattr(sensors, "get_latest_timestamps", boom)
    result, cursor = run_sensor(json.dumps({"processed": slot(0), "parked": [], "given_up": []}))
    assert isinstance(result, SkipReason) and cursor["processed"] == slot(0)


# --------------------------------------------------------------------------- slots whose run never landed the file
class Bucket:
    """Fake landing bucket: `landed` slots exist; `broken` makes every check raise."""

    def __init__(self, landed=(), broken=False):
        self.landed, self.broken, self.asked = set(landed), broken, []

    def __call__(self, s):
        self.asked.append(s)
        if self.broken:
            raise RuntimeError("minio unreachable")
        return s in self.landed


def epoch(minutes_after_t0):
    return int((T0 + timedelta(minutes=minutes_after_t0)).timestamp())


def retry_tick(state, now_minutes, gdelt, bucket, latest=None):
    return evaluate_tick(state, latest, T0 + timedelta(minutes=now_minutes), gdelt, 24, is_landed=bucket)


def test_a_requested_slot_is_remembered_with_the_time_of_the_request():
    r = tick(GkgState(processed=slot(-15)), slot(0), T0, Gdelt({slot(0)}))
    assert r.state.requested == {slot(0): epoch(0)}


def test_a_parked_slot_that_gets_published_is_remembered_too():
    r = tick(GkgState(processed=slot(0), parked=[slot(0)]), slot(0), T0 + timedelta(minutes=20), Gdelt({slot(0)}))
    assert r.requests == [slot(0)] and r.state.requested == {slot(0): epoch(20)}


def test_nothing_is_checked_before_the_retry_delay_is_over():
    bucket = Bucket()
    r = retry_tick(GkgState(processed=slot(0), requested={slot(0): epoch(0)}), 44, Gdelt({slot(0)}), bucket)
    assert bucket.asked == [] and r.retries == [] and r.state.requested == {slot(0): epoch(0)}


def test_a_slot_whose_file_landed_is_forgotten_and_not_requested_again():
    r = retry_tick(GkgState(processed=slot(0), requested={slot(0): epoch(0)}), 60, Gdelt({slot(0)}), Bucket({slot(0)}))
    assert r.retries == [] and r.requests == [] and r.state.requested == {}


def test_a_slot_whose_run_did_not_land_the_file_is_requested_again_if_gdelt_serves_it():
    """The incident: the sensor saw a 200, the run got a 404, the file never landed."""
    r = retry_tick(GkgState(processed=slot(0), requested={slot(0): epoch(0)}), 60, Gdelt({slot(0)}), Bucket())
    assert r.retries == [slot(0)] and r.state.requested == {slot(0): epoch(60)}


def test_the_retry_waits_the_full_delay_again_before_the_next_one():
    state = GkgState(processed=slot(0), requested={slot(0): epoch(60)})
    bucket = Bucket()
    assert retry_tick(state, 100, Gdelt({slot(0)}), bucket).retries == []
    assert retry_tick(state, 105, Gdelt({slot(0)}), bucket).retries == [slot(0)]


def test_a_slot_gdelt_does_not_serve_is_not_requested_and_is_checked_again_next_tick():
    g = Gdelt()
    r = retry_tick(GkgState(processed=slot(0), requested={slot(0): epoch(0)}), 60, g, Bucket())
    assert r.retries == [] and r.state.requested == {slot(0): epoch(0)}
    assert g.asked == [slot(0)]


def test_a_slot_older_than_the_give_up_limit_is_dropped_quietly():
    state = GkgState(processed=slot(0), requested={slot(0): epoch(0)})
    r = retry_tick(state, 25 * 60, Gdelt({slot(0)}), Bucket())
    assert r.retries == [] and r.state.requested == {}


def test_a_broken_bucket_does_not_stop_the_sensor_or_lose_the_slot():
    state = GkgState(processed=slot(-15), requested={slot(-60): epoch(-60)})
    r = retry_tick(state, 0, Gdelt({slot(0)}), Bucket(broken=True), latest=slot(0))
    assert r.requests == [slot(0)]                                  # the normal flow still ran
    assert r.retries == [] and "minio unreachable" in r.landing_error
    assert slot(-60) in r.state.requested


def test_gdelt_being_down_during_the_retry_check_is_reported_and_keeps_the_slot():
    state = GkgState(processed=slot(0), requested={slot(0): epoch(0)})
    r = retry_tick(state, 60, Gdelt(down=True), Bucket())
    assert r.error and r.retries == [] and r.state.requested == {slot(0): epoch(0)}


def test_only_a_few_slots_are_checked_per_tick_oldest_first():
    state = GkgState(processed=slot(0), requested={slot(-15 * i): epoch(-15 * i) for i in range(10, 0, -1)})
    bucket = Bucket()
    retry_tick(state, 60, Gdelt(), bucket)
    assert bucket.asked == [slot(-15 * i) for i in range(10, 4, -1)]
    assert len(bucket.asked) == sensors.MAX_RETRY_CHECKS


def test_without_a_bucket_check_nothing_is_ever_requested_twice():
    r = evaluate_tick(GkgState(processed=slot(0), requested={slot(0): epoch(0)}), None, T0 + timedelta(hours=2),
                      Gdelt({slot(0)}), 24)
    assert r.retries == []


def test_requested_survives_the_cursor_round_trip_and_old_cursors_still_load():
    s = GkgState(processed=slot(0), requested={slot(0): epoch(0)})
    assert load_state(dump_state(s)) == s
    assert load_state(json.dumps({"processed": slot(0), "parked": [], "given_up": []})).requested == {}
    assert "requested" not in json.loads(dump_state(GkgState(processed=slot(0))))
    assert load_state(json.dumps({"processed": slot(0), "requested": {"a": "x", "b": 5}})).requested == {"b": 5}


# --------------------------------------------------------------------------- the Dagster sensor, retries
def test_sensor_starts_another_run_with_a_new_run_key_when_the_first_one_never_landed(wired, monkeypatch):
    clock, g = wired
    g.published = {slot(0)}
    monkeypatch.setattr(sensors, "_is_landed", lambda s: False)
    result, cursor = run_sensor()                                         # tick 1: request, remembered
    assert [r.run_key for r in result] == [slot(0)] and cursor["requested"] == {slot(0): epoch(0)}
    clock["t"] = T0 + timedelta(minutes=50)
    result, cursor = run_sensor(json.dumps(cursor))                       # tick 2: nothing landed, retry
    assert [r.run_key for r in result] == [f"{slot(0)}@{epoch(50)}"]
    assert result[0].run_config["ops"]["bronze_gkg"]["config"] == {"timestamp": slot(0)}
    assert cursor["requested"] == {slot(0): epoch(50)}


def test_sensor_does_nothing_more_once_the_file_has_landed(wired, monkeypatch):
    clock, g = wired
    g.published = {slot(0)}
    monkeypatch.setattr(sensors, "_is_landed", lambda s: True)
    _, cursor = run_sensor()
    clock["t"] = T0 + timedelta(minutes=50)
    result, cursor = run_sensor(json.dumps(cursor))
    assert isinstance(result, SkipReason) and "requested" not in cursor


def test_sensor_survives_a_bucket_failure(wired, monkeypatch):
    clock, g = wired
    g.published = {slot(0)}

    def boom(s):
        raise RuntimeError("minio unreachable")
    monkeypatch.setattr(sensors, "_is_landed", boom)
    _, cursor = run_sensor()
    clock["t"] = T0 + timedelta(minutes=50)
    result, cursor = run_sensor(json.dumps(cursor))
    assert isinstance(result, SkipReason) and cursor["requested"] == {slot(0): epoch(0)}


def test_is_landed_tells_a_missing_file_from_a_broken_bucket(monkeypatch):
    from botocore.exceptions import ClientError

    class S3:
        def __init__(self, code):
            self.code = code

        def head_object(self, Bucket, Key):
            assert Bucket == "gdelt-landing" and Key == f"gkg/{slot(0)}.csv"
            if self.code is None:
                return {}
            raise ClientError({"Error": {"Code": self.code}}, "HeadObject")

    for code, expected in ((None, True), ("404", False), ("NoSuchKey", False)):
        monkeypatch.setattr(sensors, "s3_client", lambda c=code: S3(c))
        assert sensors._is_landed(slot(0)) is expected
    monkeypatch.setattr(sensors, "s3_client", lambda: S3("AccessDenied"))
    with pytest.raises(ClientError):
        sensors._is_landed(slot(0))


def test_when_gdelt_is_unreachable_for_the_normal_scan_the_bucket_is_not_asked_either():
    state = GkgState(processed=slot(-15), requested={slot(-60): epoch(-60)})
    bucket = Bucket()
    r = retry_tick(state, 0, Gdelt(down=True), bucket, latest=slot(0))
    assert r.error and bucket.asked == []
