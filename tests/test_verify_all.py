"""Tests for run_checks() in spark/jobs/verify_all.py.

A tiny, internally consistent lakehouse is built from temp views (one day, 4 slots). It must
pass every check; then each test breaks one thing and asserts the matching check, and only
that one, goes red."""
import uuid
from datetime import datetime

import pytest

import verify_all
from helpers import make_df

DAY = "20261001"
DAYS = [DAY]
SLOTS = 4                       # 00:00, 00:15, 00:30, 00:45 -> keeps fixtures small

EVENTS_SCHEMA = ("GLOBALEVENTID long, SOURCEURL string, date_added_ts timestamp, "
                 "ActionGeo_CountryCode string, Actor1CountryCode string, Actor2CountryCode string, "
                 "ActionGeo_ADM1Code string, GoldsteinScale double, QuadClass int, AvgTone double, "
                 "ActionGeo_Lat double, ActionGeo_Long double")
MENTIONS_SCHEMA = ("GLOBALEVENTID long, MentionIdentifier string, mention_ts timestamp, SentenceID int, "
                   "Actor1CharOffset int, Actor2CharOffset int, ActionCharOffset int, Confidence int")
GKG_SCHEMA = "GKGRECORDID string, gkg_ts timestamp"


def ts(minute):
    return datetime(2026, 10, 1, 0, minute)


EVENT_DEFAULTS = dict(SOURCEURL="http://x", ActionGeo_CountryCode="IN", Actor1CountryCode=None,
                      Actor2CountryCode=None, ActionGeo_ADM1Code="IN07", GoldsteinScale=1.0, QuadClass=1,
                      AvgTone=0.0, ActionGeo_Lat=20.0, ActionGeo_Long=78.0)
MENTION_DEFAULTS = dict(SentenceID=1, Actor1CharOffset=0, Actor2CharOffset=0, ActionCharOffset=0, Confidence=50)

# Events 1, 2 and 4 are India events (4 has no actors, so no partner country); 3 is not India.
BRONZE_EVENTS = [
    dict(GLOBALEVENTID=1, date_added_ts=ts(0), Actor1CountryCode="IND", Actor2CountryCode="USA"),
    dict(GLOBALEVENTID=2, date_added_ts=ts(15), Actor1CountryCode="IND", Actor2CountryCode="CHN",
         ActionGeo_ADM1Code="IN10"),
    dict(GLOBALEVENTID=3, date_added_ts=ts(30), ActionGeo_CountryCode="US", Actor1CountryCode="USA",
         Actor2CountryCode="FRA", ActionGeo_ADM1Code="US01"),
    dict(GLOBALEVENTID=4, date_added_ts=ts(45)),
]
BRONZE_MENTIONS = [
    dict(GLOBALEVENTID=1, MentionIdentifier="A", mention_ts=ts(0)),
    dict(GLOBALEVENTID=1, MentionIdentifier="B", mention_ts=ts(15)),
    dict(GLOBALEVENTID=2, MentionIdentifier="A", mention_ts=ts(30)),
    dict(GLOBALEVENTID=3, MentionIdentifier="A", mention_ts=ts(45)),
]
BRONZE_GKG = [dict(GKGRECORDID=f"{DAY}{m:02d}0000-{i}", gkg_ts=ts(m)) for i, m in enumerate((0, 15, 30, 45))]
SILVER_EVENTS = [dict(GLOBALEVENTID=g, **{k: v for k, v in e.items()
                                          if k in ("ActionGeo_CountryCode", "Actor1CountryCode",
                                                   "Actor2CountryCode", "ActionGeo_ADM1Code")})
                 for g, e in ((1, BRONZE_EVENTS[0]), (2, BRONZE_EVENTS[1]), (4, BRONZE_EVENTS[3]))]
SILVER_MENTIONS = [dict(GLOBALEVENTID=1, MentionIdentifier="A", V2Themes="T"),
                   dict(GLOBALEVENTID=1, MentionIdentifier="B", V2Themes="T"),
                   dict(GLOBALEVENTID=2, MentionIdentifier="A", V2Themes="T")]
GOLD_MENTIONS = [dict(GLOBALEVENTID=1, total_mentions=2), dict(GLOBALEVENTID=2, total_mentions=1)]


def build(spark, **overrides):
    """Create temp views for every table and return the {logical name: view name} mapping.
    `overrides` replaces the rows of a table, e.g. bronze_events=[...]."""
    tag = uuid.uuid4().hex[:8]
    data = {
        "bronze_events": (EVENTS_SCHEMA, EVENT_DEFAULTS, BRONZE_EVENTS),
        "bronze_mentions": (MENTIONS_SCHEMA, MENTION_DEFAULTS, BRONZE_MENTIONS),
        "bronze_gkg": (GKG_SCHEMA, {}, BRONZE_GKG),
        "silver_events": ("GLOBALEVENTID long, ActionGeo_CountryCode string, Actor1CountryCode string, "
                          "Actor2CountryCode string, ActionGeo_ADM1Code string",
                          dict(ActionGeo_CountryCode="IN", Actor1CountryCode=None, Actor2CountryCode=None,
                               ActionGeo_ADM1Code="IN07"), SILVER_EVENTS),
        "silver_mentions": ("GLOBALEVENTID long, MentionIdentifier string, V2Themes string", {},
                            SILVER_MENTIONS),
        "gold_bilateral": ("event_count long", {}, [dict(event_count=1), dict(event_count=1)]),
        "gold_state": ("event_count long", {}, [dict(event_count=2), dict(event_count=1)]),
        "gold_mentions": ("GLOBALEVENTID long, total_mentions long", {}, GOLD_MENTIONS),
    }
    names = {}
    for logical, (schema, defaults, rows) in data.items():
        rows = overrides.get(logical, rows)
        # an empty list needs the schema spelled out, which make_df does
        make_df(spark, schema, defaults, rows).createOrReplaceTempView(f"{logical}_{tag}")
        names[logical] = f"{logical}_{tag}"
    return names


def landing(per_stream=None):
    counts = {"events": SLOTS, "mentions": SLOTS, "gkg": SLOTS}
    counts.update(per_stream or {})
    return lambda stream: {DAY: counts[stream]} if counts[stream] else {}


def run(spark, tables=None, landing_counter=None, **kwargs):
    results = verify_all.run_checks(
        spark, DAYS, tables=tables or build(spark), landing_counter=landing_counter or landing(),
        slots_per_day=SLOTS, echo=False, **kwargs)
    return {r.check_id: r for r in results}


def failed(results):
    return sorted(cid for cid, r in results.items() if not r.ok)


# --------------------------------------------------------------------------- baseline
def test_a_consistent_lakehouse_passes_every_check(spark):
    results = run(spark)
    assert failed(results) == [], {c: r.detail for c, r in results.items() if not r.ok}


def test_check_specs_and_run_checks_list_exactly_the_same_checks(spark):
    results = run(spark)
    assert set(results) == {cid for cid, _ in verify_all.CHECK_SPECS}
    assert len(verify_all.CHECK_SPECS) == len(set(cid for cid, _ in verify_all.CHECK_SPECS))


def test_every_check_is_attached_to_an_asset_that_exists_in_the_pipeline():
    from dagster import AssetKey
    from gdelt_pipeline.definitions import defs
    keys = defs.get_repository_def().asset_graph.all_asset_keys
    for check_id, asset in verify_all.CHECK_SPECS:
        assert AssetKey(asset) in keys, f"{check_id} -> {asset}"


def test_results_carry_the_section_and_a_readable_name(spark):
    r = run(spark)["silver_gkg_match_rate"]
    assert (r.section, r.asset) == (verify_all.QUALITY, "silver_mentions_enriched")
    assert "match rate" in r.name and "100.0%" in r.detail


# --------------------------------------------------------------------------- completeness
def test_a_missing_bronze_slot_fails_the_slot_check_and_the_landing_comparison(spark):
    events = [e for e in BRONZE_EVENTS if e["GLOBALEVENTID"] != 4]          # slot 00:45 gone
    results = run(spark, build(spark, bronze_events=events))
    assert "events_slots_per_day" in failed(results)
    assert "1 slots missing" in results["events_slots_per_day"].detail


def test_missing_slots_can_be_tolerated_for_gdelt_side_gaps(spark):
    events = [e for e in BRONZE_EVENTS if e["GLOBALEVENTID"] != 4]
    results = run(spark, build(spark, bronze_events=events), landing_counter=landing({"events": 3}),
                  max_missing_slots=1)
    assert "events_slots_per_day" not in failed(results)


def test_a_file_that_landed_but_never_reached_bronze_is_caught(spark):
    results = run(spark, landing_counter=landing({"mentions": SLOTS + 1}))
    assert failed(results) == ["mentions_landing_matches_bronze"]
    assert "(5, 4)" in results["mentions_landing_matches_bronze"].detail


def test_too_many_slots_in_a_day_fail(spark):
    extra = BRONZE_GKG + [dict(GKGRECORDID=f"{DAY}000500-9", gkg_ts=ts(5))]
    results = run(spark, build(spark, bronze_gkg=extra), landing_counter=landing({"gkg": SLOTS + 1}))
    assert failed(results) == ["gkg_slots_per_day"]
    assert "too many slots" in results["gkg_slots_per_day"].detail


# --------------------------------------------------------------------------- integrity
def test_duplicate_event_key_fails_uniqueness_and_the_reconciliation_that_counts_it(spark):
    dup = BRONZE_EVENTS + [dict(BRONZE_EVENTS[0])]
    results = run(spark, build(spark, bronze_events=dup))
    assert "events_key_unique" in failed(results)
    assert "total=5 distinct=4" in results["events_key_unique"].detail


def test_null_key_and_null_timestamp_are_reported(spark):
    broken = BRONZE_MENTIONS + [dict(GLOBALEVENTID=None, MentionIdentifier="Z", mention_ts=None)]
    failures = failed(run(spark, build(spark, bronze_mentions=broken)))
    assert "mentions_no_null_keys" in failures and "mentions_no_null_timestamp" in failures


@pytest.mark.parametrize("column, value", [
    ("GoldsteinScale", 11.0), ("QuadClass", 7), ("QuadClass", None), ("AvgTone", 150.0),
    ("ActionGeo_Lat", 95.0), ("ActionGeo_Long", -200.0),
])
def test_out_of_range_event_values_fail(spark, column, value):
    events = [dict(e) for e in BRONZE_EVENTS]
    events[2][column] = value
    assert "events_values_in_range" in failed(run(spark, build(spark, bronze_events=events)))


def test_gkg_malformed_ids_are_tolerated_up_to_the_limit(spark):
    bad = BRONZE_GKG + [dict(GKGRECORDID="garbage", gkg_ts=ts(0))]
    tables = build(spark, bronze_gkg=bad)
    assert "gkg_malformed_id_within_tolerance" not in failed(run(spark, tables, max_malformed_gkg=1))
    assert "gkg_malformed_id_within_tolerance" in failed(run(spark, tables, max_malformed_gkg=0))


def test_gkg_null_timestamps_are_tolerated_up_to_the_limit(spark):
    bad = BRONZE_GKG + [dict(GKGRECORDID=f"{DAY}000000-8", gkg_ts=None)]
    tables = build(spark, bronze_gkg=bad)
    assert "gkg_null_timestamp_within_tolerance" not in failed(run(spark, tables, max_malformed_gkg=1))
    assert "gkg_null_timestamp_within_tolerance" in failed(run(spark, tables, max_malformed_gkg=0))


# --------------------------------------------------------------------------- reconciliation
def test_silver_missing_an_india_event_fails_the_bronze_to_silver_event_check(spark):
    results = run(spark, build(spark, silver_events=SILVER_EVENTS[:2]))
    assert "silver_events_match_bronze" in failed(results)
    assert "bronze_india_events=3 silver=2" in results["silver_events_match_bronze"].detail


def test_silver_missing_a_mention_fails_the_mention_pair_check(spark):
    assert "silver_mentions_match_bronze" in failed(run(spark, build(spark, silver_mentions=SILVER_MENTIONS[:2])))


def test_mention_without_a_silver_event_is_an_orphan(spark):
    orphan = SILVER_MENTIONS + [dict(GLOBALEVENTID=99, MentionIdentifier="A", V2Themes="T")]
    results = run(spark, build(spark, silver_mentions=orphan))
    assert "silver_mentions_have_events" in failed(results)
    assert "orphan_mentions=1" in results["silver_mentions_have_events"].detail


def test_gold_bilateral_total_that_drifts_from_silver_fails(spark):
    assert failed(run(spark, build(spark, gold_bilateral=[dict(event_count=1)]))) == ["gold_bilateral_ties_to_silver"]


def test_gold_state_total_that_drifts_from_silver_fails(spark):
    assert failed(run(spark, build(spark, gold_state=[dict(event_count=5)]))) == ["gold_state_ties_to_silver"]


def test_gold_mention_total_that_drifts_from_silver_fails(spark):
    gold = [dict(GLOBALEVENTID=1, total_mentions=2), dict(GLOBALEVENTID=2, total_mentions=5)]
    assert failed(run(spark, build(spark, gold_mentions=gold))) == ["gold_mention_total_ties_to_silver"]


def test_gold_missing_an_event_row_fails_the_one_row_per_event_check(spark):
    gold = [dict(GLOBALEVENTID=1, total_mentions=3)]               # event 2 has no row, total still ties
    assert failed(run(spark, build(spark, gold_mentions=gold))) == ["gold_one_row_per_event"]


def test_empty_gold_tables_count_as_zero_not_as_a_crash(spark):
    tables = build(spark, gold_bilateral=[], gold_state=[], gold_mentions=[])
    assert set(failed(run(spark, tables))) == {
        "gold_bilateral_ties_to_silver", "gold_state_ties_to_silver",
        "gold_mention_total_ties_to_silver", "gold_one_row_per_event"}


# --------------------------------------------------------------------------- quality
def test_low_gkg_match_rate_fails_and_the_threshold_is_adjustable(spark):
    unmatched = [dict(m, V2Themes=None) for m in SILVER_MENTIONS[:2]] + SILVER_MENTIONS[2:]   # 1/3 matched
    tables = build(spark, silver_mentions=unmatched)
    assert failed(run(spark, tables)) == ["silver_gkg_match_rate"]
    assert failed(run(spark, tables, min_match_rate=0.3)) == []


def test_match_rate_with_no_mentions_fails_instead_of_dividing_by_zero(spark):
    tables = build(spark, silver_mentions=[], bronze_mentions=[], gold_mentions=[])
    assert "silver_gkg_match_rate" in failed(run(spark, tables))
