"""Tests for the Gold layer logic (spark/jobs/gold_aggregate.py) on tiny fixtures."""
from datetime import date

import pytest

from gold_aggregate import (
    PRUNE_MENTION_COUNTS_SQL,
    compute_bilateral_sentiment,
    compute_mention_counts,
    compute_state_conflict,
    merge_mention_counts,
)
from helpers import make_df

SILVER_SCHEMA = (
    "GLOBALEVENTID long, event_date date, Actor1CountryCode string, Actor2CountryCode string, "
    "GoldsteinScale double, AvgTone double, ActionGeo_CountryCode string, "
    "ActionGeo_ADM1Code string, conflict_severity string"
)
SILVER_DEFAULTS = dict(
    GLOBALEVENTID=1, event_date=date(2026, 9, 15), Actor1CountryCode=None,
    Actor2CountryCode=None, GoldsteinScale=0.0, AvgTone=0.0, ActionGeo_CountryCode=None,
    ActionGeo_ADM1Code=None, conflict_severity="Verbal Cooperation",
)

D15, D16 = date(2026, 9, 15), date(2026, 9, 16)


def silver(spark, *rows):
    return make_df(spark, SILVER_SCHEMA, SILVER_DEFAULTS, rows)


def bilateral_fixture(spark):
    return silver(
        spark,
        dict(GLOBALEVENTID=1, Actor1CountryCode="IND", Actor2CountryCode="USA", GoldsteinScale=2.0, AvgTone=1.0),
        dict(GLOBALEVENTID=2, Actor1CountryCode="USA", Actor2CountryCode="IND", GoldsteinScale=4.0, AvgTone=3.0),
        dict(GLOBALEVENTID=3, Actor1CountryCode="IND", Actor2CountryCode="IND"),                 # domestic
        dict(GLOBALEVENTID=4, Actor1CountryCode="USA", Actor2CountryCode="CHN",
             ActionGeo_CountryCode="IN"),                                                        # India not an actor
        dict(GLOBALEVENTID=5, Actor1CountryCode=None, Actor2CountryCode="IND"),                  # partner unknown
        dict(GLOBALEVENTID=6, event_date=D16, Actor1CountryCode="IND", Actor2CountryCode="PAK", GoldsteinScale=-6.0),
        dict(GLOBALEVENTID=7, Actor1CountryCode="IND", Actor2CountryCode=""),                    # empty partner
    )


# --------------------------------------------------------------------------- bilateral
def test_bilateral_only_counts_events_where_india_is_exactly_one_actor(spark):
    rows = {
        (r["event_date"], r["partner_country"]): r
        for r in compute_bilateral_sentiment(bilateral_fixture(spark)).collect()
    }
    assert set(rows) == {(D15, "USA"), (D16, "PAK")}

    usa = rows[(D15, "USA")]
    assert usa["event_count"] == 2
    assert usa["avg_goldstein"] == pytest.approx(3.0)
    assert usa["avg_tone"] == pytest.approx(2.0)

    pak = rows[(D16, "PAK")]
    assert pak["event_count"] == 1
    assert pak["avg_goldstein"] == pytest.approx(-6.0)


def test_bilateral_counts_add_up_to_the_qualifying_events(spark):
    total = sum(r["event_count"] for r in compute_bilateral_sentiment(bilateral_fixture(spark)).collect())
    assert total == 3      # events 1, 2 and 6


# --------------------------------------------------------------------------- state conflict
def test_state_conflict_only_counts_events_that_happened_in_india(spark):
    df = silver(
        spark,
        dict(GLOBALEVENTID=1, ActionGeo_CountryCode="IN", ActionGeo_ADM1Code="IN07",
             conflict_severity="Material Conflict", GoldsteinScale=-5.0),
        dict(GLOBALEVENTID=2, ActionGeo_CountryCode="IN", ActionGeo_ADM1Code="IN07",
             conflict_severity="Material Conflict", GoldsteinScale=-3.0),
        dict(GLOBALEVENTID=3, ActionGeo_CountryCode="IN", ActionGeo_ADM1Code="IN07",
             conflict_severity="Verbal Cooperation", GoldsteinScale=3.0),
        dict(GLOBALEVENTID=4, ActionGeo_CountryCode="US", ActionGeo_ADM1Code="USCA",
             Actor1CountryCode="IND"),                                    # India actor, foreign region
        dict(GLOBALEVENTID=5, ActionGeo_CountryCode="IN", ActionGeo_ADM1Code=None),   # no state known
    )
    rows = {
        (r["event_date"], r["adm1_code"], r["conflict_severity"]): r
        for r in compute_state_conflict(df).collect()
    }
    assert set(rows) == {
        (D15, "IN07", "Material Conflict"),
        (D15, "IN07", "Verbal Cooperation"),
    }
    conflict = rows[(D15, "IN07", "Material Conflict")]
    assert conflict["event_count"] == 2
    assert conflict["avg_goldstein"] == pytest.approx(-4.0)
    assert rows[(D15, "IN07", "Verbal Cooperation")]["event_count"] == 1


def test_state_conflict_output_columns_match_the_gold_table(spark):
    df = silver(spark, dict(ActionGeo_CountryCode="IN", ActionGeo_ADM1Code="IN07"))
    assert compute_state_conflict(df).columns == [
        "event_date", "adm1_code", "conflict_severity", "event_count", "avg_goldstein",
    ]


# --------------------------------------------------------------------------- mention counts
def test_mention_counts_are_full_totals_per_event(spark):
    mentions = make_df(
        spark,
        "GLOBALEVENTID long, MentionSourceName string, MentionDocTone double",
        dict(GLOBALEVENTID=1, MentionSourceName="a.com", MentionDocTone=0.0),
        [
            dict(GLOBALEVENTID=1, MentionSourceName="a.com", MentionDocTone=2.0),
            dict(GLOBALEVENTID=1, MentionSourceName="a.com", MentionDocTone=4.0),
            dict(GLOBALEVENTID=1, MentionSourceName="b.com", MentionDocTone=6.0),
            dict(GLOBALEVENTID=2, MentionSourceName="a.com", MentionDocTone=-1.0),
        ],
    )
    rows = {r["GLOBALEVENTID"]: r for r in compute_mention_counts(mentions).collect()}
    assert set(rows) == {1, 2}
    assert (rows[1]["total_mentions"], rows[1]["total_sources"]) == (3, 2)
    assert rows[1]["running_avg_tone"] == pytest.approx(4.0)
    assert (rows[2]["total_mentions"], rows[2]["total_sources"]) == (1, 1)
    assert rows[2]["running_avg_tone"] == pytest.approx(-1.0)


# --------------------------------------------------------------------------- mention-count upkeep
class RecordingSpark:
    """Silver comes from a real DataFrame; every SQL statement is recorded instead of run (no Iceberg here)."""

    def __init__(self, real):
        self.real, self.statements = real, []

    def table(self, name):
        assert name == "local.silver.mentions_enriched"
        return self.real.createDataFrame(
            [(1, "a", 1.0), (1, "b", 3.0), (2, "a", 2.0)],
            "GLOBALEVENTID long, MentionSourceName string, MentionDocTone double")

    def sql(self, statement):
        self.statements.append(" ".join(statement.split()))


def test_merge_is_followed_by_a_prune_of_events_silver_no_longer_has(spark):
    rec = RecordingSpark(spark)
    assert merge_mention_counts(rec) == 2                      # distinct events merged
    assert len(rec.statements) == 2
    assert rec.statements[0].startswith("MERGE INTO local.gold.india_event_mention_counts")
    assert rec.statements[1] == " ".join(PRUNE_MENTION_COUNTS_SQL.split())


def test_the_prune_statement_is_a_delete_keyed_on_the_event_id(spark):
    parsed = spark._jsparkSession.sessionState().sqlParser().parsePlan(PRUNE_MENTION_COUNTS_SQL)
    assert "Delete" in parsed.getClass().getSimpleName()
    sql = " ".join(PRUNE_MENTION_COUNTS_SQL.split())
    assert "NOT EXISTS" in sql and "local.silver.mentions_enriched" in sql and "s.GLOBALEVENTID = t.GLOBALEVENTID" in sql
