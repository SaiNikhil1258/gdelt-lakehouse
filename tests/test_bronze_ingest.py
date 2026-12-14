"""Tests for the Bronze idempotency core (spark/jobs/bronze_ingest.py).

Re-running ingestion over the same files must never add rows. find_new_rows is the pure
anti-join that decides which rows of a batch are new; dedup_and_append only adds the
table read and the Iceberg write around it (covered by the Docker pipeline smoke test)."""
from bronze_ingest import MENTIONS_KEY, find_new_rows
from helpers import make_df

SCHEMA = "id long, sub int, val string"
DEFAULTS = dict(id=1, sub=0, val="a")


def df(spark, *rows):
    return make_df(spark, SCHEMA, DEFAULTS, rows)


def new_rows(spark, batch, existing, key=("id",), **kw):
    existing_keys = existing.select(*key).distinct()
    result = find_new_rows(batch, existing_keys, list(key), **kw)
    return sorted((r["id"], r["sub"], r["val"]) for r in result.collect())


def test_everything_is_new_when_the_table_is_empty(spark):
    got = new_rows(spark, df(spark, dict(id=1), dict(id=2)), df(spark))
    assert [r[0] for r in got] == [1, 2]


def test_reloading_the_same_batch_adds_nothing(spark):
    rows = [dict(id=1), dict(id=2)]
    assert new_rows(spark, df(spark, *rows), df(spark, *rows)) == []


def test_only_unseen_keys_are_returned(spark):
    got = new_rows(spark, df(spark, dict(id=2), dict(id=3)), df(spark, dict(id=1), dict(id=2)))
    assert [r[0] for r in got] == [3]


def test_a_row_with_a_null_key_is_still_recognised_on_reload(spark):
    """With a plain '=' join NULL never matches, so such a row would be appended on every run."""
    rows = [dict(id=None, val="x")]
    assert new_rows(spark, df(spark, *rows), df(spark, *rows)) == []


def test_a_null_key_row_is_new_the_first_time(spark):
    got = new_rows(spark, df(spark, dict(id=None)), df(spark, dict(id=1)))
    assert len(got) == 1


def test_composite_key_distinguishes_rows_that_share_part_of_it(spark):
    existing = df(spark, dict(id=1, sub=0))
    batch = df(spark, dict(id=1, sub=0), dict(id=1, sub=1))
    got = new_rows(spark, batch, existing, key=("id", "sub"))
    assert [(r[0], r[1]) for r in got] == [(1, 1)]


def test_null_in_one_part_of_a_composite_key_still_matches(spark):
    existing = df(spark, dict(id=1, sub=None))
    assert new_rows(spark, df(spark, dict(id=1, sub=None)), existing, key=("id", "sub")) == []


def test_existing_key_wins_even_when_the_content_differs(spark):
    """Insert-only: the copy already in the table is kept (verify_bronze exists to flag real collisions)."""
    got = new_rows(spark, df(spark, dict(id=1, val="new")), df(spark, dict(id=1, val="old")))
    assert got == []


def test_identical_rows_inside_one_batch_collapse_only_when_asked(spark):
    batch = df(spark, dict(id=1), dict(id=1))
    assert len(new_rows(spark, batch, df(spark), drop_exact_dupes=True)) == 1
    # without the flag the anti-join compares only against the table, so both copies pass through
    assert len(new_rows(spark, batch, df(spark))) == 2


def test_same_key_but_different_content_in_one_batch_is_kept_even_with_drop_exact_dupes(spark):
    batch = df(spark, dict(id=1, val="a"), dict(id=1, val="b"))
    assert len(new_rows(spark, batch, df(spark), drop_exact_dupes=True)) == 2


def test_empty_batch_returns_nothing(spark):
    assert new_rows(spark, df(spark), df(spark, dict(id=1))) == []


def test_mentions_key_includes_every_column_that_has_caused_collisions():
    # sentence + char offsets (same article, several sentences) and Confidence (seen 2026-09-01)
    for col in ("GLOBALEVENTID", "MentionIdentifier", "mention_ts", "SentenceID",
                "Actor1CharOffset", "Actor2CharOffset", "ActionCharOffset", "Confidence"):
        assert col in MENTIONS_KEY
