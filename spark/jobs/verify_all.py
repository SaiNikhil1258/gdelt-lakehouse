"""Acceptance checks for the lakehouse over a date range.

Prints one PASS/FAIL line per check and exits 1 if anything fails, so the same script can
gate a backfill, a CI run or a monitoring job. Read-only.

Sections:
  COMPLETENESS    every day has the expected 15-minute slots; Bronze slots == landing files
  INTEGRITY       unique keys, no null keys/timestamps, malformed GKG rows within tolerance,
                  value ranges
  RECONCILIATION  Bronze -> Silver -> Gold tie out exactly
  QUALITY         GKG match rate above a threshold

The checks live in run_checks(), which returns structured results. The CLI below prints
them; the Dagster asset checks (dagster/gdelt_pipeline/verification.py) attach each result to
an asset. CHECK_SPECS lists every check id and the asset it belongs to; a test keeps that list
and run_checks() in step.

Not included yet: comparing raw landing-file line counts with Bronze row counts (needs a
read of every CSV; will be an opt-in --deep check once the checks below are proven).
"""
import argparse
import sys
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Callable, Dict, List, Optional, Sequence

from pyspark.sql import SparkSession, functions as F

from bronze_ingest import MENTIONS_KEY
from utils import partner_country

LANDING = "s3a://gdelt-landing"

COMPLETENESS = "COMPLETENESS"
INTEGRITY = "INTEGRITY"
RECONCILIATION = "RECONCILIATION"
QUALITY = "QUALITY"

# Logical table name -> table identifier. Tests pass their own mapping (temp views).
DEFAULT_TABLES = {
    "bronze_events": "local.bronze.events",
    "bronze_mentions": "local.bronze.mentions",
    "bronze_gkg": "local.bronze.gkg",
    "silver_events": "local.silver.events_india",
    "silver_mentions": "local.silver.mentions_enriched",
    "gold_bilateral": "local.gold.india_bilateral_sentiment_daily",
    "gold_state": "local.gold.india_state_conflict_daily",
    "gold_mentions": "local.gold.india_event_mention_counts",
}

# stream -> (timestamp column, key columns)
BRONZE_STREAMS = {
    "events": ("date_added_ts", ["GLOBALEVENTID"]),
    "mentions": ("mention_ts", MENTIONS_KEY),
    "gkg": ("gkg_ts", ["GKGRECORDID"]),
}

# (check id, Dagster asset the check is attached to). One entry per check run_checks() emits.
CHECK_SPECS = [
    ("events_slots_per_day", "bronze_events"),
    ("events_landing_matches_bronze", "bronze_events"),
    ("events_key_unique", "bronze_events"),
    ("events_no_null_keys", "bronze_events"),
    ("events_no_null_timestamp", "bronze_events"),
    ("events_values_in_range", "bronze_events"),
    ("mentions_slots_per_day", "bronze_mentions"),
    ("mentions_landing_matches_bronze", "bronze_mentions"),
    ("mentions_key_unique", "bronze_mentions"),
    ("mentions_no_null_keys", "bronze_mentions"),
    ("mentions_no_null_timestamp", "bronze_mentions"),
    ("gkg_slots_per_day", "bronze_gkg"),
    ("gkg_landing_matches_bronze", "bronze_gkg"),
    ("gkg_key_unique", "bronze_gkg"),
    ("gkg_no_null_keys", "bronze_gkg"),
    ("gkg_null_timestamp_within_tolerance", "bronze_gkg"),
    ("gkg_malformed_id_within_tolerance", "bronze_gkg"),
    ("silver_events_match_bronze", "silver_events_india"),
    ("silver_mentions_match_bronze", "silver_mentions_enriched"),
    ("silver_mentions_have_events", "silver_mentions_enriched"),
    ("silver_gkg_match_rate", "silver_mentions_enriched"),
    ("gold_bilateral_ties_to_silver", "gold_bilateral_sentiment"),
    ("gold_state_ties_to_silver", "gold_state_conflict"),
    ("gold_mention_total_ties_to_silver", "gold_mention_counts"),
    ("gold_one_row_per_event", "gold_mention_counts"),
]


@dataclass(frozen=True)
class CheckResult:
    check_id: str
    asset: str
    section: str
    name: str
    ok: bool
    detail: str = ""


class Report:
    def __init__(self, echo: bool = True):
        self.results: List[CheckResult] = []
        self.echo = echo
        self._asset_of = dict(CHECK_SPECS)

    def section(self, title: str):
        if self.echo:
            print(f"=== {title} ===", flush=True)

    def check(self, check_id: str, section: str, name: str, ok: bool, detail: str = ""):
        self.results.append(CheckResult(check_id, self._asset_of[check_id], section, name, bool(ok), detail))
        if self.echo:
            print(f"{'PASS' if ok else 'FAIL'}  {name}" + (f"  -- {detail}" if detail else ""), flush=True)


def india_condition():
    return (
        (F.col("ActionGeo_CountryCode") == "IN")
        | (F.col("Actor1CountryCode") == "IND")
        | (F.col("Actor2CountryCode") == "IND")
    )


def day_range(start: datetime, end: datetime) -> List[str]:
    days, d = [], start
    while d <= end:
        days.append(d.strftime("%Y%m%d"))
        d += timedelta(days=1)
    return days


def bronze_slots_by_day(spark, table: str, ts_col: str, start_ts: str, end_ts: str) -> dict:
    rows = spark.sql(f"""
        SELECT date({ts_col}) AS day, COUNT(DISTINCT {ts_col}) AS slots
        FROM {table}
        WHERE {ts_col} >= TIMESTAMP '{start_ts}' AND {ts_col} < TIMESTAMP '{end_ts}'
        GROUP BY 1
    """).collect()
    return {r["day"].strftime("%Y%m%d"): r["slots"] for r in rows}


def landing_files_by_day(spark, stream: str) -> dict:
    path = spark._jvm.org.apache.hadoop.fs.Path(f"{LANDING}/{stream}/")
    fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
    counts = {}
    for status in fs.listStatus(path):
        name = status.getPath().getName()          # e.g. 20260901000000.csv
        if len(name) >= 8 and name[:8].isdigit():
            counts[name[:8]] = counts.get(name[:8], 0) + 1
    return counts


def run_checks(
    spark,
    days: Sequence[str],
    *,
    tables: Optional[Dict[str, str]] = None,
    landing_counter: Optional[Callable] = None,
    slots_per_day: int = 96,
    max_missing_slots: int = 0,
    max_malformed_gkg: int = 10,
    min_match_rate: float = 0.95,
    echo: bool = True,
) -> List[CheckResult]:
    """Run every check for the given days (YYYYMMDD strings, consecutive, ascending).

    Only the COMPLETENESS checks look at the day range; the others read whole tables."""
    T = {**DEFAULT_TABLES, **(tables or {})}
    count_landing = landing_counter or (lambda stream: landing_files_by_day(spark, stream))
    start = datetime.strptime(days[0], "%Y%m%d")
    end = datetime.strptime(days[-1], "%Y%m%d")
    start_ts = start.strftime("%Y-%m-%d %H:%M:%S")
    end_ts = (end + timedelta(days=1)).strftime("%Y-%m-%d %H:%M:%S")
    report = Report(echo)

    report.section(f"COMPLETENESS ({days[0]} -> {days[-1]}, {len(days)} days)")
    for stream, (ts_col, _key) in BRONZE_STREAMS.items():
        by_day = bronze_slots_by_day(spark, T[f"bronze_{stream}"], ts_col, start_ts, end_ts)
        short = {x: by_day.get(x, 0) for x in days if by_day.get(x, 0) < slots_per_day}
        extra = {x: by_day[x] for x in days if by_day.get(x, 0) > slots_per_day}
        missing = sum(slots_per_day - n for n in short.values())
        ok = missing <= max_missing_slots and not extra
        detail = f"{len(days) - len(short)}/{len(days)} full days, {missing} slots missing"
        if short:
            detail += f", short days (first 5): {list(short.items())[:5]}"
        if extra:
            detail += f", days with too many slots: {list(extra.items())[:5]}"
        report.check(f"{stream}_slots_per_day", COMPLETENESS,
                     f"{stream}: every day has {slots_per_day} slots", ok, detail)

        landing = count_landing(stream)
        diff = {x: (landing.get(x, 0), by_day.get(x, 0)) for x in days
                if landing.get(x, 0) != by_day.get(x, 0)}
        detail = "all days match" if not diff else \
            f"{len(diff)} days differ (day: (landing, bronze)), first 5: {list(diff.items())[:5]}"
        report.check(f"{stream}_landing_matches_bronze", COMPLETENESS,
                     f"{stream}: landing files == Bronze slots per day", not diff, detail)

    report.section("INTEGRITY")
    for stream, (ts_col, key) in BRONZE_STREAMS.items():
        df = spark.table(T[f"bronze_{stream}"])
        total = df.count()
        distinct = df.select(*key).distinct().count()
        report.check(f"{stream}_key_unique", INTEGRITY, f"{stream}: key is unique", total == distinct,
                     f"total={total} distinct={distinct}")
        nulls = df.filter(" OR ".join(f"{c} IS NULL" for c in key)).count()
        report.check(f"{stream}_no_null_keys", INTEGRITY, f"{stream}: no NULL key columns", nulls == 0,
                     f"null_key_rows={nulls}")

    for stream in ("events", "mentions"):
        ts_col = BRONZE_STREAMS[stream][0]
        n = spark.table(T[f"bronze_{stream}"]).filter(F.col(ts_col).isNull()).count()
        report.check(f"{stream}_no_null_timestamp", INTEGRITY, f"{stream}: no NULL {ts_col}", n == 0,
                     f"null_rows={n}")

    gkg = spark.table(T["bronze_gkg"])
    null_ts = gkg.filter(F.col("gkg_ts").isNull()).count()
    report.check("gkg_null_timestamp_within_tolerance", INTEGRITY, "gkg: NULL gkg_ts within tolerance",
                 null_ts <= max_malformed_gkg, f"null_ts_rows={null_ts}, tolerance={max_malformed_gkg}")
    malformed = gkg.filter(~F.col("GKGRECORDID").rlike("^[0-9]{14}-")).count()
    report.check("gkg_malformed_id_within_tolerance", INTEGRITY,
                 "gkg: malformed GKGRECORDID within tolerance", malformed <= max_malformed_gkg,
                 f"malformed_ids={malformed}, tolerance={max_malformed_gkg} "
                 f"(assumes ids look like 14 digits + '-')")

    out_of_range = spark.table(T["bronze_events"]).filter(
        (F.col("GoldsteinScale") < -10) | (F.col("GoldsteinScale") > 10)
        | (F.col("QuadClass").isNull() | ~F.col("QuadClass").isin(1, 2, 3, 4))
        | (F.abs(F.col("AvgTone")) > 100)
        | (F.col("ActionGeo_Lat") < -90) | (F.col("ActionGeo_Lat") > 90)
        | (F.col("ActionGeo_Long") < -180) | (F.col("ActionGeo_Long") > 180)
    ).count()
    report.check("events_values_in_range", INTEGRITY,
                 "events: GoldsteinScale/QuadClass/AvgTone/lat/long in range", out_of_range == 0,
                 f"out_of_range_rows={out_of_range}")

    report.section("RECONCILIATION")
    bronze_india_ids = (
        spark.table(T["bronze_events"])
        .filter(india_condition())
        .filter(F.col("SOURCEURL").isNotNull() & F.col("GLOBALEVENTID").isNotNull())
        .select("GLOBALEVENTID").distinct()
    )
    silver_events = spark.table(T["silver_events"])
    silver_mentions = spark.table(T["silver_mentions"])

    expected = bronze_india_ids.count()
    actual = silver_events.count()
    report.check("silver_events_match_bronze", RECONCILIATION,
                 "Bronze -> Silver: events_india rows == India events in Bronze", expected == actual,
                 f"bronze_india_events={expected} silver={actual}")

    expected_pairs = (
        spark.table(T["bronze_mentions"])
        .join(F.broadcast(bronze_india_ids), "GLOBALEVENTID", "inner")
        .select("GLOBALEVENTID", "MentionIdentifier").distinct().count()
    )
    actual = silver_mentions.count()
    report.check("silver_mentions_match_bronze", RECONCILIATION,
                 "Bronze -> Silver: mentions_enriched rows == distinct (event, article) pairs",
                 expected_pairs == actual, f"bronze_pairs={expected_pairs} silver={actual}")

    orphans = silver_mentions.join(silver_events.select("GLOBALEVENTID"), "GLOBALEVENTID", "left_anti").count()
    report.check("silver_mentions_have_events", RECONCILIATION,
                 "Silver: every mention belongs to a Silver event", orphans == 0,
                 f"orphan_mentions={orphans}")

    partner = partner_country(F.col("Actor1CountryCode"), F.col("Actor2CountryCode"))
    expected = silver_events.filter(partner.isNotNull() & (partner != "")).count()
    actual = spark.table(T["gold_bilateral"]).agg(F.sum("event_count")).first()[0] or 0
    report.check("gold_bilateral_ties_to_silver", RECONCILIATION,
                 "Silver -> Gold: bilateral event_count sums to the Silver rows it covers",
                 expected == actual, f"silver_rows={expected} gold_sum={actual}")

    expected = silver_events.filter(
        (F.col("ActionGeo_CountryCode") == "IN") & F.col("ActionGeo_ADM1Code").isNotNull()
    ).count()
    actual = spark.table(T["gold_state"]).agg(F.sum("event_count")).first()[0] or 0
    report.check("gold_state_ties_to_silver", RECONCILIATION,
                 "Silver -> Gold: state-conflict event_count sums to the Silver rows it covers",
                 expected == actual, f"silver_rows={expected} gold_sum={actual}")

    gold_mentions = spark.table(T["gold_mentions"])
    expected = silver_mentions.count()
    actual = gold_mentions.agg(F.sum("total_mentions")).first()[0] or 0
    report.check("gold_mention_total_ties_to_silver", RECONCILIATION,
                 "Silver -> Gold: total_mentions sums to Silver mention rows", expected == actual,
                 f"silver_rows={expected} gold_sum={actual}")

    expected = silver_mentions.select("GLOBALEVENTID").distinct().count()
    actual = gold_mentions.count()
    report.check("gold_one_row_per_event", RECONCILIATION,
                 "Silver -> Gold: one mention-count row per event", expected == actual,
                 f"silver_events_with_mentions={expected} gold_rows={actual}")

    report.section("QUALITY")
    total = silver_mentions.count()
    matched = silver_mentions.filter(F.col("V2Themes").isNotNull()).count()
    rate = matched / total if total else 0.0
    report.check("silver_gkg_match_rate", QUALITY, "Silver: GKG match rate above threshold",
                 rate >= min_match_rate,
                 f"match_rate={rate:.1%} threshold={min_match_rate:.0%} ({matched}/{total})")

    return report.results


def main():
    parser = argparse.ArgumentParser(description="Lakehouse acceptance checks.")
    parser.add_argument("--start-date", default="20260901", help="YYYYMMDD, inclusive")
    parser.add_argument("--end-date", default="20260930", help="YYYYMMDD, inclusive")
    parser.add_argument("--slots-per-day", type=int, default=96)
    parser.add_argument("--max-missing-slots", type=int, default=0,
                        help="Total missing slots tolerated per stream (GDELT-side gaps).")
    parser.add_argument("--max-malformed-gkg", type=int, default=10,
                        help="Tolerated GKG rows with a malformed record id / NULL timestamp.")
    parser.add_argument("--min-match-rate", type=float, default=0.95,
                        help="Minimum share of Silver mentions that found a GKG record.")
    args = parser.parse_args()

    start = datetime.strptime(args.start_date, "%Y%m%d")
    end = datetime.strptime(args.end_date, "%Y%m%d")
    if start > end:
        parser.error("--start-date cannot be after --end-date")

    spark = (
        SparkSession.builder.appName("verify-all")
        .config("spark.executor.memory", "4g")
        .getOrCreate()
    )
    results = run_checks(
        spark, day_range(start, end),
        slots_per_day=args.slots_per_day,
        max_missing_slots=args.max_missing_slots,
        max_malformed_gkg=args.max_malformed_gkg,
        min_match_rate=args.min_match_rate,
    )

    failed = [r.name for r in results if not r.ok]
    print()
    print("=" * 60)
    print(f"SUMMARY: {len(results) - len(failed)} passed, {len(failed)} failed")
    for name in failed:
        print(f"  FAILED: {name}")
    print("=" * 60)

    spark.stop()
    if failed:
        sys.exit(1)


if __name__ == "__main__":
    main()
