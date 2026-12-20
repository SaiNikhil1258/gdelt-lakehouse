from pyspark.sql import SparkSession, functions as F
from utils import partner_country

# The two daily tables are full recomputes, so they are replaced in one commit with
# overwrite(F.lit(True)). overwritePartitions() only replaces partitions that appear in the
# new data, so a month that no longer has any rows would keep its old rows forever.


def compute_bilateral_sentiment(events):
    """Silver events -> one row per (event_date, partner country). Only events where India
    is exactly one of the two actors count; the other actor is the partner."""
    return (
        events
        .withColumn(
            "partner_country",
            partner_country(F.col("Actor1CountryCode"), F.col("Actor2CountryCode")),
        )
        .filter(F.col("partner_country").isNotNull() & (F.col("partner_country") != ""))
        .groupBy("event_date", "partner_country")
        .agg(
            F.count("*").alias("event_count"),
            F.avg("GoldsteinScale").alias("avg_goldstein"),
            F.avg("AvgTone").alias("avg_tone"),
        )
    )


def compute_state_conflict(events):
    """Silver events -> one row per (event_date, Indian state, severity). Only events that
    happened in India count."""
    return (
        events
        .filter(
            (F.col("ActionGeo_CountryCode") == "IN") &
            F.col("ActionGeo_ADM1Code").isNotNull()
        )
        .groupBy("event_date", "ActionGeo_ADM1Code", "conflict_severity")
        .agg(
            F.count("*").alias("event_count"),
            F.avg("GoldsteinScale").alias("avg_goldstein"),
        )
        .withColumnRenamed("ActionGeo_ADM1Code", "adm1_code")
    )


def compute_mention_counts(mentions):
    """Silver mentions -> one row per event with its FULL current totals."""
    return (
        mentions
        .groupBy("GLOBALEVENTID")
        .agg(
            F.count("*").alias("total_mentions"),
            F.countDistinct("MentionSourceName").alias("total_sources"),
            F.avg("MentionDocTone").alias("running_avg_tone"),
        )
    )


def build_bilateral_sentiment(spark):
    gold = compute_bilateral_sentiment(spark.table("local.silver.events_india"))
    row_count = gold.count()
    gold.writeTo("local.gold.india_bilateral_sentiment_daily").overwrite(F.lit(True))
    return row_count


def build_state_conflict(spark):
    gold = compute_state_conflict(spark.table("local.silver.events_india"))
    row_count = gold.count()
    gold.writeTo("local.gold.india_state_conflict_daily").overwrite(F.lit(True))
    return row_count


# The MERGE below only adds and updates rows. An event that has left Silver (the retention job
# trims Bronze, Silver follows, and the event's mentions go with it) would stay in this table
# for ever, so after the MERGE the table is cut back to the events Silver still has mentions for.
PRUNE_MENTION_COUNTS_SQL = """
    DELETE FROM local.gold.india_event_mention_counts t
    WHERE NOT EXISTS (
        SELECT 1 FROM local.silver.mentions_enriched s WHERE s.GLOBALEVENTID = t.GLOBALEVENTID)
"""


def merge_mention_counts(spark):
    """Upsert against the FULL current total for each event -- not an additive
    delta. Silver is a full recompute, not incremental, so this MERGE must replace
    each event's totals rather than add to them, or re-running the pipeline would
    double-count on every run."""
    agg = compute_mention_counts(spark.table("local.silver.mentions_enriched"))
    agg.createOrReplaceTempView("mention_agg_source")

    spark.sql("""
        MERGE INTO local.gold.india_event_mention_counts t
        USING mention_agg_source s
        ON t.GLOBALEVENTID = s.GLOBALEVENTID
        WHEN MATCHED THEN UPDATE SET
            t.total_mentions    = s.total_mentions,
            t.total_sources     = s.total_sources,
            t.running_avg_tone  = s.running_avg_tone,
            t.last_updated_ts   = current_timestamp()
        WHEN NOT MATCHED THEN INSERT (
            GLOBALEVENTID, total_mentions, total_sources, running_avg_tone, last_updated_ts
        ) VALUES (
            s.GLOBALEVENTID, s.total_mentions, s.total_sources, s.running_avg_tone, current_timestamp()
        )
    """)
    spark.sql(PRUNE_MENTION_COUNTS_SQL)

    return agg.count()


def main():
    spark = SparkSession.builder.appName("gold-aggregate").getOrCreate()

    b = build_bilateral_sentiment(spark)
    print(f"gold.india_bilateral_sentiment_daily: {b} rows written")

    s = build_state_conflict(spark)
    print(f"gold.india_state_conflict_daily: {s} rows written")

    m = merge_mention_counts(spark)
    print(f"gold.india_event_mention_counts: merged against {m} distinct events")

    spark.stop()


if __name__ == "__main__":
    main()
