
"""Delete Bronze rows older than a cut-off date (UTC). Dry run unless --yes is given."""

import argparse

import re



from pyspark.sql import SparkSession



TABLES = {

    "bronze.events": "date_added_ts",

    "bronze.mentions": "mention_ts",

    "bronze.gkg": "gkg_ts",

}





def main():

    p = argparse.ArgumentParser()

    p.add_argument("cutoff", help="YYYY-MM-DD: rows strictly before this UTC date are deleted")

    p.add_argument("--yes", action="store_true", help="actually delete (default is a dry run)")

    a = p.parse_args()

    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", a.cutoff):

        raise SystemExit("cutoff must look like 2026-10-01")



    spark = SparkSession.builder.appName("delete-before").getOrCreate()

    spark.conf.set("spark.sql.session.timeZone", "UTC")

    literal = f"TIMESTAMP '{a.cutoff} 00:00:00'"



    for table, col in TABLES.items():

        total = spark.sql(f"SELECT COUNT(*) AS n FROM local.{table}").first()["n"]

        old = spark.sql(f"SELECT COUNT(*) AS n FROM local.{table} WHERE {col} < {literal}").first()["n"]

        print(f"{table:16s} total={total:>12,} older_than_{a.cutoff}={old:>12,} keep={total - old:>12,}")

        if a.yes and old:

            spark.sql(f"DELETE FROM local.{table} WHERE {col} < {literal}")

            left = spark.sql(f"SELECT COUNT(*) AS n FROM local.{table}").first()["n"]

            print(f"{'':16s} deleted -> {left:,} rows remain")

    if not a.yes:

        print("DRY RUN: nothing deleted. Add --yes to delete.")





if __name__ == "__main__":

    main()

