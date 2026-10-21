"""schemas.py (CSV column lists) and ddl.py (Iceberg tables) must agree.

ingest_*_batch builds the CSV read schema with
    [target_schema[col] for col in COLUMNS if col in target_schema.names]
so a column missing from the table is silently dropped and every later CSV column shifts one
position left, loading wrong values with no error. These tests make that mistake loud."""
import re

import pytest

import ddl
import schemas


class RecordingSpark:
    def __init__(self):
        self.statements = []

    def sql(self, statement):
        self.statements.append(statement)


def table_columns(create_fn, table):
    spark = RecordingSpark()
    create_fn(spark)
    create = next(s for s in spark.statements if f"local.bronze.{table}" in s and "CREATE TABLE" in s)
    body = create[create.index("(") + 1:create.index("USING iceberg")].rsplit(")", 1)[0]
    return [part.strip().split()[0] for part in body.split(",") if part.strip()]


CASES = [
    ("events", ddl.create_bronze_events_table, schemas.EVENTS_COLUMNS, 61, "date_added_ts"),
    ("mentions", ddl.create_bronze_mentions_table, schemas.MENTIONS_COLUMNS, 16, "mention_ts"),
    ("gkg", ddl.create_bronze_gkg_table, schemas.GKG_COLUMNS, 27, "gkg_ts"),
]


@pytest.mark.parametrize("table, create_fn, columns, expected_count, derived", CASES)
def test_every_csv_column_exists_in_the_bronze_table(table, create_fn, columns, expected_count, derived):
    in_table = table_columns(create_fn, table)
    assert [c for c in columns if c not in in_table] == []
    assert in_table == columns + [derived]        # same order, plus the one derived timestamp


@pytest.mark.parametrize("table, create_fn, columns, expected_count, derived", CASES)
def test_column_counts_match_the_gdelt_2_spec(table, create_fn, columns, expected_count, derived):
    assert len(columns) == expected_count
    assert len(set(columns)) == len(columns)


def test_partition_columns_exist():
    spark = RecordingSpark()
    ddl.create_all_bronze_tables(spark)
    for statement in spark.statements:
        match = re.search(r"PARTITIONED BY \(days\((\w+)\)\)", statement)
        if match:
            assert match.group(1) in statement.split("USING iceberg")[0]
