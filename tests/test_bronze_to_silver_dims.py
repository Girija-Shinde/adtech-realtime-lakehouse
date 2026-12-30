"""Offline unit tests for spark_jobs/bronze_to_silver_dims.py (no AWS or Glue needed)."""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from typing import Iterator

from pyspark.sql import SparkSession
from pyspark.sql import types as T
import pytest

from spark_jobs import bronze_to_silver_dims as dims


@pytest.fixture(scope="module")
def spark() -> Iterator[SparkSession]:
    session = (
        SparkSession.builder.appName("test-bronze-to-silver-dims")
        .master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()


BUDGET_BRONZE_SCHEMA = T.StructType(
    [
        T.StructField("budget_id", T.StringType(), False),
        T.StructField("campaign_id", T.StringType(), False),
        T.StructField("total_budget_usd", T.DecimalType(12, 2), False),
        T.StructField("daily_cap_usd", T.DecimalType(12, 2), False),
        T.StructField("currency", T.StringType(), False),
        T.StructField("updated_at", T.TimestampType(), False),
        T.StructField("ingested_at", T.TimestampType(), False),
        T.StructField("source_system", T.StringType(), False),
    ]
)

CAMPAIGN_BRONZE_SCHEMA = T.StructType(
    [
        T.StructField("campaign_id", T.StringType(), False),
        T.StructField("advertiser_id", T.StringType(), False),
        T.StructField("campaign_name", T.StringType(), False),
        T.StructField("pricing_model", T.StringType(), False),
        T.StructField("start_date", T.DateType(), False),
        T.StructField("end_date", T.DateType(), False),
        T.StructField("status", T.StringType(), False),
        T.StructField("created_at", T.TimestampType(), False),
        T.StructField("updated_at", T.TimestampType(), False),
        T.StructField("ingested_at", T.TimestampType(), False),
        T.StructField("source_system", T.StringType(), False),
    ]
)


def _ts(year: int, month: int, day: int, hour: int = 0) -> datetime:
    return datetime(year, month, day, hour, 0, 0, tzinfo=timezone.utc)


def test_prepare_scd1_source_keeps_latest_row(spark: SparkSession) -> None:
    from datetime import date

    rows = [
        (
            "cmp_001",
            "adv_001",
            "Launch",
            "CPM",
            date(2026, 1, 1),
            date(2026, 2, 1),
            "ACTIVE",
            _ts(2026, 1, 1),
            _ts(2026, 1, 2),
            _ts(2026, 1, 2, 1),
            "postgres",
        ),
        (
            "cmp_001",
            "adv_001",
            "Launch",
            "CPM",
            date(2026, 1, 1),
            date(2026, 2, 1),
            "PAUSED",
            _ts(2026, 1, 1),
            _ts(2026, 1, 5),
            _ts(2026, 1, 5, 1),
            "postgres",
        ),
    ]
    bronze_df = spark.createDataFrame(rows, schema=CAMPAIGN_BRONZE_SCHEMA)
    result = dims.prepare_scd1_source(
        bronze_df,
        pk_col="campaign_id",
        columns=dims.SCD1_TABLES["dim_campaigns"]["columns"],
    ).collect()

    assert len(result) == 1
    assert result[0]["status"] == "PAUSED"
    assert "source_system" not in result[0].asDict()


def test_scd1_counts_ignore_equal_updated_at(spark: SparkSession) -> None:
    from datetime import date

    rows = [
        (
            "cmp_001",
            "adv_001",
            "Launch",
            "CPM",
            date(2026, 1, 1),
            date(2026, 2, 1),
            "ACTIVE",
            _ts(2026, 1, 1),
            _ts(2026, 1, 2),
            _ts(2026, 1, 2, 1),
            "postgres",
        ),
    ]
    df = dims.prepare_scd1_source(
        spark.createDataFrame(rows, schema=CAMPAIGN_BRONZE_SCHEMA),
        "campaign_id",
        dims.SCD1_TABLES["dim_campaigns"]["columns"],
    )
    inserts, updates = dims._count_scd1_changes(df, df, "campaign_id")
    assert inserts == 0
    assert updates == 0


def test_prepare_scd2_multi_version_uses_lead_and_dedupes(spark: SparkSession) -> None:
    rows = [
        # v1 (duplicated across two Bronze loads)
        ("bgt_001", "cmp_001", Decimal("10000.00"), Decimal("500.00"), "USD", _ts(2026, 1, 2), _ts(2026, 1, 2, 1), "postgres"),
        ("bgt_001", "cmp_001", Decimal("10000.00"), Decimal("500.00"), "USD", _ts(2026, 1, 2), _ts(2026, 1, 3, 1), "postgres"),
        # No-op timestamp bump with identical dollar amounts (should collapse)
        ("bgt_001", "cmp_001", Decimal("10000.00"), Decimal("500.00"), "USD", _ts(2026, 1, 4), _ts(2026, 1, 4, 1), "postgres"),
        # v2 (real budget change)
        ("bgt_001", "cmp_001", Decimal("12500.00"), Decimal("600.00"), "USD", _ts(2026, 1, 10), _ts(2026, 1, 10, 1), "postgres"),
    ]
    bronze_df = spark.createDataFrame(rows, schema=BUDGET_BRONZE_SCHEMA)
    result = dims.prepare_scd2_budget_history(bronze_df).orderBy("effective_from").collect()

    assert len(result) == 2
    assert result[0]["total_budget_usd"] == Decimal("10000.00")
    assert result[0]["effective_to"] == result[1]["effective_from"]
    assert result[0]["is_current"] is False

    assert result[1]["total_budget_usd"] == Decimal("12500.00")
    assert result[1]["effective_to"] is None
    assert result[1]["is_current"] is True
    assert result[0]["budget_sk"] != result[1]["budget_sk"]


def test_scd2_staged_changes_rerun_and_late_rows_are_ignored(spark: SparkSession) -> None:
    rows = [
        ("bgt_001", "cmp_001", Decimal("10000.00"), Decimal("500.00"), "USD", _ts(2026, 1, 2), _ts(2026, 1, 2, 1), "postgres"),
        ("bgt_001", "cmp_001", Decimal("12500.00"), Decimal("600.00"), "USD", _ts(2026, 1, 10), _ts(2026, 1, 10, 1), "postgres"),
    ]
    prepared = dims.prepare_scd2_budget_history(spark.createDataFrame(rows, schema=BUDGET_BRONZE_SCHEMA))

    # Pretend Silver already contains v1 (closed) and v2 (current).
    existing_current = prepared.filter("is_current = true")
    existing_sks = prepared.select("budget_sk")

    # Add an older row (before v2) and a newer row with identical amounts — both must be ignored.
    extra_rows = rows + [
        ("bgt_001", "cmp_001", Decimal("9999.00"), Decimal("400.00"), "USD", _ts(2026, 1, 5), _ts(2026, 1, 12), "postgres"),
        ("bgt_001", "cmp_001", Decimal("12500.00"), Decimal("600.00"), "USD", _ts(2026, 1, 15), _ts(2026, 1, 15), "postgres"),
    ]
    reprocessed = dims.prepare_scd2_budget_history(spark.createDataFrame(extra_rows, schema=BUDGET_BRONZE_SCHEMA))
    staged = dims.build_scd2_staged_changes(reprocessed, existing_current, existing_sks).collect()

    assert staged == []


def test_scd2_staged_changes_closes_current_and_chains_multiple_new_versions(spark: SparkSession) -> None:
    initial_rows = [
        ("bgt_001", "cmp_001", Decimal("10000.00"), Decimal("500.00"), "USD", _ts(2026, 1, 2), _ts(2026, 1, 2, 1), "postgres"),
    ]
    initial_prepared = dims.prepare_scd2_budget_history(
        spark.createDataFrame(initial_rows, schema=BUDGET_BRONZE_SCHEMA)
    )

    later_rows = initial_rows + [
        ("bgt_001", "cmp_001", Decimal("12500.00"), Decimal("600.00"), "USD", _ts(2026, 1, 10), _ts(2026, 1, 10, 1), "postgres"),
        ("bgt_001", "cmp_001", Decimal("15000.00"), Decimal("750.00"), "USD", _ts(2026, 1, 20), _ts(2026, 1, 20, 1), "postgres"),
    ]
    later_prepared = dims.prepare_scd2_budget_history(
        spark.createDataFrame(later_rows, schema=BUDGET_BRONZE_SCHEMA)
    )

    staged = dims.build_scd2_staged_changes(
        prepared_df=later_prepared,
        existing_current_df=initial_prepared.filter("is_current = true"),
        existing_sks_df=initial_prepared.select("budget_sk"),
    ).collect()

    close_rows = [r for r in staged if r["merge_key"] is not None]
    insert_rows = sorted([r for r in staged if r["merge_key"] is None], key=lambda r: r["effective_from"])

    assert len(close_rows) == 1
    assert close_rows[0]["merge_key"] == "bgt_001"
    assert close_rows[0]["close_effective_to"] == insert_rows[0]["effective_from"]

    assert len(insert_rows) == 2
    assert insert_rows[0]["total_budget_usd"] == Decimal("12500.00")
    assert insert_rows[0]["effective_to"] == insert_rows[1]["effective_from"]
    assert insert_rows[0]["is_current"] is False

    assert insert_rows[1]["total_budget_usd"] == Decimal("15000.00")
    assert insert_rows[1]["effective_to"] is None
    assert insert_rows[1]["is_current"] is True


def test_configure_aws_env_prefers_profile_and_clears_static_keys() -> None:
    env = {
        "AWS_REGION": "ap-south-1",
        "AWS_PROFILE": "my-dev",
        "AWS_ACCESS_KEY_ID": "should-be-cleared",
        "AWS_SECRET_ACCESS_KEY": "should-be-cleared",
        "AWS_SESSION_TOKEN": "should-be-cleared",
    }
    info = dims.configure_aws_env(env)
    assert info == {"region": "ap-south-1", "auth_mode": "profile"}
    assert env["AWS_SDK_LOAD_CONFIG"] == "1"
    assert "AWS_ACCESS_KEY_ID" not in env
    assert "AWS_SECRET_ACCESS_KEY" not in env
    assert "AWS_SESSION_TOKEN" not in env


def test_configure_aws_env_keeps_env_keys_without_profile() -> None:
    env = {
        "AWS_REGION": "us-east-1",
        "AWS_ACCESS_KEY_ID": "dummy",
        "AWS_SECRET_ACCESS_KEY": "dummy",
    }
    info = dims.configure_aws_env(env)
    assert info == {"region": "us-east-1", "auth_mode": "default_env_or_chain"}
    assert env["AWS_ACCESS_KEY_ID"] == "dummy"
    assert env["AWS_DEFAULT_REGION"] == "us-east-1"


def test_validate_tables_rejects_unknown_table() -> None:
    with pytest.raises(ValueError, match="Unknown table"):
        dims.validate_tables(["dim_campaigns", "dim_fake"])
