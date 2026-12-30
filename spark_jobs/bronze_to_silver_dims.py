"""Load our 5 Bronze Parquet tables from S3 into Apache Iceberg V2 Silver tables.

Uses local PySpark for compute and AWS Glue Data Catalog (adtech_silver) as the
free table catalog—no EMR or Glue ETL jobs.

Usage:
    uv run python spark_jobs/bronze_to_silver_dims.py --dry-run
    uv run python spark_jobs/bronze_to_silver_dims.py
    uv run python spark_jobs/bronze_to_silver_dims.py --tables dim_campaigns dim_campaign_budgets
"""

from __future__ import annotations

import argparse
import os
from typing import Any

from dotenv import load_dotenv
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

CATALOG_NAME = "glue_catalog"
BRONZE_PREFIX = "bronze"
ICEBERG_PACKAGES = ",".join(
    [
        "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1",
        "org.apache.iceberg:iceberg-aws-bundle:1.6.1",
        "org.apache.hadoop:hadoop-aws:3.3.4",
    ]
)

SCD1_TABLES: dict[str, dict[str, Any]] = {
    "dim_advertisers": {
        "bronze_table": "advertisers",
        "pk": "advertiser_id",
        "columns": [
            "advertiser_id",
            "advertiser_name",
            "industry",
            "country",
            "status",
            "created_at",
            "updated_at",
            "ingested_at",
        ],
        "ddl_columns": """
            advertiser_id   STRING,
            advertiser_name STRING,
            industry        STRING,
            country         STRING,
            status          STRING,
            created_at      TIMESTAMP,
            updated_at      TIMESTAMP,
            ingested_at     TIMESTAMP
        """,
    },
    "dim_publishers": {
        "bronze_table": "publishers",
        "pk": "publisher_id",
        "columns": [
            "publisher_id",
            "publisher_name",
            "category",
            "country",
            "status",
            "created_at",
            "updated_at",
            "ingested_at",
        ],
        "ddl_columns": """
            publisher_id   STRING,
            publisher_name STRING,
            category       STRING,
            country        STRING,
            status         STRING,
            created_at     TIMESTAMP,
            updated_at     TIMESTAMP,
            ingested_at    TIMESTAMP
        """,
    },
    "dim_campaigns": {
        "bronze_table": "campaigns",
        "pk": "campaign_id",
        "columns": [
            "campaign_id",
            "advertiser_id",
            "campaign_name",
            "pricing_model",
            "start_date",
            "end_date",
            "status",
            "created_at",
            "updated_at",
            "ingested_at",
        ],
        "ddl_columns": """
            campaign_id   STRING,
            advertiser_id STRING,
            campaign_name STRING,
            pricing_model STRING,
            start_date    DATE,
            end_date      DATE,
            status        STRING,
            created_at    TIMESTAMP,
            updated_at    TIMESTAMP,
            ingested_at   TIMESTAMP
        """,
    },
    "dim_ad_creatives": {
        "bronze_table": "ad_creatives",
        "pk": "creative_id",
        "columns": [
            "creative_id",
            "campaign_id",
            "creative_format",
            "status",
            "created_at",
            "updated_at",
            "ingested_at",
        ],
        "ddl_columns": """
            creative_id     STRING,
            campaign_id     STRING,
            creative_format STRING,
            status          STRING,
            created_at      TIMESTAMP,
            updated_at      TIMESTAMP,
            ingested_at     TIMESTAMP
        """,
    },
}

SCD2_BUDGET_TABLE = "dim_campaign_budgets"
ALL_SILVER_TABLES = [*SCD1_TABLES.keys(), SCD2_BUDGET_TABLE]

SCD2_DDL_COLUMNS = """
    budget_sk        STRING,
    budget_id        STRING,
    campaign_id      STRING,
    total_budget_usd DECIMAL(12,2),
    daily_cap_usd    DECIMAL(12,2),
    effective_from   TIMESTAMP,
    effective_to     TIMESTAMP,
    is_current       BOOLEAN
"""


def configure_aws_env(env: dict[str, str] | None = None) -> dict[str, str]:
    """Keep AWS_PROFILE and env-key login consistent for both Iceberg and S3A.

    AWS SDK v2 (Iceberg) and SDK v1 (hadoop-aws) both read these env vars when
    Spark starts its JVM. If AWS_PROFILE is set, we drop static env keys from
    the dict so both SDKs use the same profile.
    """
    target = os.environ if env is None else env
    region = target.get("AWS_REGION") or target.get("AWS_DEFAULT_REGION") or "us-east-1"
    target["AWS_REGION"] = region
    target["AWS_DEFAULT_REGION"] = region

    profile = (target.get("AWS_PROFILE") or "").strip()
    if profile:
        target["AWS_PROFILE"] = profile
        target["AWS_SDK_LOAD_CONFIG"] = "1"
        for key in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"):
            target.pop(key, None)
        mode = "profile"
    else:
        mode = "default_env_or_chain"

    return {"region": region, "auth_mode": mode}


def get_lakehouse_config() -> dict[str, str]:
    """Read S3 bucket and Glue Silver database settings from .env."""
    load_dotenv()
    bucket = os.getenv("S3_BUCKET")
    if not bucket:
        raise ValueError("Missing required environment variable: S3_BUCKET")

    aws_info = configure_aws_env()
    return {
        "bucket": bucket,
        "silver_db": os.getenv("GLUE_SILVER_DB", "adtech_silver"),
        "region": aws_info["region"],
        "auth_mode": aws_info["auth_mode"],
    }


def validate_tables(tables: list[str] | None) -> list[str]:
    """Check requested Silver table names and return them in run order."""
    if not tables:
        return list(ALL_SILVER_TABLES)
    unknown = [name for name in tables if name not in ALL_SILVER_TABLES]
    if unknown:
        valid = ", ".join(ALL_SILVER_TABLES)
        raise ValueError(f"Unknown table(s): {', '.join(unknown)}. Valid options: {valid}")
    return tables


def build_spark_session(bucket: str, region: str) -> SparkSession:
    """Create a lightweight local Spark session wired to Glue Catalog and S3."""
    warehouse_path = f"s3://{bucket}/silver"
    return (
        SparkSession.builder.appName("adtech-bronze-to-silver-dims")
        .master("local[2]")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.jars.packages", ICEBERG_PACKAGES)
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(f"spark.sql.catalog.{CATALOG_NAME}", "org.apache.iceberg.spark.SparkCatalog")
        .config(
            f"spark.sql.catalog.{CATALOG_NAME}.catalog-impl",
            "org.apache.iceberg.aws.glue.GlueCatalog",
        )
        .config(
            f"spark.sql.catalog.{CATALOG_NAME}.io-impl",
            "org.apache.iceberg.aws.s3.S3FileIO",
        )
        .config(f"spark.sql.catalog.{CATALOG_NAME}.warehouse", warehouse_path)
        .config(f"spark.sql.catalog.{CATALOG_NAME}.client.region", region)
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "com.amazonaws.auth.DefaultAWSCredentialsProviderChain",
        )
        .config("spark.hadoop.fs.s3a.endpoint", f"s3.{region}.amazonaws.com")
        .getOrCreate()
    )


def prepare_scd1_source(df: DataFrame, pk_col: str, columns: list[str]) -> DataFrame:
    """Keep only the newest row per primary key so Iceberg MERGE never collides."""
    window = Window.partitionBy(pk_col).orderBy(
        F.col("updated_at").desc(),
        F.col("ingested_at").desc(),
    )
    return (
        df.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .select(*columns)
    )


def make_budget_sk(budget_id_col: Any, effective_from_col: Any) -> Any:
    """Build a repeatable SHA-256 surrogate key from budget_id and UTC timestamp."""
    formatted_ts = F.date_format(effective_from_col, "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'")
    return F.sha2(F.concat_ws("|", budget_id_col, formatted_ts), 256)


def prepare_scd2_budget_history(bronze_df: DataFrame) -> DataFrame:
    """Clean Bronze budget snapshots and build full SCD Type 2 date ranges.

    Handles multiple versions of the same budget in one batch:
    only the newest version gets effective_to = NULL and is_current = true.
    """
    typed = bronze_df.select(
        F.col("budget_id").cast("string").alias("budget_id"),
        F.col("campaign_id").cast("string").alias("campaign_id"),
        F.col("total_budget_usd").cast("decimal(12,2)").alias("total_budget_usd"),
        F.col("daily_cap_usd").cast("decimal(12,2)").alias("daily_cap_usd"),
        F.col("updated_at").cast("timestamp").alias("updated_at"),
        F.col("ingested_at").cast("timestamp").alias("ingested_at"),
    )

    # 1. Remove exact duplicate (budget_id, updated_at) rows from repeated Bronze loads.
    dedup_window = Window.partitionBy("budget_id", "updated_at").orderBy(
        F.col("ingested_at").asc()
    )
    unique_ts = (
        typed.withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn", "ingested_at")
    )

    # 2. Drop back-to-back rows where the budget dollar amounts did not actually change.
    order_window = Window.partitionBy("budget_id").orderBy(F.col("updated_at").asc())
    changed_only = (
        unique_ts.withColumn("_prev_total", F.lag("total_budget_usd").over(order_window))
        .withColumn("_prev_cap", F.lag("daily_cap_usd").over(order_window))
        .filter(
            F.col("_prev_total").isNull()
            | (F.col("total_budget_usd") != F.col("_prev_total"))
            | (F.col("daily_cap_usd") != F.col("_prev_cap"))
        )
        .drop("_prev_total", "_prev_cap")
    )

    # 3. Close each earlier version at the next version's updated_at using LEAD.
    return _attach_scd2_ranges(changed_only)


def _attach_scd2_ranges(df: DataFrame) -> DataFrame:
    """Attach budget_sk, effective_from, effective_to, and is_current columns."""
    lead_window = Window.partitionBy("budget_id").orderBy(F.col("updated_at").asc())
    return (
        df.withColumn("effective_from", F.col("updated_at"))
        .withColumn("effective_to", F.lead("updated_at").over(lead_window))
        .withColumn("is_current", F.col("effective_to").isNull())
        .withColumn("budget_sk", make_budget_sk(F.col("budget_id"), F.col("effective_from")))
        .select(
            "budget_sk",
            "budget_id",
            "campaign_id",
            "total_budget_usd",
            "daily_cap_usd",
            "effective_from",
            "effective_to",
            "is_current",
        )
    )


def build_scd2_staged_changes(
    prepared_df: DataFrame,
    existing_current_df: DataFrame,
    existing_sks_df: DataFrame,
) -> DataFrame:
    """Build the single-pass MERGE staging table for dim_campaign_budgets.

    - Ignores rows whose budget_sk already exists or whose timestamp <= target.effective_from.
    - Ignores newer timestamps if total_budget_usd and daily_cap_usd did not change.
    - Emits 1 close row (merge_key = budget_id) to end the old current row, plus
      1 insert row per new version (merge_key = NULL).
    """
    unseen_sks = prepared_df.join(
        existing_sks_df.select("budget_sk"),
        on="budget_sk",
        how="left_anti",
    )

    cur = existing_current_df.select(
        F.col("budget_id"),
        F.col("total_budget_usd").alias("_cur_total"),
        F.col("daily_cap_usd").alias("_cur_cap"),
        F.col("effective_from").alias("_cur_effective_from"),
    )

    new_candidates = (
        unseen_sks.join(cur, on="budget_id", how="left")
        .filter(
            F.col("_cur_effective_from").isNull()
            | (
                (F.col("effective_from") > F.col("_cur_effective_from"))
                & (
                    (F.col("total_budget_usd") != F.col("_cur_total"))
                    | (F.col("daily_cap_usd") != F.col("_cur_cap"))
                )
            )
        )
        .select(
            "budget_id",
            "campaign_id",
            "total_budget_usd",
            "daily_cap_usd",
            F.col("effective_from").alias("updated_at"),
        )
    )

    # Recompute LEAD ranges across only the genuinely new rows for this run.
    insert_versions = _attach_scd2_ranges(new_candidates)

    # For budgets that already have an active row in Silver, close it at the earliest new change.
    close_rows = (
        insert_versions.join(cur.select("budget_id"), on="budget_id", how="inner")
        .groupBy("budget_id")
        .agg(F.min("effective_from").alias("close_effective_to"))
        .select(
            F.col("budget_id").alias("merge_key"),
            F.col("close_effective_to"),
            F.lit(None).cast("string").alias("budget_sk"),
            F.col("budget_id"),
            F.lit(None).cast("string").alias("campaign_id"),
            F.lit(None).cast("decimal(12,2)").alias("total_budget_usd"),
            F.lit(None).cast("decimal(12,2)").alias("daily_cap_usd"),
            F.lit(None).cast("timestamp").alias("effective_from"),
            F.lit(None).cast("timestamp").alias("effective_to"),
            F.lit(None).cast("boolean").alias("is_current"),
        )
    )

    insert_rows = insert_versions.select(
        F.lit(None).cast("string").alias("merge_key"),
        F.lit(None).cast("timestamp").alias("close_effective_to"),
        "budget_sk",
        "budget_id",
        "campaign_id",
        "total_budget_usd",
        "daily_cap_usd",
        "effective_from",
        "effective_to",
        "is_current",
    )

    return close_rows.unionByName(insert_rows)


def _ensure_iceberg_table(spark: SparkSession, full_name: str, ddl_columns: str) -> None:
    """Create the Iceberg V2 table in Glue Catalog if it does not exist yet."""
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {full_name} (
            {ddl_columns}
        )
        USING iceberg
        TBLPROPERTIES (
            'format-version' = '2',
            'write.parquet.compression-codec' = 'snappy',
            'write.merge.mode' = 'copy-on-write'
        )
        """
    )


def _count_scd1_changes(
    source_df: DataFrame,
    target_df: DataFrame,
    pk_col: str,
) -> tuple[int, int]:
    """Count how many rows would be inserted or updated (strictly newer updated_at)."""
    inserts = source_df.join(target_df.select(pk_col), on=pk_col, how="left_anti").count()
    updates = (
        source_df.select(pk_col, F.col("updated_at").alias("_src_updated_at"))
        .join(
            target_df.select(pk_col, F.col("updated_at").alias("_tgt_updated_at")),
            on=pk_col,
            how="inner",
        )
        .filter(F.col("_src_updated_at") > F.col("_tgt_updated_at"))
        .count()
    )
    return inserts, updates


def sync_scd1_dimension(
    spark: SparkSession,
    bucket: str,
    silver_db: str,
    silver_table: str,
    dry_run: bool,
) -> dict[str, Any]:
    """Merge one SCD Type 1 dimension from Bronze into Iceberg Silver."""
    spec = SCD1_TABLES[silver_table]
    pk = spec["pk"]
    columns = spec["columns"]
    bronze_path = f"s3a://{bucket}/{BRONZE_PREFIX}/{spec['bronze_table']}/"
    target_name = f"{CATALOG_NAME}.{silver_db}.{silver_table}"

    bronze_df = spark.read.parquet(bronze_path)
    source_df = prepare_scd1_source(bronze_df, pk, columns).cache()
    try:
        source_count = source_df.count()
        table_exists = spark.catalog.tableExists(target_name)

        if dry_run and not table_exists:
            print(f"  [dry-run] Would create {target_name} and insert {source_count} rows")
            return {"table": silver_table, "inserts": source_count, "updates": 0, "merged": False}

        if not table_exists:
            _ensure_iceberg_table(spark, target_name, spec["ddl_columns"])

        target_df = spark.table(target_name)
        inserts, updates = _count_scd1_changes(source_df, target_df, pk)

        if inserts == 0 and updates == 0:
            return {"table": silver_table, "inserts": 0, "updates": 0, "merged": False}

        if dry_run:
            print(f"  [dry-run] Would MERGE {target_name}: inserts={inserts}, updates={updates}")
            return {"table": silver_table, "inserts": inserts, "updates": updates, "merged": False}

        view_name = f"src_{silver_table}"
        source_df.createOrReplaceTempView(view_name)
        update_set = ", ".join(f"{col} = source.{col}" for col in columns if col != pk)
        insert_cols = ", ".join(columns)
        insert_vals = ", ".join(f"source.{col}" for col in columns)

        spark.sql(
            f"""
            MERGE INTO {target_name} AS target
            USING {view_name} AS source
            ON target.{pk} = source.{pk}
            WHEN MATCHED AND source.updated_at > target.updated_at THEN
                UPDATE SET {update_set}
            WHEN NOT MATCHED THEN
                INSERT ({insert_cols}) VALUES ({insert_vals})
            """
        )
        return {"table": silver_table, "inserts": inserts, "updates": updates, "merged": True}
    finally:
        source_df.unpersist()


def sync_scd2_budgets(
    spark: SparkSession,
    bucket: str,
    silver_db: str,
    dry_run: bool,
) -> dict[str, Any]:
    """Merge dim_campaign_budgets using SCD Type 2 history tracking."""
    bronze_path = f"s3a://{bucket}/{BRONZE_PREFIX}/campaign_budgets/"
    target_name = f"{CATALOG_NAME}.{silver_db}.{SCD2_BUDGET_TABLE}"

    bronze_df = spark.read.parquet(bronze_path)
    prepared_df = prepare_scd2_budget_history(bronze_df).cache()
    try:
        table_exists = spark.catalog.tableExists(target_name)
        if not table_exists:
            if dry_run:
                planned_inserts = prepared_df.count()
                print(
                    f"  [dry-run] Would create {target_name} and insert {planned_inserts} "
                    "version rows"
                )
                return {
                    "table": SCD2_BUDGET_TABLE,
                    "closed": 0,
                    "inserts": planned_inserts,
                    "merged": False,
                }
            _ensure_iceberg_table(spark, target_name, SCD2_DDL_COLUMNS)

        target_df = spark.table(target_name)
        existing_current = target_df.filter(F.col("is_current") == F.lit(True))
        existing_sks = target_df.select("budget_sk")
        staged_df = build_scd2_staged_changes(prepared_df, existing_current, existing_sks).cache()
        try:
            closed_count = staged_df.filter(F.col("merge_key").isNotNull()).count()
            insert_count = staged_df.filter(F.col("merge_key").isNull()).count()

            if closed_count == 0 and insert_count == 0:
                return {"table": SCD2_BUDGET_TABLE, "closed": 0, "inserts": 0, "merged": False}

            if dry_run:
                print(
                    f"  [dry-run] Would MERGE {target_name}: "
                    f"close={closed_count}, inserts={insert_count}"
                )
                return {
                    "table": SCD2_BUDGET_TABLE,
                    "closed": closed_count,
                    "inserts": insert_count,
                    "merged": False,
                }

            view_name = "src_dim_campaign_budgets_staged"
            staged_df.createOrReplaceTempView(view_name)
            spark.sql(
                f"""
                MERGE INTO {target_name} AS target
                USING {view_name} AS source
                ON target.budget_id = source.merge_key AND target.is_current = true
                WHEN MATCHED THEN
                    UPDATE SET
                        effective_to = source.close_effective_to,
                        is_current = false
                WHEN NOT MATCHED THEN
                    INSERT (
                        budget_sk, budget_id, campaign_id,
                        total_budget_usd, daily_cap_usd,
                        effective_from, effective_to, is_current
                    )
                    VALUES (
                        source.budget_sk, source.budget_id, source.campaign_id,
                        source.total_budget_usd, source.daily_cap_usd,
                        source.effective_from, source.effective_to, source.is_current
                    )
                """
            )
            return {
                "table": SCD2_BUDGET_TABLE,
                "closed": closed_count,
                "inserts": insert_count,
                "merged": True,
            }
        finally:
            staged_df.unpersist()
    finally:
        prepared_df.unpersist()


def parse_args() -> argparse.Namespace:
    """Read command-line flags for table filtering and dry-run mode."""
    parser = argparse.ArgumentParser(
        description="Transform Bronze Parquet dimensions into Iceberg V2 Silver tables."
    )
    parser.add_argument(
        "--tables",
        nargs="+",
        help="Optional list of Silver tables to process (default: all 5).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Preview planned inserts/updates without modifying Glue or Iceberg.",
    )
    return parser.parse_args()


def main() -> None:
    """Start local Spark, sync each selected dimension, and print a summary."""
    args = parse_args()
    tables = validate_tables(args.tables)
    config = get_lakehouse_config()

    print(
        f"Starting Bronze -> Silver dims job "
        f"(db={config['silver_db']}, region={config['region']}, "
        f"auth={config['auth_mode']}, dry_run={args.dry_run})"
    )

    spark = build_spark_session(bucket=config["bucket"], region=config["region"])
    try:
        for table in tables:
            if table == SCD2_BUDGET_TABLE:
                result = sync_scd2_budgets(
                    spark=spark,
                    bucket=config["bucket"],
                    silver_db=config["silver_db"],
                    dry_run=args.dry_run,
                )
                print(
                    f"  {table}: closed={result['closed']}, "
                    f"inserts={result['inserts']}, merged={result['merged']}"
                )
            else:
                result = sync_scd1_dimension(
                    spark=spark,
                    bucket=config["bucket"],
                    silver_db=config["silver_db"],
                    silver_table=table,
                    dry_run=args.dry_run,
                )
                print(
                    f"  {table}: inserts={result['inserts']}, "
                    f"updates={result['updates']}, merged={result['merged']}"
                )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
