"""Copy 5 PostgreSQL tables into Amazon S3 Bronze as Parquet files.

Usage:
    uv run python ingestion/extract_postgres_to_s3.py --mode full --page-size 500
    uv run python ingestion/extract_postgres_to_s3.py --mode incremental
    uv run python ingestion/extract_postgres_to_s3.py --mode incremental --tables campaign_budgets --dry-run
"""

from __future__ import annotations

import argparse
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import os
from typing import Any

import boto3
from botocore.exceptions import ClientError
from dotenv import load_dotenv
import psycopg2
import pyarrow as pa
import pyarrow.parquet as pq

SOURCE_SYSTEM = "postgres"
DEFAULT_PAGE_SIZE = 500
BRONZE_PREFIX = "bronze"
WATERMARK_PREFIX = "metadata/watermarks"
TS_TYPE = pa.timestamp("us", tz="UTC")


@dataclass(frozen=True)
class TableSpec:
    """Column list, primary key, and fixed Parquet schema for one table."""

    pk_column: str
    columns: tuple[str, ...]
    arrow_schema: pa.Schema


TABLE_SPECS: dict[str, TableSpec] = {
    "advertisers": TableSpec(
        pk_column="advertiser_id",
        columns=(
            "advertiser_id",
            "advertiser_name",
            "industry",
            "country",
            "status",
            "created_at",
            "updated_at",
        ),
        arrow_schema=pa.schema(
            [
                ("advertiser_id", pa.string()),
                ("advertiser_name", pa.string()),
                ("industry", pa.string()),
                ("country", pa.string()),
                ("status", pa.string()),
                ("created_at", TS_TYPE),
                ("updated_at", TS_TYPE),
                ("ingested_at", TS_TYPE),
                ("source_system", pa.string()),
            ]
        ),
    ),
    "publishers": TableSpec(
        pk_column="publisher_id",
        columns=(
            "publisher_id",
            "publisher_name",
            "category",
            "country",
            "status",
            "created_at",
            "updated_at",
        ),
        arrow_schema=pa.schema(
            [
                ("publisher_id", pa.string()),
                ("publisher_name", pa.string()),
                ("category", pa.string()),
                ("country", pa.string()),
                ("status", pa.string()),
                ("created_at", TS_TYPE),
                ("updated_at", TS_TYPE),
                ("ingested_at", TS_TYPE),
                ("source_system", pa.string()),
            ]
        ),
    ),
    "campaigns": TableSpec(
        pk_column="campaign_id",
        columns=(
            "campaign_id",
            "advertiser_id",
            "campaign_name",
            "pricing_model",
            "start_date",
            "end_date",
            "status",
            "created_at",
            "updated_at",
        ),
        arrow_schema=pa.schema(
            [
                ("campaign_id", pa.string()),
                ("advertiser_id", pa.string()),
                ("campaign_name", pa.string()),
                ("pricing_model", pa.string()),
                ("start_date", pa.date32()),
                ("end_date", pa.date32()),
                ("status", pa.string()),
                ("created_at", TS_TYPE),
                ("updated_at", TS_TYPE),
                ("ingested_at", TS_TYPE),
                ("source_system", pa.string()),
            ]
        ),
    ),
    "ad_creatives": TableSpec(
        pk_column="creative_id",
        columns=(
            "creative_id",
            "campaign_id",
            "creative_format",
            "status",
            "created_at",
            "updated_at",
        ),
        arrow_schema=pa.schema(
            [
                ("creative_id", pa.string()),
                ("campaign_id", pa.string()),
                ("creative_format", pa.string()),
                ("status", pa.string()),
                ("created_at", TS_TYPE),
                ("updated_at", TS_TYPE),
                ("ingested_at", TS_TYPE),
                ("source_system", pa.string()),
            ]
        ),
    ),
    "campaign_budgets": TableSpec(
        pk_column="budget_id",
        columns=(
            "budget_id",
            "campaign_id",
            "total_budget_usd",
            "daily_cap_usd",
            "currency",
            "updated_at",
        ),
        arrow_schema=pa.schema(
            [
                ("budget_id", pa.string()),
                ("campaign_id", pa.string()),
                ("total_budget_usd", pa.decimal128(12, 2)),
                ("daily_cap_usd", pa.decimal128(12, 2)),
                ("currency", pa.string()),
                ("updated_at", TS_TYPE),
                ("ingested_at", TS_TYPE),
                ("source_system", pa.string()),
            ]
        ),
    ),
}

DEFAULT_TABLES = list(TABLE_SPECS.keys())


def get_db_config() -> dict[str, Any]:
    """Read PostgreSQL login settings from the .env file."""
    load_dotenv()
    required = ["POSTGRES_DB", "POSTGRES_USER", "POSTGRES_PASSWORD"]
    missing = [key for key in required if not os.getenv(key)]
    if missing:
        raise ValueError(f"Missing required environment variables: {', '.join(missing)}")

    return {
        "host": os.getenv("POSTGRES_HOST", "localhost"),
        "port": int(os.getenv("POSTGRES_PORT", "5432")),
        "dbname": os.environ["POSTGRES_DB"],
        "user": os.environ["POSTGRES_USER"],
        "password": os.environ["POSTGRES_PASSWORD"],
    }


def get_aws_config() -> dict[str, str | None]:
    """Read S3 bucket, region, and optional AWS profile from .env."""
    load_dotenv()
    bucket = os.getenv("S3_BUCKET")
    if not bucket:
        raise ValueError("Missing required environment variable: S3_BUCKET")

    return {
        "bucket": bucket,
        "region": os.getenv("AWS_REGION", "ap-southeast-2"),
        "profile": os.getenv("AWS_PROFILE") or None,
    }


def build_s3_client(region: str, profile: str | None = None) -> Any:
    """Create an S3 client using AWS_PROFILE if set, otherwise normal env keys."""
    if profile:
        session = boto3.Session(profile_name=profile, region_name=region)
    else:
        session = boto3.Session(region_name=region)
    return session.client("s3")


def validate_tables(tables: list[str] | None) -> list[str]:
    """Check that requested table names exist and return them in run order."""
    if not tables:
        return list(DEFAULT_TABLES)
    unknown = [name for name in tables if name not in TABLE_SPECS]
    if unknown:
        valid = ", ".join(DEFAULT_TABLES)
        raise ValueError(f"Unknown table(s): {', '.join(unknown)}. Valid options: {valid}")
    return tables


def build_bronze_s3_key(
    table: str,
    ingested_at: datetime,
    run_id: str,
    page_number: int,
) -> str:
    """Build the append-only S3 path for one raw Parquet page."""
    ingestion_date = ingested_at.astimezone(timezone.utc).strftime("%Y-%m-%d")
    return (
        f"{BRONZE_PREFIX}/{table}/ingestion_date={ingestion_date}/"
        f"run_{run_id}_page_{page_number:04d}.parquet"
    )


def build_watermark_s3_key(table: str) -> str:
    """Build the S3 path where we save a table's last-copied bookmark."""
    return f"{WATERMARK_PREFIX}/{table}.json"


def _to_utc(ts: datetime) -> datetime:
    """Make sure a timestamp is tagged as UTC."""
    if ts.tzinfo is None:
        return ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc)


def build_page_query(
    table: str,
    watermark: tuple[datetime, str] | None,
    page_size: int,
) -> tuple[str, tuple[Any, ...]]:
    """Build the SQL query to fetch one sorted page after the saved bookmark.

    Sorting by (updated_at, pk) ensures we never skip rows that share the same timestamp.
    """
    spec = TABLE_SPECS[table]
    cols_sql = ", ".join(spec.columns)
    pk = spec.pk_column

    if watermark is None:
        sql = f"SELECT {cols_sql} FROM {table} ORDER BY updated_at ASC, {pk} ASC LIMIT %s"
        return sql, (page_size,)

    last_updated_at, last_pk = watermark
    sql = (
        f"SELECT {cols_sql} FROM {table} "
        f"WHERE (updated_at, {pk}) > (%s, %s) "
        f"ORDER BY updated_at ASC, {pk} ASC "
        f"LIMIT %s"
    )
    return sql, (_to_utc(last_updated_at), last_pk, page_size)


def fetch_page(
    conn: Any,
    table: str,
    watermark: tuple[datetime, str] | None,
    page_size: int,
) -> list[dict[str, Any]]:
    """Read one page of rows from PostgreSQL and return them as dicts."""
    spec = TABLE_SPECS[table]
    sql, params = build_page_query(table, watermark, page_size)
    with conn.cursor() as cur:
        cur.execute(sql, params)
        raw_rows = cur.fetchall()
    return [dict(zip(spec.columns, row)) for row in raw_rows]


def rows_to_parquet_bytes(
    table: str,
    rows: list[dict[str, Any]],
    ingested_at: datetime,
    source_system: str = SOURCE_SYSTEM,
) -> bytes:
    """Turn a page of rows into Parquet bytes with Bronze tracking columns."""
    spec = TABLE_SPECS[table]
    ingested_utc = _to_utc(ingested_at)

    enriched: list[dict[str, Any]] = []
    for row in rows:
        item = dict(row)
        for key, value in item.items():
            if isinstance(value, datetime):
                item[key] = _to_utc(value)
        item["ingested_at"] = ingested_utc
        item["source_system"] = source_system
        enriched.append(item)

    pa_table = pa.Table.from_pylist(enriched, schema=spec.arrow_schema)
    sink = pa.BufferOutputStream()
    pq.write_table(pa_table, sink, compression="snappy")
    return sink.getvalue().to_pybytes()


def load_watermark(
    s3_client: Any,
    bucket: str,
    table: str,
) -> tuple[datetime, str] | None:
    """Read a table's saved (updated_at, pk) bookmark from S3, or None if missing."""
    key = build_watermark_s3_key(table)
    try:
        response = s3_client.get_object(Bucket=bucket, Key=key)
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code", "")
        if code in {"NoSuchKey", "404"}:
            return None
        raise

    payload = json.loads(response["Body"].read().decode("utf-8"))
    last_updated_at = _to_utc(datetime.fromisoformat(payload["last_updated_at"]))
    last_pk = str(payload["last_pk"])
    return last_updated_at, last_pk


def save_watermark(
    s3_client: Any,
    bucket: str,
    table: str,
    last_updated_at: datetime,
    last_pk: str,
    run_id: str,
) -> None:
    """Save the table's latest (updated_at, pk) bookmark as JSON in S3."""
    key = build_watermark_s3_key(table)
    payload = {
        "table": table,
        "last_updated_at": _to_utc(last_updated_at).isoformat(),
        "last_pk": last_pk,
        "updated_by_run": run_id,
    }
    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(payload, indent=2).encode("utf-8"),
        ContentType="application/json",
    )


def extract_table(
    conn: Any,
    s3_client: Any,
    bucket: str,
    table: str,
    mode: str,
    page_size: int,
    run_id: str,
    ingested_at: datetime,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Extract one table page by page to S3 Bronze, then update its bookmark."""
    if mode not in {"full", "incremental"}:
        raise ValueError(f"Unsupported mode: {mode}")
    if page_size < 1:
        raise ValueError("page_size must be at least 1")

    spec = TABLE_SPECS[table]
    cursor_wm = load_watermark(s3_client, bucket, table) if mode == "incremental" else None

    total_rows = 0
    page_number = 0
    uploaded_keys: list[str] = []

    while True:
        rows = fetch_page(conn, table, cursor_wm, page_size)
        if not rows:
            break

        page_number += 1
        parquet_bytes = rows_to_parquet_bytes(table, rows, ingested_at)
        s3_key = build_bronze_s3_key(table, ingested_at, run_id, page_number)

        if dry_run:
            print(f"  [dry-run] Would upload s3://{bucket}/{s3_key} ({len(rows)} rows)")
        else:
            s3_client.put_object(
                Bucket=bucket,
                Key=s3_key,
                Body=parquet_bytes,
                ContentType="application/octet-stream",
            )
        uploaded_keys.append(s3_key)
        total_rows += len(rows)

        last_row = rows[-1]
        cursor_wm = (_to_utc(last_row["updated_at"]), str(last_row[spec.pk_column]))

        # Stop right away when the last page is smaller than page_size.
        if len(rows) < page_size:
            break

    # Save the new bookmark only after every Parquet upload succeeds.
    watermark_updated = False
    if total_rows > 0 and cursor_wm is not None:
        if dry_run:
            print(
                f"  [dry-run] Would save watermark for {table}: "
                f"{cursor_wm[0].isoformat()} / {cursor_wm[1]}"
            )
        else:
            save_watermark(s3_client, bucket, table, cursor_wm[0], cursor_wm[1], run_id)
            watermark_updated = True

    return {
        "table": table,
        "rows": total_rows,
        "pages": page_number,
        "uploaded_keys": uploaded_keys,
        "last_updated_at": cursor_wm[0].isoformat() if cursor_wm else None,
        "last_pk": cursor_wm[1] if cursor_wm else None,
        "watermark_updated": watermark_updated,
    }


def parse_args() -> argparse.Namespace:
    """Read command-line flags for mode, paging, table filter, and dry-run."""
    parser = argparse.ArgumentParser(
        description="Copy PostgreSQL reference tables into S3 Bronze as Parquet."
    )
    parser.add_argument(
        "--mode",
        choices=["full", "incremental"],
        required=True,
        help="full copies all rows; incremental copies only new or updated rows.",
    )
    parser.add_argument(
        "--page-size",
        type=int,
        default=DEFAULT_PAGE_SIZE,
        help=f"Rows per Parquet file/page (default: {DEFAULT_PAGE_SIZE}).",
    )
    parser.add_argument(
        "--tables",
        nargs="+",
        help="Optional list of tables to extract (default: all 5 tables).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Show what would be uploaded without writing anything to S3.",
    )
    return parser.parse_args()


def main() -> None:
    """Run the extraction for each selected table and print a summary."""
    args = parse_args()
    tables = validate_tables(args.tables)
    db_config = get_db_config()
    aws_config = get_aws_config()
    bucket = aws_config["bucket"]
    assert bucket is not None

    ingested_at = datetime.now(timezone.utc)
    run_id = ingested_at.strftime("%Y%m%dT%H%M%SZ")
    s3_client = build_s3_client(
        region=aws_config["region"] or "us-east-1",
        profile=aws_config["profile"],
    )

    print(
        f"Starting {args.mode} extract (run_id={run_id}, page_size={args.page_size}, "
        f"dry_run={args.dry_run})"
    )
    with closing(psycopg2.connect(**db_config)) as conn:
        for table in tables:
            result = extract_table(
                conn=conn,
                s3_client=s3_client,
                bucket=bucket,
                table=table,
                mode=args.mode,
                page_size=args.page_size,
                run_id=run_id,
                ingested_at=ingested_at,
                dry_run=args.dry_run,
            )
            print(
                f"  {table}: rows={result['rows']}, pages={result['pages']}, "
                f"watermark_updated={result['watermark_updated']}"
            )


if __name__ == "__main__":
    main()
