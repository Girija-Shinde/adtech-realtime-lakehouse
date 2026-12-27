"""Offline unit tests for ingestion/extract_postgres_to_s3.py (no DB or AWS needed)."""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
import io
import json
from typing import Any

from botocore.exceptions import ClientError
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ingestion import extract_postgres_to_s3 as extractor


class FakeS3Client:
    """Simple in-memory stand-in for boto3's S3 client."""

    def __init__(self, fail_on_put_call: int | None = None) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}
        self.put_order: list[str] = []
        self.put_calls = 0
        self.fail_on_put_call = fail_on_put_call

    def get_object(self, Bucket: str, Key: str) -> dict[str, Any]:
        if (Bucket, Key) not in self.objects:
            raise ClientError(
                {"Error": {"Code": "NoSuchKey", "Message": "Not found"}},
                "GetObject",
            )
        return {"Body": io.BytesIO(self.objects[(Bucket, Key)])}

    def put_object(self, Bucket: str, Key: str, Body: bytes, ContentType: str = "") -> None:
        self.put_calls += 1
        if self.fail_on_put_call == self.put_calls:
            raise ClientError(
                {"Error": {"Code": "InternalError", "Message": "Simulated upload failure"}},
                "PutObject",
            )
        self.objects[(Bucket, Key)] = Body
        self.put_order.append(Key)


class FakeCursor:
    """Cursor that replays a queue of page results."""

    def __init__(self, pages: list[list[tuple[Any, ...]]]) -> None:
        self.pages = pages
        self.executed: list[tuple[str, tuple[Any, ...]]] = []

    def __enter__(self) -> FakeCursor:
        return self

    def __exit__(self, *args: Any) -> None:
        return None

    def execute(self, sql: str, params: tuple[Any, ...]) -> None:
        self.executed.append((sql, params))

    def fetchall(self) -> list[tuple[Any, ...]]:
        if not self.pages:
            return []
        return self.pages.pop(0)


class FakeConn:
    """Connection wrapper around FakeCursor."""

    def __init__(self, pages: list[list[tuple[Any, ...]]]) -> None:
        self.fake_cursor = FakeCursor(pages)

    def cursor(self) -> FakeCursor:
        return self.fake_cursor


def test_build_page_query_without_watermark() -> None:
    sql, params = extractor.build_page_query("campaigns", None, 100)
    assert "WHERE" not in sql
    assert "ORDER BY updated_at ASC, campaign_id ASC LIMIT %s" in sql
    assert params == (100,)


def test_build_page_query_with_watermark() -> None:
    ts = datetime(2026, 1, 2, 10, 0, 0, tzinfo=timezone.utc)
    sql, params = extractor.build_page_query("campaigns", (ts, "cmp_005"), 50)
    assert "WHERE (updated_at, campaign_id) > (%s, %s)" in sql
    assert "ORDER BY updated_at ASC, campaign_id ASC" in sql
    assert params == (ts, "cmp_005", 50)


def test_build_s3_keys() -> None:
    ts = datetime(2026, 12, 27, 8, 15, 30, tzinfo=timezone.utc)
    bronze_key = extractor.build_bronze_s3_key("campaign_budgets", ts, "20261227T081530Z", 2)
    wm_key = extractor.build_watermark_s3_key("campaign_budgets")

    assert (
        bronze_key
        == "bronze/campaign_budgets/ingestion_date=2026-12-27/run_20261227T081530Z_page_0002.parquet"
    )
    assert wm_key == "metadata/watermarks/campaign_budgets.json"


def test_rows_to_parquet_bytes_preserves_schema_and_adds_bronze_columns() -> None:
    ingested_at = datetime(2026, 12, 27, 8, 15, 30, tzinfo=timezone.utc)
    updated_at = datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
    rows = [
        {
            "budget_id": "bgt_001",
            "campaign_id": "cmp_001",
            "total_budget_usd": Decimal("25000.50"),
            "daily_cap_usd": Decimal("1250.25"),
            "currency": "USD",
            "updated_at": updated_at,
        }
    ]

    parquet_bytes = extractor.rows_to_parquet_bytes("campaign_budgets", rows, ingested_at)
    table = pq.read_table(io.BytesIO(parquet_bytes))

    assert table.schema.field("total_budget_usd").type == pa.decimal128(12, 2)
    assert table.schema.field("daily_cap_usd").type == pa.decimal128(12, 2)
    assert table.schema.field("ingested_at").type == pa.timestamp("us", tz="UTC")
    assert table.to_pylist()[0]["total_budget_usd"] == Decimal("25000.50")
    assert table.to_pylist()[0]["ingested_at"] == ingested_at
    assert table.to_pylist()[0]["source_system"] == "postgres"


def test_incremental_zero_new_rows_skips_upload_and_watermark() -> None:
    s3 = FakeS3Client()
    conn = FakeConn(pages=[[]])
    ts = datetime(2026, 12, 27, 8, 15, 30, tzinfo=timezone.utc)

    result = extractor.extract_table(
        conn=conn,
        s3_client=s3,
        bucket="test-bucket",
        table="campaign_budgets",
        mode="incremental",
        page_size=2,
        run_id="run1",
        ingested_at=ts,
    )

    assert result["rows"] == 0
    assert result["pages"] == 0
    assert result["watermark_updated"] is False
    assert s3.objects == {}


def test_incremental_pagination_handles_ties_and_saves_watermark_last() -> None:
    s3 = FakeS3Client()
    same_ts = datetime(2026, 1, 2, 12, 0, 0, tzinfo=timezone.utc)
    page_1 = [
        ("bgt_001", "cmp_001", Decimal("1000.00"), Decimal("100.00"), "USD", same_ts),
        ("bgt_002", "cmp_002", Decimal("2000.00"), Decimal("200.00"), "USD", same_ts),
    ]
    page_2 = [
        ("bgt_003", "cmp_003", Decimal("3000.00"), Decimal("300.00"), "USD", same_ts),
    ]
    conn = FakeConn(pages=[page_1, page_2])
    ingested_at = datetime(2026, 12, 27, 8, 15, 30, tzinfo=timezone.utc)

    result = extractor.extract_table(
        conn=conn,
        s3_client=s3,
        bucket="test-bucket",
        table="campaign_budgets",
        mode="incremental",
        page_size=2,
        run_id="20261227T081530Z",
        ingested_at=ingested_at,
    )

    assert result["rows"] == 3
    assert result["pages"] == 2
    assert result["watermark_updated"] is True
    # Page 2 query should use the last (updated_at, budget_id) from page 1.
    assert conn.fake_cursor.executed[1][1] == (same_ts, "bgt_002", 2)
    # Watermark JSON must be uploaded after both Parquet pages.
    assert len(s3.put_order) == 3
    assert s3.put_order[0].endswith("page_0001.parquet")
    assert s3.put_order[1].endswith("page_0002.parquet")
    assert s3.put_order[2] == "metadata/watermarks/campaign_budgets.json"

    saved_wm = json.loads(
        s3.objects[("test-bucket", "metadata/watermarks/campaign_budgets.json")].decode("utf-8")
    )
    assert saved_wm["last_pk"] == "bgt_003"
    assert saved_wm["last_updated_at"] == same_ts.isoformat()


def test_upload_failure_does_not_update_watermark() -> None:
    s3 = FakeS3Client(fail_on_put_call=2)
    ts = datetime(2026, 1, 2, 12, 0, 0, tzinfo=timezone.utc)
    page_1 = [
        ("bgt_001", "cmp_001", Decimal("1000.00"), Decimal("100.00"), "USD", ts),
        ("bgt_002", "cmp_002", Decimal("2000.00"), Decimal("200.00"), "USD", ts),
    ]
    page_2 = [
        ("bgt_003", "cmp_003", Decimal("3000.00"), Decimal("300.00"), "USD", ts),
    ]
    conn = FakeConn(pages=[page_1, page_2])

    with pytest.raises(ClientError):
        extractor.extract_table(
            conn=conn,
            s3_client=s3,
            bucket="test-bucket",
            table="campaign_budgets",
            mode="incremental",
            page_size=2,
            run_id="run_fail",
            ingested_at=datetime(2026, 12, 27, 8, 15, 30, tzinfo=timezone.utc),
        )

    assert ("test-bucket", "metadata/watermarks/campaign_budgets.json") not in s3.objects


def test_dry_run_skips_all_s3_writes() -> None:
    s3 = FakeS3Client()
    ts = datetime(2026, 1, 2, 12, 0, 0, tzinfo=timezone.utc)
    conn = FakeConn(
        pages=[[("bgt_001", "cmp_001", Decimal("1000.00"), Decimal("100.00"), "USD", ts)]]
    )

    result = extractor.extract_table(
        conn=conn,
        s3_client=s3,
        bucket="test-bucket",
        table="campaign_budgets",
        mode="full",
        page_size=5,
        run_id="run_dry",
        ingested_at=datetime(2026, 12, 27, 8, 15, 30, tzinfo=timezone.utc),
        dry_run=True,
    )

    assert result["rows"] == 1
    assert result["pages"] == 1
    assert result["watermark_updated"] is False
    assert s3.objects == {}


def test_full_mode_ignores_existing_watermark() -> None:
    s3 = FakeS3Client()
    old_ts = datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
    extractor.save_watermark(s3, "test-bucket", "campaign_budgets", old_ts, "bgt_001", "old_run")
    s3.put_order.clear()

    new_ts = datetime(2026, 1, 5, 0, 0, 0, tzinfo=timezone.utc)
    conn = FakeConn(
        pages=[[("bgt_002", "cmp_002", Decimal("5000.00"), Decimal("500.00"), "USD", new_ts)]]
    )

    extractor.extract_table(
        conn=conn,
        s3_client=s3,
        bucket="test-bucket",
        table="campaign_budgets",
        mode="full",
        page_size=5,
        run_id="full_run",
        ingested_at=datetime(2026, 12, 27, 8, 15, 30, tzinfo=timezone.utc),
    )

    assert "WHERE" not in conn.fake_cursor.executed[0][0]
    assert extractor.load_watermark(s3, "test-bucket", "campaign_budgets") == (new_ts, "bgt_002")


def test_validate_tables_rejects_unknown_table() -> None:
    with pytest.raises(ValueError, match="Unknown table"):
        extractor.validate_tables(["campaigns", "not_a_table"])


def test_build_s3_client_uses_profile_when_set(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: list[dict[str, Any]] = []

    class DummySession:
        def __init__(self, **kwargs: Any) -> None:
            captured.append(kwargs)

        def client(self, service_name: str) -> str:
            return f"{service_name}-client"

    monkeypatch.setattr(extractor.boto3, "Session", DummySession)

    assert extractor.build_s3_client("us-east-1", profile="my-dev") == "s3-client"
    assert extractor.build_s3_client("us-east-1", profile=None) == "s3-client"
    assert captured == [
        {"profile_name": "my-dev", "region_name": "us-east-1"},
        {"region_name": "us-east-1"},
    ]
