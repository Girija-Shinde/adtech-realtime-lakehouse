"""Seed the local PostgreSQL database with AdTech reference data.

Usage:
    uv run python ingestion/seed_postgres.py
    uv run python ingestion/seed_postgres.py --simulate-updates
"""

from __future__ import annotations

import argparse
from contextlib import closing
import os
import random
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

import psycopg2
from dotenv import load_dotenv
from faker import Faker
from psycopg2.extras import execute_values

SEED = 42
BASE_DATE = date(2026, 1, 1)
BASE_TS = datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc)

INDUSTRIES = ["Apparel", "Finance", "Tech", "Retail", "Travel", "Gaming"]
PUBLISHER_CATEGORIES = ["News", "Sports", "Gaming", "Lifestyle", "Tech", "Video"]
COUNTRIES = ["US", "GB", "DE", "CA", "IN", "AU"]
PRICING_MODELS = ["CPM", "CPC"]
CREATIVE_FORMATS = ["BANNER", "VIDEO", "NATIVE"]

TABLE_COLUMNS: dict[str, tuple[str, list[str]]] = {
    "advertisers": (
        "advertiser_id",
        [
            "advertiser_id",
            "advertiser_name",
            "industry",
            "country",
            "status",
            "created_at",
            "updated_at",
        ],
    ),
    "publishers": (
        "publisher_id",
        [
            "publisher_id",
            "publisher_name",
            "category",
            "country",
            "status",
            "created_at",
            "updated_at",
        ],
    ),
    "campaigns": (
        "campaign_id",
        [
            "campaign_id",
            "advertiser_id",
            "campaign_name",
            "pricing_model",
            "start_date",
            "end_date",
            "status",
            "created_at",
            "updated_at",
        ],
    ),
    "ad_creatives": (
        "creative_id",
        [
            "creative_id",
            "campaign_id",
            "creative_format",
            "status",
            "created_at",
            "updated_at",
        ],
    ),
    "campaign_budgets": (
        "budget_id",
        [
            "budget_id",
            "campaign_id",
            "total_budget_usd",
            "daily_cap_usd",
            "currency",
            "updated_at",
        ],
    ),
}


def generate_seed_data(seed: int = SEED) -> dict[str, list[dict[str, Any]]]:
    """Generate reference data matching docs/data_model.md.

    Row counts:
        advertisers: 8, publishers: 12, campaigns: 20,
        ad_creatives: 40, campaign_budgets: 20
    """
    rng = random.Random(seed)
    fake = Faker()
    fake.seed_instance(seed)

    advertisers: list[dict[str, Any]] = []
    for i in range(1, 9):
        created_at = BASE_TS + timedelta(hours=i)
        status = "ACTIVE" if i <= 6 else ("PAUSED" if i == 7 else "INACTIVE")
        advertisers.append(
            {
                "advertiser_id": f"adv_{i:03d}",
                "advertiser_name": fake.company(),
                "industry": INDUSTRIES[(i - 1) % len(INDUSTRIES)],
                "country": rng.choice(COUNTRIES),
                "status": status,
                "created_at": created_at,
                "updated_at": created_at,
            }
        )

    publishers: list[dict[str, Any]] = []
    for i in range(1, 13):
        created_at = BASE_TS + timedelta(hours=12 + i)
        status = "ACTIVE" if i <= 10 else "INACTIVE"
        publishers.append(
            {
                "publisher_id": f"pub_{i:03d}",
                "publisher_name": f"{fake.word().title()} {rng.choice(['Daily', 'Media', 'Hub', 'Live'])}",
                "category": PUBLISHER_CATEGORIES[(i - 1) % len(PUBLISHER_CATEGORIES)],
                "country": rng.choice(COUNTRIES),
                "status": status,
                "created_at": created_at,
                "updated_at": created_at,
            }
        )

    campaigns: list[dict[str, Any]] = []
    ad_creatives: list[dict[str, Any]] = []
    campaign_budgets: list[dict[str, Any]] = []

    creative_idx = 1
    for i in range(1, 21):
        campaign_id = f"cmp_{i:03d}"
        advertiser_id = advertisers[(i - 1) % len(advertisers)]["advertiser_id"]
        pricing_model = PRICING_MODELS[(i - 1) % len(PRICING_MODELS)]
        start_date = BASE_DATE + timedelta(days=rng.randint(0, 30))
        duration_days = rng.randint(14, 90)
        end_date = start_date + timedelta(days=duration_days)
        status = "ACTIVE" if i <= 14 else ("PAUSED" if i <= 17 else "COMPLETED")
        created_at = BASE_TS + timedelta(days=1, hours=i)

        campaigns.append(
            {
                "campaign_id": campaign_id,
                "advertiser_id": advertiser_id,
                "campaign_name": f"{fake.bs().title()} {pricing_model}",
                "pricing_model": pricing_model,
                "start_date": start_date,
                "end_date": end_date,
                "status": status,
                "created_at": created_at,
                "updated_at": created_at,
            }
        )

        for j in range(2):
            creative_created_at = created_at + timedelta(minutes=15 * (j + 1))
            ad_creatives.append(
                {
                    "creative_id": f"crt_{creative_idx:03d}",
                    "campaign_id": campaign_id,
                    "creative_format": CREATIVE_FORMATS[(creative_idx - 1) % len(CREATIVE_FORMATS)],
                    "status": "ACTIVE" if j == 0 or i <= 16 else "ARCHIVED",
                    "created_at": creative_created_at,
                    "updated_at": creative_created_at,
                }
            )
            creative_idx += 1

        total_budget = Decimal(rng.randint(10, 100) * 1000).quantize(Decimal("0.01"))
        daily_cap = (total_budget / Decimal(rng.randint(10, 25))).quantize(Decimal("0.01"))
        campaign_budgets.append(
            {
                "budget_id": f"bgt_{i:03d}",
                "campaign_id": campaign_id,
                "total_budget_usd": total_budget,
                "daily_cap_usd": daily_cap,
                "currency": "USD",
                "updated_at": created_at,
            }
        )

    return {
        "advertisers": advertisers,
        "publishers": publishers,
        "campaigns": campaigns,
        "ad_creatives": ad_creatives,
        "campaign_budgets": campaign_budgets,
    }


def generate_new_campaigns_batch(
    advertiser_ids: list[str],
    seed: int = SEED + 1,
) -> dict[str, list[dict[str, Any]]]:
    """Generate 2 new campaigns (cmp_021, cmp_022) with creatives and budgets."""
    if not advertiser_ids:
        raise ValueError("advertiser_ids must not be empty")

    rng = random.Random(seed)
    fake = Faker()
    fake.seed_instance(seed)
    now_utc = datetime.now(timezone.utc)

    campaigns: list[dict[str, Any]] = []
    ad_creatives: list[dict[str, Any]] = []
    campaign_budgets: list[dict[str, Any]] = []

    creative_idx = 41
    for i in (21, 22):
        campaign_id = f"cmp_{i:03d}"
        pricing_model = PRICING_MODELS[i % len(PRICING_MODELS)]
        start_date = date.today()
        end_date = start_date + timedelta(days=45)

        campaigns.append(
            {
                "campaign_id": campaign_id,
                "advertiser_id": rng.choice(advertiser_ids),
                "campaign_name": f"{fake.bs().title()} Launch {i}",
                "pricing_model": pricing_model,
                "start_date": start_date,
                "end_date": end_date,
                "status": "ACTIVE",
                "created_at": now_utc,
                "updated_at": now_utc,
            }
        )

        for _ in range(2):
            ad_creatives.append(
                {
                    "creative_id": f"crt_{creative_idx:03d}",
                    "campaign_id": campaign_id,
                    "creative_format": CREATIVE_FORMATS[(creative_idx - 1) % len(CREATIVE_FORMATS)],
                    "status": "ACTIVE",
                    "created_at": now_utc,
                    "updated_at": now_utc,
                }
            )
            creative_idx += 1

        total_budget = Decimal(rng.randint(25, 75) * 1000).quantize(Decimal("0.01"))
        daily_cap = (total_budget / Decimal(15)).quantize(Decimal("0.01"))
        campaign_budgets.append(
            {
                "budget_id": f"bgt_{i:03d}",
                "campaign_id": campaign_id,
                "total_budget_usd": total_budget,
                "daily_cap_usd": daily_cap,
                "currency": "USD",
                "updated_at": now_utc,
            }
        )

    return {
        "campaigns": campaigns,
        "ad_creatives": ad_creatives,
        "campaign_budgets": campaign_budgets,
    }


def get_db_config() -> dict[str, Any]:
    """Load PostgreSQL connection settings from environment variables (.env)."""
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


def _insert_idempotent(
    cur: psycopg2.extensions.cursor,
    table: str,
    rows: list[dict[str, Any]],
) -> int:
    """Insert rows with ON CONFLICT DO NOTHING and return number of rows inserted."""
    if not rows:
        return 0
    pk_col, cols = TABLE_COLUMNS[table]
    values = [tuple(row[col] for col in cols) for row in rows]
    query = (
        f"INSERT INTO {table} ({', '.join(cols)}) VALUES %s "
        f"ON CONFLICT ({pk_col}) DO NOTHING"
    )
    execute_values(cur, query, values)
    return cur.rowcount


def seed_database(
    conn: psycopg2.extensions.connection,
    data: dict[str, list[dict[str, Any]]],
) -> dict[str, int]:
    """Idempotently insert all 5 reference tables inside a single transaction."""
    insert_order = [
        "advertisers",
        "publishers",
        "campaigns",
        "ad_creatives",
        "campaign_budgets",
    ]
    counts: dict[str, int] = {}
    with conn:
        with conn.cursor() as cur:
            for table in insert_order:
                counts[table] = _insert_idempotent(cur, table, data[table])
    return counts


def simulate_updates(
    conn: psycopg2.extensions.connection,
    seed: int = SEED + 1,
) -> dict[str, int]:
    """Simulate OLTP changes to test incremental watermark extraction and SCD Type 2.

    Updates 3 budgets, pauses 1 active campaign, deactivates 1 active publisher,
    and inserts 2 new campaigns (cmp_021, cmp_022) with creatives and budgets.
    """
    summary: dict[str, int] = {}
    with conn:
        with conn.cursor() as cur:
            # 1. Update 3 campaign budgets (trigger automatically bumps updated_at)
            cur.execute(
                """
                UPDATE campaign_budgets
                SET total_budget_usd = ROUND(total_budget_usd * 1.25, 2),
                    daily_cap_usd    = ROUND(daily_cap_usd * 1.20, 2)
                WHERE budget_id IN ('bgt_001', 'bgt_002', 'bgt_003')
                """
            )
            summary["budgets_updated"] = cur.rowcount

            # 2. Pause 1 active campaign
            cur.execute(
                """
                UPDATE campaigns
                SET status = 'PAUSED'
                WHERE campaign_id = (
                    SELECT campaign_id
                    FROM campaigns
                    WHERE status = 'ACTIVE' AND campaign_id <= 'cmp_020'
                    ORDER BY campaign_id
                    LIMIT 1
                )
                """
            )
            summary["campaigns_paused"] = cur.rowcount

            # 3. Deactivate 1 active publisher
            cur.execute(
                """
                UPDATE publishers
                SET status = 'INACTIVE'
                WHERE publisher_id = (
                    SELECT publisher_id
                    FROM publishers
                    WHERE status = 'ACTIVE'
                    ORDER BY publisher_id
                    LIMIT 1
                )
                """
            )
            summary["publishers_deactivated"] = cur.rowcount

            # 4. Insert 2 new campaigns with creatives and budgets
            cur.execute("SELECT advertiser_id FROM advertisers ORDER BY advertiser_id")
            advertiser_ids = [row[0] for row in cur.fetchall()]
            new_batch = generate_new_campaigns_batch(advertiser_ids, seed=seed)
            summary["new_campaigns_inserted"] = _insert_idempotent(
                cur, "campaigns", new_batch["campaigns"]
            )
            summary["new_creatives_inserted"] = _insert_idempotent(
                cur, "ad_creatives", new_batch["ad_creatives"]
            )
            summary["new_budgets_inserted"] = _insert_idempotent(
                cur, "campaign_budgets", new_batch["campaign_budgets"]
            )
    return summary


def parse_args() -> argparse.Namespace:
    """Parse CLI arguments."""
    parser = argparse.ArgumentParser(
        description="Seed PostgreSQL with AdTech reference data."
    )
    parser.add_argument(
        "--simulate-updates",
        action="store_true",
        help="Apply simulated budget/status changes and insert 2 new campaigns.",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=SEED,
        help=f"Random seed for data generation (default: {SEED}).",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    config = get_db_config()

    with closing(psycopg2.connect(**config)) as conn:
        if args.simulate_updates:
            summary = simulate_updates(conn, seed=args.seed + 1)
            print("Simulated updates summary:")
        else:
            data = generate_seed_data(seed=args.seed)
            summary = seed_database(conn, data)
            print("Seed inserted row counts (0 means row already existed):")

    for key, count in summary.items():
        print(f"  {key}: {count}")


if __name__ == "__main__":
    main()
