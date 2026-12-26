"""Unit tests for ingestion/seed_postgres.py (no running database required)."""

from __future__ import annotations

from decimal import Decimal

from ingestion.seed_postgres import generate_new_campaigns_batch, generate_seed_data


def test_seed_row_counts() -> None:
    data = generate_seed_data(seed=42)
    assert len(data["advertisers"]) == 8
    assert len(data["publishers"]) == 12
    assert len(data["campaigns"]) == 20
    assert len(data["ad_creatives"]) == 40
    assert len(data["campaign_budgets"]) == 20


def test_seed_is_deterministic() -> None:
    first = generate_seed_data(seed=42)
    second = generate_seed_data(seed=42)
    assert first == second


def test_primary_keys_are_unique() -> None:
    data = generate_seed_data(seed=42)
    pk_map = {
        "advertisers": "advertiser_id",
        "publishers": "publisher_id",
        "campaigns": "campaign_id",
        "ad_creatives": "creative_id",
        "campaign_budgets": "budget_id",
    }
    for table, pk in pk_map.items():
        ids = [row[pk] for row in data[table]]
        assert len(ids) == len(set(ids)), f"Duplicate PKs found in {table}"


def test_foreign_keys_are_valid() -> None:
    data = generate_seed_data(seed=42)
    advertiser_ids = {row["advertiser_id"] for row in data["advertisers"]}
    campaign_ids = {row["campaign_id"] for row in data["campaigns"]}

    assert all(c["advertiser_id"] in advertiser_ids for c in data["campaigns"])
    assert all(cr["campaign_id"] in campaign_ids for cr in data["ad_creatives"])
    assert all(b["campaign_id"] in campaign_ids for b in data["campaign_budgets"])


def test_check_constraints_hold() -> None:
    data = generate_seed_data(seed=42)

    assert all(a["status"] in {"ACTIVE", "PAUSED", "INACTIVE"} for a in data["advertisers"])
    assert all(p["status"] in {"ACTIVE", "INACTIVE"} for p in data["publishers"])
    for c in data["campaigns"]:
        assert c["pricing_model"] in {"CPM", "CPC"}
        assert c["status"] in {"ACTIVE", "PAUSED", "COMPLETED"}
        assert c["end_date"] >= c["start_date"]
    for cr in data["ad_creatives"]:
        assert cr["creative_format"] in {"BANNER", "VIDEO", "NATIVE"}
        assert cr["status"] in {"ACTIVE", "ARCHIVED"}
    for b in data["campaign_budgets"]:
        assert b["total_budget_usd"] >= Decimal("0")
        assert b["daily_cap_usd"] >= Decimal("0")
        assert b["daily_cap_usd"] <= b["total_budget_usd"]
        assert b["currency"] == "USD"


def test_new_campaigns_batch_no_pk_collisions() -> None:
    base = generate_seed_data(seed=42)
    advertiser_ids = [a["advertiser_id"] for a in base["advertisers"]]
    batch = generate_new_campaigns_batch(advertiser_ids, seed=43)

    assert len(batch["campaigns"]) == 2
    assert len(batch["ad_creatives"]) == 4
    assert len(batch["campaign_budgets"]) == 2

    base_cmp_ids = {c["campaign_id"] for c in base["campaigns"]}
    new_cmp_ids = {c["campaign_id"] for c in batch["campaigns"]}
    assert base_cmp_ids.isdisjoint(new_cmp_ids)
    assert new_cmp_ids == {"cmp_021", "cmp_022"}

    base_crt_ids = {c["creative_id"] for c in base["ad_creatives"]}
    new_crt_ids = {c["creative_id"] for c in batch["ad_creatives"]}
    assert base_crt_ids.isdisjoint(new_crt_ids)

    base_bgt_ids = {b["budget_id"] for b in base["campaign_budgets"]}
    new_bgt_ids = {b["budget_id"] for b in batch["campaign_budgets"]}
    assert base_bgt_ids.isdisjoint(new_bgt_ids)
