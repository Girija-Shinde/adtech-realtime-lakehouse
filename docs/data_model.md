# AdTech Real-Time Analytics Lakehouse — Data Model

## 1. Source Layer: PostgreSQL (Operational / Batch Reference Data)
Slow-changing platform data extracted incrementally using `updated_at` watermarks. Soft deletes are tracked using `status` or `is_deleted` so historical analytics never break.

### `advertisers`
| Column | Type | Notes |
| :--- | :--- | :--- |
| `advertiser_id` | VARCHAR (PK) | Unique advertiser identifier (e.g., `adv_001`) |
| `advertiser_name` | VARCHAR | Company name (e.g., `Nike`) |
| `industry` | VARCHAR | e.g., `Apparel`, `Finance`, `Tech` |
| `country` | VARCHAR | ISO country code |
| `status` | VARCHAR | `ACTIVE`, `PAUSED`, `INACTIVE` |
| `created_at` | TIMESTAMP | Record creation time (UTC) |
| `updated_at` | TIMESTAMP | Watermark column for incremental extraction |

### `campaigns`
| Column | Type | Notes |
| :--- | :--- | :--- |
| `campaign_id` | VARCHAR (PK) | Unique campaign identifier (e.g., `cmp_101`) |
| `advertiser_id` | VARCHAR (FK) | References `advertisers.advertiser_id` |
| `campaign_name` | VARCHAR | Display name |
| `pricing_model` | VARCHAR | `CPM` (per 1,000 impressions) or `CPC` (per click) |
| `start_date` | DATE | Campaign start date |
| `end_date` | DATE | Campaign end date |
| `status` | VARCHAR | `ACTIVE`, `PAUSED`, `COMPLETED` |
| `created_at` | TIMESTAMP | UTC |
| `updated_at` | TIMESTAMP | Watermark column |

### `ad_creatives`
| Column | Type | Notes |
| :--- | :--- | :--- |
| `creative_id` | VARCHAR (PK) | Unique creative identifier |
| `campaign_id` | VARCHAR (FK) | References `campaigns.campaign_id` |
| `creative_format` | VARCHAR | `BANNER`, `VIDEO`, `NATIVE` |
| `status` | VARCHAR | `ACTIVE`, `ARCHIVED` |
| `created_at` | TIMESTAMP | UTC |
| `updated_at` | TIMESTAMP | Watermark column |

### `publishers`
| Column | Type | Notes |
| :--- | :--- | :--- |
| `publisher_id` | VARCHAR (PK) | Unique publisher identifier |
| `publisher_name` | VARCHAR | App or website name |
| `category` | VARCHAR | e.g., `News`, `Sports`, `Gaming` |
| `country` | VARCHAR | ISO country code |
| `status` | VARCHAR | `ACTIVE`, `INACTIVE` |
| `created_at` | TIMESTAMP | UTC |
| `updated_at` | TIMESTAMP | Watermark column |

### `campaign_budgets`
| Column | Type | Notes |
| :--- | :--- | :--- |
| `budget_id` | VARCHAR (PK) | Unique budget record identifier |
| `campaign_id` | VARCHAR (FK) | References `campaigns.campaign_id` |
| `total_budget_usd` | DECIMAL(12,2) | Total approved campaign budget |
| `daily_cap_usd` | DECIMAL(12,2) | Maximum daily spend limit |
| `currency` | VARCHAR | Default `USD` |
| `updated_at` | TIMESTAMP | Watermark column (drives SCD Type 2 in Silver) |

---

## 2. Source Layer: Kafka Event Schemas (Streaming)
Events are keyed by `campaign_id` in Kafka so events for the same campaign land on the same partition. All timestamps are stored in UTC.

### Topic: `impression_events`
- `event_id` (STRING, unique)
- `campaign_id` (STRING)
- `creative_id` (STRING)
- `publisher_id` (STRING)
- `user_id` (STRING, anonymized)
- `device_type` (STRING: `MOBILE`, `DESKTOP`, `TABLET`)
- `country` (STRING)
- `cost_usd` (DECIMAL(10,6) — impression cost for CPM campaigns; `0` for CPC)
- `event_time` (TIMESTAMP — when the ad was actually shown)
- `ingested_at` (TIMESTAMP — when the pipeline received the event)

### Topic: `click_events`
- `event_id` (STRING, unique)
- `impression_id` (STRING — references `impression_events.event_id`)
- `campaign_id` (STRING)
- `publisher_id` (STRING)
- `user_id` (STRING)
- `cost_usd` (DECIMAL(10,6) — click cost for CPC campaigns; `0` for CPM)
- `event_time` (TIMESTAMP)
- `ingested_at` (TIMESTAMP)

### Topic: `conversion_events`
- `event_id` (STRING, unique)
- `click_id` (STRING — references `click_events.event_id`)
- `campaign_id` (STRING)
- `user_id` (STRING)
- `conversion_type` (STRING: `PURCHASE`, `SIGNUP`, `APP_INSTALL`)
- `conversion_value_usd` (DECIMAL(10,2))
- `event_time` (TIMESTAMP — may arrive minutes or hours after the click)
- `ingested_at` (TIMESTAMP)

---

## 3. Medallion Layer Rules (Apache Iceberg V2 on S3)

### Bronze Layer (`adtech_bronze`)
- **Purpose:** Raw, append-only landing zone for replay and auditing.
- **Rules:** Keep original fields unchanged, add `ingested_at` and `source_system`, partition by `days(ingested_at)`. Never overwrite or delete raw Bronze records.

### Silver Layer (`adtech_silver`)
- **Cleaned Dimensions:** `dim_advertisers`, `dim_campaigns`, `dim_ad_creatives`, `dim_publishers` updated via Iceberg `MERGE` (SCD Type 1 — latest state).
- **SCD Type 2 Dimension (`dim_campaign_budgets`):** Tracks historical budget changes over time using:
  - `budget_sk` (surrogate key)
  - `budget_id`, `campaign_id`, `total_budget_usd`, `daily_cap_usd`
  - `effective_from` (TIMESTAMP), `effective_to` (TIMESTAMP, `NULL` if current), `is_current` (BOOLEAN)
- **Cleaned Events:** `silver_impressions`, `silver_clicks`, `silver_conversions`
  - Partitioned by `days(event_time)` (Iceberg hidden partitioning).
  - Deduplicated on `event_id` using event-time watermarks + Iceberg `MERGE` so late-arriving events land cleanly without duplicates.
- **Quarantine Table (`events_quarantine`):**
  - Captures malformed or invalid events instead of dropping them silently.
  - Columns: `raw_payload` (STRING), `event_type` (STRING), `failure_reason` (STRING — e.g., `missing_campaign_id`, `negative_cost`, `invalid_timestamp`), `ingested_at` (TIMESTAMP).

---

## 4. Gold Layer (`adtech_gold` — dbt Core on Athena)
Business-ready star schema built incrementally with a **48-hour `event_time` lookback window** so late-arriving events automatically update recent partitions without full table rebuilds.

### 1. `fact_campaign_daily`
- **Grain:** 1 row per `campaign_id` per `event_date`.
- **Key Metrics:** `impressions`, `clicks`, `conversions`, `total_spend_usd`, `conversion_value_usd`, `ctr` (`clicks / impressions`), `cvr` (`conversions / clicks`), `cpc` (`spend / clicks`), `cpa` (`spend / conversions`).

### 2. `fact_campaign_hourly`
- **Grain:** 1 row per `campaign_id` per `event_hour`.
- **Key Metrics:** `impressions`, `clicks`, `conversions`, `total_spend_usd`, `ctr`, `cpc`, `spend_pct_change_prev_hour` (window function for spike detection).

### 3. `fact_publisher_performance`
- **Grain:** 1 row per `publisher_id` per `campaign_id` per `event_date`.
- **Key Metrics:** `impressions`, `clicks`, `conversions`, `total_spend_usd`, `ctr`, `cvr`.
- **Rule:** Because `conversion_events` does not carry `publisher_id`, attribute conversions to publishers by joining through `fact_conversion_attribution` (via `click_id`).

### 4. `fact_conversion_attribution`
- **Grain:** 1 row per attributed `conversion_id`.
- **Columns:** `conversion_id`, `click_id`, `impression_id`, `campaign_id`, `publisher_id`, `impression_time`, `click_time`, `conversion_time`, `time_to_convert_seconds`, `conversion_value_usd`.
- **Rule:** Joins each conversion to its matching click and impression within a 24-hour attribution window.

### 5. `fact_budget_pacing`
- **Grain:** 1 row per `campaign_id` per `event_date`.
- **Columns:** `campaign_id`, `event_date`, `daily_spend_usd`, `cumulative_spend_usd`, `active_total_budget_usd`, `remaining_budget_usd`, `budget_utilization_pct`, `pacing_status` (`ON_TRACK`, `UNDERSPENDING`, `OVERSPENDING`).
- **Rule:** Join `dim_campaign_budgets` as of end-of-day (`event_date 23:59:59 UTC`) so mid-day budget changes never cause fan-out duplicate rows.