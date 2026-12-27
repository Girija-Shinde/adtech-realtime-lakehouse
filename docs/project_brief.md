# AdTech Real-Time Analytics Lakehouse — Project Brief

## 1. Project Overview
An end-to-end Data Engineering lakehouse for **advertiser/DSP campaign performance analytics**. It ingests slow-changing campaign metadata in batch and high-volume user interaction events in near real time into a unified **Apache Iceberg V2** lakehouse on Amazon S3, queried via Amazon Athena.

## 2. Business Use Case & KPIs
Advertisers (such as Nike) run campaigns across publishers with defined budgets, creatives, and dates. Ad delivery generates three linked events:
- **Impressions:** An ad is displayed.
- **Clicks:** A user clicks an ad (references an `impression_id`).
- **Conversions:** A user completes a purchase or goal (references a `click_id`, often arriving minutes or hours later).

### Core Metrics Answered
- Total **impressions**, **clicks**, **conversions**, and **spend** by campaign, advertiser, and publisher.
- **CTR** (Click-Through Rate), **CVR** (Conversion Rate), **CPC** (Cost Per Click), and **CPA** (Cost Per Acquisition).
- **Budget pacing:** Budget spent vs. remaining and unusual spend spikes.
- **Hourly & daily trends** and **late-arriving event corrections** without double-counting.

## 3. Unified Lakehouse Architecture (v1)
- **Batch path (reference data):** PostgreSQL (`advertisers`, `campaigns`, `ad_creatives`, `publishers`, `campaign_budgets`) -> Python incremental extractor (watermarks + pagination) -> S3 Bronze -> PySpark -> Iceberg Silver dimensions (with SCD Type 2 for budget/campaign history).
- **Streaming path (event data):** Python synthetic event generator -> Apache Kafka (KRaft mode) -> Spark Structured Streaming (schema validation, event-time watermarks, deduplication, checkpointing) -> Iceberg Bronze & Silver (`impressions`, `clicks`, `conversions`, plus `events_quarantine` for invalid records).
- **Gold analytics layer:** dbt Core (`dbt-athena`) building incremental star-schema models with a 24–48 hour lookback window (`fact_campaign_daily`, `fact_campaign_hourly`, `fact_publisher_performance`, `fact_conversion_attribution`, `fact_budget_pacing`).
- **Orchestration & reliability:** Local Apache Airflow DAGs running batch syncs, dbt Gold models, Bronze-vs-Silver-vs-Gold reconciliation checks, and Iceberg maintenance (`rewrite_data_files` compaction and snapshot expiration).
- **AWS cost guardrail:** All compute runs locally in Docker on WSL. AWS is used strictly for S3, AWS Glue Data Catalog, and Amazon Athena.

## 4. Key Engineering Features
- **Ingestion:** Full + incremental watermark extraction, pagination, and idempotent backfills.
- **Streaming:** Realistic event generator (duplicates, bad records, late events, one skewed "mega campaign"), Kafka partitioning, watermarking, checkpointing, and a quarantine table.
- **Lakehouse:** Iceberg V2 `MERGE` upserts, SCD Type 2, time travel, compaction, and snapshot expiration.
- **Optimization & testing:** Intentional Spark data-skew experiment (with before/after Spark UI metrics), `pytest` unit tests, dbt tests, and Bronze/Silver/Gold reconciliation.
- **Infra & CI:** Minimal Terraform (S3, Glue Catalog, IAM) and GitHub Actions (`pytest` + linting).

### Out of Scope for v1
- External Google Ads / Meta Ads APIs, AWS CloudWatch log shipping, and AI Analyst features.

## 5. 10-Day Build Roadmap
- **Day 1:** Architecture, data model (`docs/data_model.md`), repo setup, AWS S3/Glue/IAM + \$10 billing alert.
- **Day 2:** PostgreSQL in Docker + seeded reference data generator (with simulated updates).
- **Day 3:** Python full & incremental batch extractor writing to S3 Bronze.
- **Day 4:** PySpark Silver transformations + Iceberg `MERGE` (SCD Type 2) + Athena time travel.
- **Day 5:** dbt Core (`dbt-athena`) Gold star schema with lookback windows + SQL tests.
- **Day 6:** Kafka (KRaft) in Docker + realistic synthetic event generator (including skew and late events).
- **Day 7:** Spark Structured Streaming to Iceberg Bronze/Silver + `events_quarantine` + checkpoint recovery.
- **Day 8:** Airflow DAGs for batch/dbt orchestration, Bronze-vs-Silver-vs-Gold reconciliation, and Iceberg compaction.
- **Day 9:** Spark data-skew optimization experiment (Spark UI before/after) + `pytest` suite.
- **Day 10:** Minimal Terraform (S3/Glue/IAM), GitHub Actions CI, and portfolio README with architecture diagram.