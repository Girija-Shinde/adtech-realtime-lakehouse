-- AdTech Real-Time Analytics Lakehouse
-- Operational PostgreSQL schema (source of truth: docs/data_model.md)
-- Runs automatically once when the PostgreSQL volume is first initialized.

CREATE TABLE IF NOT EXISTS advertisers (
    advertiser_id   VARCHAR(64)  PRIMARY KEY,
    advertiser_name VARCHAR(255) NOT NULL,
    industry        VARCHAR(100) NOT NULL,
    country         VARCHAR(10)  NOT NULL,
    status          VARCHAR(20)  NOT NULL DEFAULT 'ACTIVE'
                    CHECK (status IN ('ACTIVE', 'PAUSED', 'INACTIVE')),
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS campaigns (
    campaign_id   VARCHAR(64)  PRIMARY KEY,
    advertiser_id VARCHAR(64)  NOT NULL REFERENCES advertisers(advertiser_id),
    campaign_name VARCHAR(255) NOT NULL,
    pricing_model VARCHAR(10)  NOT NULL
                  CHECK (pricing_model IN ('CPM', 'CPC')),
    start_date    DATE         NOT NULL,
    end_date      DATE         NOT NULL,
    status        VARCHAR(20)  NOT NULL DEFAULT 'ACTIVE'
                  CHECK (status IN ('ACTIVE', 'PAUSED', 'COMPLETED')),
    created_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    CHECK (end_date >= start_date)
);

CREATE TABLE IF NOT EXISTS ad_creatives (
    creative_id     VARCHAR(64)  PRIMARY KEY,
    campaign_id     VARCHAR(64)  NOT NULL REFERENCES campaigns(campaign_id),
    creative_format VARCHAR(20)  NOT NULL
                    CHECK (creative_format IN ('BANNER', 'VIDEO', 'NATIVE')),
    status          VARCHAR(20)  NOT NULL DEFAULT 'ACTIVE'
                    CHECK (status IN ('ACTIVE', 'ARCHIVED')),
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS publishers (
    publisher_id   VARCHAR(64)  PRIMARY KEY,
    publisher_name VARCHAR(255) NOT NULL,
    category       VARCHAR(100) NOT NULL,
    country        VARCHAR(10)  NOT NULL,
    status         VARCHAR(20)  NOT NULL DEFAULT 'ACTIVE'
                   CHECK (status IN ('ACTIVE', 'INACTIVE')),
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS campaign_budgets (
    budget_id        VARCHAR(64)   PRIMARY KEY,
    campaign_id      VARCHAR(64)   NOT NULL REFERENCES campaigns(campaign_id),
    total_budget_usd NUMERIC(12,2) NOT NULL CHECK (total_budget_usd >= 0),
    daily_cap_usd    NUMERIC(12,2) NOT NULL CHECK (daily_cap_usd >= 0),
    currency         VARCHAR(10)   NOT NULL DEFAULT 'USD',
    updated_at       TIMESTAMPTZ   NOT NULL DEFAULT NOW()
);

-- Indexes to speed up incremental watermark extraction and joins
CREATE INDEX IF NOT EXISTS idx_advertisers_updated_at      ON advertisers (updated_at);
CREATE INDEX IF NOT EXISTS idx_campaigns_updated_at        ON campaigns (updated_at);
CREATE INDEX IF NOT EXISTS idx_campaigns_advertiser_id     ON campaigns (advertiser_id);
CREATE INDEX IF NOT EXISTS idx_ad_creatives_updated_at     ON ad_creatives (updated_at);
CREATE INDEX IF NOT EXISTS idx_ad_creatives_campaign_id    ON ad_creatives (campaign_id);
CREATE INDEX IF NOT EXISTS idx_publishers_updated_at       ON publishers (updated_at);
CREATE INDEX IF NOT EXISTS idx_campaign_budgets_updated_at ON campaign_budgets (updated_at);
CREATE INDEX IF NOT EXISTS idx_campaign_budgets_campaign   ON campaign_budgets (campaign_id);

-- Auto-bump updated_at on every UPDATE so watermark extraction never misses changes
CREATE OR REPLACE FUNCTION set_updated_at()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_advertisers_updated_at ON advertisers;
CREATE TRIGGER trg_advertisers_updated_at
    BEFORE UPDATE ON advertisers
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

DROP TRIGGER IF EXISTS trg_campaigns_updated_at ON campaigns;
CREATE TRIGGER trg_campaigns_updated_at
    BEFORE UPDATE ON campaigns
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

DROP TRIGGER IF EXISTS trg_ad_creatives_updated_at ON ad_creatives;
CREATE TRIGGER trg_ad_creatives_updated_at
    BEFORE UPDATE ON ad_creatives
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

DROP TRIGGER IF EXISTS trg_publishers_updated_at ON publishers;
CREATE TRIGGER trg_publishers_updated_at
    BEFORE UPDATE ON publishers
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

DROP TRIGGER IF EXISTS trg_campaign_budgets_updated_at ON campaign_budgets;
CREATE TRIGGER trg_campaign_budgets_updated_at
    BEFORE UPDATE ON campaign_budgets
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();
