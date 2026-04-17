CREATE DATABASE IF NOT EXISTS ad_events;

USE ad_events;

CREATE TABLE IF NOT EXISTS ad_events (
    event_id UUID,
    campaign_id UInt64,
    user_id UInt64,
    event_type Enum8('CLICK' = 1, 'IMPRESSION' = 2),
    event_time DateTime64(3),
    ad_unit_id UInt64,
    device_type Enum8('MOBILE' = 1, 'DESKTOP' = 2, 'TABLET' = 3),
    country_code FixedString(2),
    revenue Decimal(10, 2)
)
ENGINE = MergeTree()
PARTITION BY toYYYYMMDD(event_time)
ORDER BY (campaign_id, event_time, event_id)
SETTINGS index_granularity = 8192;

CREATE MATERIALIZED VIEW IF NOT EXISTS ad_events_hourly
ENGINE = SummingMergeTree()
PARTITION BY toYYYYMM(event_hour)
ORDER BY (campaign_id, event_hour)
AS SELECT
    campaign_id,
    toStartOfHour(event_time) AS event_hour,
    countIf(event_type = 'CLICK') AS click_count,
    countIf(event_type = 'IMPRESSION') AS impression_count,
    sum(revenue) AS total_revenue
FROM ad_events
GROUP BY campaign_id, event_hour;
