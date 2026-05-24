# Data Model Reference

## Redis Key Schema

### Fixed window counter

```
fc:ua:{user_id}:{ad_id}:{yyyy-mm-dd}          → INTEGER  (user-ad daily)
fc:ua:{user_id}:{ad_id}:{yyyy-Www}            → INTEGER  (user-ad weekly)
fc:uc:{user_id}:{campaign_id}:{yyyy-mm-dd}    → INTEGER  (user-campaign daily)
fc:uc:{user_id}:{campaign_id}:{yyyy-Www}      → INTEGER  (user-campaign weekly)
fc:hh:{household_id}:{ad_id}:{yyyy-mm-dd}     → INTEGER  (household-ad daily)
```

TTL: 2× window size (set on first INCR, refreshed on each write).

### Sliding window sorted set

```
fc:sw:ua:{user_id}:{ad_id}     → ZSET  score=event_time_ms  member=impression_id
fc:sw:uc:{user_id}:{campaign_id} → ZSET
fc:sw:hh:{household_id}:{ad_id}  → ZSET
```

TTL: window_size + 60 s buffer.

### Approximate sliding window (two fixed counters)

```
fc:ap:ua:{user_id}:{ad_id}:cur → INTEGER  (current window count)
fc:ap:ua:{user_id}:{ad_id}:prv → INTEGER  (previous window count)
```

---

## ClickHouse Schema

### Impression fact table

```sql
CREATE TABLE impressions
(
    impression_id   UUID,
    event_time      DateTime64(3),
    user_id         String,
    ad_id           String,
    campaign_id     String,
    household_id    String,
    region          LowCardinality(String),
    is_late         Bool DEFAULT false,
    is_duplicate    Bool DEFAULT false
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/impressions', '{replica}')
PARTITION BY toYYYYMM(event_time)
ORDER BY (user_id, ad_id, event_time)
TTL event_time + INTERVAL 90 DAY;
```

### Daily summary (billing / dispute resolution)

```sql
CREATE TABLE impressions_daily
(
    event_date      Date,
    user_id         String,
    ad_id           String,
    campaign_id     String,
    impression_count UInt32,
    unique_impression_count UInt32
)
ENGINE = SummingMergeTree()
PARTITION BY toYYYYMM(event_date)
ORDER BY (event_date, user_id, ad_id, campaign_id)
TTL event_date + INTERVAL 730 DAY;  -- 2 years
```

---

## Cap Rules (Postgres)

```sql
CREATE TABLE cap_rules (
    rule_id       UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    scope_type    TEXT NOT NULL,      -- USER_AD | USER_CAMPAIGN | HOUSEHOLD_AD | DEVICE_AD
    ad_id         UUID,               -- NULL means applies to all ads in campaign
    campaign_id   UUID,
    advertiser_id UUID,
    limit_count   INT NOT NULL,
    window_size   INT NOT NULL,       -- seconds
    window_type   TEXT NOT NULL,      -- FIXED | SLIDING | APPROX_SLIDING
    priority      INT NOT NULL DEFAULT 100,
    active        BOOL NOT NULL DEFAULT true,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX ON cap_rules (campaign_id) WHERE active = true;
CREATE INDEX ON cap_rules (ad_id) WHERE active = true;
```

---

## Kafka Topics

| Topic | Key | Partitions | Retention |
|---|---|---|---|
| `impressions` | `user_id` | 128 | 7 days |
| `impressions.late` | `user_id` | 32 | 7 days |
| `cap.sync` | `user_id` | 128 | 1 day |
| `cap.decisions` | `user_id` | 64 | 3 days |
