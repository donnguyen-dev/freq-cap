# Frequency Capping System — Full Design

## 1. Goals & Non-Goals

| Category | Requirement |
|---|---|
| **Correctness** | A configured cap is a hard limit, not a guideline |
| **Latency** | Cap check adds < 2 ms p99 to ad-serving path |
| **Throughput** | 500K–1M ad requests/second globally |
| **Scopes** | USER_AD, USER_CAMPAIGN, HOUSEHOLD_AD, DEVICE_AD, and future extensions |
| **Windows** | Hour, day, week, month; fixed or sliding |
| **Non-goal** | Perfect cross-region consistency (eventual is acceptable) |
| **Non-goal** | Sub-millisecond cap check (network is the bottleneck) |

---

## 2. Architecture Overview

```
┌─────────────────────────────────────────────────────────────────┐
│                        AD REQUEST PATH                          │
│                                                                 │
│  Browser/App ──► CDN/Edge ──► Ad Server ──► Cap Check Service  │
│                                                  │              │
│                                    ┌─────────────┘              │
│                                    ▼                            │
│                          ┌─────────────────┐                   │
│                          │  Local L1 Cache  │ (in-process,      │
│                          │   (per pod)      │  ~500ms TTL)      │
│                          └────────┬────────┘                   │
│                                   │ miss                        │
│                                   ▼                             │
│                          ┌─────────────────┐                   │
│                          │  Redis Cluster   │ (L2, regional)    │
│                          │  (per region)    │                   │
│                          └─────────────────┘                   │
└─────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────┐
│                    IMPRESSION WRITE PATH                        │
│                                                                 │
│  Ad Server ──► Kafka ──► Flink Stream Job ──► Redis (counts)   │
│                    │                      └──► ClickHouse       │
│                    └──► Dead Letter Queue (anomalies)           │
└─────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────┐
│                    CROSS-REGION SYNC                            │
│                                                                 │
│  Region A Redis ◄──► Global Sync Bus (Kafka) ◄──► Region B    │
│                       (async, ~300-600ms lag)                   │
└─────────────────────────────────────────────────────────────────┘
```

---

## 3. Real-Time Cap Check

### 3.1 Check-and-serve loop

```
function canServeAd(user_id, ad_id, campaign_id, household_id):
  rules = getApplicableRules(ad_id, campaign_id)

  for each rule in rules (ordered by priority):
    key   = buildKey(rule.scope_type, user_id, ad_id, campaign_id, household_id)
    count = getCount(key, rule.window_size, rule.window_type)

    if count >= rule.limit:
      return CAPPED (with rule_id for diagnostics)

  return ELIGIBLE
```

### 3.2 Redis key schema

```
fc:{scope}:{entity_hash}:{window_bucket}
```

| Scope | Example key |
|---|---|
| USER_AD | `fc:ua:{user_id}:{ad_id}:{yyyy-mm-dd}` |
| USER_CAMPAIGN | `fc:uc:{user_id}:{campaign_id}:{week_number}` |
| HOUSEHOLD_AD | `fc:hh:{household_id}:{ad_id}:{yyyy-mm-dd}` |

`window_bucket` is omitted for sliding windows (the time range is computed from the sorted set at check time).

Hash tags (`{user_id}`) ensure all keys for a user land on the same Redis cluster slot, enabling multi-key Lua scripts.

### 3.3 Fixed window (INCR + TTL)

See [`../services/cap-check/scripts/fixed-window.lua`](../services/cap-check/scripts/fixed-window.lua).

Atomic check-and-increment in one Redis round-trip via Lua. TTL = 2× window size.

**Trade-off**: A user can see up to `2 × limit` impressions straddling a window boundary (the "midnight problem"). Acceptable for most campaigns.

### 3.4 Sliding window (sorted set)

See [`../services/cap-check/scripts/sliding-window.lua`](../services/cap-check/scripts/sliding-window.lua).

Uses a Redis sorted set where each member is a unique `impression_id` and the score is `event_time_ms`. On each check:

1. `ZREMRANGEBYSCORE` evicts entries outside the window.
2. `ZCARD` returns the current count.
3. If eligible, `ZADD` inserts the new impression.

**Trade-off**: O(log N) per request. Excellent for small limits (≤ 20). For larger limits, switch to approximate sliding window.

### 3.5 Approximate sliding window

Uses two fixed-window counters to approximate a sliding window with ~1% error:

```
elapsed_fraction = time_since_window_start / window_size
effective_count  = current_window_count
                 + previous_window_count × (1 - elapsed_fraction)
```

**Trade-off**: O(1) memory, O(1) check, <1% error at boundaries. Best for high-frequency caps (limit > 20).

### 3.6 L1 in-process cache

Each pod keeps a `HashMap<(user_id, rule_id), {count, expires_at}>` with 500 ms TTL.

- On L1 hit: no Redis round-trip needed.
- When `count == limit - 1`: invalidate L1 entry; all subsequent checks go to Redis.
- Cache hit rate: ~80% in practice, reducing Redis QPS by 5×.

---

## 4. Impression Counting Pipeline

### 4.1 Kafka event schema

```json
{
  "impression_id": "uuid",
  "user_id":       "string",
  "ad_id":         "string",
  "campaign_id":   "string",
  "household_id":  "string",
  "event_time":    1234567890123,
  "server_time":   1234567890456,
  "region":        "us-east-1"
}
```

Topic: `impressions` — keyed on `user_id` for per-user ordering.

### 4.2 Flink stream job

See [`../services/impression-counter/src/main/java/FrequencyCapJob.java`](../services/impression-counter/src/main/java/FrequencyCapJob.java).

```
Kafka Source (event_time watermarks, 5-min late tolerance)
  → Deduplication (bloom filter on impression_id, per 1h epoch)
  → Keyed aggregation per (user, ad, cap_window)
  → Side output: late events > 5 min → LateImpressionTopic
  → Redis sink: conditional INCR
  → ClickHouse sink: append-only fact table
```

### 4.3 Handling anomalies

| Anomaly | Handling |
|---|---|
| **Delayed** (< 5 min) | Flink watermark absorbs; event_time used for window placement |
| **Delayed** (5 min – 24 h) | Correction job: increments Redis retroactively; flags "retroactively capped" users |
| **Delayed** (> 24 h) | ClickHouse only; no Redis update; billing reconciliation flag |
| **Duplicate** | Bloom filter (Flink) → sorted-set member dedup (Redis) → DISTINCT (ClickHouse) |
| **Out-of-order** | Flink event-time windowing handles correctly; Redis sorted set insertion is order-independent |

---

## 5. Multi-Scope Support

### 5.1 Scope taxonomy

```
USER_AD            → (user_id, ad_id)
USER_CAMPAIGN      → (user_id, campaign_id)
USER_ADVERTISER    → (user_id, advertiser_id)
HOUSEHOLD_AD       → (household_id, ad_id)
HOUSEHOLD_CAMPAIGN → (household_id, campaign_id)
DEVICE_AD          → (device_fingerprint, ad_id)
```

All scopes share the same infrastructure. Adding a new scope is a config change + one key-building function.

### 5.2 Household identity resolution

```
1. Authenticated users:  household_id from cross-device login graph
2. Connected TV:         household_id from IP + device_type
3. Mobile:               probabilistic match (IP + time window + browsing patterns)
4. Fallback:             hash(truncated_ip + day_bucket)
```

Household identity is probabilistic; household-scope caps are "best effort" and disclosed in campaign contracts.

### 5.3 Parallel multi-scope check

All applicable rules for a request are pipelined into a single Redis round-trip (GET all, then conditionally increment all):

```
PIPELINE GET:
  fc:ua:{user}:{ad}:{day}       → 2  (limit 3)
  fc:uc:{user}:{camp}:{week}    → 7  (limit 10)
  fc:hh:{hh}:{ad}:{day}        → 1  (limit 5)

All under limit → Lua increment for all 3 keys (same Redis slot via hash tags)
```

---

## 6. High QPS & Low Latency

### 6.1 Traffic model

```
Global: 1M RPS
  → 8 regions × 125K RPS each
      → 50 pods × 2,500 RPS each
          → L1 cache absorbs ~80% → ~500 RPS reach Redis per pod
  → Redis cluster: ~50K RPS per region  (well within <5ms latency)
```

### 6.2 Redis cluster configuration

| Parameter | Value |
|---|---|
| Hash slots | 16,384 (sharded on user_id) |
| Shards | 16 |
| Replicas per shard | 2 (1 read replica + 1 standby) |
| Max memory per node | 64 GB (`allkeys-lru` eviction) |
| Connection pool per pod | 50 connections |

### 6.3 Latency budget

| Path | Latency |
|---|---|
| L1 cache hit | ~0.01 ms |
| L2 Redis hit (pipelined GET + Lua) | ~0.5–1 ms |
| L2 Redis miss (sliding window eviction) | ~1–2 ms |
| Cross-region Redis (avoided by design) | ~30–80 ms |

### 6.4 Circuit breakers

- Redis p95 > 5 ms → switch to L1-only mode (stale, no Redis). Slight over-delivery accepted.
- On pod restart: shadow warmup prefetches cap counts for top-1000 users before accepting live traffic.

---

## 7. Multi-Region & Eventual Consistency

### 7.1 Standard mode (eventual)

Each region has its own Redis cluster. Increments are written locally (~0 ms) and asynchronously synced to other regions via a global Kafka bus (~300–600 ms lag). Cross-region impressions in the same ~600 ms window may cause 1–2 extra impressions.

User affinity routing (CDN consistent-hashes on `user_id`) keeps cross-region impressions below 1% of traffic.

### 7.2 Strict mode (global Redis)

Campaigns with `strict_cap: true` use Redis Enterprise Active-Active (synchronous replication). Latency p99 rises to ~15 ms; over-delivery is eliminated. Priced at a premium.

---

## 8. Data Retention & Expiration

| Storage | Data | Retention |
|---|---|---|
| Redis | Cap counters | TTL = 2× window size |
| Kafka | Raw impression events | 7 days (then S3/Parquet archive) |
| ClickHouse | Impression fact table | 90 days (partition drop) |
| ClickHouse | Daily summary aggregates | 2 years (billing disputes) |

---

## 9. Accuracy vs. Latency Trade-offs

| Approach | Over-delivery risk | Latency | Best for |
|---|---|---|---|
| Global-sync Redis (strict) | ~0 | ~15 ms p99 | Premium brand campaigns |
| Fixed window + L1 cache | Up to `2 × limit` at boundary | < 2 ms p99 | Most campaigns |
| Approximate sliding window | < 1% at boundary | < 2 ms p99 | High-frequency caps |
| Sliding window (sorted set) | Near zero | ~2 ms p99 | Low limits (≤ 20), strict |
| Budget allocation | Up to `num_pods × slice` | ~0 ms | Total impression caps |

---

## 10. Operational Runbook

### Alert: cap check p99 > 5 ms
1. Check Redis CPU and memory.
2. If memory > 80%: flush expired keys (`redis-cli --scan --pattern 'fc:*' | xargs redis-cli del`).
3. If CPU-bound: scale Redis shards or increase connection pool.

### Alert: impression pipeline lag > 60 s
1. Check Kafka consumer group offset (`kafka-consumer-groups.sh --describe`).
2. Check Flink job manager for backpressure.
3. If Redis sink is slow: check Redis write latency; consider batching.

### Redis failover
Redis Sentinel auto-promotes a replica. L1 cache serves stale data during the ~10 s failover. No ad serving interruption.

### Cap rule change
Update `cap_rules` table in Postgres. Config service propagates within 30 s. No deploy required.
