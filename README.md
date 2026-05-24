# Frequency Capping System

A production-grade design and reference implementation for ad-serving frequency caps.

Ensures a user never sees the same advertisement more than a configured number of times within a given time window — enforced in real time, at high QPS, across multiple cap scopes.

---

## Quick start

```bash
# Start Redis + Kafka locally
docker compose up -d

# Run the reference cap-check service
cd services/cap-check
npm install
npm run dev

# Run the Flink impression-counting job (requires JDK 17+)
cd services/impression-counter
./gradlew run
```

---

## Repository layout

```
freq-cap/
├── docs/
│   ├── design.md               ← Full system design (start here)
│   ├── cap-rules.md            ← Cap rule configuration reference
│   ├── data-model.md           ← Redis key schema + ClickHouse DDL
│   ├── multi-region.md         ← Cross-region sync strategy
│   └── trade-offs.md           ← Accuracy vs latency decision matrix
│
├── services/
│   ├── cap-check/              ← Node.js cap-check service (TypeScript)
│   │   ├── src/
│   │   │   ├── index.ts
│   │   │   ├── checker.ts      ← Core cap logic
│   │   │   ├── cache.ts        ← L1 in-process cache
│   │   │   ├── redis.ts        ← Redis client + Lua scripts
│   │   │   └── rules.ts        ← Cap rule loader
│   │   ├── scripts/
│   │   │   ├── fixed-window.lua
│   │   │   └── sliding-window.lua
│   │   └── package.json
│   │
│   └── impression-counter/     ← Flink stream processing job (Java)
│       └── src/main/java/
│           └── FrequencyCapJob.java
│
├── infra/
│   ├── docker-compose.yml      ← Redis + Kafka for local dev
│   ├── redis/
│   │   └── redis.conf
│   └── kafka/
│       └── topics.sh
│
└── tests/
    ├── unit/                   ← Lua script correctness tests
    └── load/                   ← k6 load test scenarios
```

---

## Design summary

| Concern | Approach |
|---|---|
| Cap check latency | L1 in-process cache → L2 regional Redis (< 2 ms p99) |
| Window types | Fixed (INCR+TTL) · Sliding (sorted set) · Approximate sliding |
| Scopes | user-ad · user-campaign · household-ad · device-ad |
| Impression write | Async Kafka → Flink (dedup + watermark) → Redis + ClickHouse |
| Multi-region | Regional Redis + async global sync bus (~600 ms lag) |
| Delayed events | 5-min Flink watermark; correction job for older |
| Duplicates | Bloom filter · sorted-set member identity · ClickHouse DISTINCT |
| Failure mode | Fail open (over-deliver briefly) rather than drop ad serving |
| Data retention | Redis TTL = 2× window · ClickHouse 90-day impression TTL |

See [`docs/design.md`](docs/design.md) for the full write-up.

---

## Cap rule examples

```jsonc
// At most 3 impressions per user per ad per day (sliding)
{
  "rule_id": "r1",
  "scope_type": "USER_AD",
  "limit": 3,
  "window_size": 86400,
  "window_type": "SLIDING"
}

// At most 10 impressions per user per campaign per week (fixed)
{
  "rule_id": "r2",
  "scope_type": "USER_CAMPAIGN",
  "limit": 10,
  "window_size": 604800,
  "window_type": "FIXED"
}

// Household-level cap — 5 per day across all devices in household
{
  "rule_id": "r3",
  "scope_type": "HOUSEHOLD_AD",
  "limit": 5,
  "window_size": 86400,
  "window_type": "FIXED"
}
```

---

## License

MIT
