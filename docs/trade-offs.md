# Accuracy vs. Latency — Decision Matrix

## Window Type Selection

| Scenario | Recommended window type | Why |
|---|---|---|
| limit ≤ 20, strict accuracy | SLIDING (sorted set) | Near-zero boundary error; sorted set stays tiny |
| limit ≤ 20, standard | APPROX_SLIDING | Same latency, 4× less memory |
| limit > 20 | APPROX_SLIDING | Sorted set grows large; ~1% error acceptable |
| Household-level | FIXED | Household ID is probabilistic anyway |
| Retargeting frequency | FIXED | Boundary over-delivery is commercially acceptable |

## Consistency Level Selection

| Scenario | Mode | Extra cost |
|---|---|---|
| Premium brand safety | `strict_cap: true` → Global Redis | +~13 ms p99 |
| Standard programmatic | Default regional Redis + L1 cache | baseline |
| Performance campaigns | Budget allocation (no per-request Redis) | slight over-delivery |
| Audience suppression | Strict mode | Must not show ad to converted user |

## Failure Mode Decision Tree

```
Redis unavailable?
  ├── L1 cache still warm (< TTL)?
  │     → Serve from L1. Log decision. Continue.
  └── L1 expired?
        ├── Campaign has strict_cap?
        │     → BLOCK ad serving. Return 503 to ad server.
        └── Standard campaign?
              → FAIL OPEN: serve ad, risk over-delivery.
                 Log incident. Trigger cap reconciliation post-recovery.
```

**Rationale**: A brief outage causing +1–2 impressions per user is far cheaper than a complete ad-serving blackout. Advertisers with strict SLAs opt into the strict mode and accept the latency cost.

## Memory vs. Accuracy (Approximate Sliding Window)

The approximate sliding window formula:

```
elapsed = (now - window_start_ms) / window_size_ms
effective_count = current_count + previous_count × (1 - elapsed)
```

Error bound: maximum ~1 impression undercount or overcount at the window boundary.

| limit | Error rate | Memory (fixed) | Memory (sorted set) |
|---|---|---|---|
| 3 | <33% at boundary | 8 bytes | ~120 bytes |
| 10 | <10% at boundary | 8 bytes | ~400 bytes |
| 100 | <1% at boundary | 8 bytes | ~4 KB |

For limit = 3, use SLIDING (sorted set) — boundary errors are too visible. For limit ≥ 10, APPROX_SLIDING is usually sufficient.

## L1 Cache Staleness

L1 cache TTL of 500 ms means a capped user (limit = 3) could see at most:

```
extra_impressions ≤ num_pods_serving_user × (500ms / inter-ad-request-interval)
```

For a typical user seeing 1 ad every ~10 seconds across 2 pods:
```
extra = 2 × (0.5 / 10) = 0.1 extra impressions per L1 TTL cycle
```

Negligible in practice. For users being hammered with retargeting (every 1 s), extra can reach 1–2 impressions per second of staleness — at which point pod-level user affinity routing eliminates the problem.
