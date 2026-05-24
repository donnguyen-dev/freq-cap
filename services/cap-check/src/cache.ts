/**
 * cache.ts
 * L1 in-process cache for cap counts.
 *
 * Keyed by "{userId}:{ruleId}" → { count, expiresAt }.
 * TTL of 500 ms reduces Redis QPS by ~80% on hot users.
 *
 * Invariant: when count reaches limit - 1, the entry is evicted
 * so the next request goes straight to Redis for an authoritative check.
 */

import { LRUCache } from 'lru-cache';

const L1_TTL_MS = 500;
const MAX_ENTRIES = 100_000;  // ~100K active (userId, ruleId) pairs per pod

interface CacheEntry {
  count: number;
  expiresAt: number;
}

const cache = new LRUCache<string, CacheEntry>({
  max: MAX_ENTRIES,
  // LRU eviction keeps hot users warm; cold users naturally drop out
});

function cacheKey(userId: string, ruleId: string): string {
  return `${userId}:${ruleId}`;
}

export function getL1Count(userId: string, ruleId: string): number | null {
  const key = cacheKey(userId, ruleId);
  const entry = cache.get(key);
  if (!entry) return null;
  if (Date.now() > entry.expiresAt) {
    cache.delete(key);
    return null;
  }
  return entry.count;
}

export function setL1Count(userId: string, ruleId: string, count: number): void {
  cache.set(cacheKey(userId, ruleId), {
    count,
    expiresAt: Date.now() + L1_TTL_MS,
  });
}

/**
 * Evict an entry so the next check goes to Redis.
 * Called when count is approaching the limit.
 */
export function evictL1(userId: string, ruleId: string): void {
  cache.delete(cacheKey(userId, ruleId));
}

export function l1Stats(): { size: number; maxSize: number } {
  return { size: cache.size, maxSize: MAX_ENTRIES };
}
