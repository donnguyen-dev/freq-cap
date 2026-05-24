/**
 * checker.ts
 * Core cap-check logic: L1 cache → Redis.
 *
 * Flow:
 *  1. For each applicable rule (ordered by priority):
 *     a. Build the Redis key for this scope + window
 *     b. Check L1 cache — if count < limit, return ELIGIBLE (fast path)
 *     c. On L1 miss (or near-limit), go to Redis
 *     d. If Redis returns CAPPED, return immediately
 *  2. All rules passed → ELIGIBLE; increment all Redis keys.
 */

import { AdRequest, CapCheckResult, CapRule } from './types';
import { getL1Count, setL1Count, evictL1 } from './cache';
import {
  fixedWindowCheckAndIncr,
  slidingWindowCheckAndAdd,
  approxSlidingWindowCheckAndIncr,
} from './redis';
import { getApplicableRules } from './rules';

// ─── key builders ─────────────────────────────────────────────────────────────

function windowBucket(rule: CapRule, nowMs: number): string {
  const d = new Date(nowMs);
  if (rule.windowSize <= 3_600) {
    // hourly
    return `${d.getUTCFullYear()}-${pad(d.getUTCMonth() + 1)}-${pad(d.getUTCDate())}T${pad(d.getUTCHours())}`;
  }
  if (rule.windowSize <= 86_400) {
    // daily
    return `${d.getUTCFullYear()}-${pad(d.getUTCMonth() + 1)}-${pad(d.getUTCDate())}`;
  }
  if (rule.windowSize <= 604_800) {
    // weekly (ISO week)
    return `${d.getUTCFullYear()}-W${pad(isoWeek(d))}`;
  }
  // monthly
  return `${d.getUTCFullYear()}-${pad(d.getUTCMonth() + 1)}`;
}

function pad(n: number): string {
  return String(n).padStart(2, '0');
}

function isoWeek(d: Date): number {
  const tmp = new Date(Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate()));
  const dayNum = tmp.getUTCDay() || 7;
  tmp.setUTCDate(tmp.getUTCDate() + 4 - dayNum);
  const yearStart = new Date(Date.UTC(tmp.getUTCFullYear(), 0, 1));
  return Math.ceil(((tmp.getTime() - yearStart.getTime()) / 86_400_000 + 1) / 7);
}

function scopeEntity(rule: CapRule, req: AdRequest): string {
  switch (rule.scopeType) {
    case 'USER_AD':
      return `{${req.userId}}:${req.adId}`;
    case 'USER_CAMPAIGN':
      return `{${req.userId}}:${req.campaignId}`;
    case 'USER_ADVERTISER':
      return `{${req.userId}}:${req.advertiserId}`;
    case 'HOUSEHOLD_AD':
      return `{${req.householdId ?? req.userId}}:${req.adId}`;
    case 'HOUSEHOLD_CAMPAIGN':
      return `{${req.householdId ?? req.userId}}:${req.campaignId}`;
    case 'DEVICE_AD':
      return `{${req.deviceFingerprint ?? req.userId}}:${req.adId}`;
  }
}

function buildKey(rule: CapRule, req: AdRequest, nowMs: number): string {
  const scopePrefix = rule.scopeType.toLowerCase().replace('_', ':');
  const entity = scopeEntity(rule, req);

  if (rule.windowType === 'SLIDING') {
    return `fc:sw:${scopePrefix}:${entity}`;
  }
  if (rule.windowType === 'APPROX_SLIDING') {
    const bucket = windowBucket(rule, nowMs);
    return `fc:ap:${scopePrefix}:${entity}:${bucket}`;
  }
  // FIXED
  const bucket = windowBucket(rule, nowMs);
  return `fc:${scopePrefix}:${entity}:${bucket}`;
}

// ─── window start for approximate sliding window ──────────────────────────────

function windowStartMs(rule: CapRule, nowMs: number): number {
  const windowMs = rule.windowSize * 1000;
  // Align to the start of the current fixed window
  return Math.floor(nowMs / windowMs) * windowMs;
}

// ─── main check ───────────────────────────────────────────────────────────────

export async function checkAndRecord(req: AdRequest): Promise<CapCheckResult> {
  const start = Date.now();
  const rules = getApplicableRules(req.adId, req.campaignId, req.advertiserId);

  for (const rule of rules) {
    const nowMs = req.timestampMs;
    const key = buildKey(rule, req, nowMs);

    // ── L1 fast path ──────────────────────────────────────────────────────
    const l1Count = getL1Count(req.userId, rule.ruleId);
    if (l1Count !== null && l1Count < rule.limitCount - 1) {
      // Clearly under limit; update L1 optimistically and continue
      setL1Count(req.userId, rule.ruleId, l1Count + 1);
      continue;
    }

    // L1 miss or near-limit → authoritative Redis check
    evictL1(req.userId, rule.ruleId);

    // ── Redis check + increment ───────────────────────────────────────────
    let eligible: boolean;

    try {
      if (rule.windowType === 'SLIDING') {
        eligible = await slidingWindowCheckAndAdd(
          key,
          nowMs,
          rule.windowSize * 1000,
          rule.limitCount,
          req.impressionId,
        );
      } else if (rule.windowType === 'APPROX_SLIDING') {
        const winStartMs = windowStartMs(rule, nowMs);
        const prevWinStartMs = winStartMs - rule.windowSize * 1000;
        const prevBucketDate = new Date(prevWinStartMs);
        const prevBucket = windowBucket({ ...rule, windowSize: rule.windowSize }, prevBucketDate.getTime());
        const scopePrefix = rule.scopeType.toLowerCase().replace('_', ':');
        const entity = scopeEntity(rule, req);
        const curBucket = windowBucket(rule, nowMs);
        const curKey = `fc:ap:${scopePrefix}:${entity}:${curBucket}`;
        const prvKey = `fc:ap:${scopePrefix}:${entity}:${prevBucket}`;
        eligible = await approxSlidingWindowCheckAndIncr(
          curKey,
          prvKey,
          nowMs,
          winStartMs,
          rule.windowSize * 1000,
          rule.limitCount,
        );
      } else {
        // FIXED
        eligible = await fixedWindowCheckAndIncr(
          key,
          rule.limitCount,
          rule.windowSize * 2,   // TTL = 2× window
        );
      }
    } catch (err) {
      // Redis unavailable → fail open (serve ad, risk slight over-delivery)
      console.error(`[checker] Redis error for rule ${rule.ruleId}:`, err);
      eligible = true;
    }

    if (!eligible) {
      return {
        decision: 'CAPPED',
        requestId: req.requestId,
        triggeredRuleId: rule.ruleId,
        limitAtDecision: rule.limitCount,
        cacheTier: 'REDIS',
        latencyMs: Date.now() - start,
      };
    }

    // Eligible for this rule — warm L1 with a conservative count
    setL1Count(req.userId, rule.ruleId, rule.limitCount - 1);
  }

  return {
    decision: 'ELIGIBLE',
    requestId: req.requestId,
    cacheTier: 'REDIS',
    latencyMs: Date.now() - start,
  };
}
