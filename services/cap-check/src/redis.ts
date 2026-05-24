/**
 * redis.ts
 * Redis client setup and Lua script loaders.
 *
 * Scripts are loaded once at startup (SCRIPT LOAD) and called via EVALSHA.
 * This avoids sending the full Lua body on every request.
 */

import Redis from 'ioredis';
import * as fs from 'fs';
import * as path from 'path';

// ─── client ──────────────────────────────────────────────────────────────────

export const redis = new Redis({
  host: process.env.REDIS_HOST ?? 'localhost',
  port: parseInt(process.env.REDIS_PORT ?? '6379', 10),
  maxRetriesPerRequest: 2,
  connectTimeout: 2_000,
  commandTimeout: 1_500,    // fail fast; L1 fallback kicks in above this
  lazyConnect: true,
});

redis.on('error', (err) => {
  console.error('[redis] connection error:', err.message);
});

// ─── script SHAs ─────────────────────────────────────────────────────────────

let fixedWindowSha: string;
let slidingWindowSha: string;
let approxSlidingWindowSha: string;

function loadScript(filename: string): string {
  return fs.readFileSync(
    path.join(__dirname, '..', 'scripts', filename),
    'utf8',
  );
}

export async function loadLuaScripts(): Promise<void> {
  fixedWindowSha = await redis.script('LOAD', loadScript('fixed-window.lua')) as string;
  slidingWindowSha = await redis.script('LOAD', loadScript('sliding-window.lua')) as string;
  approxSlidingWindowSha = await redis.script('LOAD', loadScript('approx-sliding-window.lua')) as string;
  console.log('[redis] Lua scripts loaded');
}

// ─── fixed window ─────────────────────────────────────────────────────────────

/**
 * Atomically check and increment a fixed-window counter.
 * @returns true if eligible (incremented), false if capped
 */
export async function fixedWindowCheckAndIncr(
  key: string,
  limit: number,
  windowTtlSeconds: number,
): Promise<boolean> {
  const result = await redis.evalsha(
    fixedWindowSha,
    1,            // numkeys
    key,          // KEYS[1]
    limit,        // ARGV[1]
    windowTtlSeconds, // ARGV[2]
  ) as number;
  return result === 1;
}

// ─── sliding window ───────────────────────────────────────────────────────────

/**
 * Atomically check and add an impression to a sliding-window sorted set.
 * @returns true if eligible (added), false if capped
 */
export async function slidingWindowCheckAndAdd(
  key: string,
  nowMs: number,
  windowMs: number,
  limit: number,
  impressionId: string,
): Promise<boolean> {
  const result = await redis.evalsha(
    slidingWindowSha,
    1,
    key,
    nowMs,
    windowMs,
    limit,
    impressionId,
  ) as number;
  return result === 1;
}

// ─── approximate sliding window ───────────────────────────────────────────────

/**
 * Atomically check and increment using the approximate sliding window.
 * @param curKey  key for the current window counter
 * @param prvKey  key for the previous window counter
 * @param windowStartMs  start of the current fixed window in ms
 */
export async function approxSlidingWindowCheckAndIncr(
  curKey: string,
  prvKey: string,
  nowMs: number,
  windowStartMs: number,
  windowMs: number,
  limit: number,
): Promise<boolean> {
  const result = await redis.evalsha(
    approxSlidingWindowSha,
    2,
    curKey,
    prvKey,
    nowMs,
    windowStartMs,
    windowMs,
    limit,
  ) as number;
  return result === 1;
}
