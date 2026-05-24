/**
 * sliding-window.test.js
 *
 * Unit tests for the sliding-window Lua script.
 *
 * Run: node tests/unit/lua/sliding-window.test.js
 */

const Redis = require('ioredis');
const fs = require('fs');
const path = require('path');
const assert = require('assert');

const redis = new Redis({ host: 'localhost', port: 6379 });
const script = fs.readFileSync(
  path.join(__dirname, '../../../services/cap-check/scripts/sliding-window.lua'),
  'utf8'
);

const WINDOW_MS = 60_000; // 1 minute for tests

async function run(key, nowMs, impressionId, limit = 3) {
  return redis.eval(script, 1, key, nowMs, WINDOW_MS, limit, impressionId);
}

async function flush(key) {
  await redis.del(key);
}

async function main() {
  console.log('Running sliding-window Lua tests...\n');

  const base = Date.now();

  // Test 1: Three impressions within window — all eligible
  await flush('test:sw:1');
  assert.strictEqual(await run('test:sw:1', base,          'imp-1'), 1);
  assert.strictEqual(await run('test:sw:1', base + 10_000, 'imp-2'), 1);
  assert.strictEqual(await run('test:sw:1', base + 20_000, 'imp-3'), 1);
  console.log('✓ Three impressions within window eligible');

  // Test 2: Fourth impression — capped
  assert.strictEqual(await run('test:sw:1', base + 30_000, 'imp-4'), 0);
  console.log('✓ Fourth impression capped');

  // Test 3: After window expires, first impression falls out → eligible again
  await flush('test:sw:2');
  await run('test:sw:2', base,           'imp-a');
  await run('test:sw:2', base + 10_000,  'imp-b');
  await run('test:sw:2', base + 20_000,  'imp-c');
  // Now simulate time passing: first impression (at `base`) is 70s ago → outside 60s window
  const future = base + 70_000;
  assert.strictEqual(await run('test:sw:2', future, 'imp-d'), 1,
    'After window slides, should be eligible again');
  console.log('✓ Sliding eviction works correctly');

  // Test 4: Duplicate impression_id does not double-count
  await flush('test:sw:3');
  assert.strictEqual(await run('test:sw:3', base, 'dup-imp'), 1);
  assert.strictEqual(await run('test:sw:3', base + 1_000, 'dup-imp'), 1,
    'Duplicate ID: ZADD NX is a no-op, so ZCARD is still 1 → eligible');
  const card = await redis.zcard('test:sw:3');
  assert.strictEqual(card, 1, 'Sorted set should have only 1 member (dedup)');
  console.log('✓ Duplicate impression_id deduplicated via ZADD NX');

  // Test 5: Out-of-order events handled correctly
  await flush('test:sw:4');
  const t1 = base + 50_000;
  const t2 = base + 10_000; // older event arrives second
  const t3 = base + 30_000;
  await run('test:sw:4', t1, 'e1');
  await run('test:sw:4', t2, 'e2');  // out of order
  await run('test:sw:4', t3, 'e3');
  const members = await redis.zrange('test:sw:4', 0, -1, 'WITHSCORES');
  // All 3 should be present with their correct scores
  assert.strictEqual(members.length, 6, 'Three members each with score');
  console.log('✓ Out-of-order events inserted at correct positions');

  console.log('\nAll sliding-window tests passed ✓');
  await redis.quit();
}

main().catch(err => {
  console.error('Test failed:', err);
  process.exit(1);
});
