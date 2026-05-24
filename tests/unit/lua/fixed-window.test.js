/**
 * fixed-window.test.js
 *
 * Unit tests for the fixed-window Lua script.
 * Uses ioredis against a real Redis instance (spin up via docker compose).
 *
 * Run: node tests/unit/lua/fixed-window.test.js
 */

const Redis = require('ioredis');
const fs = require('fs');
const path = require('path');
const assert = require('assert');

const redis = new Redis({ host: 'localhost', port: 6379 });
const script = fs.readFileSync(
  path.join(__dirname, '../../../services/cap-check/scripts/fixed-window.lua'),
  'utf8'
);

async function run(key, limit, ttl) {
  return redis.eval(script, 1, key, limit, ttl);
}

async function flush(key) {
  await redis.del(key);
}

async function main() {
  console.log('Running fixed-window Lua tests...\n');

  // Test 1: First impression is eligible
  await flush('test:fw:1');
  let result = await run('test:fw:1', 3, 86400);
  assert.strictEqual(result, 1, 'First impression should be eligible');
  console.log('✓ First impression eligible');

  // Test 2: Second and third are eligible
  result = await run('test:fw:1', 3, 86400);
  assert.strictEqual(result, 1, 'Second impression should be eligible');
  result = await run('test:fw:1', 3, 86400);
  assert.strictEqual(result, 1, 'Third impression should be eligible');
  console.log('✓ Second and third impression eligible');

  // Test 3: Fourth impression is capped (limit = 3)
  result = await run('test:fw:1', 3, 86400);
  assert.strictEqual(result, 0, 'Fourth impression should be capped');
  console.log('✓ Fourth impression capped');

  // Test 4: Count is correct (should be 3, not 4)
  const count = await redis.get('test:fw:1');
  assert.strictEqual(parseInt(count), 3, 'Count should be 3 (capped write did not increment)');
  console.log('✓ Counter did not increment past limit');

  // Test 5: TTL is set
  const ttl = await redis.ttl('test:fw:1');
  assert.ok(ttl > 0, 'TTL should be set');
  console.log(`✓ TTL set: ${ttl}s`);

  // Test 6: Different keys are independent
  await flush('test:fw:2');
  result = await run('test:fw:2', 1, 86400);
  assert.strictEqual(result, 1, 'Different key should be eligible');
  result = await run('test:fw:2', 1, 86400);
  assert.strictEqual(result, 0, 'Different key capped after 1');
  console.log('✓ Independent keys work correctly');

  // Test 7: Limit of 0 — always capped
  await flush('test:fw:3');
  result = await run('test:fw:3', 0, 86400);
  assert.strictEqual(result, 0, 'Limit 0 should always be capped');
  console.log('✓ Limit 0 always capped');

  console.log('\nAll fixed-window tests passed ✓');
  await redis.quit();
}

main().catch(err => {
  console.error('Test failed:', err);
  process.exit(1);
});
