/**
 * k6-cap-check.js
 * k6 load test for the cap-check service.
 *
 * Scenarios:
 *  1. warm  — 1,000 RPS for 30s (cache warm-up)
 *  2. ramp  — ramp from 1K to 10K RPS over 60s
 *  3. peak  — hold 10K RPS for 120s
 *  4. drain — ramp down over 30s
 *
 * Run:
 *   k6 run tests/load/k6-cap-check.js
 *
 * Thresholds (SLOs):
 *   - p99 < 5ms
 *   - error rate < 0.1%
 */

import http from 'k6/http';
import { check, sleep } from 'k6';
import { Rate, Trend } from 'k6/metrics';

const errorRate  = new Rate('errors');
const cappedRate = new Rate('capped');
const checkLatency = new Trend('cap_check_latency_ms');

export const options = {
  scenarios: {
    warm: {
      executor: 'constant-arrival-rate',
      rate: 1000,
      timeUnit: '1s',
      duration: '30s',
      preAllocatedVUs: 50,
      startTime: '0s',
    },
    ramp: {
      executor: 'ramping-arrival-rate',
      startRate: 1000,
      timeUnit: '1s',
      stages: [{ target: 10000, duration: '60s' }],
      preAllocatedVUs: 500,
      startTime: '30s',
    },
    peak: {
      executor: 'constant-arrival-rate',
      rate: 10000,
      timeUnit: '1s',
      duration: '120s',
      preAllocatedVUs: 500,
      startTime: '90s',
    },
  },
  thresholds: {
    'http_req_duration{scenario:peak}': ['p(99)<5'],
    errors: ['rate<0.001'],
  },
};

const BASE_URL = __ENV.BASE_URL || 'http://localhost:3000';

// Generate a pool of 10K users and 100 ads to simulate realistic traffic
const USERS = Array.from({ length: 10_000 }, (_, i) => `user-${i}`);
const ADS   = Array.from({ length: 100 },   (_, i) => `ad-${i}`);
const CAMPS = Array.from({ length: 20 },    (_, i) => `campaign-${i}`);

function randFrom(arr) {
  return arr[Math.floor(Math.random() * arr.length)];
}

function uuid() {
  return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, c => {
    const r = Math.random() * 16 | 0;
    return (c === 'x' ? r : (r & 0x3 | 0x8)).toString(16);
  });
}

export default function () {
  const userId     = randFrom(USERS);
  const adId       = randFrom(ADS);
  const campaignId = randFrom(CAMPS);

  const payload = JSON.stringify({
    userId,
    adId,
    campaignId,
    advertiserId: 'advertiser-1',
    householdId: `hh-${userId}`,
    impressionId: uuid(),
    timestampMs: Date.now(),
  });

  const res = http.post(`${BASE_URL}/check`, payload, {
    headers: { 'Content-Type': 'application/json' },
    timeout: '10s',
  });

  const ok = check(res, {
    'status 200':         r => r.status === 200,
    'has decision field': r => {
      try {
        const body = JSON.parse(r.body);
        return body.decision === 'ELIGIBLE' || body.decision === 'CAPPED';
      } catch { return false; }
    },
  });

  if (!ok) {
    errorRate.add(1);
    return;
  }

  errorRate.add(0);

  try {
    const body = JSON.parse(res.body);
    checkLatency.add(body.latencyMs ?? res.timings.duration);
    cappedRate.add(body.decision === 'CAPPED' ? 1 : 0);
  } catch {}
}

export function handleSummary(data) {
  console.log('\n=== Frequency Cap Load Test Summary ===');
  console.log(`p50 latency:  ${data.metrics.cap_check_latency_ms?.values?.['p(50)']?.toFixed(2)} ms`);
  console.log(`p99 latency:  ${data.metrics.cap_check_latency_ms?.values?.['p(99)']?.toFixed(2)} ms`);
  console.log(`Error rate:   ${(data.metrics.errors?.values?.rate * 100).toFixed(3)}%`);
  console.log(`Capped rate:  ${(data.metrics.capped?.values?.rate * 100).toFixed(1)}%`);
  return {};
}
