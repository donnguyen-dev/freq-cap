/**
 * index.ts
 * Cap-check HTTP service entry point.
 *
 * POST /check
 *   Body: AdRequest (JSON)
 *   Returns: CapCheckResult (JSON)
 *
 * GET /health
 *   Returns: { status: "ok" }
 */

import express from 'express';
import { z } from 'zod';
import { v4 as uuidv4 } from 'uuid';
import { redis, loadLuaScripts } from './redis';
import { refreshRules } from './rules';
import { checkAndRecord } from './checker';
import { l1Stats } from './cache';

const app = express();
app.use(express.json());

// ─── request validation ───────────────────────────────────────────────────────

const AdRequestSchema = z.object({
  requestId:          z.string().optional(),
  userId:             z.string().min(1),
  adId:               z.string().min(1),
  campaignId:         z.string().min(1),
  advertiserId:       z.string().min(1),
  householdId:        z.string().optional(),
  deviceFingerprint:  z.string().optional(),
  impressionId:       z.string().optional(),
  timestampMs:        z.number().optional(),
});

// ─── routes ───────────────────────────────────────────────────────────────────

app.post('/check', async (req, res) => {
  const parsed = AdRequestSchema.safeParse(req.body);
  if (!parsed.success) {
    return res.status(400).json({ error: parsed.error.flatten() });
  }

  const adRequest = {
    ...parsed.data,
    requestId:    parsed.data.requestId    ?? uuidv4(),
    impressionId: parsed.data.impressionId ?? uuidv4(),
    timestampMs:  parsed.data.timestampMs  ?? Date.now(),
  };

  try {
    const result = await checkAndRecord(adRequest);
    return res.status(200).json(result);
  } catch (err) {
    console.error('[/check] unhandled error:', err);
    // Fail open: return ELIGIBLE so ad serving is not blocked
    return res.status(200).json({
      decision: 'ELIGIBLE',
      requestId: adRequest.requestId,
      cacheTier: 'L1',
      latencyMs: 0,
      error: 'internal_error_fail_open',
    });
  }
});

app.get('/health', async (_req, res) => {
  let redisOk = false;
  try {
    await redis.ping();
    redisOk = true;
  } catch {}

  res.status(redisOk ? 200 : 503).json({
    status: redisOk ? 'ok' : 'degraded',
    redis: redisOk ? 'connected' : 'unreachable',
    l1Cache: l1Stats(),
  });
});

// ─── startup ──────────────────────────────────────────────────────────────────

const PORT = parseInt(process.env.PORT ?? '3000', 10);

async function main() {
  await redis.connect();
  await loadLuaScripts();
  await refreshRules();

  // Refresh cap rules on a schedule
  setInterval(refreshRules, 30_000);

  app.listen(PORT, () => {
    console.log(`[cap-check] Listening on :${PORT}`);
  });
}

main().catch(err => {
  console.error('Startup failed:', err);
  process.exit(1);
});
