/**
 * rules.ts
 * Loads cap rules from a config store and caches them locally.
 * In production this would poll Postgres or a config service.
 */

import { CapRule } from './types';

// In-memory rule cache — refreshed every REFRESH_INTERVAL_MS
let rules: CapRule[] = [];
let lastRefresh = 0;
const REFRESH_INTERVAL_MS = 30_000;

/**
 * Load rules applicable to a given (adId, campaignId, advertiserId).
 * Returns rules sorted by priority (lower number = higher priority).
 */
export function getApplicableRules(
  adId: string,
  campaignId: string,
  advertiserId: string,
): CapRule[] {
  return rules
    .filter(r => r.active)
    .filter(r => {
      if (r.adId && r.adId !== adId) return false;
      if (r.campaignId && r.campaignId !== campaignId) return false;
      if (r.advertiserId && r.advertiserId !== advertiserId) return false;
      return true;
    })
    .sort((a, b) => a.priority - b.priority);
}

/**
 * Refresh the rule cache from the config source.
 * Call this on startup and every REFRESH_INTERVAL_MS.
 */
export async function refreshRules(): Promise<void> {
  const now = Date.now();
  if (now - lastRefresh < REFRESH_INTERVAL_MS) return;

  // TODO: replace with actual Postgres or HTTP fetch
  rules = await fetchRulesFromConfigStore();
  lastRefresh = now;
  console.log(`[rules] Refreshed ${rules.length} cap rules`);
}

// ─── stub: replace with real data source ─────────────────────────────────────
async function fetchRulesFromConfigStore(): Promise<CapRule[]> {
  return [
    {
      ruleId: 'r-user-ad-daily',
      scopeType: 'USER_AD',
      limitCount: 3,
      windowSize: 86_400,        // 1 day
      windowType: 'SLIDING',
      priority: 10,
      active: true,
    },
    {
      ruleId: 'r-user-campaign-weekly',
      scopeType: 'USER_CAMPAIGN',
      limitCount: 10,
      windowSize: 604_800,       // 7 days
      windowType: 'APPROX_SLIDING',
      priority: 20,
      active: true,
    },
    {
      ruleId: 'r-household-ad-daily',
      scopeType: 'HOUSEHOLD_AD',
      limitCount: 5,
      windowSize: 86_400,
      windowType: 'FIXED',
      priority: 30,
      active: true,
    },
  ];
}
