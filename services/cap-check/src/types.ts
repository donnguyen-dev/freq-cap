export type WindowType = 'FIXED' | 'SLIDING' | 'APPROX_SLIDING';

export type ScopeType =
  | 'USER_AD'
  | 'USER_CAMPAIGN'
  | 'USER_ADVERTISER'
  | 'HOUSEHOLD_AD'
  | 'HOUSEHOLD_CAMPAIGN'
  | 'DEVICE_AD';

export interface CapRule {
  ruleId: string;
  scopeType: ScopeType;
  adId?: string;
  campaignId?: string;
  advertiserId?: string;
  limitCount: number;
  windowSize: number;   // seconds
  windowType: WindowType;
  priority: number;
  active: boolean;
}

export interface AdRequest {
  requestId: string;
  userId: string;
  adId: string;
  campaignId: string;
  advertiserId: string;
  householdId?: string;
  deviceFingerprint?: string;
  impressionId: string;    // unique ID for this potential impression
  timestampMs: number;
}

export type CapDecision = 'ELIGIBLE' | 'CAPPED';

export interface CapCheckResult {
  decision: CapDecision;
  requestId: string;
  triggeredRuleId?: string;    // which rule caused a CAPPED decision
  countAtDecision?: number;
  limitAtDecision?: number;
  cacheTier: 'L1' | 'REDIS';
  latencyMs: number;
}
