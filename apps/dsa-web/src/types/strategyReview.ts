/** 策略效果周评估（/api/v1/strategy-review）载荷，字段已转为 camelCase。 */

export type StrategyBuyMetrics = {
  n: number;
  wins: number;
  losses: number;
  hitRatePct: number | null;
  avgReturnPct: number | null;
  avgExcessPct: number | null;
};

export type StrategyModelTrades = {
  closed: number;
  wins: number;
  losses: number;
  winRatePct: number | null;
  realizedPnl: number | null;
};

export type StrategyWindowMetrics = {
  reportBuy: StrategyBuyMetrics;
  modelTrades: StrategyModelTrades;
};

export type StrategyChangeReview = {
  id: string;
  date: string;
  title: string;
  summary: string;
  expected: string;
  policyVersions: string[];
  daysSince: number;
  status: 'ready' | 'collecting';
  verdict: 'improved' | 'worse' | 'flat' | null;
  before: StrategyWindowMetrics;
  after: StrategyWindowMetrics;
};

export type StrategySkillMetrics = StrategyBuyMetrics & { skillId: string };

export type StrategyPoolBucket = { n: number; avgExcessPct: number | null; k?: number };

export type StrategyPoolQuality = {
  selected: StrategyPoolBucket;
  topKByScore: StrategyPoolBucket;
  allCandidates: StrategyPoolBucket;
};

export type StrategyFactorHealth = {
  factor: string;
  label: string;
  expectedSign: number;
  ic10D: number | null;
  icPrev: number | null;
  nDates: number;
  status: 'ok' | 'weakening' | 'flipped' | 'insufficient';
};

export type StrategyBenchmark = {
  modelBuyAvgExcessPct: number | null;
  poolTopKAvgExcessPct: number | null;
  allCandidatesAvgExcessPct: number | null;
  csi300BaselinePct: number | null;
};

export type StrategyExitQuality = {
  windowSessions: number;
  stopHits: number;
  stopReboundPct: number | null;
  avgEndVsStopPct: number | null;
  targetHits: number;
  targetContinuedPct: number | null;
  avgEndVsTargetPct: number | null;
};

export type StrategyDataHealth = {
  reports: number;
  capitalFlowFailedPct: number | null;
  chipMissingPct: number | null;
  tradingDays: number;
  daysWithoutReports: string[];
};

export type StrategyReviewAlert = { level: 'warning' | 'info' | string; text: string };

export type StrategyReview = {
  policyVersion: string;
  reviewDate: string;
  generatedAt: string;
  windowSessions: number;
  changes: StrategyChangeReview[];
  recent: {
    from: string;
    reportBuy: StrategyBuyMetrics;
    bySkill: StrategySkillMetrics[];
    pool: StrategyPoolQuality;
  };
  factorHealth: StrategyFactorHealth[];
  benchmark: StrategyBenchmark;
  exitQuality: StrategyExitQuality;
  dataHealth: StrategyDataHealth;
  alerts: StrategyReviewAlert[];
  suggestions: string[];
  coverage: { candidatesEvaluated: number; barsFetched: number; fetchLimit: number };
};

export type StrategyReviewHistoryItem = {
  id: number;
  reviewDate: string;
  reportBuyHitRatePct: number | null;
  reportBuyN: number | null;
  alerts: number;
  suggestions: number;
};
