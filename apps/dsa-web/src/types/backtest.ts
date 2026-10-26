/**
 * Backtest API type definitions
 * Mirrors api/v1/schemas/backtest.py
 */
import type { DecisionAction, MarketPhaseSummary } from './analysis';

// ============ Request / Response ============

export type BacktestAnalysisPhase = 'premarket' | 'intraday' | 'postmarket' | 'unknown';
export type BacktestPhaseFilter = BacktestAnalysisPhase | 'all';

export interface BacktestRunRequest {
  code?: string;
  modelUsed?: string;
  force?: boolean;
  evalWindowDays?: number;
  minAgeDays?: number;
  analysisDateFrom?: string;
  analysisDateTo?: string;
  limit?: number;
}

export interface BacktestRunResponse {
  processed: number;
  saved: number;
  completed: number;
  insufficient: number;
  errors: number;
  appliedEvalWindowDays?: number;
  message?: string | null;
  diagnostics?: Record<string, unknown>;
}

// ============ Result Item ============

export interface BacktestResultItem {
  analysisHistoryId: number;
  code: string;
  stockName?: string;
  modelUsed?: string;
  analysisDate?: string;
  evalWindowDays: number;
  engineVersion: string;
  evalStatus: string;
  evaluatedAt?: string;
  operationAdvice?: string;
  action?: DecisionAction | null;
  actionLabel?: string | null;
  trendPrediction?: string;
  marketPhase?: string | null;
  marketPhaseSummary?: MarketPhaseSummary | null;
  positionRecommendation?: string;
  startPrice?: number;
  endClose?: number;
  maxHigh?: number;
  minLow?: number;
  stockReturnPct?: number;
  actualReturnPct?: number;
  actualMovement?: string;
  directionExpected?: string;
  directionCorrect?: boolean;
  outcome?: string;
  stopLoss?: number;
  takeProfit?: number;
  hitStopLoss?: boolean;
  hitTakeProfit?: boolean;
  firstHit?: string;
  firstHitDate?: string;
  firstHitTradingDays?: number;
  simulatedEntryPrice?: number;
  simulatedExitPrice?: number;
  simulatedExitReason?: string;
  simulatedReturnPct?: number;
  holdingState?: 'holding' | 'empty' | 'unknown' | string;
  holdingAction?: DecisionAction | null;
  holdingActionApplicable?: boolean;
  holdingActionEvaluable?: boolean;
  holdingEvalStatus?: string;
  holdingDirectionExpected?: string | null;
  holdingDecisionCorrect?: boolean | null;
  holdingOutcome?: string | null;
  holdingDecisionReturnPct?: number | null;
  benchmarkCode?: string | null;
  benchmarkReturnPct?: number | null;
  excessReturnPct?: number | null;
  skillId?: string | null;
}

export interface BacktestResultsResponse {
  total: number;
  page: number;
  limit: number;
  items: BacktestResultItem[];
}

// ============ Performance Metrics ============

export interface PerformanceMetrics {
  scope: string;
  code?: string;
  modelUsed?: string;
  evalWindowDays: number;
  engineVersion: string;
  computedAt?: string;

  totalEvaluations: number;
  completedCount: number;
  insufficientCount: number;
  longCount: number;
  cashCount: number;
  winCount: number;
  lossCount: number;
  neutralCount: number;

  directionAccuracyPct?: number;
  directionEvaluableCount?: number;
  holdingApplicableCount?: number;
  holdingEvaluableCount?: number;
  holdingUnavailableCount?: number;
  holdingCorrectCount?: number;
  holdingIncorrectCount?: number;
  holdingNeutralCount?: number;
  holdingDecisionAccuracyPct?: number;
  avgHoldingDecisionReturnPct?: number;
  winRatePct?: number;
  neutralRatePct?: number;
  avgStockReturnPct?: number;
  avgSimulatedReturnPct?: number;

  stopLossTriggerRate?: number;
  takeProfitTriggerRate?: number;
  ambiguousRate?: number;
  avgDaysToFirstHit?: number;

  benchmarkEvaluableCount?: number;
  avgBenchmarkReturnPct?: number | null;
  avgExcessReturnPct?: number | null;
  excessPositiveRatePct?: number | null;
  skillBreakdown?: Record<string, unknown>;

  adviceBreakdown: Record<string, unknown>;
  diagnostics: Record<string, unknown>;
}
