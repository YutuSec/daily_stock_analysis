import apiClient from './index';
import { toCamelCase } from './utils';
import type { StrategyReview, StrategyReviewHistoryItem } from '../types/strategyReview';

/** 立即评估需要补拉日线，可能耗时数分钟。 */
const STRATEGY_REVIEW_RUN_TIMEOUT_MS = 10 * 60 * 1000;

export const strategyReviewApi = {
  getLatest: async (): Promise<StrategyReview | null> => {
    const response = await apiClient.get('/api/v1/strategy-review/latest');
    return toCamelCase<{ item: StrategyReview | null }>(response.data).item ?? null;
  },
  getHistory: async (limit = 12): Promise<StrategyReviewHistoryItem[]> => {
    const response = await apiClient.get('/api/v1/strategy-review/history', { params: { limit } });
    return toCamelCase<{ items: StrategyReviewHistoryItem[] }>(response.data).items ?? [];
  },
  run: async (): Promise<StrategyReview> => {
    const response = await apiClient.post('/api/v1/strategy-review/run', undefined, { timeout: STRATEGY_REVIEW_RUN_TIMEOUT_MS });
    return toCamelCase<{ item: StrategyReview }>(response.data).item;
  },
};
