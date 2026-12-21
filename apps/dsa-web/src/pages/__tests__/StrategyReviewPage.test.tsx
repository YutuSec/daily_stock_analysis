import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import { MemoryRouter } from 'react-router-dom';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import type { StrategyReview } from '../../types/strategyReview';
import StrategyReviewPage from '../StrategyReviewPage';

const { getLatest, getHistory, run } = vi.hoisted(() => ({
  getLatest: vi.fn(),
  getHistory: vi.fn(),
  run: vi.fn(),
}));

vi.mock('../../api/strategyReview', () => ({
  strategyReviewApi: { getLatest, getHistory, run },
}));

const buy = (n: number, hit: number | null, excess: number | null) => ({
  n, wins: Math.round(n / 2), losses: n - Math.round(n / 2), hitRatePct: hit, avgReturnPct: excess, avgExcessPct: excess,
});
const trades = (winRate: number | null) => ({ closed: 4, wins: 2, losses: 2, winRatePct: winRate, realizedPnl: 120 });

const review: StrategyReview = {
  policyVersion: 'strategy-review-v1',
  reviewDate: '2026-12-12',
  generatedAt: '2026-12-12T10:05:00',
  windowSessions: 10,
  changes: [
    {
      id: '2026-11-17-continuity', date: '2026-11-17', title: '持仓优先与结论连续性', summary: 'summary-old', expected: 'expected-old',
      policyVersions: [], daysSince: 25, status: 'ready', verdict: 'improved',
      before: { reportBuy: buy(30, 23.08, -3.01), modelTrades: trades(40) },
      after: { reportBuy: buy(25, 41.5, 1.25), modelTrades: trades(55) },
    },
    {
      id: '2026-12-10-entry-timing', date: '2026-12-10', title: '入场时机证据化', summary: 'summary-new', expected: 'expected-new',
      policyVersions: ['entry-timing-v1'], daysSince: 2, status: 'collecting', verdict: null,
      before: { reportBuy: buy(20, 30, null), modelTrades: trades(null) },
      after: { reportBuy: buy(0, null, null), modelTrades: trades(null) },
    },
  ],
  recent: {
    from: '2026-10-17',
    reportBuy: buy(40, 35, 0.5),
    bySkill: [{ skillId: 'default', ...buy(10, 30, -1) }, { skillId: 'shrink_pullback', ...buy(8, 50, 2) }],
    pool: {
      selected: { n: 12, avgExcessPct: 0.8 },
      topKByScore: { n: 20, avgExcessPct: -0.4, k: 5 },
      allCandidates: { n: 200, avgExcessPct: 0.1 },
    },
  },
  factorHealth: [
    { factor: 'high_proximity', label: '离 120 日高点距离', expectedSign: 1, ic10D: 0.08, icPrev: 0.05, nDates: 30, status: 'ok' },
    { factor: 'ret20', label: '近 20 日涨幅', expectedSign: -1, ic10D: 0.09, icPrev: -0.04, nDates: 30, status: 'flipped' },
  ],
  benchmark: { modelBuyAvgExcessPct: 0.5, poolTopKAvgExcessPct: -0.4, allCandidatesAvgExcessPct: 0.1, csi300BaselinePct: 0 },
  exitQuality: { windowSessions: 10, stopHits: 6, stopReboundPct: 50, avgEndVsStopPct: 1.2, targetHits: 3, targetContinuedPct: 66.7, avgEndVsTargetPct: 2.4 },
  dataHealth: { reports: 50, capitalFlowFailedPct: 12.5, chipMissingPct: 4, tradingDays: 10, daysWithoutReports: ['2026-12-08'] },
  alerts: [{ level: 'warning', text: '近 20 日涨幅与后续收益的关系已反转' }],
  suggestions: ['复查追涨惩罚阈值'],
  coverage: { candidatesEvaluated: 200, barsFetched: 15, fetchLimit: 200 },
};

const renderPage = () => render(
  <MemoryRouter>
    <StrategyReviewPage />
  </MemoryRouter>,
);

describe('StrategyReviewPage', () => {
  beforeEach(() => {
    vi.clearAllMocks();
    getHistory.mockResolvedValue([
      { id: 1, reviewDate: '2026-12-12', reportBuyHitRatePct: 35, reportBuyN: 40, alerts: 1, suggestions: 1 },
    ]);
  });

  it('renders the latest review with change verdicts, factor status and suggestions', async () => {
    getLatest.mockResolvedValue(review);
    renderPage();

    const changeCard = await screen.findByTestId('strategy-change-2026-11-17-continuity');
    expect(changeCard).toHaveTextContent('变好');
    expect(changeCard).toHaveTextContent('23.08%');
    expect(changeCard).toHaveTextContent('+1.25%');
    expect(changeCard).toHaveTextContent('-3.01%');
    expect(screen.getByTestId('strategy-change-2026-12-10-entry-timing')).toHaveTextContent('数据收集中');
    expect(screen.getByText('反转')).toBeInTheDocument();
    expect(screen.getByText('复查追涨惩罚阈值')).toBeInTheDocument();
    expect(screen.getByText('近 20 日涨幅与后续收益的关系已反转')).toBeInTheDocument();
    expect(screen.getByText('默认')).toBeInTheDocument();
    expect(screen.getByText('缩量回踩')).toBeInTheDocument();
  });

  it('shows the empty state when no review exists yet', async () => {
    getLatest.mockResolvedValue(null);
    getHistory.mockResolvedValue([]);
    renderPage();

    expect(await screen.findByText('还没有策略评估')).toBeInTheDocument();
  });

  it('runs a review on demand and renders the result', async () => {
    getLatest.mockResolvedValue(null);
    getHistory.mockResolvedValue([]);
    run.mockResolvedValue(review);
    renderPage();

    await screen.findByText('还没有策略评估');
    fireEvent.click(screen.getByRole('button', { name: /立即评估/ }));

    await waitFor(() => expect(run).toHaveBeenCalledTimes(1));
    expect(await screen.findByText('复查追涨惩罚阈值')).toBeInTheDocument();
  });
});
