import React, { useCallback, useEffect, useState } from 'react';
import { LineChart, Play, RefreshCw } from 'lucide-react';
import { getParsedApiError, type ParsedApiError } from '../api/error';
import { strategyReviewApi } from '../api/strategyReview';
import { ApiErrorAlert, AppPage, Badge, Card, EmptyState, PageHeader } from '../components/common';
import { label } from '../components/paperTrading/labels';
import { useUiLanguage } from '../contexts/UiLanguageContext';
import type {
  StrategyBuyMetrics,
  StrategyChangeReview,
  StrategyFactorHealth,
  StrategyModelTrades,
  StrategyReview,
  StrategyReviewHistoryItem,
} from '../types/strategyReview';
import { cn } from '../utils/cn';

type BadgeVariant = 'default' | 'success' | 'warning' | 'danger' | 'info' | 'history';

const DASH = '—';

/** 命中率/比例：23.08% */
const formatRate = (value?: number | null): string => (value == null || Number.isNaN(value) ? DASH : `${value.toFixed(2)}%`);

/** 超额/收益：+1.25% / -3.01% */
const formatSigned = (value?: number | null): string => {
  if (value == null || Number.isNaN(value)) return DASH;
  return `${value > 0 ? '+' : ''}${value.toFixed(2)}%`;
};

const formatIc = (value?: number | null): string => {
  if (value == null || Number.isNaN(value)) return DASH;
  return `${value > 0 ? '+' : ''}${value.toFixed(3)}`;
};

const signedClass = (value?: number | null): string => {
  if (value == null || Number.isNaN(value) || value === 0) return 'text-secondary-text';
  return value > 0 ? 'text-success' : 'text-danger';
};

const SignedValue: React.FC<{ value?: number | null }> = ({ value }) => (
  <span className={cn('font-mono', signedClass(value))}>{formatSigned(value)}</span>
);

const formatDateTime = (value: string | null | undefined, zh: boolean): string => {
  if (!value) return DASH;
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return value;
  return new Intl.DateTimeFormat(zh ? 'zh-CN' : 'en-US', {
    year: 'numeric', month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit',
  }).format(date);
};

const skillName = (skillId: string, zh: boolean): string => (
  skillId === 'default' ? (zh ? '默认' : 'Default') : label('skill', skillId, zh ? 'zh' : 'en')
);

const verdictBadge = (verdict: StrategyChangeReview['verdict'], zh: boolean): { text: string; variant: BadgeVariant } | null => {
  if (verdict === 'improved') return { text: zh ? '变好' : 'Improved', variant: 'success' };
  if (verdict === 'worse') return { text: zh ? '变差' : 'Worse', variant: 'danger' };
  if (verdict === 'flat') return { text: zh ? '持平' : 'Flat', variant: 'default' };
  return null;
};

const factorStatusBadge = (status: StrategyFactorHealth['status'], zh: boolean): { text: string; variant: BadgeVariant } => {
  switch (status) {
    case 'ok': return { text: zh ? '正常' : 'OK', variant: 'success' };
    case 'weakening': return { text: zh ? '减弱' : 'Weakening', variant: 'warning' };
    case 'flipped': return { text: zh ? '反转' : 'Flipped', variant: 'danger' };
    default: return { text: zh ? '样本不足' : 'Insufficient', variant: 'default' };
  }
};

const SectionTitle: React.FC<{ title: string; hint?: string }> = ({ title, hint }) => (
  <div className="mb-3">
    <h2 className="text-base font-semibold text-foreground">{title}</h2>
    {hint ? <p className="mt-1 text-xs text-secondary-text">{hint}</p> : null}
  </div>
);

const Metric: React.FC<{ label: string; children: React.ReactNode; sub?: string }> = ({ label: name, children, sub }) => (
  <div className="rounded-xl border border-border/50 bg-elevated/40 px-3 py-2">
    <div className="text-xs text-secondary-text">{name}</div>
    <div className="mt-1 text-lg font-semibold text-foreground">{children}</div>
    {sub ? <div className="mt-0.5 text-xs text-muted-text">{sub}</div> : null}
  </div>
);

const thClass = 'px-2 py-1.5 text-left text-xs font-medium text-secondary-text';
const tdClass = 'px-2 py-1.5 text-sm text-foreground';

const ChangeCard: React.FC<{ change: StrategyChangeReview; zh: boolean }> = ({ change, zh }) => {
  const verdict = verdictBadge(change.verdict, zh);
  const rows: Array<{ name: string; render: (buy: StrategyBuyMetrics, trades: StrategyModelTrades) => React.ReactNode }> = [
    { name: zh ? '报告买入命中率' : 'Report buy hit rate', render: (buy) => <span className="font-mono">{formatRate(buy.hitRatePct)}</span> },
    { name: zh ? '10 日平均超额' : 'Avg 10d excess', render: (buy) => <SignedValue value={buy.avgExcessPct} /> },
    { name: zh ? '样本数' : 'Samples', render: (buy) => <span className="font-mono">{buy.n}</span> },
    {
      name: zh ? '模型交易胜率' : 'Model trade win rate',
      render: (_buy, trades) => (
        <span className="font-mono">{formatRate(trades.winRatePct)} <span className="text-xs text-muted-text">({trades.closed})</span></span>
      ),
    },
  ];
  return (
    <Card padding="md" className="rounded-xl" >
      <div data-testid={`strategy-change-${change.id}`}>
        <div className="flex flex-wrap items-start justify-between gap-2">
          <div className="min-w-0">
            <div className="text-xs text-secondary-text">{change.date} · {zh ? `已 ${change.daysSince} 天` : `${change.daysSince} days ago`}</div>
            <h3 className="mt-1 text-base font-semibold text-foreground">{change.title}</h3>
          </div>
          <div className="flex flex-wrap gap-1.5">
            <Badge variant={change.status === 'ready' ? 'info' : 'default'}>
              {change.status === 'ready' ? (zh ? '可评估' : 'Ready') : (zh ? '数据收集中' : 'Collecting')}
            </Badge>
            {verdict ? <Badge variant={verdict.variant}>{verdict.text}</Badge> : null}
          </div>
        </div>
        <p className="mt-2 text-sm text-secondary-text">{change.summary}</p>
        <p className="mt-1 text-sm text-secondary-text"><span className="text-foreground">{zh ? '预期效果：' : 'Expected: '}</span>{change.expected}</p>
        {change.policyVersions.length ? (
          <div className="mt-2 flex flex-wrap gap-1">
            {change.policyVersions.map((v) => <Badge key={v} variant="history">{v}</Badge>)}
          </div>
        ) : null}
        <div className="mt-3 overflow-x-auto">
          <table className="w-full min-w-[22rem]">
            <thead>
              <tr className="border-b border-border/50">
                <th className={thClass}>{zh ? '指标' : 'Metric'}</th>
                <th className={thClass}>{zh ? '改动前' : 'Before'}</th>
                <th className={thClass}>{zh ? '改动后' : 'After'}</th>
              </tr>
            </thead>
            <tbody>
              {rows.map((row) => (
                <tr key={row.name} className="border-b border-border/30 last:border-0">
                  <td className={cn(tdClass, 'text-secondary-text')}>{row.name}</td>
                  <td className={tdClass}>{row.render(change.before.reportBuy, change.before.modelTrades)}</td>
                  <td className={tdClass}>{row.render(change.after.reportBuy, change.after.modelTrades)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>
    </Card>
  );
};

const StrategyReviewPage: React.FC = () => {
  const { language } = useUiLanguage();
  const zh = language === 'zh';
  const [review, setReview] = useState<StrategyReview | null>(null);
  const [history, setHistory] = useState<StrategyReviewHistoryItem[]>([]);
  const [loading, setLoading] = useState(true);
  const [running, setRunning] = useState(false);
  const [error, setError] = useState<ParsedApiError | null>(null);

  const load = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const [latest, items] = await Promise.all([strategyReviewApi.getLatest(), strategyReviewApi.getHistory(12)]);
      setReview(latest);
      setHistory(items);
    } catch (caught) {
      setError(getParsedApiError(caught));
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void load();
  }, [load]);

  const runNow = useCallback(async () => {
    setRunning(true);
    setError(null);
    try {
      const item = await strategyReviewApi.run();
      setReview(item);
      try {
        setHistory(await strategyReviewApi.getHistory(12));
      } catch {
        // 历史列表刷新失败不影响本次结果展示
      }
    } catch (caught) {
      setError(getParsedApiError(caught));
    } finally {
      setRunning(false);
    }
  }, []);

  const runButton = (
    <button
      type="button"
      className="btn-primary inline-flex items-center gap-2"
      onClick={() => void runNow()}
      disabled={running}
    >
      {running ? <RefreshCw className="h-4 w-4 animate-spin" /> : <Play className="h-4 w-4" />}
      {running ? (zh ? '评估中…' : 'Evaluating…') : (zh ? '立即评估' : 'Run review now')}
    </button>
  );

  const changes = review ? [...review.changes].sort((a, b) => b.date.localeCompare(a.date)) : [];
  const recent = review?.recent;
  const benchmark = review?.benchmark;
  const exits = review?.exitQuality;
  const health = review?.dataHealth;

  return (
    <AppPage>
      <div className="space-y-5">
        <PageHeader
          eyebrow={zh ? '策略效果' : 'Strategy review'}
          title={zh ? '策略效果追踪' : 'Strategy effect tracking'}
          description={review
            ? (zh
              ? `评估日 ${review.reviewDate} · 生成于 ${formatDateTime(review.generatedAt, zh)} · 前瞻窗口 ${review.windowSessions} 个交易日`
              : `Review date ${review.reviewDate} · generated ${formatDateTime(review.generatedAt, zh)} · ${review.windowSessions}-session forward window`)
            : (zh ? '每周六 10:00 自动评估策略改动的实际效果' : 'Automatically reviews strategy changes every Saturday 10:00')}
          actions={runButton}
        />

        {running ? (
          <p className="text-sm text-secondary-text">{zh ? '正在补拉日线并计算指标，可能需要几分钟…' : 'Fetching daily bars and computing metrics; this may take a few minutes…'}</p>
        ) : null}

        {error ? <ApiErrorAlert error={error} actionLabel={zh ? '重试' : 'Retry'} onAction={() => void load()} /> : null}

        {loading && !review ? (
          <p className="text-sm text-secondary-text">{zh ? '加载中…' : 'Loading…'}</p>
        ) : null}

        {!loading && !review && !error ? (
          <EmptyState
            icon={<LineChart className="h-8 w-8" />}
            title={zh ? '还没有策略评估' : 'No strategy review yet'}
            description={zh
              ? '系统每周六 10:00 自动生成一次评估并推送飞书周报；也可以现在点击「立即评估」生成第一份。'
              : 'A review is generated every Saturday 10:00 and sent as a Feishu digest. You can also run the first one now.'}
          />
        ) : null}

        {review ? (
          <>
            {/* (b) 提醒与建议 */}
            <Card padding="md" className="rounded-xl">
              <SectionTitle
                title={zh ? '提醒与建议' : 'Alerts & suggestions'}
                hint={zh ? '建议仅供参考，需要人工确认后再调整策略；系统不会自动修改任何参数。' : 'Suggestions need manual confirmation; nothing is changed automatically.'}
              />
              {review.alerts.length === 0 && review.suggestions.length === 0 ? (
                <p className="text-sm text-secondary-text">{zh ? '本周没有需要关注的问题。' : 'Nothing needs attention this week.'}</p>
              ) : null}
              {review.alerts.length ? (
                <ul className="space-y-2">
                  {review.alerts.map((alert, index) => (
                    <li
                      key={`alert-${index}`}
                      className={cn(
                        'rounded-lg border px-3 py-2 text-sm',
                        alert.level === 'warning' ? 'border-warning/30 bg-warning/10 text-warning' : 'border-cyan/30 bg-cyan/10 text-cyan',
                      )}
                    >
                      {alert.text}
                    </li>
                  ))}
                </ul>
              ) : null}
              {review.suggestions.length ? (
                <ul className="mt-3 list-disc space-y-1 pl-5 text-sm text-foreground">
                  {review.suggestions.map((text, index) => <li key={`suggestion-${index}`}>{text}</li>)}
                </ul>
              ) : null}
            </Card>

            {/* (c) 改动时间线 */}
            <section>
              <SectionTitle
                title={zh ? '策略改动时间线' : 'Strategy change timeline'}
                hint={zh
                  ? `报告结果需要 ${review.windowSessions} 个交易日（约 2 周）才能验证，改动后前两周通常处于「数据收集中」。`
                  : `Report outcomes need ${review.windowSessions} trading days (~2 weeks) to resolve, so new changes start as "collecting".`}
              />
              {changes.length ? (
                <div className="grid gap-3 lg:grid-cols-2">
                  {changes.map((change) => <ChangeCard key={change.id} change={change} zh={zh} />)}
                </div>
              ) : (
                <p className="text-sm text-secondary-text">{zh ? '暂无改动记录。' : 'No changes recorded.'}</p>
              )}
            </section>

            {/* (d) 近 8 周表现 */}
            {recent ? (
              <Card padding="md" className="rounded-xl">
                <SectionTitle title={zh ? '近 8 周表现' : 'Last 8 weeks'} hint={zh ? `自 ${recent.from} 起的报告买入建议` : `Report buy calls since ${recent.from}`} />
                <div className="grid grid-cols-2 gap-2 md:grid-cols-4">
                  <Metric label={zh ? '买入命中率' : 'Buy hit rate'} sub={zh ? `${recent.reportBuy.wins} 胜 / ${recent.reportBuy.losses} 负` : `${recent.reportBuy.wins}W / ${recent.reportBuy.losses}L`}>
                    <span className="font-mono">{formatRate(recent.reportBuy.hitRatePct)}</span>
                  </Metric>
                  <Metric label={zh ? '平均收益' : 'Avg return'}><SignedValue value={recent.reportBuy.avgReturnPct} /></Metric>
                  <Metric label={zh ? '平均超额（vs 沪深300）' : 'Avg excess (vs CSI 300)'}><SignedValue value={recent.reportBuy.avgExcessPct} /></Metric>
                  <Metric label={zh ? '样本数' : 'Samples'}><span className="font-mono">{recent.reportBuy.n}</span></Metric>
                </div>
                <div className="mt-4 overflow-x-auto">
                  <table className="w-full min-w-[30rem]">
                    <thead>
                      <tr className="border-b border-border/50">
                        <th className={thClass}>{zh ? '分析策略' : 'Skill'}</th>
                        <th className={thClass}>{zh ? '样本' : 'n'}</th>
                        <th className={thClass}>{zh ? '命中率' : 'Hit rate'}</th>
                        <th className={thClass}>{zh ? '平均收益' : 'Avg return'}</th>
                        <th className={thClass}>{zh ? '平均超额' : 'Avg excess'}</th>
                      </tr>
                    </thead>
                    <tbody>
                      {recent.bySkill.length ? recent.bySkill.map((row) => (
                        <tr key={row.skillId} className="border-b border-border/30 last:border-0">
                          <td className={tdClass}>{skillName(row.skillId, zh)}</td>
                          <td className={cn(tdClass, 'font-mono')}>{row.n}</td>
                          <td className={cn(tdClass, 'font-mono')}>{formatRate(row.hitRatePct)}</td>
                          <td className={tdClass}><SignedValue value={row.avgReturnPct} /></td>
                          <td className={tdClass}><SignedValue value={row.avgExcessPct} /></td>
                        </tr>
                      )) : (
                        <tr><td className={cn(tdClass, 'text-secondary-text')} colSpan={5}>{zh ? '暂无已验证的买入样本' : 'No resolved buy samples'}</td></tr>
                      )}
                    </tbody>
                  </table>
                </div>
              </Card>
            ) : null}

            {/* (e) 基准对比 */}
            {benchmark && recent ? (
              <Card padding="md" className="rounded-xl">
                <SectionTitle
                  title={zh ? '跑赢简单基准了吗' : 'Beating simple baselines?'}
                  hint={zh ? `均为 ${review.windowSessions} 日相对沪深300 的平均超额；沪深300 自身为 0。` : `All values are average ${review.windowSessions}-session excess vs CSI 300 (CSI 300 itself = 0).`}
                />
                <div className="grid grid-cols-2 gap-2 md:grid-cols-4">
                  <Metric label={zh ? '模型买入' : 'Model buys'}><SignedValue value={benchmark.modelBuyAvgExcessPct} /></Metric>
                  <Metric label={zh ? `机会池评分前 ${recent.pool.topKByScore.k ?? 5}` : `Pool top ${recent.pool.topKByScore.k ?? 5} by score`} sub={`n=${recent.pool.topKByScore.n}`}>
                    <SignedValue value={benchmark.poolTopKAvgExcessPct} />
                  </Metric>
                  <Metric label={zh ? '全部候选' : 'All candidates'} sub={`n=${recent.pool.allCandidates.n}`}><SignedValue value={benchmark.allCandidatesAvgExcessPct} /></Metric>
                  <Metric label={zh ? '沪深300' : 'CSI 300'}><SignedValue value={benchmark.csi300BaselinePct} /></Metric>
                </div>
                <div className="mt-3 text-sm text-secondary-text">
                  {zh ? '机会池入选 vs 全部候选：' : 'Pool selected vs all candidates: '}
                  <SignedValue value={recent.pool.selected.avgExcessPct} />
                  <span className="text-muted-text"> (n={recent.pool.selected.n})</span>
                  {' vs '}
                  <SignedValue value={recent.pool.allCandidates.avgExcessPct} />
                  <span className="text-muted-text"> (n={recent.pool.allCandidates.n})</span>
                </div>
              </Card>
            ) : null}

            {/* (f) 因子健康度 */}
            <Card padding="md" className="rounded-xl">
              <SectionTitle
                title={zh ? '因子健康度' : 'Factor health'}
                hint={zh ? '按日 Spearman IC（与后续 10 日超额的相关性），近 8 周对比前 8 周。' : 'Per-date Spearman IC vs forward 10-session excess, last 8 weeks vs the prior 8.'}
              />
              <div className="overflow-x-auto">
                <table className="w-full min-w-[32rem]">
                  <thead>
                    <tr className="border-b border-border/50">
                      <th className={thClass}>{zh ? '因子' : 'Factor'}</th>
                      <th className={thClass}>{zh ? '预期方向' : 'Expected'}</th>
                      <th className={thClass}>{zh ? '近期 IC' : 'Recent IC'}</th>
                      <th className={thClass}>{zh ? '前期 IC' : 'Prior IC'}</th>
                      <th className={thClass}>{zh ? '交易日数' : 'Dates'}</th>
                      <th className={thClass}>{zh ? '状态' : 'Status'}</th>
                    </tr>
                  </thead>
                  <tbody>
                    {review.factorHealth.map((factor) => {
                      const status = factorStatusBadge(factor.status, zh);
                      return (
                        <tr key={factor.factor} className="border-b border-border/30 last:border-0">
                          <td className={tdClass}>{factor.label}</td>
                          <td className={cn(tdClass, 'text-secondary-text')}>
                            {factor.expectedSign > 0 ? (zh ? '越高越好' : 'Higher is better') : (zh ? '越低越好' : 'Lower is better')}
                          </td>
                          <td className={cn(tdClass, 'font-mono')}>{formatIc(factor.ic10D)}</td>
                          <td className={cn(tdClass, 'font-mono text-secondary-text')}>{formatIc(factor.icPrev)}</td>
                          <td className={cn(tdClass, 'font-mono')}>{factor.nDates}</td>
                          <td className={tdClass}><Badge variant={status.variant}>{status.text}</Badge></td>
                        </tr>
                      );
                    })}
                  </tbody>
                </table>
              </div>
            </Card>

            <div className="grid gap-5 lg:grid-cols-2">
              {/* (g) 离场质量 */}
              {exits ? (
                <Card padding="md" className="rounded-xl">
                  <SectionTitle
                    title={zh ? '离场质量' : 'Exit quality'}
                    hint={zh ? `止损/止盈触发后 ${exits.windowSessions} 个交易日内的走势。` : `Price path within ${exits.windowSessions} sessions after a stop/target hit.`}
                  />
                  <div className="grid grid-cols-2 gap-2">
                    <Metric label={zh ? '止损触发' : 'Stop hits'} sub={zh ? '其中收回止损价上方' : 'recovered above stop'}>
                      <span className="font-mono">{exits.stopHits}</span>
                      <span className="ml-2 text-sm font-normal text-secondary-text">{formatRate(exits.stopReboundPct)}</span>
                    </Metric>
                    <Metric label={zh ? '期末相对止损价' : 'End vs stop'}><SignedValue value={exits.avgEndVsStopPct} /></Metric>
                    <Metric label={zh ? '止盈触发' : 'Target hits'} sub={zh ? '其中继续上涨' : 'kept rising'}>
                      <span className="font-mono">{exits.targetHits}</span>
                      <span className="ml-2 text-sm font-normal text-secondary-text">{formatRate(exits.targetContinuedPct)}</span>
                    </Metric>
                    <Metric label={zh ? '期末相对止盈价' : 'End vs target'}><SignedValue value={exits.avgEndVsTargetPct} /></Metric>
                  </div>
                </Card>
              ) : null}

              {/* (h) 数据健康 */}
              {health ? (
                <Card padding="md" className="rounded-xl">
                  <SectionTitle title={zh ? '数据健康' : 'Data health'} hint={zh ? '近两周分析报告的数据完整度。' : 'Data completeness of reports in the last two weeks.'} />
                  <div className="grid grid-cols-2 gap-2">
                    <Metric label={zh ? '报告数' : 'Reports'}><span className="font-mono">{health.reports}</span></Metric>
                    <Metric label={zh ? '资金流失败率' : 'Capital-flow failures'}><span className="font-mono">{formatRate(health.capitalFlowFailedPct)}</span></Metric>
                    <Metric label={zh ? '筹码缺失率' : 'Chip data missing'}><span className="font-mono">{formatRate(health.chipMissingPct)}</span></Metric>
                    <Metric label={zh ? '无报告交易日' : 'Days without reports'} sub={zh ? `共 ${health.tradingDays} 个交易日` : `of ${health.tradingDays} trading days`}>
                      <span className={cn('font-mono', health.daysWithoutReports.length ? 'text-warning' : '')}>{health.daysWithoutReports.length}</span>
                    </Metric>
                  </div>
                  {health.daysWithoutReports.length ? (
                    <p className="mt-2 text-xs text-secondary-text">{health.daysWithoutReports.join(', ')}</p>
                  ) : null}
                </Card>
              ) : null}
            </div>

            {/* (i) 覆盖范围与历史 */}
            <Card padding="md" className="rounded-xl">
              <SectionTitle
                title={zh ? '历史评估' : 'Review history'}
                hint={zh
                  ? `本次评估候选 ${review.coverage.candidatesEvaluated} 个，补拉日线 ${review.coverage.barsFetched}/${review.coverage.fetchLimit} · ${review.policyVersion}`
                  : `${review.coverage.candidatesEvaluated} candidates evaluated, ${review.coverage.barsFetched}/${review.coverage.fetchLimit} bar fetches · ${review.policyVersion}`}
              />
              {history.length ? (
                <div className="overflow-x-auto">
                  <table className="w-full min-w-[24rem]">
                    <thead>
                      <tr className="border-b border-border/50">
                        <th className={thClass}>{zh ? '评估日' : 'Date'}</th>
                        <th className={thClass}>{zh ? '买入命中率' : 'Buy hit rate'}</th>
                        <th className={thClass}>{zh ? '样本' : 'n'}</th>
                        <th className={thClass}>{zh ? '提醒' : 'Alerts'}</th>
                        <th className={thClass}>{zh ? '建议' : 'Suggestions'}</th>
                      </tr>
                    </thead>
                    <tbody>
                      {history.map((item) => (
                        <tr key={item.id} className="border-b border-border/30 last:border-0">
                          <td className={tdClass}>{item.reviewDate}</td>
                          <td className={cn(tdClass, 'font-mono')}>{formatRate(item.reportBuyHitRatePct)}</td>
                          <td className={cn(tdClass, 'font-mono')}>{item.reportBuyN ?? DASH}</td>
                          <td className={cn(tdClass, 'font-mono')}>{item.alerts}</td>
                          <td className={cn(tdClass, 'font-mono')}>{item.suggestions}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              ) : (
                <p className="text-sm text-secondary-text">{zh ? '暂无历史评估。' : 'No past reviews.'}</p>
              )}
            </Card>
          </>
        ) : null}
      </div>
    </AppPage>
  );
};

export default StrategyReviewPage;
