import type { PaperWinRateBreakdown as Breakdown, PaperWinRateBucket } from '../../types/paperTrading';
import { Card } from '../common/Card';
import { formatMoney, formatPercent, type LabelLocale } from './labels';

type Props = {
  locale: LabelLocale;
  breakdown?: Breakdown | null;
};

const rateClass = (value?: number | null) => (value == null ? 'text-secondary-text' : value >= 50 ? 'text-success' : 'text-danger');

/** 胜率拆开看：模型自主成交、手动同步持仓、报告买入命中、观望判断正确率各自独立，避免混合口径误导。 */
export const PaperWinRateBreakdown = ({ locale, breakdown }: Props) => {
  if (!breakdown || breakdown.error) return null;
  const zh = locale === 'zh';
  const items: Array<{ key: string; title: string; hint: string; bucket?: PaperWinRateBucket; trades: boolean }> = [
    {
      key: 'model',
      title: zh ? '模型成交胜率' : 'Model trade win rate',
      hint: zh ? '模拟账本里模型自主买入并已平仓' : 'Closed paper lots the model bought itself',
      bucket: breakdown.modelTrades,
      trades: true,
    },
    {
      key: 'synced',
      title: zh ? '同步持仓（不计入模型）' : 'Synced holdings (excluded)',
      hint: zh ? '从真实持仓同步过来的批次' : 'Lots imported from the real portfolio',
      bucket: breakdown.syncedHoldings,
      trades: true,
    },
    {
      key: 'buy',
      title: zh ? '报告买入命中率' : 'Report buy hit rate',
      hint: zh ? '所有“买入”报告 10 日后是否上涨（不论是否成交）' : 'All buy reports after 10 sessions, filled or not',
      bucket: breakdown.reportBuy,
      trades: false,
    },
    {
      key: 'watch',
      title: zh ? '观望正确率' : 'Watch accuracy',
      hint: zh ? '观望后 10 日没明显上涨即算对；跌市里天然偏高' : 'Watch is right if no rally in 10 sessions; inflated in falling markets',
      bucket: breakdown.reportWatch,
      trades: false,
    },
  ];
  return (
    <div className="grid gap-4 md:grid-cols-2 xl:grid-cols-4">
      {items.map(({ key, title, hint, bucket, trades }) => {
        const count = trades ? bucket?.closed ?? 0 : bucket?.evaluated ?? 0;
        return (
          <Card key={key} title={title}>
            <p className={`text-2xl font-semibold ${rateClass(bucket?.winRatePct)}`}>{formatPercent(bucket?.winRatePct)}</p>
            <p className="mt-1 text-xs text-secondary-text">
              {zh ? `样本 ${count}，赢 ${bucket?.wins ?? 0} / 亏 ${bucket?.losses ?? 0}` : `n=${count}, ${bucket?.wins ?? 0}W / ${bucket?.losses ?? 0}L`}
              {trades && bucket?.realizedPnl != null ? ` · ${formatMoney(bucket.realizedPnl, undefined)}` : ''}
            </p>
            <p className="mt-1 text-xs text-secondary-text">{hint}</p>
          </Card>
        );
      })}
    </div>
  );
};
