# -*- coding: utf-8 -*-
"""Weekly strategy-effect review.

Answers "did the strategy changes help?" with the same method used to justify
them: report-level buy outcomes from the v2 backtest, forward 10-session
excess returns of opportunity-pool candidates vs CSI 300, rolling factor ICs,
exit quality, a simple-baseline comparison and data health.

The review only reports and suggests; it never changes trading parameters.
Thresholds learned on a few months of data would overfit if tuned
automatically, so every suggestion is for a human to confirm.
"""

from __future__ import annotations

import json
import logging
import math
import re
import time
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

import pandas as pd
from sqlalchemy import desc, select

from src.storage import (
    AnalysisHistory,
    BacktestResult,
    DatabaseManager,
    MarketOpportunityCandidate,
    PaperPosition,
    StockDaily,
    StrategyReviewSnapshot,
)

logger = logging.getLogger(__name__)

REVIEW_POLICY_VERSION = "strategy-review-v1"
FORWARD_SESSIONS = 10
MIN_REPORTS_FOR_VERDICT = 20
MIN_DAYS_FOR_VERDICT = 14
BEFORE_WINDOW_DAYS = 28
FACTOR_WINDOW_DAYS = 56
POOL_TOP_K = 5


@dataclass(frozen=True)
class StrategyChange:
    id: str
    effective_date: date
    title: str
    summary: str
    expected: str
    policy_versions: Tuple[str, ...] = field(default_factory=tuple)


# Single source of truth for the change log shown on the review page.  Add an
# entry whenever a change alters which stocks are analysed or how they trade.
STRATEGY_CHANGELOG: Tuple[StrategyChange, ...] = (
    StrategyChange(
        id="2026-11-17-continuity",
        effective_date=date(2026, 11, 17),
        title="入场规则修复 + 历史研判连续性",
        summary="撤回放宽的动量下限（区间低于昨收按回踩校验）；开盘 15 分钟不开新仓；提示词带入最近 5 次研判；持仓止损只升不降。",
        expected="买入命中率提升、结论来回切换减少。",
        policy_versions=("verdict-continuity", "opening-window"),
    ),
    StrategyChange(
        id="2026-12-02-tiering",
        effective_date=date(2026, 12, 2),
        title="漏掉的异动补分析 + 断网自检",
        summary="自选分级检查上次分析以来的日线，任一日或累计涨跌幅达阈值即补分析；开跑前行情网络自检。",
        expected="大涨/大跌后不再漏分析；断网时不再空跑。",
        policy_versions=("missed-anomaly",),
    ),
    StrategyChange(
        id="2026-12-10-entry-timing",
        effective_date=date(2026, 12, 10),
        title="机会池按离高点距离排序 + 入场时机过滤",
        summary="20 日涨幅不再加分，改按离 120 日高点距离排序；暴涨/涨停与放量急拉扣分；中期下跌中的急拉不选不买；延伸过度只建试探仓；短线 1 日确认；机会池按形态选策略。",
        expected="报告买入命中率从约 23% 提升，机会池选中股跑赢全部候选。",
        policy_versions=("high-proximity-v1", "entry-timing-v1"),
    ),
    StrategyChange(
        id="2026-12-14-style-inheritance",
        effective_date=date(2026, 12, 14),
        title="重复分析沿用原交易风格 + 止损类条件不再当买入条件",
        summary="已有生效计划的股票被自选/持仓/立即运行再次分析时沿用原风格，不再重开两日确认；“放量跌破…放弃”这类失效条件不再被解析成“必须放量”的买入要求。",
        expected="机会池短线计划不被重复分析打断；回踩型计划在区间内能正常成交。",
        policy_versions=("active-thesis-style", "exit-condition-scope"),
    ),
)


def _digits(code: Any) -> str:
    return re.sub(r"\D", "", str(code or ""))[-6:]


def _advice_kind(advice: Any) -> Optional[str]:
    text = str(advice or "")
    if "买入" in text or "加仓" in text:
        return "buy"
    if "观望" in text or "等待" in text:
        return "watch"
    return None


def _mean(values: Iterable[Optional[float]]) -> Optional[float]:
    items = [float(v) for v in values if v is not None and math.isfinite(float(v))]
    return round(sum(items) / len(items), 3) if items else None


def _rate(wins: int, losses: int) -> Optional[float]:
    return round(wins * 100.0 / (wins + losses), 2) if wins + losses else None


class StrategyReviewService:
    def __init__(
        self,
        db: Optional[DatabaseManager] = None,
        *,
        fetcher_manager: Any = None,
        fetch_limit: int = 200,
        sleep_seconds: float = 0.3,
    ) -> None:
        self.db = db or DatabaseManager.get_instance()
        self._fetcher_manager = fetcher_manager
        self.fetch_limit = max(0, int(fetch_limit))
        self.sleep_seconds = max(0.0, float(sleep_seconds))
        self._bars: Dict[str, Optional[pd.DataFrame]] = {}
        self._fetched = 0

    # ------------------------------------------------------------------ bars
    def _fetcher(self):
        if self._fetcher_manager is None:
            from data_provider import DataFetcherManager

            self._fetcher_manager = DataFetcherManager()
        return self._fetcher_manager

    def _stored_bars(self, code: str, start: date, end: date) -> pd.DataFrame:
        plain = _digits(code)
        variants = list(dict.fromkeys([code, plain, f"{plain}.SH", f"{plain}.SZ", f"SH{plain}", f"SZ{plain}"]))
        with self.db.get_session() as session:
            rows = session.execute(
                select(StockDaily.date, StockDaily.high, StockDaily.low, StockDaily.close)
                .where(StockDaily.code.in_(variants), StockDaily.date >= start, StockDaily.date <= end)
            ).all()
        frame = pd.DataFrame(rows, columns=["date", "high", "low", "close"]) if rows else pd.DataFrame(columns=["date", "high", "low", "close"])
        if not frame.empty:
            frame = frame.dropna(subset=["close"]).drop_duplicates("date").sort_values("date").reset_index(drop=True)
        return frame

    def bars(self, code: str, start: date, end: date) -> Optional[pd.DataFrame]:
        """Daily bars from the local cache; missing history is fetched once (capped) and cached."""

        key = _digits(code) or str(code)
        if key in self._bars:
            return self._bars[key]
        frame = self._stored_bars(code, start, end)
        expected = max(1, int((end - start).days * 0.6))
        if len(frame) < expected * 0.8 and self._fetched < self.fetch_limit:
            self._fetched += 1
            try:
                result = self._fetcher().get_daily_data(key, start_date=start.isoformat(), end_date=end.isoformat())
                fetched, source = result if isinstance(result, tuple) else (result, None)
                if fetched is not None and not fetched.empty:
                    try:
                        self.db.save_daily_data(fetched, key, str(source or "strategy_review"))
                    except Exception as exc:
                        logger.debug("strategy review: cache save failed for %s: %s", key, exc)
                    frame = self._stored_bars(code, start, end)
            except Exception as exc:
                logger.info("strategy review: daily bars unavailable for %s: %s", key, exc)
            if self.sleep_seconds:
                time.sleep(self.sleep_seconds)
        self._bars[key] = frame if not frame.empty else None
        return self._bars[key]

    def benchmark(self, start: date, end: date) -> Optional[pd.DataFrame]:
        if "__csi300__" in self._bars:
            return self._bars["__csi300__"]
        frame = None
        for code in ("000300.SH", "sh000300", "000300"):
            stored = self._stored_bars(code, start, end)
            if len(stored) > 20:
                frame = stored
                break
        if frame is None:
            try:
                fetch = getattr(self._fetcher(), "get_index_daily_data", None)
                if callable(fetch):
                    result = fetch("sh000300", start_date=start.isoformat(), end_date=end.isoformat())
                    fetched = result[0] if isinstance(result, tuple) else result
                    if fetched is not None and not fetched.empty:
                        fetched = fetched.copy()
                        fetched["date"] = pd.to_datetime(fetched["date"]).dt.date
                        frame = fetched[["date", "close"]].drop_duplicates("date").sort_values("date").reset_index(drop=True)
            except Exception as exc:
                logger.info("strategy review: CSI 300 unavailable: %s", exc)
        self._bars["__csi300__"] = frame
        return frame

    @staticmethod
    def forward_return(frame: Optional[pd.DataFrame], as_of: date, sessions: int = FORWARD_SESSIONS) -> Optional[float]:
        """Return from the ``as_of`` close to the close ``sessions`` later, in percent."""

        if frame is None or frame.empty:
            return None
        dates = list(frame["date"])
        if as_of not in dates:
            prior = [i for i, d in enumerate(dates) if d <= as_of]
            if not prior:
                return None
            base_index = prior[-1]
        else:
            base_index = dates.index(as_of)
        end_index = base_index + sessions
        if end_index >= len(dates):
            return None
        base = float(frame["close"].iloc[base_index])
        return (float(frame["close"].iloc[end_index]) / base - 1.0) * 100.0 if base > 0 else None

    # --------------------------------------------------------------- metrics
    def _backtest_rows(self, start: date, end: date) -> List[Dict[str, Any]]:
        with self.db.get_session() as session:
            rows = session.execute(
                select(
                    BacktestResult.analysis_date, BacktestResult.operation_advice, BacktestResult.outcome,
                    BacktestResult.stock_return_pct, BacktestResult.excess_return_pct, BacktestResult.skill_id,
                    BacktestResult.first_hit, BacktestResult.stop_loss, BacktestResult.take_profit,
                    BacktestResult.end_close, BacktestResult.max_high,
                ).where(
                    BacktestResult.engine_version == "v2",
                    BacktestResult.eval_status == "completed",
                    BacktestResult.analysis_date >= start,
                    BacktestResult.analysis_date < end,
                )
            ).all()
        keys = ("analysis_date", "advice", "outcome", "ret", "excess", "skill", "first_hit", "stop", "target", "end_close", "max_high")
        return [dict(zip(keys, row)) for row in rows]

    @staticmethod
    def _buy_metrics(rows: Sequence[Mapping[str, Any]]) -> Dict[str, Any]:
        buys = [r for r in rows if _advice_kind(r["advice"]) == "buy"]
        wins = sum(r["outcome"] == "win" for r in buys)
        losses = sum(r["outcome"] == "loss" for r in buys)
        return {
            "n": len(buys), "wins": wins, "losses": losses, "hit_rate_pct": _rate(wins, losses),
            "avg_return_pct": _mean(r["ret"] for r in buys), "avg_excess_pct": _mean(r["excess"] for r in buys),
        }

    def _model_trades(self, start: date, end: date) -> Dict[str, Any]:
        with self.db.get_session() as session:
            rows = session.execute(
                select(PaperPosition.realized_pnl).where(
                    PaperPosition.status == "closed",
                    PaperPosition.sync_origin != "portfolio_import",
                    PaperPosition.opened_on >= start,
                    PaperPosition.opened_on < end,
                )
            ).scalars().all()
        wins = sum(1 for v in rows if (v or 0) > 0)
        losses = sum(1 for v in rows if (v or 0) < 0)
        return {"closed": len(rows), "wins": wins, "losses": losses, "win_rate_pct": _rate(wins, losses),
                "realized_pnl": round(sum(float(v or 0) for v in rows), 2)}

    def _candidates(self, start: date, end: date) -> List[Dict[str, Any]]:
        with self.db.get_session() as session:
            rows = session.execute(
                select(
                    MarketOpportunityCandidate.as_of, MarketOpportunityCandidate.stock_code,
                    MarketOpportunityCandidate.status, MarketOpportunityCandidate.score,
                ).where(MarketOpportunityCandidate.as_of >= start, MarketOpportunityCandidate.as_of < end)
            ).all()
        best: Dict[Tuple[date, str], Dict[str, Any]] = {}
        rank = {"selected": 0, "observing": 1}
        for as_of, code, status, score in rows:
            key = (as_of, _digits(code))
            item = {"as_of": as_of, "code": _digits(code), "status": status, "score": score}
            current = best.get(key)
            if current is None or rank.get(status, 2) < rank.get(current["status"], 2):
                best[key] = item
        return list(best.values())

    def _attach_forward_excess(self, candidates: List[Dict[str, Any]], today: date) -> List[Dict[str, Any]]:
        if not candidates:
            return []
        start = min(c["as_of"] for c in candidates) - timedelta(days=200)
        bench = self.benchmark(start, today)
        if bench is None or bench.empty:
            return []
        # Selected/observing first: those matter most if the fetch cap is reached.
        for cand in sorted(candidates, key=lambda c: {"selected": 0, "observing": 1}.get(c["status"], 2)):
            frame = self.bars(cand["code"], start, today)
            fwd = self.forward_return(frame, cand["as_of"])
            bench_fwd = self.forward_return(bench, cand["as_of"])
            cand["fwd_excess"] = None if fwd is None or bench_fwd is None else fwd - bench_fwd
            cand["features"] = self._features(frame, cand["as_of"])
        return [c for c in candidates if c.get("fwd_excess") is not None]

    @staticmethod
    def _features(frame: Optional[pd.DataFrame], as_of: date) -> Dict[str, Optional[float]]:
        if frame is None or frame.empty:
            return {}
        hist = frame[frame["date"] <= as_of]
        closes = [float(v) for v in hist["close"].tolist()]
        if len(closes) < 21:
            return {}
        highs = [float(h if h is not None and h == h else c) for h, c in zip(hist["high"].tolist(), closes)]
        window = highs[-120:]
        rets = [(closes[i] / closes[i - 1] - 1) * 100 for i in range(max(1, len(closes) - 20), len(closes))]
        return {
            "high_proximity": closes[-1] / max(window) * 100 if window and max(window) > 0 else None,
            "ret20": (closes[-1] / closes[-21] - 1) * 100,
            "max_gain_20": max(rets) if rets else None,
        }

    @staticmethod
    def _mean_ic(rows: Sequence[Mapping[str, Any]], feature: str) -> Tuple[Optional[float], int]:
        by_date: Dict[date, List[Tuple[float, float]]] = defaultdict(list)
        for r in rows:
            value = (r.get("features") or {}).get(feature)
            if value is not None and math.isfinite(value):
                by_date[r["as_of"]].append((value, r["fwd_excess"]))
        ics = []
        for pairs in by_date.values():
            if len(pairs) < 5:
                continue
            frame = pd.DataFrame(pairs, columns=["x", "y"])
            ic = frame["x"].rank().corr(frame["y"].rank())
            if ic is not None and math.isfinite(ic):
                ics.append(float(ic))
        return (round(sum(ics) / len(ics), 3) if ics else None), len(ics)

    @staticmethod
    def _pool_quality(rows: Sequence[Mapping[str, Any]]) -> Dict[str, Any]:
        selected = [r["fwd_excess"] for r in rows if r["status"] == "selected"]
        by_date: Dict[date, List[Mapping[str, Any]]] = defaultdict(list)
        for r in rows:
            by_date[r["as_of"]].append(r)
        top_k = []
        for items in by_date.values():
            ranked = sorted(items, key=lambda r: -(float(r["score"] or 0)))[:POOL_TOP_K]
            top_k.extend(r["fwd_excess"] for r in ranked)
        return {
            "selected": {"n": len(selected), "avg_excess_pct": _mean(selected)},
            "top_k_by_score": {"n": len(top_k), "avg_excess_pct": _mean(top_k), "k": POOL_TOP_K},
            "all_candidates": {"n": len(rows), "avg_excess_pct": _mean(r["fwd_excess"] for r in rows)},
        }

    @staticmethod
    def _exit_quality(rows: Sequence[Mapping[str, Any]]) -> Dict[str, Any]:
        buys = [r for r in rows if _advice_kind(r["advice"]) == "buy"]
        stops = [r for r in buys if r["first_hit"] == "stop_loss" and r["stop"] and r["end_close"]]
        targets = [r for r in buys if r["first_hit"] == "take_profit" and r["target"] and r["end_close"]]
        rebounded = sum(1 for r in stops if float(r["end_close"]) >= float(r["stop"]))
        continued = sum(1 for r in targets if float(r["end_close"]) > float(r["target"]))
        return {
            "window_sessions": FORWARD_SESSIONS,
            "stop_hits": len(stops),
            "stop_rebound_pct": round(rebounded * 100 / len(stops), 1) if stops else None,
            "avg_end_vs_stop_pct": _mean((float(r["end_close"]) / float(r["stop"]) - 1) * 100 for r in stops),
            "target_hits": len(targets),
            "target_continued_pct": round(continued * 100 / len(targets), 1) if targets else None,
            "avg_end_vs_target_pct": _mean((float(r["end_close"]) / float(r["target"]) - 1) * 100 for r in targets),
        }

    def _by_skill(self, rows: Sequence[Mapping[str, Any]]) -> List[Dict[str, Any]]:
        groups: Dict[str, List[Mapping[str, Any]]] = defaultdict(list)
        for r in rows:
            if _advice_kind(r["advice"]) == "buy":
                groups[str(r["skill"] or "default")].append(r)
        return sorted(({"skill_id": skill, **self._buy_metrics(items)} for skill, items in groups.items()),
                      key=lambda x: -x["n"])

    def _data_health(self, start: date, end: date) -> Dict[str, Any]:
        with self.db.get_session() as session:
            rows = session.execute(
                select(AnalysisHistory.created_at, AnalysisHistory.raw_result).where(
                    AnalysisHistory.created_at >= datetime.combine(start, datetime.min.time()),
                    AnalysisHistory.created_at < datetime.combine(end, datetime.min.time()),
                    (AnalysisHistory.report_type.is_(None)) | (AnalysisHistory.report_type != "market_review"),
                )
            ).all()
        per_day: Dict[date, int] = defaultdict(int)
        flow_failed = chip_missing = 0
        for created, raw in rows:
            per_day[created.date()] += 1
            try:
                limitations = json.loads(raw or "{}").get("limitations") or []
            except (TypeError, ValueError, AttributeError):
                limitations = []
            text = " ".join(str(x) for x in limitations)
            flow_failed += "capital_flow_failed" in text
            chip_missing += "筹码" in text and ("缺失" in text or "未启用" in text)
        trading_days: List[date] = []
        try:
            from src.core.trading_calendar import is_market_open

            cursor = start
            while cursor < end:
                if is_market_open("cn", cursor):
                    trading_days.append(cursor)
                cursor += timedelta(days=1)
        except Exception:
            trading_days = [d for d in (start + timedelta(days=i) for i in range((end - start).days)) if d.weekday() < 5]
        total = len(rows)
        return {
            "reports": total,
            "capital_flow_failed_pct": round(flow_failed * 100 / total, 1) if total else None,
            "chip_missing_pct": round(chip_missing * 100 / total, 1) if total else None,
            "trading_days": len(trading_days),
            # The review day itself is usually incomplete (runs before the evening analysis).
            "days_without_reports": [d.isoformat() for d in trading_days if per_day.get(d, 0) == 0 and d < end - timedelta(days=1)],
        }

    # ---------------------------------------------------------------- review
    def build_review(self, today: Optional[date] = None) -> Dict[str, Any]:
        today = today or date.today()
        alerts: List[Dict[str, str]] = []
        suggestions: List[str] = []
        tomorrow = today + timedelta(days=1)

        changes = []
        for change in STRATEGY_CHANGELOG:
            before_from = change.effective_date - timedelta(days=BEFORE_WINDOW_DAYS)
            before = self._buy_metrics(self._backtest_rows(before_from, change.effective_date))
            after = self._buy_metrics(self._backtest_rows(change.effective_date, tomorrow))
            days_since = (today - change.effective_date).days
            ready = after["n"] >= MIN_REPORTS_FOR_VERDICT and days_since >= MIN_DAYS_FOR_VERDICT
            verdict = None
            if ready and before["hit_rate_pct"] is not None and after["hit_rate_pct"] is not None:
                delta = after["hit_rate_pct"] - before["hit_rate_pct"]
                verdict = "improved" if delta >= 5 else "worse" if delta <= -5 else "flat"
                if verdict == "worse":
                    suggestions.append(f"「{change.title}」上线后报告买入命中率下降 {abs(delta):.1f} 个百分点，建议复查或回滚。")
            changes.append({
                "id": change.id, "date": change.effective_date.isoformat(), "title": change.title,
                "summary": change.summary, "expected": change.expected,
                "policy_versions": list(change.policy_versions), "days_since": days_since,
                "status": "ready" if ready else "collecting", "verdict": verdict,
                "before": {"report_buy": before, "model_trades": self._model_trades(before_from, change.effective_date)},
                "after": {"report_buy": after, "model_trades": self._model_trades(change.effective_date, tomorrow)},
            })

        recent_start = today - timedelta(days=FACTOR_WINDOW_DAYS)
        prev_start = recent_start - timedelta(days=FACTOR_WINDOW_DAYS)
        recent_rows = self._backtest_rows(recent_start, tomorrow)
        all_candidates = self._attach_forward_excess(self._candidates(prev_start, today), today)
        recent_cands = [c for c in all_candidates if c["as_of"] >= recent_start]
        prev_cands = [c for c in all_candidates if c["as_of"] < recent_start]

        factor_health = []
        for feature, label, expected_sign in (
            ("high_proximity", "离 120 日高点距离", 1),
            ("ret20", "近 20 日涨幅", -1),
            ("max_gain_20", "近 20 日最大单日涨幅", -1),
        ):
            ic_recent, n_recent = self._mean_ic(recent_cands, feature)
            ic_prev, _ = self._mean_ic(prev_cands, feature)
            status = "insufficient"
            if ic_recent is not None and n_recent >= 5:
                if ic_recent * expected_sign < 0 and abs(ic_recent) >= 0.05:
                    status = "flipped"
                    alerts.append({"level": "warning", "text": f"{label}与后续收益的关系已反转（IC {ic_recent:+.3f}），市场风格可能变化，相关排序规则需复查。"})
                elif ic_recent * expected_sign < 0.03:
                    status = "weakening"
                else:
                    status = "ok"
            factor_health.append({"factor": feature, "label": label, "expected_sign": expected_sign,
                                  "ic_10d": ic_recent, "ic_prev": ic_prev, "n_dates": n_recent, "status": status})

        pool = self._pool_quality(recent_cands)
        recent_buy = self._buy_metrics(recent_rows)
        benchmark = {
            "model_buy_avg_excess_pct": recent_buy["avg_excess_pct"],
            "pool_top_k_avg_excess_pct": pool["top_k_by_score"]["avg_excess_pct"],
            "all_candidates_avg_excess_pct": pool["all_candidates"]["avg_excess_pct"],
            "csi300_baseline_pct": 0.0,
        }
        if (benchmark["model_buy_avg_excess_pct"] is not None and benchmark["pool_top_k_avg_excess_pct"] is not None
                and benchmark["model_buy_avg_excess_pct"] < benchmark["pool_top_k_avg_excess_pct"]):
            suggestions.append(f"模型买入的超额收益低于“直接买机会池前 {POOL_TOP_K} 名”，LLM 这一层没有带来增量，需复查买入门槛。")
        if (pool["selected"]["avg_excess_pct"] is not None and pool["all_candidates"]["avg_excess_pct"] is not None
                and pool["selected"]["n"] >= 10 and pool["selected"]["avg_excess_pct"] < pool["all_candidates"]["avg_excess_pct"]):
            suggestions.append("机会池选中股仍跑输全部候选，排序规则需要复查。")

        exits = self._exit_quality(recent_rows)
        if exits["stop_hits"] >= 10 and (exits["stop_rebound_pct"] or 0) >= 50:
            suggestions.append(f"止损触发后 10 日内收复止损价的比例为 {exits['stop_rebound_pct']}%，止损可能偏紧。")
        if exits["target_hits"] >= 10 and (exits["target_continued_pct"] or 0) >= 50:
            suggestions.append(f"止盈后股价仍高于目标价的比例为 {exits['target_continued_pct']}%，止盈可能偏早，可考虑分批止盈。")

        health = self._data_health(today - timedelta(days=14), tomorrow)
        if health["days_without_reports"]:
            alerts.append({"level": "warning", "text": f"近两周有 {len(health['days_without_reports'])} 个交易日没有任何分析报告：{', '.join(health['days_without_reports'][-5:])}。"})
        if (health["capital_flow_failed_pct"] or 0) >= 20:
            alerts.append({"level": "info", "text": f"资金流数据获取失败率 {health['capital_flow_failed_pct']}%。"})

        return {
            "policy_version": REVIEW_POLICY_VERSION,
            "review_date": today.isoformat(),
            "generated_at": datetime.now().isoformat(timespec="seconds"),
            "window_sessions": FORWARD_SESSIONS,
            "changes": changes,
            "recent": {
                "from": recent_start.isoformat(),
                "report_buy": recent_buy,
                "by_skill": self._by_skill(recent_rows),
                "pool": pool,
            },
            "factor_health": factor_health,
            "benchmark": benchmark,
            "exit_quality": exits,
            "data_health": health,
            "alerts": alerts,
            "suggestions": suggestions,
            "coverage": {"candidates_evaluated": len(all_candidates), "bars_fetched": self._fetched, "fetch_limit": self.fetch_limit},
        }

    def run(self, today: Optional[date] = None) -> Dict[str, Any]:
        payload = self.build_review(today)
        review_day = date.fromisoformat(payload["review_date"])
        with self.db.session_scope() as session:
            row = session.execute(
                select(StrategyReviewSnapshot).where(StrategyReviewSnapshot.review_date == review_day)
            ).scalar_one_or_none()
            if row is None:
                row = StrategyReviewSnapshot(review_date=review_day)
                session.add(row)
            row.payload_json = json.dumps(payload, ensure_ascii=False, default=str)
            row.created_at = datetime.now()
            session.flush()
            payload["id"] = row.id
        return payload

    def latest(self) -> Optional[Dict[str, Any]]:
        with self.db.get_session() as session:
            row = session.execute(
                select(StrategyReviewSnapshot).order_by(desc(StrategyReviewSnapshot.review_date)).limit(1)
            ).scalar_one_or_none()
            if row is None:
                return None
            payload = json.loads(row.payload_json or "{}")
            payload["id"] = row.id
            return payload

    def history(self, limit: int = 12) -> List[Dict[str, Any]]:
        with self.db.get_session() as session:
            rows = session.execute(
                select(StrategyReviewSnapshot).order_by(desc(StrategyReviewSnapshot.review_date)).limit(max(1, int(limit)))
            ).scalars().all()
            items = []
            for row in rows:
                payload = json.loads(row.payload_json or "{}")
                recent = (payload.get("recent") or {}).get("report_buy") or {}
                items.append({
                    "id": row.id, "review_date": row.review_date.isoformat(),
                    "report_buy_hit_rate_pct": recent.get("hit_rate_pct"), "report_buy_n": recent.get("n"),
                    "alerts": len(payload.get("alerts") or []), "suggestions": len(payload.get("suggestions") or []),
                })
            return items


def format_review_message(payload: Mapping[str, Any]) -> str:
    """Short weekly Feishu digest."""

    recent = (payload.get("recent") or {}).get("report_buy") or {}
    pool = (payload.get("recent") or {}).get("pool") or {}

    def pct(value: Any) -> str:
        return "—" if value is None else f"{float(value):+.2f}%"

    def num(value: Any) -> str:
        return "—" if value is None else f"{value}"

    lines = [
        f"【策略周报】{payload.get('review_date')}",
        f"近 8 周报告买入命中率：{num(recent.get('hit_rate_pct'))}%（{recent.get('n', 0)} 份），平均超额 {pct(recent.get('avg_excess_pct'))}",
        f"机会池：选中股 {pct((pool.get('selected') or {}).get('avg_excess_pct'))} ｜ 全部候选 {pct((pool.get('all_candidates') or {}).get('avg_excess_pct'))}",
    ]
    for change in payload.get("changes") or []:
        after = (change.get("after") or {}).get("report_buy") or {}
        before = (change.get("before") or {}).get("report_buy") or {}
        state = {"improved": "变好", "worse": "变差", "flat": "持平"}.get(change.get("verdict") or "", "数据收集中")
        lines.append(f"· {change.get('date')} {change.get('title')}：{state}（命中率 {num(before.get('hit_rate_pct'))}% → {num(after.get('hit_rate_pct'))}%，改后样本 {after.get('n', 0)}）")
    for alert in payload.get("alerts") or []:
        lines.append(f"⚠️ {alert.get('text')}")
    for suggestion in payload.get("suggestions") or []:
        lines.append(f"建议：{suggestion}")
    return "\n".join(lines)


def run_weekly_strategy_review(
    config: Any,
    *,
    today: Optional[date] = None,
    sender_factory: Optional[Callable[[Any], Any]] = None,
    service: Optional[StrategyReviewService] = None,
) -> Optional[Dict[str, Any]]:
    """Scheduler entry: Saturdays only, at most once per review date; never raises."""

    today = today or date.today()
    if not getattr(config, "strategy_review_enabled", True) or today.weekday() != 5:
        return None
    service = service or StrategyReviewService(fetch_limit=int(getattr(config, "strategy_review_fetch_limit", 200) or 0))
    try:
        latest = service.latest()
        if latest and latest.get("review_date") == today.isoformat():
            return None
        payload = service.run(today)
    except Exception as exc:
        logger.exception("strategy review failed: %s", exc)
        return None
    if getattr(config, "strategy_review_notify_enabled", True) and getattr(config, "feishu_webhook_url", None):
        try:
            if sender_factory is None:
                from src.notification_sender.feishu_sender import FeishuSender

                sender_factory = FeishuSender
            sender_factory(config).send_to_feishu(format_review_message(payload))
        except Exception as exc:  # pragma: no cover - notification is best effort
            logger.warning("strategy review digest send failed: %s", exc)
    return payload
