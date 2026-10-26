# -*- coding: utf-8 -*-
"""Strategy-specific evidence for the non-agent analysis path.

The standard analysis path cannot call data tools, while strategy
instructions are written as if it could (``get_daily_history`` ...).  For the
single routed skill of a stock, this module pre-computes the numbers that
skill's entry rules need from the daily bars the pipeline already loaded, so
the model judges against computed facts instead of guessing.

Only the routed skill's evidence is computed.  ``bull_trend`` (default prompt
must stay byte-identical) and ``hot_theme`` (driven by selection context, not
price structure) return ``None``.
"""

from __future__ import annotations

import math
from typing import Any, Callable, Dict, List, Optional, Tuple

import pandas as pd

EVIDENCE_VERSION = "skill-evidence-v1"
BOX_WINDOW_SESSIONS = 60
BOX_TOUCH_TOLERANCE_PCT = 3.0
_PIVOT_HALF_WIDTH = 2

Row = Dict[str, Any]


def _num(value: Any) -> Optional[float]:
    try:
        result = float(value)
    except (TypeError, ValueError):
        return None
    return result if math.isfinite(result) else None


def _pct(numerator: Optional[float], denominator: Optional[float]) -> Optional[float]:
    if numerator is None or denominator in (None, 0):
        return None
    return round(numerator / denominator * 100.0, 2)


def _ratio(numerator: Optional[float], denominator: Optional[float]) -> Optional[float]:
    if numerator is None or denominator in (None, 0):
        return None
    return round(numerator / denominator, 2)


def _prepare(df: Optional[pd.DataFrame]) -> Optional[pd.DataFrame]:
    if df is None or getattr(df, "empty", True):
        return None
    frame = df.copy()
    if "date" in frame.columns:
        frame = frame.sort_values("date")
    for column in ("open", "high", "low", "close", "volume"):
        if column not in frame.columns:
            frame[column] = float("nan")
        frame[column] = pd.to_numeric(frame[column], errors="coerce")
    frame = frame.dropna(subset=["close"]).reset_index(drop=True)
    return frame if not frame.empty else None


def _volume_ratio_vs_prior(volume: pd.Series, index: int, prior: int = 5) -> Optional[float]:
    """Volume at ``index`` divided by the average of the ``prior`` sessions before it."""

    if index < prior:
        return None
    base = volume.iloc[index - prior:index].dropna()
    current = _num(volume.iloc[index])
    if len(base) < prior or current is None:
        return None
    return _ratio(current, _num(base.mean()))


def _row(label: Tuple[str, str], value: Any, criterion: Tuple[str, str] = ("", "")) -> Row:
    return {"label": label, "value": value, "criterion": criterion}


def _last_cross(fast: pd.Series, slow: pd.Series, lookback: int) -> Optional[int]:
    """Index of the most recent upward cross within ``lookback`` sessions, else None."""

    last = len(fast) - 1
    for index in range(last, max(0, last - lookback), -1):
        f_now, s_now = _num(fast.iloc[index]), _num(slow.iloc[index])
        f_prev, s_prev = _num(fast.iloc[index - 1]), _num(slow.iloc[index - 1])
        if None in (f_now, s_now, f_prev, s_prev):
            continue
        if f_now > s_now and f_prev <= s_prev:
            return index
    return None


def _ma_golden_cross(frame: pd.DataFrame, trend_result: Any) -> Tuple[List[Row], Dict[str, Any], int]:
    close, volume = frame["close"], frame["volume"]
    ma5, ma10, ma20 = (close.rolling(n).mean() for n in (5, 10, 20))
    last = len(frame) - 1
    raw: Dict[str, Any] = {}
    rows: List[Row] = []
    for fast, slow, name, lookback in ((ma5, ma10, "ma5_ma10", 3), (ma10, ma20, "ma10_ma20", 10)):
        f_now, s_now = _num(fast.iloc[-1]), _num(slow.iloc[-1])
        cross = _last_cross(fast, slow, lookback=max(lookback, 10))
        above = None if None in (f_now, s_now) else f_now > s_now
        raw[name] = {
            "above": above,
            "gap_pct": _pct(None if None in (f_now, s_now) else f_now - s_now, s_now),
            "cross_sessions_ago": None if cross is None else last - cross,
            "cross_volume_ratio_5d": None if cross is None else _volume_ratio_vs_prior(volume, cross),
        }
    m510, m1020 = raw["ma5_ma10"], raw["ma10_ma20"]

    def cross_text(item: Dict[str, Any]) -> Tuple[str, str]:
        if item["cross_sessions_ago"] is None:
            state = ("在上方" if item["above"] else "在下方", "above" if item["above"] else "below")
            return (f"近10日无上穿，当前{state[0]}", f"no up-cross in 10 sessions, currently {state[1]}")
        n = item["cross_sessions_ago"]
        return (f"{n} 个交易日前上穿", f"crossed up {n} session(s) ago")

    rows.append(_row(("MA5 × MA10", "MA5 x MA10"), cross_text(m510), ("最近 3 个交易日内上穿为主信号", "up-cross within 3 sessions is the primary signal")))
    rows.append(_row(("MA5 相对 MA10", "MA5 vs MA10"), f"{m510['gap_pct']:+.2f}%" if m510["gap_pct"] is not None else "N/A"))
    rows.append(_row(("金叉日量比(对前5日均量)", "Cross-day volume vs prior 5d"), m510["cross_volume_ratio_5d"] if m510["cross_volume_ratio_5d"] is not None else "N/A", ("> 1.2 为积极信号", "> 1.2 is supportive")))
    rows.append(_row(("MA10 × MA20", "MA10 x MA20"), cross_text(m1020), ("MA10 上穿 MA20 为强信号", "MA10 crossing MA20 is the strong signal")))
    rows.append(_row(("MA10 相对 MA20", "MA10 vs MA20"), f"{m1020['gap_pct']:+.2f}%" if m1020["gap_pct"] is not None else "N/A", ("负值表示强信号尚未出现", "negative means the strong signal has not formed")))
    macd = getattr(getattr(trend_result, "macd_status", None), "value", None)
    raw["macd_status"] = macd
    rows.append(_row(("MACD 状态", "MACD status"), macd or "N/A", ("金叉/零轴上方金叉加分", "golden cross / above-zero cross adds weight")))
    bias = _pct(_num(close.iloc[-1]) - _num(ma10.iloc[-1]) if None not in (_num(close.iloc[-1]), _num(ma10.iloc[-1])) else None, _num(ma10.iloc[-1]))
    raw["bias_to_ma10_pct"] = bias
    rows.append(_row(("收盘相对 MA10", "Close vs MA10"), f"{bias:+.2f}%" if bias is not None else "N/A", ("乖离 < 5%，避免追高", "keep within 5% to avoid chasing")))
    return rows, raw, 21


def _shrink_pullback(frame: pd.DataFrame, trend_result: Any) -> Tuple[List[Row], Dict[str, Any], int]:
    close, volume = frame["close"], frame["volume"]
    ma5, ma10, ma20 = (_num(close.rolling(n).mean().iloc[-1]) for n in (5, 10, 20))
    price = _num(close.iloc[-1])
    recent = volume.iloc[-3:].dropna()
    base = volume.iloc[-8:-3].dropna()
    pullback_ratio = _ratio(_num(recent.mean()) if len(recent) == 3 else None, _num(base.mean()) if len(base) == 5 else None)
    raw = {
        "full_bull_alignment": None if None in (ma5, ma10, ma20) else ma5 > ma10 > ma20,
        "distance_to_ma5_pct": _pct(price - ma5 if None not in (price, ma5) else None, ma5),
        "distance_to_ma10_pct": _pct(price - ma10 if None not in (price, ma10) else None, ma10),
        "pullback_volume_ratio": pullback_ratio,
    }
    rows = [
        _row(("完整多头排列 MA5>MA10>MA20", "Full bull alignment"), {True: "是", False: "否"}.get(raw["full_bull_alignment"], "N/A"), ("前提条件，不满足则不适用", "required premise")),
        _row(("收盘相对 MA5", "Close vs MA5"), f"{raw['distance_to_ma5_pct']:+.2f}%" if raw["distance_to_ma5_pct"] is not None else "N/A", ("回踩 MA5 误差 1% 以内", "within 1% of MA5")),
        _row(("收盘相对 MA10", "Close vs MA10"), f"{raw['distance_to_ma10_pct']:+.2f}%" if raw["distance_to_ma10_pct"] is not None else "N/A", ("回踩 MA10 误差 2% 以内", "within 2% of MA10")),
        _row(("近3日均量 / 之前5日均量", "Last 3d volume / prior 5d"), pullback_ratio if pullback_ratio is not None else "N/A", ("< 0.7 为缩量回调", "< 0.7 means shrinking pullback")),
    ]
    return rows, raw, 20


def _volume_breakout(frame: pd.DataFrame, trend_result: Any) -> Tuple[List[Row], Dict[str, Any], int]:
    last = len(frame) - 1
    high_prior = _num(frame["high"].iloc[-21:-1].max()) if len(frame) >= 21 else None
    price, high, low = (_num(frame[c].iloc[-1]) for c in ("close", "high", "low"))
    vol_ratio = _volume_ratio_vs_prior(frame["volume"], last)
    raw = {
        "prior_20d_high": high_prior,
        "close_vs_prior_20d_high_pct": _pct(price - high_prior if None not in (price, high_prior) else None, high_prior),
        "volume_ratio_5d": vol_ratio,
        "close_position_in_range_pct": _pct(price - low if None not in (price, low) else None, (high - low) if None not in (high, low) else None),
    }
    rows = [
        _row(("前20日最高价(阻力)", "Prior 20d high (resistance)"), high_prior if high_prior is not None else "N/A"),
        _row(("收盘相对阻力", "Close vs resistance"), f"{raw['close_vs_prior_20d_high_pct']:+.2f}%" if raw["close_vs_prior_20d_high_pct"] is not None else "N/A", ("收盘须站上阻力位", "close must be above resistance")),
        _row(("当日量 / 前5日均量", "Volume / prior 5d avg"), vol_ratio if vol_ratio is not None else "N/A", ("> 2 倍", "> 2x")),
        _row(("收盘在当日振幅位置", "Close position in day range"), f"{raw['close_position_in_range_pct']:.0f}%" if raw["close_position_in_range_pct"] is not None else "N/A", ("≥ 70% 为强势收盘", ">= 70% is a strong close")),
    ]
    return rows, raw, 21


def _pivots(series: pd.Series, *, highs: bool) -> List[float]:
    values: List[float] = []
    data = series.tolist()
    for index in range(_PIVOT_HALF_WIDTH, len(data) - _PIVOT_HALF_WIDTH):
        window = [v for v in data[index - _PIVOT_HALF_WIDTH:index + _PIVOT_HALF_WIDTH + 1] if _num(v) is not None]
        value = _num(data[index])
        if value is None or not window:
            continue
        if (highs and value >= max(window)) or (not highs and value <= min(window)):
            values.append(value)
    return values


def _box_oscillation(frame: pd.DataFrame, trend_result: Any) -> Tuple[List[Row], Dict[str, Any], int]:
    window = min(BOX_WINDOW_SESSIONS, max(0, len(frame) - 2))
    box = frame.iloc[-(window + 2):-2] if window > 0 else frame.iloc[0:0]
    top = _num(box["high"].max()) if not box.empty else None
    bottom = _num(box["low"].min()) if not box.empty else None
    tol = BOX_TOUCH_TOLERANCE_PCT / 100.0
    touches_top = sum(1 for v in _pivots(box["high"], highs=True) if top and v >= top * (1 - tol))
    touches_bottom = sum(1 for v in _pivots(box["low"], highs=False) if bottom and v <= bottom * (1 + tol))
    price = _num(frame["close"].iloc[-1])
    width = _pct(top - bottom if None not in (top, bottom) else None, bottom)
    last_two = [_num(v) for v in frame["close"].iloc[-2:]]
    breakout = None
    if top and bottom and len(last_two) == 2 and None not in last_two:
        if all(v > top for v in last_two):
            breakout = "up"
        elif all(v < bottom for v in last_two):
            breakout = "down"
    to_bottom = _pct(price - bottom if None not in (price, bottom) else None, bottom)
    to_top = _pct(top - price if None not in (price, top) else None, top)
    if breakout == "up":
        zone = ("连续两日收盘站上箱顶", "two closes above box top")
    elif breakout == "down":
        zone = ("连续两日收盘跌破箱底", "two closes below box bottom")
    elif to_bottom is not None and 0 <= to_bottom <= 5:
        zone = ("箱底区域", "near bottom")
    elif to_top is not None and 0 <= to_top <= 5:
        zone = ("箱顶区域", "near top")
    else:
        zone = ("箱中区域", "middle")
    valid = bool(touches_top >= 2 and touches_bottom >= 2 and width is not None and width >= 5)
    raw = {
        "window_sessions": window,
        "box_top": top,
        "box_bottom": bottom,
        "box_width_pct": width,
        "touches_top": touches_top,
        "touches_bottom": touches_bottom,
        "box_valid": valid,
        "close_to_bottom_pct": to_bottom,
        "close_to_top_pct": to_top,
        "zone": zone[1],
        "breakout": breakout,
    }
    rows = [
        _row(("箱体区间(前%d日，不含最近2日)" % window, "Box range (prior %d sessions, excl. last 2)" % window), f"{bottom} - {top}" if None not in (top, bottom) else "N/A"),
        _row(("箱体宽度", "Box width"), f"{width:.2f}%" if width is not None else "N/A", ("< 5% 操作空间过小；5%~15% 标准", "< 5% too narrow; 5-15% standard")),
        _row(("触及箱顶/箱底次数(±3%)", "Touches top/bottom (±3%)"), f"{touches_top} / {touches_bottom}", ("各至少 2 次才算有效箱体", "at least 2 each for a valid box")),
        _row(("箱体是否有效", "Box valid"), "是" if valid else "否"),
        _row(("当前位置", "Current zone"), zone),
        _row(("收盘距箱底 / 距箱顶", "Close above bottom / below top"), f"{to_bottom:+.2f}% / {to_top:+.2f}%" if None not in (to_bottom, to_top) else "N/A", ("距箱底 ≤5% 为买入区，止损箱底下方 3%", "within 5% of bottom = buy zone, stop 3% below bottom")),
    ]
    return rows, raw, BOX_WINDOW_SESSIONS + 2


def _bottom_volume(frame: pd.DataFrame, trend_result: Any) -> Tuple[List[Row], Dict[str, Any], int]:
    last = len(frame) - 1
    span = frame.iloc[-20:]
    high20 = _num(span["high"].max())
    low20 = _num(span["low"].min())
    prior = frame.iloc[-21:-1]
    prior_low = _num(prior["low"].min()) if not prior.empty else None
    price, open_, high, low = (_num(frame[c].iloc[-1]) for c in ("close", "open", "high", "low"))
    vol_ratio = _volume_ratio_vs_prior(frame["volume"], last)
    vol = frame["volume"]
    pre5 = vol.iloc[-6:-1].dropna()
    pre20 = vol.iloc[-21:-1].dropna()
    prior_shrink = _ratio(_num(pre5.mean()) if len(pre5) == 5 else None, _num(pre20.mean()) if len(pre20) >= 15 else None)
    drawdown = _pct(low20 - high20 if None not in (low20, high20) else None, high20)
    yang = None if None in (price, open_) else price > open_
    # 盘中探底后收回是典型底部形态，因此按收盘价判断是否守住前低
    held_low = None if None in (price, prior_low) else price >= prior_low
    undercut_intraday = None if None in (low, prior_low) else low < prior_low
    range_ = (high - low) if None not in (high, low) else None
    lower_shadow = _pct(min(open_, price) - low if None not in (open_, price, low) else None, range_)
    checks = {
        "drawdown_over_15pct": None if drawdown is None else drawdown <= -15,
        "volume_over_3x": None if vol_ratio is None else vol_ratio > 3,
        "yang_candle": yang,
        "held_recent_low": held_low,
    }
    raw = {
        "high_20d": high20,
        "low_20d": low20,
        "drawdown_20d_pct": drawdown,
        "volume_ratio_5d": vol_ratio,
        "prior_5d_vs_20d_volume": prior_shrink,
        "lower_shadow_pct": lower_shadow,
        "prior_20d_low": prior_low,
        "undercut_prior_low_intraday": undercut_intraday,
        "checks": checks,
        "checks_passed": sum(1 for v in checks.values() if v is True),
    }
    yn = {True: "是", False: "否"}
    rows = [
        _row(("20日高点 → 近期低点跌幅", "20d high to recent low"), f"{drawdown:+.2f}%" if drawdown is not None else "N/A", ("跌幅 > 15%", "decline > 15%")),
        _row(("当日量 / 前5日均量", "Volume / prior 5d avg"), vol_ratio if vol_ratio is not None else "N/A", ("> 3 倍", "> 3x")),
        _row(("前5日均量 / 前20日均量", "Prior 5d / prior 20d volume"), prior_shrink if prior_shrink is not None else "N/A", ("< 0.8 表示异动前缩量", "< 0.8 means shrink before surge")),
        _row(("当日收阳", "Up candle today"), yn.get(yang, "N/A")),
        _row(
            ("收盘守住前20日低点", "Close held prior 20d low"),
            yn.get(held_low, "N/A") + ("（盘中曾跌破后收回）" if held_low and undercut_intraday else ""),
            (f"前低 {prior_low}" if prior_low is not None else "", f"prior low {prior_low}" if prior_low is not None else ""),
        ),
        _row(("下影线占当日振幅", "Lower shadow / day range"), f"{lower_shadow:.0f}%" if lower_shadow is not None else "N/A", ("长下影线显示买方支撑", "long lower shadow shows buying support")),
        _row(("核心条件满足", "Core checks passed"), f"{raw['checks_passed']}/4", ("跌幅、3倍量、收阳、守低需同时满足", "decline, 3x volume, up candle and held low together")),
    ]
    return rows, raw, 21


_BUILDERS: Dict[str, Callable[[pd.DataFrame, Any], Tuple[List[Row], Dict[str, Any], int]]] = {
    "ma_golden_cross": _ma_golden_cross,
    "shrink_pullback": _shrink_pullback,
    "volume_breakout": _volume_breakout,
    "box_oscillation": _box_oscillation,
    "bottom_volume": _bottom_volume,
}


def compute_skill_evidence(skill_id: Optional[str], df: Optional[pd.DataFrame], trend_result: Any = None) -> Optional[Dict[str, Any]]:
    """Return evidence for ``skill_id`` or None when the skill needs none / data is missing."""

    builder = _BUILDERS.get(str(skill_id or "").strip())
    if builder is None:
        return None
    frame = _prepare(df)
    if frame is None:
        return None
    rows, raw, required = builder(frame, trend_result)
    last_date = frame["date"].iloc[-1] if "date" in frame.columns else None
    return {
        "skill_id": skill_id,
        "version": EVIDENCE_VERSION,
        "bars_available": int(len(frame)),
        "bars_required": int(required),
        "sufficient": bool(len(frame) >= required),
        "as_of": str(last_date) if last_date is not None else None,
        "rows": rows,
        "raw": raw,
    }


_TITLES = {
    "ma_golden_cross": ("均线金叉", "MA golden cross"),
    "shrink_pullback": ("缩量回踩", "Shrink pullback"),
    "volume_breakout": ("放量突破", "Volume breakout"),
    "box_oscillation": ("箱体震荡", "Box oscillation"),
    "bottom_volume": ("底部放量", "Bottom volume"),
}


def render_skill_evidence(evidence: Optional[Dict[str, Any]], report_language: str = "zh") -> str:
    """Markdown block for the prompt; empty string when there is no evidence."""

    if not isinstance(evidence, dict) or not evidence.get("rows"):
        return ""
    idx = 1 if str(report_language or "zh").lower() == "en" else 0
    title = _TITLES.get(evidence.get("skill_id"), (evidence.get("skill_id"), evidence.get("skill_id")))[idx]

    def text(value: Any) -> str:
        if isinstance(value, (tuple, list)) and len(value) == 2:
            return str(value[idx])
        return str(value)

    if idx == 0:
        lines = [
            f"### 策略专用数据：{title}（程序基于日K计算，截至 {evidence.get('as_of') or 'N/A'}）",
            "> 本次分析不能调用数据工具；激活技能说明中提到的 `get_daily_history` 等工具调用以本表数据代替。按技能条件逐项核对，数据不足的条件按不满足处理。",
            "",
            "| 指标 | 数值 | 技能判定标准 |",
            "|------|------|------|",
        ]
        if not evidence.get("sufficient"):
            lines.insert(2, f"> ⚠️ 日K仅 {evidence.get('bars_available')} 根，少于所需 {evidence.get('bars_required')} 根，以下数据可信度降低。")
    else:
        lines = [
            f"### Strategy evidence: {title} (computed from daily bars, as of {evidence.get('as_of') or 'N/A'})",
            "> Data tools are unavailable in this analysis; use this table instead of the tool calls named in the active skill. Check each skill condition; treat conditions without data as not met.",
            "",
            "| Metric | Value | Skill criterion |",
            "|------|------|------|",
        ]
        if not evidence.get("sufficient"):
            lines.insert(2, f"> Warning: only {evidence.get('bars_available')} daily bars, fewer than the {evidence.get('bars_required')} required; treat with lower confidence.")
    for row in evidence["rows"]:
        lines.append(f"| {text(row['label'])} | {text(row['value'])} | {text(row.get('criterion') or ('', ''))} |")
    return "\n" + "\n".join(lines) + "\n"
