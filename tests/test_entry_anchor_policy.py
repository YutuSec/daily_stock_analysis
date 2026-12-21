# -*- coding: utf-8 -*-
"""Deterministic entry anchors: map the report band onto market structure."""

from datetime import date, timedelta
from types import SimpleNamespace

import pytest

from src.services.paper_strategy_policy import (
    ENTRY_MODE_AT_MARKET,
    ENTRY_MODE_BREAKOUT,
    ENTRY_MODE_PULLBACK,
    derive_entry_anchor,
    entry_validity_sessions,
    recompute_anchored_band,
    structure_levels,
)


def _bars(closes, spread=0.01):
    start = date(2026, 9, 1)
    return [
        {"date": start + timedelta(days=i), "close": c, "high": c * (1 + spread), "low": c * (1 - spread)}
        for i, c in enumerate(closes)
    ]


def _uptrend(n=80, start=80.0, step=0.5):
    return [start + step * i for i in range(n)]


def test_structure_levels_need_enough_history():
    levels = structure_levels(_bars([10.0] * 12))
    assert levels["ma10"] == pytest.approx(10.0)
    assert levels["ma20"] is None and levels["low_20"] is None


def test_pullback_band_on_ma10_is_anchored():
    bars = _bars(_uptrend())
    ma10 = structure_levels(bars)["ma10"]
    anchor = derive_entry_anchor(
        bars, entry_low=ma10 * 0.995, entry_high=ma10 * 1.005, reference_price=bars[-1]["close"],
    )
    assert anchor["entry_mode"] == ENTRY_MODE_PULLBACK
    assert anchor["anchor"] == "ma10"
    assert abs(anchor["offset_pct"]) < 0.01
    assert anchor["half_width_pct"] == pytest.approx(0.5, abs=0.01)


def test_band_far_from_any_level_stays_fixed_price():
    bars = _bars(_uptrend())
    levels = structure_levels(bars)
    # Halfway between MA20 and the 20-day low: >1.5% from every level.
    mid = (levels["ma20"] + levels["low_20"]) / 2
    anchor = derive_entry_anchor(bars, entry_low=mid * 0.999, entry_high=mid * 1.001,
                                 reference_price=bars[-1]["close"])
    assert anchor["entry_mode"] == ENTRY_MODE_PULLBACK
    assert anchor["anchor"] is None
    assert anchor["distance_pct"] > 1.5


def test_band_above_recent_high_is_breakout_anchored_to_pivot():
    closes = [100.0 + (i % 5) * 0.3 for i in range(70)]
    bars = _bars(closes, spread=0.005)
    pivot = structure_levels(bars)["high_20"]
    anchor = derive_entry_anchor(bars, entry_low=pivot * 1.001, entry_high=pivot * 1.01,
                                 reference_price=closes[-1])
    assert anchor["entry_mode"] == ENTRY_MODE_BREAKOUT
    assert anchor["anchor"] in {"high_20", "high_60"}


def test_band_around_price_is_at_market():
    bars = _bars(_uptrend())
    price = bars[-1]["close"]
    anchor = derive_entry_anchor(bars, entry_low=price * 0.998, entry_high=price * 1.002, reference_price=price)
    assert anchor["entry_mode"] == ENTRY_MODE_AT_MARKET


def test_missing_inputs_do_not_raise():
    assert derive_entry_anchor([], entry_low=None, entry_high=10, reference_price=10)["entry_mode"] is None
    assert derive_entry_anchor(_bars(_uptrend()), entry_low=9, entry_high=10, reference_price=None)["anchor"] is None


def test_recompute_follows_anchor_and_is_clamped():
    bars = _bars(_uptrend())
    ma10 = structure_levels(bars)["ma10"]
    anchor = derive_entry_anchor(bars, entry_low=ma10 * 0.995, entry_high=ma10 * 1.005,
                                 reference_price=bars[-1]["close"])
    # Three more up days: MA10 rises a little -> band follows it.
    later = _bars(_uptrend(83))
    band = recompute_anchored_band(anchor, later)
    new_ma10 = structure_levels(later)["ma10"]
    assert band["anchor_value"] == pytest.approx(new_ma10, rel=1e-4)
    assert band["low"] > anchor["report_band"][0] and not band["clamped"]
    # A big rally would drag the band far away: clamped to report band +3%.
    rally = _bars(_uptrend(80) + [200.0] * 10)
    clamped = recompute_anchored_band(anchor, rally)
    assert clamped["clamped"] is True
    assert clamped["high"] == pytest.approx(anchor["report_band"][1] * 1.03, rel=1e-4)


def test_recompute_without_anchor_returns_none():
    assert recompute_anchored_band({"anchor": None, "report_band": [9, 10]}, _bars(_uptrend())) is None


def test_validity_sessions_by_mode_and_style():
    assert entry_validity_sessions(ENTRY_MODE_PULLBACK, "short_swing", anchored=True) == 3
    assert entry_validity_sessions(ENTRY_MODE_PULLBACK, "position", anchored=True) == 5
    assert entry_validity_sessions(ENTRY_MODE_PULLBACK, "trend", anchored=True) == 10
    assert entry_validity_sessions(ENTRY_MODE_BREAKOUT, "short_swing", anchored=True) == 2
    assert entry_validity_sessions(ENTRY_MODE_PULLBACK, "short_swing", anchored=False) == 1
    assert entry_validity_sessions(None, "position", anchored=True) == 1


def test_service_entry_anchor_reads_repo_bars():
    from src.services.paper_trading_service import PaperTradingService

    closes = _uptrend()
    start = date(2026, 9, 1)
    rows = [SimpleNamespace(date=start + timedelta(days=i), high=c * 1.01, low=c * 0.99, close=c)
            for i, c in enumerate(closes)]

    class Repo:
        def daily_bars(self, market, code, through, *, limit=80):
            return rows[-limit:]

    svc = PaperTradingService.__new__(PaperTradingService)
    svc.repo = Repo()
    svc._analysis_window_sessions_for_identity = lambda market, code: 120
    ma10 = sum(closes[-10:]) / 10
    evidence = svc._entry_anchor_evidence(
        market="cn", stock_code="603345", session_date=rows[-1].date,
        entry_low=ma10 * 0.996, entry_high=ma10 * 1.004, trading_style="short_swing",
    )
    assert evidence["anchor"] == "ma10"
    assert evidence["validity_sessions"] == 3

    class Broken:
        def daily_bars(self, *a, **k):
            raise RuntimeError("db down")

    svc.repo = Broken()
    evidence = svc._entry_anchor_evidence(
        market="cn", stock_code="603345", session_date=rows[-1].date,
        entry_low=95, entry_high=96, trading_style="short_swing",
    )
    assert evidence["anchor"] is None and evidence["validity_sessions"] == 1
