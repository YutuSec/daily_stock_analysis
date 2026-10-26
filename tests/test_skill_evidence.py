# -*- coding: utf-8 -*-
"""Strategy-specific evidence computed for the routed skill (non-agent path)."""

import json
import unittest
from datetime import date, timedelta

import pandas as pd

from src.services.skill_evidence import compute_skill_evidence, render_skill_evidence


def _frame(closes, *, volumes=None, opens=None, highs=None, lows=None):
    n = len(closes)
    start = date(2026, 1, 1)
    volumes = volumes or [1000.0] * n
    opens = opens or [c * 0.995 for c in closes]
    highs = highs or [max(o, c) * 1.005 for o, c in zip(opens, closes)]
    lows = lows or [min(o, c) * 0.995 for o, c in zip(opens, closes)]
    return pd.DataFrame({
        "date": [start + timedelta(days=i) for i in range(n)],
        "open": opens, "high": highs, "low": lows, "close": closes, "volume": volumes,
    })


class ComputeSkillEvidenceTestCase(unittest.TestCase):
    def test_default_and_unknown_skills_have_no_evidence(self):
        df = _frame([10.0] * 30)
        for skill in ("bull_trend", "hot_theme", None, "chan_theory"):
            self.assertIsNone(compute_skill_evidence(skill, df))

    def test_missing_bars_returns_none(self):
        self.assertIsNone(compute_skill_evidence("box_oscillation", None))
        self.assertIsNone(compute_skill_evidence("box_oscillation", pd.DataFrame()))

    def test_box_oscillation_detects_valid_box_and_bottom_zone(self):
        # Oscillate between ~9 and ~11 for 60 sessions, then sit near the bottom.
        pattern = [9.0, 9.5, 10.0, 10.5, 11.0, 10.5, 10.0, 9.5]
        closes = (pattern * 8)[:60] + [9.2, 9.3, 9.25]
        highs = [c * 1.01 for c in closes]
        lows = [c * 0.99 for c in closes]
        ev = compute_skill_evidence("box_oscillation", _frame(closes, highs=highs, lows=lows))
        raw = ev["raw"]
        self.assertTrue(ev["sufficient"])
        self.assertAlmostEqual(raw["box_bottom"], 8.91, places=2)
        self.assertAlmostEqual(raw["box_top"], 11.11, places=2)
        self.assertGreaterEqual(raw["touches_top"], 2)
        self.assertGreaterEqual(raw["touches_bottom"], 2)
        self.assertTrue(raw["box_valid"])
        self.assertEqual(raw["zone"], "near bottom")

    def test_box_oscillation_marks_short_history_insufficient(self):
        ev = compute_skill_evidence("box_oscillation", _frame([10.0 + (i % 3) * 0.3 for i in range(20)]))
        self.assertFalse(ev["sufficient"])
        self.assertIn("少于所需", render_skill_evidence(ev, "zh"))

    def test_bottom_volume_checks(self):
        # Decline from 20 to ~15 (-25%), shrinking volume, then 4x volume up candle holding the low.
        closes = [20.0 - i * 0.25 for i in range(21)] + [15.2]
        volumes = [1000.0] * 15 + [600.0] * 6 + [2800.0]
        opens = [c * 1.005 for c in closes[:-1]] + [14.9]
        lows = [c * 0.995 for c in closes[:-1]] + [14.85]
        highs = [c * 1.01 for c in closes]
        ev = compute_skill_evidence("bottom_volume", _frame(closes, volumes=volumes, opens=opens, lows=lows, highs=highs))
        checks = ev["raw"]["checks"]
        self.assertTrue(checks["drawdown_over_15pct"])
        self.assertTrue(checks["volume_over_3x"])
        self.assertTrue(checks["yang_candle"])
        self.assertTrue(checks["held_recent_low"])
        self.assertEqual(ev["raw"]["checks_passed"], 4)
        self.assertLess(ev["raw"]["prior_5d_vs_20d_volume"], 0.8)
        # intraday low dipped below the prior low but the close recovered
        self.assertTrue(ev["raw"]["undercut_prior_low_intraday"])
        self.assertIn("盘中曾跌破后收回", render_skill_evidence(ev, "zh"))

    def test_bottom_volume_close_below_prior_low_fails_hold(self):
        closes = [20.0 - i * 0.25 for i in range(21)] + [14.5]
        volumes = [1000.0] * 21 + [4000.0]
        opens = [c * 1.005 for c in closes[:-1]] + [14.3]
        ev = compute_skill_evidence("bottom_volume", _frame(closes, volumes=volumes, opens=opens))
        self.assertFalse(ev["raw"]["checks"]["held_recent_low"])

    def test_bottom_volume_fails_without_surge(self):
        closes = [20.0 - i * 0.25 for i in range(22)]
        ev = compute_skill_evidence("bottom_volume", _frame(closes))
        self.assertFalse(ev["raw"]["checks"]["volume_over_3x"])
        self.assertLess(ev["raw"]["checks_passed"], 4)

    def test_ma_golden_cross_finds_recent_ma5_ma10_cross(self):
        # Long decline then a sharp 3-day rebound pulls MA5 above MA10.
        closes = [20.0 - i * 0.2 for i in range(25)] + [16.5, 17.5, 18.5]
        volumes = [1000.0] * 25 + [1500.0, 1800.0, 2000.0]
        ev = compute_skill_evidence("ma_golden_cross", _frame(closes, volumes=volumes))
        cross = ev["raw"]["ma5_ma10"]
        self.assertTrue(cross["above"])
        self.assertIsNotNone(cross["cross_sessions_ago"])
        self.assertLessEqual(cross["cross_sessions_ago"], 3)
        self.assertFalse(ev["raw"]["ma10_ma20"]["above"])

    def test_shrink_pullback_and_volume_breakout_metrics(self):
        closes = [10.0 + i * 0.1 for i in range(30)]
        ev = compute_skill_evidence("shrink_pullback", _frame(closes))
        self.assertTrue(ev["raw"]["full_bull_alignment"])
        closes_b = [10.0] * 25 + [10.8]
        volumes_b = [1000.0] * 25 + [2500.0]
        highs_b = [10.05] * 25 + [10.85]
        lows_b = [9.95] * 25 + [10.1]
        ev_b = compute_skill_evidence("volume_breakout", _frame(closes_b, volumes=volumes_b, highs=highs_b, lows=lows_b))
        self.assertGreater(ev_b["raw"]["close_vs_prior_20d_high_pct"], 0)
        self.assertEqual(ev_b["raw"]["volume_ratio_5d"], 2.5)
        self.assertGreaterEqual(ev_b["raw"]["close_position_in_range_pct"], 70)

    def test_render_and_json_serializable(self):
        ev = compute_skill_evidence("bottom_volume", _frame([20.0 - i * 0.25 for i in range(25)]))
        zh = render_skill_evidence(ev, "zh")
        en = render_skill_evidence(ev, "en")
        self.assertIn("策略专用数据：底部放量", zh)
        self.assertIn("不能调用数据工具", zh)
        self.assertIn("Strategy evidence: Bottom volume", en)
        self.assertEqual(render_skill_evidence(None), "")
        json.dumps(ev, ensure_ascii=False, default=str)


class PipelineEvidenceHelperTestCase(unittest.TestCase):
    def test_helper_is_fail_open(self):
        from src.core.pipeline import StockAnalysisPipeline as P

        self.assertIsNone(P._compute_routed_skill_evidence(code="x", skill_routing=None, bars_df=None, trend_result=None))
        self.assertIsNone(P._compute_routed_skill_evidence(code="x", skill_routing={"skill_id": "bull_trend"}, bars_df=_frame([10.0] * 30), trend_result=None))
        self.assertIsNone(P._compute_routed_skill_evidence(code="x", skill_routing={"skill_id": "box_oscillation"}, bars_df="not-a-frame", trend_result=None))
        ev = P._compute_routed_skill_evidence(code="x", skill_routing={"skill_id": "box_oscillation"}, bars_df=_frame([10.0] * 70), trend_result=None)
        self.assertEqual(ev["skill_id"], "box_oscillation")


if __name__ == "__main__":
    unittest.main()
