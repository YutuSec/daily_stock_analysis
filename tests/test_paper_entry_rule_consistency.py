# -*- coding: utf-8 -*-
"""Entry rules must not contradict the plan's own entry band."""

import json
import unittest
from types import SimpleNamespace

from src.services.paper_trading_service import PaperTradingService


def _svc():
    return PaperTradingService.__new__(PaperTradingService)


def _plan(low, high):
    return SimpleNamespace(rules_json=json.dumps([{"type": "close_between", "low": low, "high": high}]))


class MomentumFloorTestCase(unittest.TestCase):
    def test_band_below_prior_close_allows_down_day_inside_band(self):
        # 601728 on 2026-10-27: band 6.80-6.90, prior close 6.94
        quote = SimpleNamespace(change_pct=-0.58, pre_close=6.94)
        item = _svc()._factor_momentum(6.90, quote, [], plan=_plan(6.8, 6.9))
        self.assertTrue(item["passed"])
        self.assertEqual(item["min_change_basis"], "entry_band_below_prior_close")
        self.assertLess(item["min_change_pct"], -2.0)

    def test_drop_below_band_floor_still_fails(self):
        quote = SimpleNamespace(change_pct=-3.0, pre_close=6.94)
        item = _svc()._factor_momentum(6.73, quote, [], plan=_plan(6.8, 6.9))
        self.assertFalse(item["passed"])

    def test_band_at_or_above_prior_close_keeps_non_negative_rule(self):
        quote = SimpleNamespace(change_pct=-0.5, pre_close=10.0)
        item = _svc()._factor_momentum(9.95, quote, [], plan=_plan(9.9, 10.2))
        self.assertFalse(item["passed"])
        self.assertEqual(item["min_change_basis"], "non_negative_session_change")

    def test_without_plan_behaviour_is_unchanged(self):
        svc = _svc()
        self.assertFalse(svc._factor_momentum(6.9, SimpleNamespace(change_pct=-0.5, pre_close=6.94), [])["passed"])
        self.assertTrue(svc._factor_momentum(7.0, SimpleNamespace(change_pct=0.9, pre_close=6.94), [])["passed"])
        self.assertFalse(svc._factor_momentum(7.6, SimpleNamespace(change_pct=9.5, pre_close=6.94), [])["passed"])


class AddOnConditionScopeTestCase(unittest.TestCase):
    def test_breakout_add_on_text_is_not_an_entry_rule(self):
        svc = _svc()
        self.assertEqual(
            svc._condition_outside_entry_scope("放量突破7.00且量比大于1.2，可确认后轻仓补充", band_ceiling=6.9),
            "add_on_condition_not_entry_rule",
        )
        self.assertEqual(
            svc._condition_outside_entry_scope("放量站稳48.00元且量比持续配合", band_ceiling=43.2),
            "condition_price_above_entry_band",
        )

    def test_conditions_about_the_band_itself_are_kept(self):
        svc = _svc()
        self.assertIsNone(svc._condition_outside_entry_scope("量比大于1.2", band_ceiling=6.9))
        self.assertIsNone(svc._condition_outside_entry_scope("站上ma5", band_ceiling=6.9))
        self.assertIsNone(svc._condition_outside_entry_scope("回踩6.85企稳且放量", band_ceiling=6.9))

    def test_build_rules_moves_add_on_volume_to_descriptive(self):
        signal = SimpleNamespace(
            entry_low=6.8, entry_high=6.9, stop_loss=6.62, target_price=7.28,
            watch_conditions=json.dumps(["放量突破7.00且量比大于1.2，可确认后轻仓补充", "量比大于1.5"], ensure_ascii=False),
        )
        rules, descriptive, invalid = _svc()._build_rules(report=None, signal=signal, raw_report={})
        self.assertEqual(invalid, [])
        volume_rules = [r for r in rules if r["type"] == "volume_ratio_gte_prior_avg"]
        self.assertEqual([r["ratio"] for r in volume_rules], [1.5])
        self.assertIn("add_on_condition_not_entry_rule", [d["reason"] for d in descriptive])
        self.assertIn({"type": "close_between", "low": 6.8, "high": 6.9, "source": "decision_signal"}, rules)


if __name__ == "__main__":
    unittest.main()
