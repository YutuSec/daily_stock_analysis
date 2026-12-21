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


def _trend_plan(low, high):
    return SimpleNamespace(
        rules_json=json.dumps([{"type": "close_between", "low": low, "high": high}]),
        descriptive_conditions_json=json.dumps([
            {"source": "paper_trading.strategy_setup", "setup_type": "trend_continuation"},
        ]),
    )


def _f(domain, passed, **extra):
    return {"domain": domain, "available": True, "passed": passed, "weight": 0.3, **extra}


class MomentumRuleTestCase(unittest.TestCase):
    def test_momentum_never_relaxes_below_zero(self):
        # 603667 on 2026-11-12: bought at -0.70% because the floor had been relaxed.
        quote = SimpleNamespace(change_pct=-0.70, pre_close=55.68)
        item = _svc()._factor_momentum(55.29, quote, [], plan=_plan(54.9, 55.3))
        self.assertFalse(item["passed"])
        self.assertTrue(item["entry_band_below_prior_close"])

    def test_band_at_or_above_prior_close_is_not_flagged(self):
        quote = SimpleNamespace(change_pct=0.5, pre_close=10.0)
        item = _svc()._factor_momentum(10.05, quote, [], plan=_plan(9.9, 10.2))
        self.assertTrue(item["passed"])
        self.assertFalse(item["entry_band_below_prior_close"])

    def test_without_plan_behaviour_is_unchanged(self):
        svc = _svc()
        self.assertFalse(svc._factor_momentum(6.9, SimpleNamespace(change_pct=-0.5, pre_close=6.94), [])["passed"])
        self.assertTrue(svc._factor_momentum(7.0, SimpleNamespace(change_pct=0.9, pre_close=6.94), [])["passed"])
        self.assertFalse(svc._factor_momentum(7.6, SimpleNamespace(change_pct=9.5, pre_close=6.94), [])["passed"])


class BandBelowPriorCloseAsPullbackTestCase(unittest.TestCase):
    def setUp(self):
        self.svc = PaperTradingService(repo=None)
        self.plan = _trend_plan(6.8, 6.9)
        self.momentum = _f("momentum", False, entry_band_below_prior_close=True)

    def test_requires_pullback_confirmation_instead_of_momentum(self):
        factors = [self.momentum, _f("trend", True), _f("support_confirmation", False), _f("shrinking_volume", False)]
        result = self.svc._setup_confirmation_policy(self.plan, factors, mode="intraday")
        self.assertFalse(result["passed"])
        self.assertEqual(result["setup_type"], "pullback")
        self.assertEqual(result["declared_setup_type"], "trend_continuation")
        self.assertEqual(result["setup_policy_override"], "trend_continuation_band_below_prior_close_as_pullback")
        self.assertTrue(any(r.startswith("setup_alternative_confirmation_not_passed") for r in result["reasons"]))

    def test_confirmed_pullback_can_enter(self):
        factors = [self.momentum, _f("trend", True), _f("support_confirmation", True), _f("shrinking_volume", True)]
        result = self.svc._setup_confirmation_policy(self.plan, factors, mode="intraday")
        self.assertTrue(result["passed"], result["reasons"])

    def test_band_above_prior_close_keeps_trend_continuation(self):
        factors = [_f("momentum", False, entry_band_below_prior_close=False), _f("trend", True)]
        result = self.svc._setup_confirmation_policy(self.plan, factors, mode="intraday")
        self.assertEqual(result["setup_type"], "trend_continuation")
        self.assertIn("setup_required_domain_not_passed:momentum", result["reasons"])


class OpeningEntryWindowTestCase(unittest.TestCase):
    def _phase(self, hh, mm, market="cn"):
        from datetime import datetime
        return SimpleNamespace(market=market, market_local_time=datetime(2026, 11, 12, hh, mm))

    def test_first_15_minutes_block_new_entries(self):
        self.assertIsNotNone(PaperTradingService._opening_entry_window_veto(self._phase(9, 33)))
        self.assertIsNotNone(PaperTradingService._opening_entry_window_veto(self._phase(9, 44)))

    def test_after_window_and_other_markets_are_allowed(self):
        self.assertIsNone(PaperTradingService._opening_entry_window_veto(self._phase(9, 45)))
        self.assertIsNone(PaperTradingService._opening_entry_window_veto(self._phase(13, 28)))
        self.assertIsNone(PaperTradingService._opening_entry_window_veto(self._phase(9, 33, market="us")))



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

    def test_invalidation_clause_is_not_an_entry_rule(self):
        # 603345 on 2026-12-10: "放量跌破" became a volume>=1.5 entry requirement
        # on a plan waiting for a low-volume pullback.
        svc = _svc()
        self.assertEqual(
            svc._condition_outside_entry_scope("若放量跌破91.00元，放弃低吸并转为风控观察", band_ceiling=94.9),
            "exit_condition_not_entry_rule",
        )
        self.assertEqual(svc._condition_outside_entry_scope("close below 91 invalidates the setup", band_ceiling=94.9),
                         "exit_condition_not_entry_rule")
        # "不跌破" describes support holding: still an entry condition.
        self.assertIsNone(svc._condition_outside_entry_scope("回踩不跌破94且缩量", band_ceiling=94.9))

    def test_build_rules_keeps_invalidation_volume_out_of_entry(self):
        signal = SimpleNamespace(
            entry_low=94.2, entry_high=94.9, stop_loss=91.0, target_price=103.0,
            watch_conditions=json.dumps(["若放量跌破91.00元，放弃低吸并转为风控观察"], ensure_ascii=False),
        )
        rules, descriptive, invalid = _svc()._build_rules(report=None, signal=signal, raw_report={})
        self.assertEqual(invalid, [])
        self.assertFalse([r for r in rules if r["type"] == "volume_ratio_gte_prior_avg"])
        self.assertIn("exit_condition_not_entry_rule", [d["reason"] for d in descriptive])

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


def _bars(closes, volumes=None):
    from datetime import date, timedelta
    start = date(2026, 6, 1)
    return [
        {"date": start + timedelta(days=i), "open": c, "high": c * 1.01, "low": c * 0.99, "close": c,
         "volume": (volumes or [1_000_000] * len(closes))[i], "is_complete": True}
        for i, c in enumerate(closes)
    ]


class EntryTimingTestCase(unittest.TestCase):
    def setUp(self):
        self.svc = PaperTradingService(repo=None)
        self.plan = SimpleNamespace(stock_code="600001", rules_json="[]")

    def test_medium_down_short_spike_is_excluded(self):
        closes = [20.0 - 0.08 * i for i in range(100)] + [12.1 + 0.08 * i for i in range(20)]
        timing = self.svc._entry_timing(self.plan, closes[-1] * 1.005, _bars(closes))
        self.assertTrue(timing["exclude"])
        self.assertEqual(timing["exclude_reason"], "medium_down_short_spike")

    def test_steady_uptrend_gets_full_size(self):
        closes = [10 * 1.002 ** i for i in range(120)]
        timing = self.svc._entry_timing(self.plan, closes[-1], _bars(closes))
        self.assertFalse(timing["exclude"])
        self.assertEqual(timing["sizing_mode"], "full")
        self.assertEqual(timing["allocation_multiplier"], 1.0)

    def test_recent_limit_up_or_extension_opens_pilot_only(self):
        closes = [10 * 1.002 ** i for i in range(117)]
        closes += [closes[-1] * 1.10, closes[-1] * 1.12, closes[-1] * 1.13]
        timing = self.svc._entry_timing(self.plan, closes[-1], _bars(closes))
        self.assertFalse(timing["exclude"])
        self.assertEqual(timing["sizing_mode"], "pilot")
        self.assertAlmostEqual(timing["allocation_multiplier"], 0.34)
        self.assertTrue(timing["spike_evidence"]["max_gain_flag"] or timing["extended"])
