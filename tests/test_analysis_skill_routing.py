# -*- coding: utf-8 -*-
"""Per-stock skill routing, analyzer per-call override, and frozen entry strategy."""

import json
import threading
import unittest
from types import SimpleNamespace

from src.services.analysis_skill_routing import (
    DEFAULT_SKILL_ID,
    route_analysis_skill,
    routing_enabled,
)
from src.stock_analyzer import TrendStatus


def _trend(status):
    return SimpleNamespace(trend_status=status, trend_strength=60.0, signal_score=55, volume_status=None)


class RouteAnalysisSkillTestCase(unittest.TestCase):
    def _route(self, status, code="600519", volume=None, **kwargs):
        trend = _trend(status)
        if volume is not None:
            trend.volume_status = volume
        return route_analysis_skill(trend_result=trend, code=code, **kwargs)

    def test_full_bull_keeps_default(self):
        for status in (TrendStatus.STRONG_BULL, TrendStatus.BULL):
            routed = self._route(status)
            self.assertEqual(routed["skill_id"], "bull_trend")
            self.assertEqual(routed["regime"], "trending_up")

    def test_weak_bull_skips_full_alignment_skills_to_golden_cross(self):
        routed = self._route(TrendStatus.WEAK_BULL)
        self.assertEqual(routed["skill_id"], "ma_golden_cross")
        skipped = routed["evidence"]["skipped_candidates"]
        self.assertEqual(skipped["bull_trend"], "requires_full_bull_alignment")

    def test_sideways_uses_box(self):
        for status in (TrendStatus.CONSOLIDATION, TrendStatus.WEAK_BEAR):
            routed = self._route(status)
            self.assertEqual(routed["skill_id"], "box_oscillation", status)
            self.assertEqual(routed["regime"], "sideways")
            self.assertNotIn("shrink_pullback", routed["evidence"]["regime_candidates"])

    def test_shrink_pullback_is_tagged_trending_up_only(self):
        """Its entry premise is MA5 > MA10 > MA20, so the regime tag must match."""
        from src.agent.skills.defaults import get_regime_skill_ids

        self.assertIn("shrink_pullback", get_regime_skill_ids("trending_up"))
        self.assertNotIn("shrink_pullback", get_regime_skill_ids("trending_down"))
        self.assertNotIn("shrink_pullback", get_regime_skill_ids("sideways"))

    def test_bear_stock_uses_bottom_volume(self):
        for status in (TrendStatus.BEAR, TrendStatus.STRONG_BEAR):
            routed = self._route(status, code="002714.SZ")
            self.assertEqual(routed["skill_id"], "bottom_volume", status)
            self.assertEqual(routed["regime"], "trending_down")

    def test_bear_etf_falls_back_to_default(self):
        for code in ("513980.SH", "SZ159915", "518880.SH"):
            routed = self._route(TrendStatus.BEAR, code=code)
            self.assertEqual(routed["skill_id"], DEFAULT_SKILL_ID, code)
            self.assertEqual(routed["evidence"]["skipped_candidates"]["bottom_volume"], "not_for_etf")
            self.assertTrue(routed["reason"].startswith("no_candidate_applicable"))

    def test_sideways_etf_still_uses_box(self):
        self.assertEqual(self._route(TrendStatus.CONSOLIDATION, code="512480.SH")["skill_id"], "box_oscillation")

    def test_missing_trend_falls_back_to_default(self):
        routed = route_analysis_skill(trend_result=None)
        self.assertEqual(routed["skill_id"], DEFAULT_SKILL_ID)
        self.assertEqual(routed["source"], "default")

    def test_opportunity_candidate_routes_by_trend_not_hot_theme(self):
        # hot_theme buys backtested worst; the theme stays as background context only.
        routed = self._route(TrendStatus.BEAR, selection_context={"source": "market_opportunity"})
        self.assertEqual(routed["skill_id"], "bottom_volume")
        self.assertEqual(routed["source"], "market_opportunity_trend")
        self.assertNotEqual(routed["skill_id"], "hot_theme")

    def test_opportunity_pullback_setup_uses_shrink_pullback(self):
        routed = self._route(
            TrendStatus.BULL,
            selection_context={"source": "market_opportunity", "score_components": {"setup_type": "pullback"}},
        )
        self.assertEqual(routed["skill_id"], "shrink_pullback")
        self.assertEqual(routed["source"], "market_opportunity_setup")

    def test_opportunity_pullback_without_bull_alignment_falls_back_to_trend_rules(self):
        routed = self._route(
            TrendStatus.CONSOLIDATION,
            selection_context={"source": "market_opportunity", "score_components": {"setup_type": "pullback"}},
        )
        self.assertNotEqual(routed["skill_id"], "shrink_pullback")
        self.assertEqual(routed["source"], "market_opportunity_trend")

    def test_holding_keeps_frozen_entry_skill_over_trend_and_selection(self):
        routed = self._route(
            TrendStatus.STRONG_BEAR,
            selection_context={"source": "market_opportunity"},
            portfolio_context={"holding_state": "holding", "entry_skill_id": "volume_breakout", "entry_skill_conflict": True},
        )
        self.assertEqual(routed["skill_id"], "volume_breakout")
        self.assertEqual(routed["source"], "frozen_position_entry")
        self.assertTrue(routed["entry_skill_conflict"])

    def test_legacy_holding_without_frozen_skill_uses_default(self):
        routed = self._route(TrendStatus.BEAR, portfolio_context={"holding_state": "holding"})
        self.assertEqual(routed["skill_id"], DEFAULT_SKILL_ID)
        self.assertEqual(routed["source"], "legacy_position_default")

    def test_non_routable_or_unavailable_skill_falls_back(self):
        routed = route_analysis_skill(trend_result=None, portfolio_context={"holding_state": "holding", "entry_skill_id": "dragon_head"})
        self.assertEqual(routed["skill_id"], DEFAULT_SKILL_ID)
        routed = self._route(TrendStatus.BEAR, code="002714.SZ", available_skill_ids={"bull_trend", "shrink_pullback"})
        self.assertEqual(routed["skill_id"], DEFAULT_SKILL_ID)

    def test_routing_disabled_for_explicit_or_manual_selection(self):
        cfg = SimpleNamespace(agent_skills=[], agent_skill_routing="auto")
        self.assertTrue(routing_enabled(cfg))
        self.assertFalse(routing_enabled(cfg, requested_skills=["hot_theme"]))
        self.assertFalse(routing_enabled(SimpleNamespace(agent_skills=["chan_theory"], agent_skill_routing="auto")))
        self.assertFalse(routing_enabled(SimpleNamespace(agent_skills=[], agent_skill_routing="manual")))

    def test_etf_code_detection(self):
        from src.services.analysis_skill_routing import is_cn_etf_code

        for code in ("513980.SH", "SZ159915", "159915", "518880"):
            self.assertTrue(is_cn_etf_code(code), code)
        for code in ("600519", "002714.SZ", "300164.SZ", "AAPL", None):
            self.assertFalse(is_cn_etf_code(code), code)


class AnalyzerSkillOverrideTestCase(unittest.TestCase):
    def _analyzer(self):
        from src.analyzer import GeminiAnalyzer

        analyzer = GeminiAnalyzer.__new__(GeminiAnalyzer)
        analyzer._config_override = None
        analyzer._requested_skills = None
        analyzer._skill_instructions_override = None
        analyzer._default_skill_policy_override = None
        analyzer._use_legacy_default_prompt_override = None
        analyzer._resolved_prompt_state = {
            "skill_instructions": "BATCH_DEFAULT",
            "default_skill_policy": "BASELINE",
            "use_legacy_default_prompt": True,
        }
        return analyzer

    def test_override_is_scoped_and_does_not_touch_batch_cache(self):
        analyzer = self._analyzer()
        self.assertEqual(analyzer._get_skill_prompt_sections()[0], "BATCH_DEFAULT")
        with analyzer.skill_prompt_override(["shrink_pullback"]):
            instructions, policy, legacy = analyzer._get_skill_prompt_sections()
            self.assertIn("缩量回踩", instructions)
            self.assertNotEqual(instructions, "BATCH_DEFAULT")
            self.assertEqual(policy, "")
            self.assertFalse(legacy)
        self.assertEqual(analyzer._get_skill_prompt_sections(), ("BATCH_DEFAULT", "BASELINE", True))
        self.assertEqual(analyzer._resolved_prompt_state["skill_instructions"], "BATCH_DEFAULT")

    def test_empty_override_is_noop(self):
        analyzer = self._analyzer()
        with analyzer.skill_prompt_override(None):
            self.assertEqual(analyzer._get_skill_prompt_sections()[0], "BATCH_DEFAULT")

    def test_override_does_not_leak_across_threads(self):
        analyzer = self._analyzer()
        seen = {}
        entered = threading.Event()
        release = threading.Event()

        def routed():
            with analyzer.skill_prompt_override(["hot_theme"]):
                seen["routed"] = analyzer._get_skill_prompt_sections()[0]
                entered.set()
                release.wait(5)

        worker = threading.Thread(target=routed)
        worker.start()
        entered.wait(5)
        seen["other"] = analyzer._get_skill_prompt_sections()[0]
        release.set()
        worker.join(5)
        self.assertEqual(seen["other"], "BATCH_DEFAULT")
        self.assertNotEqual(seen["routed"], "BATCH_DEFAULT")


class PipelineRoutingHelpersTestCase(unittest.TestCase):
    def test_default_skill_does_not_override_prompt(self):
        from src.core.pipeline import StockAnalysisPipeline as P

        self.assertIsNone(P._routed_skill_override_ids(None))
        self.assertIsNone(P._routed_skill_override_ids({"skill_id": "bull_trend"}))
        self.assertEqual(P._routed_skill_override_ids({"skill_id": "shrink_pullback"}), ["shrink_pullback"])

    def test_frozen_entry_style_only_for_holdings_with_settings(self):
        from src.core.pipeline import StockAnalysisPipeline as P

        frozen = {"trading_style": "short_swing", "settings": {"analysis_window_sessions": 30}}
        self.assertEqual(
            P._frozen_entry_style_context({"holding_state": "holding", "entry_trading_style_context": frozen})["trading_style"],
            "short_swing",
        )
        self.assertIsNone(P._frozen_entry_style_context({"holding_state": "empty", "entry_trading_style_context": frozen}))
        self.assertIsNone(P._frozen_entry_style_context({"holding_state": "holding"}))
        self.assertIsNone(P._frozen_entry_style_context({"holding_state": "holding", "entry_trading_style_context": {"trading_style": "trend"}}))


class EntryStrategyContextTestCase(unittest.TestCase):
    def _lot(self, skill, style="position", settings=True):
        evidence = {"entry_skill_id": skill}
        if settings:
            evidence["style_context"] = {"trading_style": style, "settings": {"analysis_window_sessions": 60}, "source": "paper_trading_style_config"}
        return SimpleNamespace(trading_style=style, trading_style_settings_json=json.dumps(evidence))

    def test_earliest_lot_wins_and_conflict_flagged(self):
        from src.services.paper_trading_service import PaperTradingService

        # newest first, matching analysis_context_for_stock ordering
        lots = [self._lot("volume_breakout", style="short_swing"), self._lot("shrink_pullback", style="position")]
        context = PaperTradingService._entry_strategy_context(lots)
        self.assertEqual(context["entry_skill_id"], "shrink_pullback")
        self.assertTrue(context["entry_skill_conflict"])
        self.assertEqual(context["entry_trading_style"], "position")
        self.assertEqual(context["entry_trading_style_context"]["source"], "frozen_position_entry")

    def test_legacy_lot_without_frozen_skill(self):
        from src.services.paper_trading_service import PaperTradingService

        lot = SimpleNamespace(trading_style="position", trading_style_settings_json=None)
        context = PaperTradingService._entry_strategy_context([lot])
        self.assertIsNone(context["entry_skill_id"])
        self.assertFalse(context["entry_skill_conflict"])
        self.assertNotIn("entry_trading_style_context", context)


if __name__ == "__main__":
    unittest.main()
