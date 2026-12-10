# -*- coding: utf-8 -*-
"""Held stocks: analyzed first, real holdings reach the prompt, action reminders."""

import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import main
from data_provider.base import normalize_stock_code
from src.core.pipeline import StockAnalysisPipeline


class TestHeldCodesFirst(unittest.TestCase):
    def test_held_first_reuses_watchlist_format_and_dedups(self):
        ordered = main._order_held_codes_first(
            ["600519", "601728.SH", "002714.SZ"],
            ["600519", "601728.SH", "002714.SZ"],
            {"601728", "513980"},
            normalize_stock_code,
        )
        self.assertEqual(ordered, ["513980", "601728.SH", "600519", "002714.SZ"])

    def test_held_stock_skipped_by_tiering_is_still_analyzed(self):
        ordered = main._order_held_codes_first(
            ["600519"], ["600519", "601728"], {"601728"}, normalize_stock_code,
        )
        self.assertEqual(ordered, ["601728", "600519"])

    def test_injection_runs_when_tiering_disabled(self):
        config = SimpleNamespace(watchlist_tiering_enabled=False)
        args = SimpleNamespace(force_run=False)
        with patch("src.storage.get_db", return_value=MagicMock()), \
             patch("src.repositories.portfolio_repo.PortfolioRepository", return_value=MagicMock()), \
             patch("src.services.watchlist_tiering_service._build_held_code_set", return_value={"601728"}):
            self.assertEqual(main._apply_watchlist_tiering(config, args, ["600519"]), ["601728", "600519"])


def _pipeline(real_positions):
    pipeline = StockAnalysisPipeline.__new__(StockAnalysisPipeline)
    pipeline.db = MagicMock()
    pipeline.execution_intent = None
    pipeline._is_research_only_analysis = lambda: False
    repo = MagicMock()
    repo.list_cached_open_positions.return_value = real_positions
    return pipeline, repo


class TestRealHoldingOverlay(unittest.TestCase):
    def test_real_holding_overrides_prompt_but_not_paper_context(self):
        pipeline, repo = _pipeline([
            {"account_id": 1, "symbol": "601728", "quantity": 1600.0, "total_cost": 10996.8,
             "unrealized_pnl_base": 187.2, "currency": "CNY"},
        ])
        paper = {"source": "paper_trading", "quantity": 0.0, "holding_state": "empty", "cash": 100000.0}
        with patch("src.repositories.portfolio_repo.PortfolioRepository", return_value=repo):
            merged = pipeline._with_real_portfolio_holding("601728", paper)
        self.assertEqual(merged["holding_state"], "holding")
        self.assertEqual(merged["quantity"], 1600.0)
        self.assertAlmostEqual(merged["avg_cost"], 6.873, places=3)
        self.assertNotIn("cash", merged)
        self.assertEqual(paper["holding_state"], "empty")
        self.assertEqual(paper["quantity"], 0.0)

    def test_no_real_holding_keeps_paper_context(self):
        pipeline, repo = _pipeline([])
        paper = {"source": "paper_trading", "quantity": 0.0}
        with patch("src.repositories.portfolio_repo.PortfolioRepository", return_value=repo):
            self.assertIs(pipeline._with_real_portfolio_holding("601728", paper), paper)

    def test_explicit_portfolio_context_is_not_overridden(self):
        pipeline, repo = _pipeline([{"account_id": 1, "symbol": "601728", "quantity": 1.0, "total_cost": 1.0}])
        explicit = {"source": "portfolio", "quantity": 500}
        with patch("src.repositories.portfolio_repo.PortfolioRepository", return_value=repo):
            self.assertIs(pipeline._with_real_portfolio_holding("601728", explicit), explicit)

    def test_freeze_marks_holding_and_keeps_notify_context(self):
        result = SimpleNamespace(holding_state="unknown")
        StockAnalysisPipeline._freeze_holding_state(result, {
            "source": "portfolio", "quantity": 1600.0, "avg_cost": 6.873,
            "real_portfolio_holding": {"quantity": 1600.0}, "paper_quantity": 0.0,
        })
        self.assertEqual(result.holding_state, "holding")
        self.assertEqual(result.holding_notify_context["real_quantity"], 1600.0)


def _result(action, holding_state="holding"):
    return SimpleNamespace(
        code="601728", name="中国电信", action=action, action_label=action,
        holding_state=holding_state, current_price=6.99, model_used="m",
        holding_notify_context={"quantity": 1600.0, "avg_cost": 6.873, "real_quantity": 1600.0, "paper_quantity": 0.0},
        position_actions={"holding": {"action": action, "advice": "回踩不破可加仓", "stop_loss": 6.6, "target_price": 7.5}},
        dashboard={},
    )


class TestHoldingActionNotification(unittest.TestCase):
    def _pipeline(self):
        pipeline = StockAnalysisPipeline.__new__(StockAnalysisPipeline)
        pipeline.config = SimpleNamespace(holding_action_notify_enabled=True)
        pipeline.notifier = MagicMock()
        pipeline.notifier.is_available.return_value = True
        pipeline.notifier.send.return_value = True
        return pipeline

    def test_operation_advice_is_pushed_on_alert_route(self):
        for action in ("add", "reduce", "sell", "avoid", "alert"):
            pipeline = self._pipeline()
            self.assertTrue(pipeline._send_holding_action_notification(_result(action)))
            kwargs = pipeline.notifier.send.call_args.kwargs
            self.assertEqual(kwargs["route_type"], "alert")
            self.assertIn("持仓操作提醒", pipeline.notifier.send.call_args.args[0])

    def test_hold_and_watch_are_not_pushed(self):
        for action in ("hold", "watch"):
            pipeline = self._pipeline()
            self.assertFalse(pipeline._send_holding_action_notification(_result(action)))
            pipeline.notifier.send.assert_not_called()

    def test_non_holding_stock_is_not_pushed(self):
        pipeline = self._pipeline()
        self.assertFalse(pipeline._send_holding_action_notification(_result("buy", holding_state="empty")))
        pipeline.notifier.send.assert_not_called()

    def test_switch_off_disables_push(self):
        pipeline = self._pipeline()
        pipeline.config.holding_action_notify_enabled = False
        self.assertFalse(pipeline._send_holding_action_notification(_result("sell")))
        pipeline.notifier.send.assert_not_called()


if __name__ == "__main__":
    unittest.main()


class TestHoldingStopRatchet(unittest.TestCase):
    # 中国电信 2026-11: stop drifted 6.78 -> 6.42 -> 6.25 across reports.
    PRIOR = [
        {"report_id": 3, "created_at": "2026-11-11T20:21", "holding_state": "holding", "holding_stop_loss": 6.42},
        {"report_id": 2, "created_at": "2026-11-03T20:23", "holding_state": "holding", "holding_stop_loss": 6.78},
        {"report_id": 1, "created_at": "2026-10-30T20:26", "holding_state": "empty", "holding_stop_loss": 7.5},
    ]

    def _result(self, stop, price):
        return SimpleNamespace(
            holding_state="holding", current_price=price, dashboard={},
            position_actions={"holding": {"action": "hold", "stop_loss": stop}},
        )

    def test_lower_stop_is_rejected_and_flagged(self):
        result = self._result(6.25, 6.61)
        StockAnalysisPipeline._apply_holding_stop_ratchet(
            StockAnalysisPipeline.__new__(StockAnalysisPipeline), result,
            {"holding_since": "2026-10-28"}, self.PRIOR,
        )
        self.assertEqual(result.position_actions["holding"]["stop_loss"], 6.78)
        kinds = {f["kind"] for f in result.holding_risk_flags}
        self.assertEqual(kinds, {"stop_lowering_rejected", "stop_breached"})
        self.assertEqual(result.dashboard["holding_stop_ratchet"]["effective_source_report_id"], 2)

    def test_pre_holding_reports_do_not_set_the_floor(self):
        result = self._result(6.9, 7.2)
        StockAnalysisPipeline._apply_holding_stop_ratchet(
            StockAnalysisPipeline.__new__(StockAnalysisPipeline), result,
            {"holding_since": "2026-11-04"}, self.PRIOR,
        )
        self.assertEqual(result.position_actions["holding"]["stop_loss"], 6.9)
        self.assertEqual(result.holding_risk_flags, [])

    def test_breach_flag_triggers_reminder_even_on_hold(self):
        pipeline = StockAnalysisPipeline.__new__(StockAnalysisPipeline)
        pipeline.config = SimpleNamespace(holding_action_notify_enabled=True)
        pipeline.notifier = MagicMock()
        pipeline.notifier.is_available.return_value = True
        pipeline.notifier.send.return_value = True
        result = _result("hold")
        result.holding_risk_flags = [{"kind": "stop_breached", "current_price": 6.61, "stop_loss": 6.78}]
        self.assertTrue(pipeline._send_holding_action_notification(result))
        content = pipeline.notifier.send.call_args.args[0]
        self.assertIn("持仓风险提醒", content)
        self.assertIn("已跌破有效止损", content)


class TestPriorVerdictPrompt(unittest.TestCase):
    def test_section_renders_history_and_stop_floor(self):
        from src.analyzer import GeminiAnalyzer
        section = GeminiAnalyzer._format_prior_verdicts_section(
            [
                {"created_at": "2026-11-12T20:20", "action_label": "持有", "score": 48, "trend": "震荡",
                 "holding_state": "holding", "holding_action": "hold", "holding_stop_loss": 6.25,
                 "holding_target_price": 7.27, "one_sentence": "持有观察"},
                {"created_at": "2026-11-03T20:23", "action_label": "持有", "score": 58,
                 "holding_state": "holding", "holding_stop_loss": 6.78},
            ],
            {"holding_state": "holding"},
        )
        self.assertIn("近期研判记录", section)
        self.assertIn("延续 / 增强 / 减弱 / 失效 / 反转", section)
        self.assertIn("最高止损为 6.78", section)

    def test_empty_history_adds_nothing(self):
        from src.analyzer import GeminiAnalyzer
        self.assertEqual(GeminiAnalyzer._format_prior_verdicts_section([], None), "")


class TestCapitalFlowTransientRetry(unittest.TestCase):
    def test_connection_reset_is_retried_then_succeeds(self):
        import pandas as pd
        from data_provider import fundamental_adapter as fa

        calls = {"n": 0}

        def flaky(**kwargs):
            calls["n"] += 1
            if calls["n"] < 3:
                raise ConnectionError("Remote end closed connection without response")
            return pd.DataFrame({"日期": ["2026-11-17"], "主力净流入-净额": [1.0]})

        fake_ak = SimpleNamespace(stock_individual_fund_flow=flaky)
        adapter = fa.AkshareFundamentalAdapter.__new__(fa.AkshareFundamentalAdapter)
        with patch.dict("sys.modules", {"akshare": fake_ak}), patch.object(fa.time, "sleep"):
            df, source, errors = adapter._call_df_candidates([("stock_individual_fund_flow", {})])
        self.assertIsNotNone(df)
        self.assertEqual(source, "stock_individual_fund_flow")
        self.assertEqual(calls["n"], 3)
        self.assertEqual(errors, [])

    def test_non_transient_error_is_not_retried(self):
        from data_provider import fundamental_adapter as fa

        calls = {"n": 0}

        def broken(**kwargs):
            calls["n"] += 1
            raise KeyError("schema changed")

        adapter = fa.AkshareFundamentalAdapter.__new__(fa.AkshareFundamentalAdapter)
        with patch.dict("sys.modules", {"akshare": SimpleNamespace(stock_individual_fund_flow=broken)}):
            df, _source, errors = adapter._call_df_candidates([("stock_individual_fund_flow", {})])
        self.assertIsNone(df)
        self.assertEqual(calls["n"], 1)
        self.assertEqual(errors, ["stock_individual_fund_flow:KeyError"])


class TestEntryTimingPrompt(unittest.TestCase):
    def test_spike_facts_and_constraint_rendered(self):
        import pandas as pd
        closes = [20.0 - 0.08 * i for i in range(100)] + [12.1 + 0.08 * i for i in range(20)]
        frame = pd.DataFrame({
            "date": pd.bdate_range(end="2026-06-30", periods=len(closes)),
            "close": closes, "high": [c * 1.01 for c in closes], "low": [c * 0.99 for c in closes],
            "volume": [1_000_000] * len(closes),
        })
        facts = StockAnalysisPipeline._entry_timing_facts("600001", frame)
        self.assertTrue(facts["medium_down_short_spike"])
        from src.analyzer import GeminiAnalyzer
        section = GeminiAnalyzer._format_entry_timing_section(facts)
        self.assertIn("入场时机", section)
        self.assertIn("中期下跌中的短期急拉", section)

    def test_missing_bars_yield_no_section(self):
        from src.analyzer import GeminiAnalyzer
        self.assertIsNone(StockAnalysisPipeline._entry_timing_facts("600001", None))
        self.assertEqual(GeminiAnalyzer._format_entry_timing_section(None), "")
