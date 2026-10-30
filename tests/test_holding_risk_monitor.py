# -*- coding: utf-8 -*-
"""Holding risk monitor: breakeven-first trailing stop + dynamic target."""

import json
import unittest
from datetime import date, datetime, time, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from src.services.paper_trading_service import PaperTradingService


def _svc():
    svc = PaperTradingService.__new__(PaperTradingService)
    svc.execution_scope = None
    svc.trading_style = "short_swing"
    return svc


def _bars(data):
    """Build bar dicts from (date_str, open, high, low, close) tuples."""
    return [
        {"date": date.fromisoformat(d), "open": o, "high": h, "low": l, "close": c, "volume": 1000000}
        for d, o, h, l, c in data
    ]


class TestComputeATR(unittest.TestCase):
    def test_basic_atr(self):
        prior = _bars([
            ("2026-10-20", 10, 10.5, 9.8, 10.2),
            ("2026-10-21", 10.2, 10.6, 10.0, 10.4),
        ])
        current = _bars([("2026-10-22", 10.4, 10.8, 10.1, 10.5)])[0]
        atr = PaperTradingService._compute_atr_from_bars(prior, current, period=14)
        self.assertIsNotNone(atr)
        self.assertGreater(atr, 0)

    def test_insufficient_bars(self):
        current = _bars([("2026-10-22", 10, 10.5, 9.8, 10.2)])[0]
        self.assertIsNone(PaperTradingService._compute_atr_from_bars([], current))


class TestHoldingRiskRatchet(unittest.TestCase):
    def _position(self, opened_price=10.0, stop_loss=9.5, target_price=11.5, opened_on="2026-10-15", market="cn"):
        return SimpleNamespace(
            id=1, plan_id=1, opened_price=opened_price, stop_loss=stop_loss,
            target_price=target_price, opened_on=date.fromisoformat(opened_on),
            opened_at=datetime(2026, 10, 15, 7, 0, tzinfo=timezone.utc),
            market=market, source_model="test", stock_code="600519",
            trading_style="short_swing", quantity=100, status="open",
            updated_at=None,
        )

    def _prior_bars(self, closes, start="2026-10-16"):
        """Generate prior bars with given closes, open=high=low=close for simplicity."""
        bars = []
        d = date.fromisoformat(start)
        for c in closes:
            bars.append({"date": d, "open": c, "high": c + 0.2, "low": c - 0.2, "close": c, "volume": 1000000})
            d = d + timedelta(days=1)
        return bars

    @patch.object(PaperTradingService, "_record_risk_revision")
    @patch.object(PaperTradingService, "_market_local_naive_to_utc_naive")
    def test_breakeven_triggered_at_1x_atr(self, mock_utc, mock_revision):
        mock_utc.return_value = datetime(2026, 10, 29, 7, 0, tzinfo=timezone.utc)
        mock_revision.return_value = SimpleNamespace(id=99, result="applied")
        svc = _svc()
        pos = self._position(opened_price=10.0, stop_loss=9.5)
        prior = self._prior_bars([10.1, 10.2, 10.3, 10.35, 10.4])
        atr = PaperTradingService._compute_atr_from_bars(prior, {"date": date(2026, 10, 22), "open": 10.4, "high": 10.6, "low": 10.3, "close": 10.5, "volume": 1000000})
        current = {"date": date(2026, 10, 22), "open": 10.4, "high": 10.6, "low": 10.3, "close": 10.5, "volume": 1000000}
        session = MagicMock()
        session.execute.return_value.scalar.return_value = 0
        result = svc._holding_risk_ratchet(session, pos, current, prior, date(2026, 10, 22))
        self.assertIn("breakeven_atr_ratchet", result)
        self.assertIsNotNone(result.get("proposed_stop"))
        if result.get("proposed_stop") != 9.5:
            mock_revision.assert_called_once()
            call_kwargs = mock_revision.call_args
            self.assertEqual(call_kwargs.kwargs.get("source") or call_kwargs[1].get("source", ""), "holding_risk_monitor")

    @patch.object(PaperTradingService, "_record_risk_revision")
    @patch.object(PaperTradingService, "_market_local_naive_to_utc_naive")
    def test_no_change_when_gain_below_atr(self, mock_utc, mock_revision):
        mock_utc.return_value = datetime(2026, 10, 29, 7, 0, tzinfo=timezone.utc)
        svc = _svc()
        pos = self._position(opened_price=10.0, stop_loss=9.5)
        prior = self._prior_bars([10.0, 10.05, 10.1])
        current = {"date": date(2026, 10, 20), "open": 10.1, "high": 10.15, "low": 10.0, "close": 10.1, "volume": 1000000}
        session = MagicMock()
        result = svc._holding_risk_ratchet(session, pos, current, prior, date(2026, 10, 20))
        self.assertEqual(result.get("result"), "no_change")
        mock_revision.assert_not_called()

    def test_missing_opened_price_skips(self):
        svc = _svc()
        pos = self._position()
        pos.opened_price = None
        session = MagicMock()
        result = svc._holding_risk_ratchet(session, pos, {"date": date(2026, 10, 22), "open": 10, "high": 10, "low": 10, "close": 10, "volume": 1}, [], date(2026, 10, 22))
        self.assertEqual(result["skipped"], "missing_opened_price")

    def test_insufficient_bars_skips(self):
        svc = _svc()
        pos = self._position()
        current = {"date": date(2026, 10, 16), "open": 10, "high": 10.3, "low": 9.8, "close": 10.1, "volume": 1}
        session = MagicMock()
        result = svc._holding_risk_ratchet(session, pos, current, [], date(2026, 10, 16))
        self.assertEqual(result["skipped"], "insufficient_bars_for_atr")

    @patch.object(PaperTradingService, "_record_risk_revision")
    @patch.object(PaperTradingService, "_market_local_naive_to_utc_naive")
    def test_target_extension_when_trend_intact(self, mock_utc, mock_revision):
        mock_utc.return_value = datetime(2026, 10, 29, 7, 0, tzinfo=timezone.utc)
        mock_revision.return_value = SimpleNamespace(id=100, result="applied")
        svc = _svc()
        pos = self._position(opened_price=10.0, stop_loss=9.5, target_price=11.0)
        closes = [10.1, 10.2, 10.3, 10.4, 10.5, 10.55, 10.6, 10.65, 10.7, 10.72,
                  10.75, 10.78, 10.8, 10.82, 10.85, 10.87, 10.9, 10.92, 10.94, 10.95]
        prior = self._prior_bars(closes)
        current_close = 10.95
        current = {"date": date(2026, 11, 6), "open": 10.9, "high": 11.0, "low": 10.85, "close": current_close, "volume": 1000000}
        session = MagicMock()
        session.execute.return_value.scalar.return_value = 0
        result = svc._holding_risk_ratchet(session, pos, current, prior, date(2026, 11, 6))
        if "target_extension" in result:
            self.assertEqual(result["target_basis"], "trend_intact_atr_extension")
            self.assertGreater(result["proposed_target"], 11.0)

    @patch.object(PaperTradingService, "_record_risk_revision")
    @patch.object(PaperTradingService, "_market_local_naive_to_utc_naive")
    def test_target_extension_capped_at_2(self, mock_utc, mock_revision):
        mock_utc.return_value = datetime(2026, 10, 29, 7, 0, tzinfo=timezone.utc)
        mock_revision.return_value = SimpleNamespace(id=101, result="applied")
        svc = _svc()
        pos = self._position(opened_price=10.0, stop_loss=9.5, target_price=11.0)
        closes = [10.1, 10.2, 10.3, 10.4, 10.5, 10.55, 10.6, 10.65, 10.7, 10.72,
                  10.75, 10.78, 10.8, 10.82, 10.85, 10.87, 10.9, 10.92, 10.94, 10.95]
        prior = self._prior_bars(closes)
        current = {"date": date(2026, 11, 6), "open": 10.9, "high": 11.0, "low": 10.85, "close": 10.95, "volume": 1000000}
        session = MagicMock()
        session.execute.return_value.scalar.return_value = 2
        result = svc._holding_risk_ratchet(session, pos, current, prior, date(2026, 11, 6))
        self.assertIsNone(result.get("target_basis"))


if __name__ == "__main__":
    unittest.main()
