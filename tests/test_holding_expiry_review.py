# -*- coding: utf-8 -*-
"""Expiry review instead of blind time exit, post-commit Feishu queue, full-period stop floor."""

import json
import unittest
from datetime import date, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from src.core.pipeline import StockAnalysisPipeline
from src.services import paper_trading_service as pts
from src.services.paper_trading_service import PaperTradingService


def _svc():
    svc = PaperTradingService.__new__(PaperTradingService)
    svc.max_holding_sessions = 15
    return svc


def _bars(closes, end=date(2026, 11, 17)):
    start = end - timedelta(days=len(closes))
    return [{"date": start + timedelta(days=i), "close": c} for i, c in enumerate(closes)]


def _position(max_sessions=15, stop=9.0):
    return SimpleNamespace(
        id=7, source_model="m", market="cn", stock_code="601728", stock_name="中国电信",
        max_holding_sessions=max_sessions, stop_loss=stop,
    )


def _report(action="hold", days_ago=1, eval_date=date(2026, 11, 17)):
    raw = {"action": action, "position_actions": {"holding": {"action": action}}}
    return SimpleNamespace(id=900, raw_result=json.dumps(raw), operation_advice=action,
                           created_at=datetime.combine(eval_date - timedelta(days=days_ago), datetime.min.time()))


class ExpiryReviewTestCase(unittest.TestCase):
    def _review(self, *, report, closes, close, max_sessions=15, stop=9.0):
        svc = _svc()
        with patch.object(PaperTradingService, "_style_settings_for_plan", return_value={"max_holding_sessions": 15}), \
             patch.object(PaperTradingService, "_latest_report_for_identity_in_session", return_value=report):
            return svc._holding_expiry_review(
                MagicMock(), position=_position(max_sessions, stop), current={"close": close},
                prior=_bars(closes), sessions_held=14, eval_date=date(2026, 11, 17),
            )

    def test_supportive_verdict_trend_and_stop_renews_one_round(self):
        review = self._review(report=_report("hold"), closes=[9.5 + i * 0.05 for i in range(25)], close=10.8)
        self.assertTrue(review["renewed"], review)
        self.assertEqual(review["new_max_holding_sessions"], 30)

    def test_reduce_verdict_lets_time_exit_proceed(self):
        review = self._review(report=_report("reduce"), closes=[9.5 + i * 0.05 for i in range(25)], close=10.8)
        self.assertFalse(review["renewed"])
        self.assertIn("latest_verdict_supportive", review["reason"])

    def test_broken_trend_or_stale_report_does_not_renew(self):
        falling = [12 - i * 0.05 for i in range(25)]
        self.assertIn("trend_intact", self._review(report=_report("hold"), closes=falling, close=10.7)["reason"])
        rising = [9.5 + i * 0.05 for i in range(25)]
        self.assertIn("latest_verdict_supportive", self._review(report=_report("hold", days_ago=9), closes=rising, close=10.8)["reason"])

    def test_close_below_stop_does_not_renew(self):
        review = self._review(report=_report("hold"), closes=[9.5 + i * 0.05 for i in range(25)], close=10.8, stop=11.0)
        self.assertIn("above_stop", review["reason"])

    def test_cap_of_four_rounds_forces_exit(self):
        review = self._review(report=_report("hold"), closes=[9.5 + i * 0.05 for i in range(25)], close=10.8, max_sessions=60)
        self.assertFalse(review["renewed"])
        self.assertEqual(review["reason"], "renewal_cap_reached")
        capped = self._review(report=_report("hold"), closes=[9.5 + i * 0.05 for i in range(25)], close=10.8, max_sessions=50)
        self.assertEqual(capped["new_max_holding_sessions"], 60)


class PostCommitFeishuQueueTestCase(unittest.TestCase):
    def setUp(self):
        pts._DIRECT_FEISHU_QUEUE.clear()
        self.Session = sessionmaker(bind=create_engine("sqlite://"))

    def test_message_is_queued_only_after_commit(self):
        session = self.Session()
        PaperTradingService._queue_feishu_after_commit(session, key="k1", content="hello")
        self.assertEqual(pts._DIRECT_FEISHU_QUEUE, {})
        session.commit()
        self.assertEqual(pts._DIRECT_FEISHU_QUEUE, {"k1": "hello"})

    def test_rollback_discards_message(self):
        session = self.Session()
        PaperTradingService._queue_feishu_after_commit(session, key="k2", content="nope")
        session.rollback()
        session.commit()
        self.assertEqual(pts._DIRECT_FEISHU_QUEUE, {})

    def test_dispatch_drains_queue_through_sender(self):
        pts._DIRECT_FEISHU_QUEUE["k3"] = "msg"
        svc = PaperTradingService.__new__(PaperTradingService)
        svc.feishu_notify = True
        svc.repo = SimpleNamespace(list_retryable_dispatches=lambda **kwargs: [])
        sender = MagicMock()
        sender.send_to_feishu.return_value = True
        with patch.object(PaperTradingService, "dispatch_pending_risk_notifications",
                          return_value={"sent": 0, "failed": 0, "skipped": 0}):
            stats = svc.dispatch_pending_notifications(sender=sender)
        sender.send_to_feishu.assert_called_once_with("msg")
        self.assertEqual(stats["sent"], 1)
        self.assertEqual(pts._DIRECT_FEISHU_QUEUE, {})


class HoldingStopFloorTestCase(unittest.TestCase):
    def test_floor_uses_whole_holding_period_not_last_five(self):
        # 中国电信: 6.78 set on 11-03 fell out of the last-5 window; floor must stay 6.78.
        full_period = [
            {"report_id": 9, "created_at": "2026-11-17T20:21", "holding_state": "holding", "holding_stop_loss": 6.42},
            {"report_id": 2, "created_at": "2026-11-03T20:23", "holding_state": "holding", "holding_stop_loss": 6.78},
        ]
        last_five = full_period[:1]
        pipeline = StockAnalysisPipeline.__new__(StockAnalysisPipeline)
        with patch.object(StockAnalysisPipeline, "_prior_verdicts_for_stock", return_value=full_period) as query:
            floor = pipeline._holding_stop_floor(
                "601728", {"holding_state": "holding", "holding_since": "2026-10-28"}, last_five,
            )
        self.assertEqual(floor["stop_loss"], 6.78)
        self.assertEqual(query.call_args.kwargs, {"limit": None, "since": "2026-10-28"})

    def test_not_holding_has_no_floor(self):
        pipeline = StockAnalysisPipeline.__new__(StockAnalysisPipeline)
        self.assertIsNone(pipeline._holding_stop_floor("601728", {"holding_state": "empty"}, []))


if __name__ == "__main__":
    unittest.main()
