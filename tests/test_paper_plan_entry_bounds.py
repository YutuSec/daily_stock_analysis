# -*- coding: utf-8 -*-
"""Plan serializer exposes the entry band derived from price rules."""

import unittest

from src.services.paper_trading_service import PaperTradingService as S


class PlanEntryBoundsTestCase(unittest.TestCase):
    def test_close_between(self):
        rules = [{"type": "close_between", "low": 6.8, "high": 6.9}, {"type": "volume_ratio_gte_prior_avg", "ratio": 1.2}]
        self.assertEqual(S._plan_entry_bounds(rules), (6.8, 6.9))

    def test_one_sided_rules_keep_missing_side_empty(self):
        self.assertEqual(S._plan_entry_bounds([{"type": "close_gte", "value": 7.0}]), (7.0, None))
        self.assertEqual(S._plan_entry_bounds([{"type": "close_lte", "value": 5.5}]), (None, 5.5))

    def test_mixed_rules_take_outer_bounds(self):
        rules = [{"type": "close_between", "low": 10.0, "high": 10.5}, {"type": "close_gte", "value": 9.8}]
        self.assertEqual(S._plan_entry_bounds(rules), (9.8, 10.5))

    def test_no_price_rules_or_bad_values(self):
        self.assertEqual(S._plan_entry_bounds([]), (None, None))
        self.assertEqual(S._plan_entry_bounds(None), (None, None))
        self.assertEqual(S._plan_entry_bounds(["x", {"type": "close_between", "low": "bad", "high": None}]), (None, None))


if __name__ == "__main__":
    unittest.main()
