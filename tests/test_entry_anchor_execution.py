# -*- coding: utf-8 -*-
"""Anchored plans: multi-day validity, daily band recompute, pullback close confirmation."""

import json
from datetime import date, datetime, time, timedelta
from types import SimpleNamespace

import pytest

from src.services.paper_strategy_policy import derive_entry_anchor, structure_levels
from src.services.paper_trading_service import PaperTradingService


def _bars(closes, start=date(2026, 9, 1)):
    return [
        {"date": start + timedelta(days=i), "open": c, "close": c, "high": c * 1.01, "low": c * 0.99,
         "volume": 1_000_000, "is_complete": True}
        for i, c in enumerate(closes)
    ]


CLOSES = [80.0 + 0.5 * i for i in range(80)]


def _anchor(bars, *, mode_band=None, sessions=3):
    ma10 = structure_levels(bars)["ma10"]
    low, high = mode_band or (ma10 * 0.996, ma10 * 1.004)
    anchor = derive_entry_anchor(bars, entry_low=low, entry_high=high, reference_price=bars[-1]["close"])
    anchor["validity_sessions"] = sessions
    return anchor


def _plan(anchor=None, *, valid_for=date(2026, 12, 17), market="cn"):
    descriptive = []
    if anchor is not None:
        descriptive.append({"source": "paper_trading.entry_anchor", "anchor": anchor})
    return SimpleNamespace(
        id=1, market=market, stock_code="603345", valid_for_date=valid_for, report_date=valid_for - timedelta(days=1),
        descriptive_conditions_json=json.dumps(descriptive), status="active", executable=True,
    )


@pytest.fixture()
def svc():
    service = PaperTradingService.__new__(PaperTradingService)
    service._next_trading_session = lambda market, d: d + timedelta(days=1 if d.weekday() < 4 else 7 - d.weekday())
    return service


def test_unanchored_plan_keeps_single_day_validity(svc):
    plan = _plan(None)
    assert svc._plan_valid_through(plan) == plan.valid_for_date
    assert svc._plan_session_in_validity(plan, date(2026, 12, 18)) == "plan_expired_for_session"


def test_anchored_pullback_plan_lives_three_sessions_skipping_weekend(svc):
    plan = _plan(_anchor(_bars(CLOSES)), valid_for=date(2026, 12, 17))  # Thursday
    assert svc._plan_valid_through(plan) == date(2026, 12, 21)  # Thu, Fri, Mon
    assert svc._plan_session_in_validity(plan, date(2026, 12, 16)) == "plan_not_yet_valid_for_session"
    assert svc._plan_session_in_validity(plan, date(2026, 12, 18)) is None
    assert svc._plan_session_in_validity(plan, date(2026, 12, 21)) is None
    assert svc._plan_session_in_validity(plan, date(2026, 12, 22)) == "plan_expired_for_session"


def test_band_follows_anchor_and_pullback_zone_requires_support(svc):
    bars = _bars(CLOSES)
    anchor = _anchor(bars)
    plan = _plan(anchor)
    later = _bars(CLOSES + [CLOSES[-1] + 0.5 * k for k in range(1, 4)])
    ctx = svc._anchored_entry_context(plan, later)
    assert ctx["entry_mode"] == "pullback" and ctx["anchor"] == "ma10"
    assert ctx["support"] == pytest.approx(structure_levels(later)["ma10"], rel=1e-4)
    assert ctx["ratio"] > 1.0
    rules = [{"type": "close_between", "low": anchor["report_band"][0], "high": anchor["report_band"][1]},
             {"type": "volume_ratio_gte_prior_avg", "ratio": 1.2, "period": 5}]
    adjusted = svc._anchor_adjust_rules(rules, ctx)
    zone = adjusted[0]
    assert zone["low"] == pytest.approx(ctx["support"], rel=1e-6)
    assert zone["high"] == pytest.approx(max(ctx["band"]["high"], ctx["support"]) * 1.01, rel=1e-6)
    assert zone["anchor_adjusted"] and zone["report_low"] == rules[0]["low"]
    assert adjusted[1] == rules[1]


def test_pullback_touch_and_confirmation_window(svc):
    ctx = {"entry_mode": "pullback", "band": {"high": 100.0}}
    assert svc._pullback_touch_reason(ctx, 99.5) is None
    assert svc._pullback_touch_reason(ctx, 101.0) == "pullback_not_touched"
    assert svc._pullback_touch_reason({"entry_mode": "at_market"}, 101.0) is None
    plan = _plan(None)
    phase = lambda hh, mm: SimpleNamespace(market_local_time=datetime.combine(date(2026, 12, 17), time(hh, mm)))
    assert not svc._pullback_confirmation_window_open(plan, phase(14, 30))
    assert svc._pullback_confirmation_window_open(plan, phase(14, 46))
    assert svc._pullback_confirmation_window_open(plan, phase(15, 0))


def test_eod_support_break_expires_and_untouched_waits(svc):
    bars = _bars(CLOSES)
    plan = _plan(_anchor(bars))
    plan.rules_json = json.dumps([{"type": "close_between", "low": 1, "high": 2}])
    plan.report_date = date(2026, 10, 1)
    support = structure_levels(bars)["ma10"]
    eval_date = bars[-1]["date"] + timedelta(days=1)

    def run(close, low):
        current = {"date": eval_date, "open": close, "high": max(close, low) * 1.001, "low": low,
                   "close": close, "volume": 1_000_000, "is_complete": True}
        svc._split_complete_bars = lambda b, d: (current, bars, None)
        return svc._evaluate_entry(plan, eval_date, bars + [current])

    result, reasons, evidence, _ = run(support * 0.97, support * 0.96)
    assert result == "expired" and reasons == ["anchor_support_broken"]
    result, reasons, _, _ = run(support * 1.05, support * 1.04)
    assert result == "not_triggered" and reasons == ["pullback_not_touched"]


def test_newer_watch_report_supersedes_older_anchored_plan(svc, tmp_path):
    from src.storage import DatabaseManager, PaperExecutionPlan

    DatabaseManager.reset_instance()
    db = DatabaseManager(db_url=f"sqlite:///{tmp_path}/plans.db")
    try:
        anchor = _anchor(_bars(CLOSES))
        descriptive = json.dumps([{"source": "paper_trading.entry_anchor", "anchor": anchor}])

        def make(pid, created, action, status, executable):
            return PaperExecutionPlan(
                id=pid, plan_key=f"k{pid}", plan_version=__import__("src.services.paper_trading_service", fromlist=["PLAN_VERSION"]).PLAN_VERSION,
                source_report_id=pid, source_model="m", market="cn", stock_code="603345", stock_name="x",
                report_date=created.date(), report_created_at=created, valid_for_date=date(2026, 12, 17),
                action=action, executable=executable, status=status, rules_json="[]",
                descriptive_conditions_json=descriptive, stop_loss=1.0, target_price=2.0,
                trading_style="short_swing", trading_style_policy_version="v", trading_style_settings_json="{}",
                max_holding_sessions=10,
            )

        from sqlalchemy import text

        with db.session_scope() as session:
            session.execute(text("PRAGMA foreign_keys=OFF"))
            session.add(make(1, datetime(2026, 12, 16, 13), "buy", "active", True))
            session.add(make(2, datetime(2026, 12, 17, 12), "watch", "non_executable", False))
        with db.session_scope() as session:
            svc.db = db
            repaired = svc._repair_plan_lifecycle_in_session(
                session, source_model="m", market="cn", stock_code="603345",
                current_session_date=date(2026, 12, 18),
            )
            assert repaired >= 1
            assert session.get(PaperExecutionPlan, 1).status == "expired"
    finally:
        DatabaseManager.reset_instance()
