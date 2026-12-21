# -*- coding: utf-8 -*-
"""Weekly strategy-effect review: metrics, persistence, scheduling, digest."""

from datetime import date, timedelta
from types import SimpleNamespace

import pandas as pd
import pytest

from src.services import strategy_review_service as srs
from src.services.strategy_review_service import (
    StrategyReviewService,
    format_review_message,
    run_weekly_strategy_review,
)
from src.storage import BacktestResult, DatabaseManager


@pytest.fixture()
def db(tmp_path):
    DatabaseManager.reset_instance()
    manager = DatabaseManager(db_url=f"sqlite:///{tmp_path}/review.db")
    try:
        yield manager
    finally:
        DatabaseManager.reset_instance()


class _NoFetch:
    def get_daily_data(self, *a, **k):
        raise RuntimeError("offline")

    def get_index_daily_data(self, *a, **k):
        raise RuntimeError("offline")


def _service(db):
    return StrategyReviewService(db, fetcher_manager=_NoFetch(), fetch_limit=0, sleep_seconds=0)


def _frame(closes, start=date(2026, 9, 1)):
    days = [start + timedelta(days=i) for i in range(len(closes))]
    return pd.DataFrame({"date": days, "high": closes, "low": closes, "close": closes})


def test_forward_return_uses_prior_session_and_requires_full_window():
    frame = _frame([10.0] * 5 + [11.0] * 10)
    assert StrategyReviewService.forward_return(frame, date(2026, 9, 1), sessions=10) == pytest.approx(10.0)
    # Date before the first bar -> no base.
    assert StrategyReviewService.forward_return(frame, date(2026, 8, 1)) is None
    # Not enough sessions ahead.
    assert StrategyReviewService.forward_return(frame, date(2026, 9, 10)) is None


def test_mean_ic_needs_five_pairs_per_date_and_detects_sign():
    d1, d2 = date(2026, 10, 1), date(2026, 10, 2)
    rows = [{"as_of": d1, "features": {"x": float(i)}, "fwd_excess": float(i)} for i in range(6)]
    rows += [{"as_of": d2, "features": {"x": float(i)}, "fwd_excess": -float(i)} for i in range(3)]
    ic, n = StrategyReviewService._mean_ic(rows, "x")
    assert n == 1 and ic == pytest.approx(1.0)


def test_pool_quality_compares_selected_top_k_and_all():
    d = date(2026, 10, 1)
    rows = [{"as_of": d, "status": "selected" if i < 2 else "rejected", "score": 100 - i, "fwd_excess": 5.0 - i}
            for i in range(10)]
    pool = StrategyReviewService._pool_quality(rows)
    assert pool["selected"] == {"n": 2, "avg_excess_pct": 4.5}
    assert pool["top_k_by_score"]["n"] == srs.POOL_TOP_K
    assert pool["top_k_by_score"]["avg_excess_pct"] == pytest.approx(3.0)
    assert pool["all_candidates"]["avg_excess_pct"] == pytest.approx(0.5)


def test_exit_quality_counts_stop_rebounds_and_target_continuation():
    rows = [
        {"advice": "买入", "first_hit": "stop_loss", "stop": 10.0, "target": 12.0, "end_close": 10.5},
        {"advice": "买入", "first_hit": "stop_loss", "stop": 10.0, "target": 12.0, "end_close": 9.0},
        {"advice": "买入", "first_hit": "take_profit", "stop": 10.0, "target": 12.0, "end_close": 12.6},
        {"advice": "观望", "first_hit": "stop_loss", "stop": 10.0, "target": 12.0, "end_close": 11.0},
    ]
    exits = StrategyReviewService._exit_quality(rows)
    assert exits["stop_hits"] == 2 and exits["stop_rebound_pct"] == 50.0
    assert exits["target_hits"] == 1 and exits["target_continued_pct"] == 100.0


_IDS = iter(range(1, 10_000))


def _bt(code, day, advice, outcome, skill=None, excess=0.0):
    return BacktestResult(
        analysis_history_id=next(_IDS), code=code, analysis_date=day, eval_window_days=10, engine_version="v2",
        eval_status="completed", operation_advice=advice, outcome=outcome, stock_return_pct=excess,
        excess_return_pct=excess, skill_id=skill, first_hit="neither",
    )


def test_build_review_before_after_verdict_and_persistence(db, monkeypatch):
    change = srs.StrategyChange(
        id="c1", effective_date=date(2026, 11, 1), title="测试改动", summary="s", expected="e",
    )
    monkeypatch.setattr(srs, "STRATEGY_CHANGELOG", (change,))
    with db.session_scope() as session:
        # Before: 2 wins / 8 losses -> 20%.  After: 15 wins / 10 losses -> 60%.
        for i in range(10):
            session.add(_bt(f"6000{i:02d}", date(2026, 10, 20), "买入", "win" if i < 2 else "loss", excess=-1.0))
        for i in range(25):
            session.add(_bt(f"6001{i:02d}", date(2026, 11, 10), "买入", "win" if i < 15 else "loss",
                            skill="trend" if i % 2 else None, excess=2.0))
        session.add(_bt("600999", date(2026, 11, 10), "观望", "win"))

    service = _service(db)
    payload = service.run(date(2026, 12, 5))

    item = payload["changes"][0]
    assert item["before"]["report_buy"]["hit_rate_pct"] == 20.0
    assert item["after"]["report_buy"]["n"] == 25
    assert item["after"]["report_buy"]["hit_rate_pct"] == 60.0
    assert item["status"] == "ready" and item["verdict"] == "improved"
    assert {row["skill_id"] for row in payload["recent"]["by_skill"]} == {"trend", "default"}
    # No candidates/benchmark offline -> factor health is insufficient, never crashes.
    assert all(f["status"] == "insufficient" for f in payload["factor_health"])
    assert payload["benchmark"]["csi300_baseline_pct"] == 0.0

    latest = service.latest()
    assert latest["review_date"] == "2026-12-05" and latest["id"] == payload["id"]
    # Same day re-run overwrites instead of duplicating.
    service.run(date(2026, 12, 5))
    history = service.history()
    assert len(history) == 1
    assert history[0]["report_buy_hit_rate_pct"] == payload["recent"]["report_buy"]["hit_rate_pct"]


def test_change_with_few_reports_stays_collecting(db, monkeypatch):
    change = srs.StrategyChange(id="c2", effective_date=date(2026, 12, 1), title="t", summary="s", expected="e")
    monkeypatch.setattr(srs, "STRATEGY_CHANGELOG", (change,))
    with db.session_scope() as session:
        session.add(_bt("600001", date(2026, 12, 2), "买入", "loss"))
    payload = _service(db).build_review(date(2026, 12, 5))
    assert payload["changes"][0]["status"] == "collecting"
    assert payload["changes"][0]["verdict"] is None


def test_worse_change_produces_rollback_suggestion(db, monkeypatch):
    change = srs.StrategyChange(id="c3", effective_date=date(2026, 11, 1), title="坏改动", summary="s", expected="e")
    monkeypatch.setattr(srs, "STRATEGY_CHANGELOG", (change,))
    with db.session_scope() as session:
        for i in range(10):
            session.add(_bt(f"6000{i:02d}", date(2026, 10, 20), "买入", "win" if i < 6 else "loss"))
        for i in range(20):
            session.add(_bt(f"6001{i:02d}", date(2026, 11, 10), "买入", "win" if i < 4 else "loss"))
    payload = _service(db).build_review(date(2026, 12, 5))
    assert payload["changes"][0]["verdict"] == "worse"
    assert any("坏改动" in s for s in payload["suggestions"])


class _FakeService:
    def __init__(self, latest=None):
        self._latest = latest
        self.runs = []

    def latest(self):
        return self._latest

    def run(self, today):
        self.runs.append(today)
        return {"review_date": today.isoformat(), "recent": {}, "changes": [], "alerts": [], "suggestions": ["复查"]}


def _config(**overrides):
    base = dict(strategy_review_enabled=True, strategy_review_notify_enabled=True,
                feishu_webhook_url="https://example.invalid/hook", strategy_review_fetch_limit=0)
    base.update(overrides)
    return SimpleNamespace(**base)


def test_weekly_runs_only_on_saturday_once_and_sends_digest():
    sent = []

    class Sender:
        def __init__(self, config):
            pass

        def send_to_feishu(self, text):
            sent.append(text)

    friday, saturday = date(2026, 12, 11), date(2026, 12, 12)
    service = _FakeService()
    assert run_weekly_strategy_review(_config(), today=friday, sender_factory=Sender, service=service) is None
    assert service.runs == [] and sent == []

    payload = run_weekly_strategy_review(_config(), today=saturday, sender_factory=Sender, service=service)
    assert payload["review_date"] == "2026-12-12"
    assert len(sent) == 1 and "策略周报" in sent[0] and "建议：复查" in sent[0]

    done = _FakeService(latest={"review_date": "2026-12-12"})
    assert run_weekly_strategy_review(_config(), today=saturday, sender_factory=Sender, service=done) is None
    assert done.runs == []


def test_weekly_respects_disable_flags_and_never_raises():
    sent = []

    class Sender:
        def __init__(self, config):
            pass

        def send_to_feishu(self, text):
            sent.append(text)

    saturday = date(2026, 12, 12)
    service = _FakeService()
    assert run_weekly_strategy_review(_config(strategy_review_enabled=False), today=saturday, service=service) is None
    assert service.runs == []

    run_weekly_strategy_review(_config(strategy_review_notify_enabled=False), today=saturday,
                               sender_factory=Sender, service=service)
    assert service.runs == [saturday] and sent == []

    class Broken(_FakeService):
        def run(self, today):
            raise RuntimeError("db down")

    assert run_weekly_strategy_review(_config(), today=saturday, sender_factory=Sender, service=Broken()) is None


def test_format_review_message_handles_missing_values():
    text = format_review_message({
        "review_date": "2026-12-12",
        "recent": {"report_buy": {"n": 0, "hit_rate_pct": None, "avg_excess_pct": None}, "pool": {}},
        "changes": [{"date": "2026-12-10", "title": "入场时机", "verdict": None,
                     "before": {"report_buy": {"hit_rate_pct": 23.08}}, "after": {"report_buy": {"n": 3}}}],
        "alerts": [{"level": "warning", "text": "因子反转"}],
        "suggestions": [],
    })
    assert "数据收集中" in text and "23.08%" in text and "⚠️ 因子反转" in text and "—" in text


def test_api_latest_history_and_run(db, tmp_path, monkeypatch):
    from fastapi.testclient import TestClient

    from api.app import create_app
    from api.deps import get_database_manager

    monkeypatch.setattr(srs, "STRATEGY_CHANGELOG", ())
    # Other suites may leave admin auth switched on in the process.
    monkeypatch.setattr("api.middlewares.auth.is_auth_enabled", lambda: False)
    monkeypatch.setattr(
        "api.v1.endpoints.strategy_review._service",
        lambda manager, fetch_limit=None: _service(manager),
    )
    app = create_app(static_dir=tmp_path)
    app.dependency_overrides[get_database_manager] = lambda: db
    client = TestClient(app)

    assert client.get("/api/v1/strategy-review/latest").json() == {"item": None}
    created = client.post("/api/v1/strategy-review/run").json()["item"]
    assert created["policy_version"] == srs.REVIEW_POLICY_VERSION
    assert client.get("/api/v1/strategy-review/latest").json()["item"]["id"] == created["id"]
    items = client.get("/api/v1/strategy-review/history?limit=5").json()["items"]
    assert [i["review_date"] for i in items] == [created["review_date"]]
