# -*- coding: utf-8 -*-
"""Re-analysis from another entry point keeps the live thesis' trading style."""

from datetime import datetime, timedelta
from types import SimpleNamespace

import pytest

from src.services.paper_trading_service import active_thesis_trading_style
from src.storage import DatabaseManager, PaperStrategyThesis


@pytest.fixture()
def db(tmp_path):
    DatabaseManager.reset_instance()
    manager = DatabaseManager(db_url=f"sqlite:///{tmp_path}/style.db")
    try:
        yield manager
    finally:
        DatabaseManager.reset_instance()


def _thesis(db, *, state, style="short_swing", updated=None, code="603345", key="t1"):
    with db.session_scope() as session:
        row = PaperStrategyThesis(
            thesis_key=key, policy_version="strategy-thesis-v1", source_model="m", market="cn",
            stock_code=code, trading_style=style, state=state, evidence_json="{}",
        )
        session.add(row)
        session.flush()
        if updated is not None:
            row.updated_at = updated


def test_live_thesis_style_is_inherited(db):
    _thesis(db, state="entry_active")
    assert active_thesis_trading_style(db, market="cn", stock_code="603345") == "short_swing"
    assert active_thesis_trading_style(db, market="cn", stock_code="600000") is None


def test_entry_active_thesis_beats_newer_candidate(db):
    _thesis(db, state="entry_active", key="a", updated=datetime.utcnow() - timedelta(days=2))
    _thesis(db, state="candidate", style="position", key="b")
    assert active_thesis_trading_style(db, market="cn", stock_code="603345") == "short_swing"


def test_closed_or_stale_thesis_is_ignored(db):
    _thesis(db, state="watching", key="a")
    _thesis(db, state="entry_active", key="b", code="600001",
            updated=datetime.utcnow() - timedelta(days=30))
    assert active_thesis_trading_style(db, market="cn", stock_code="603345") is None
    assert active_thesis_trading_style(db, market="cn", stock_code="600001") is None


def test_pipeline_uses_inherited_style_only_without_explicit_override(db):
    from src.core.pipeline import StockAnalysisPipeline

    _thesis(db, state="candidate")
    pipe = StockAnalysisPipeline.__new__(StockAnalysisPipeline)
    pipe.db = db
    pipe.config = SimpleNamespace(paper_trading_style="position", paper_trading_style_overrides={})

    pipe.trading_style_override = None
    ctx = pipe._paper_trading_style_context("603345", market="cn")
    assert ctx["trading_style"] == "short_swing"
    assert ctx["source"] == "active_strategy_thesis"

    pipe.trading_style_override = "position"
    assert pipe._paper_trading_style_context("603345", market="cn")["trading_style"] == "position"

    pipe.trading_style_override = None
    assert pipe._paper_trading_style_context("600000", market="cn")["trading_style"] == "position"
