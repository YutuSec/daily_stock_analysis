# -*- coding: utf-8 -*-
"""Strategy-effect review: weekly snapshots of whether strategy changes helped."""

from __future__ import annotations

import logging
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel

from api.deps import get_database_manager
from api.v1.schemas.common import ErrorResponse
from src.config import get_config
from src.services.strategy_review_service import StrategyReviewService
from src.storage import DatabaseManager

logger = logging.getLogger(__name__)

router = APIRouter()


class StrategyReviewItemResponse(BaseModel):
    item: Optional[Dict[str, Any]] = None


class StrategyReviewHistoryResponse(BaseModel):
    items: List[Dict[str, Any]]


def _service(db: DatabaseManager, *, fetch_limit: Optional[int] = None) -> StrategyReviewService:
    limit = fetch_limit if fetch_limit is not None else int(getattr(get_config(), "strategy_review_fetch_limit", 200) or 0)
    return StrategyReviewService(db, fetch_limit=limit)


@router.get(
    "/latest",
    response_model=StrategyReviewItemResponse,
    responses={500: {"model": ErrorResponse}},
    summary="最新一期策略效果评估",
)
def get_latest_review(db: DatabaseManager = Depends(get_database_manager)) -> StrategyReviewItemResponse:
    try:
        return StrategyReviewItemResponse(item=_service(db).latest())
    except Exception as exc:
        logger.exception("load latest strategy review failed: %s", exc)
        raise HTTPException(status_code=500, detail={"error": "internal_error", "message": "Load strategy review failed"}) from exc


@router.get(
    "/history",
    response_model=StrategyReviewHistoryResponse,
    responses={500: {"model": ErrorResponse}},
    summary="历次策略效果评估摘要",
)
def get_review_history(
    limit: int = Query(12, ge=1, le=104),
    db: DatabaseManager = Depends(get_database_manager),
) -> StrategyReviewHistoryResponse:
    try:
        return StrategyReviewHistoryResponse(items=_service(db).history(limit))
    except Exception as exc:
        logger.exception("load strategy review history failed: %s", exc)
        raise HTTPException(status_code=500, detail={"error": "internal_error", "message": "Load strategy review history failed"}) from exc


@router.post(
    "/run",
    response_model=StrategyReviewItemResponse,
    responses={500: {"model": ErrorResponse}},
    summary="立即生成一期策略效果评估（同一天重复生成会覆盖）",
)
def run_review(db: DatabaseManager = Depends(get_database_manager)) -> StrategyReviewItemResponse:
    try:
        return StrategyReviewItemResponse(item=_service(db).run())
    except Exception as exc:
        logger.exception("run strategy review failed: %s", exc)
        raise HTTPException(status_code=500, detail={"error": "internal_error", "message": "Run strategy review failed"}) from exc
