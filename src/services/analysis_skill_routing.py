# -*- coding: utf-8 -*-
"""Per-stock strategy (skill) routing for the non-agent analysis path.

The regime -> candidate skill order comes from the project's own mapping
(``get_regime_skill_ids``, driven by each strategy's ``market_regimes`` and
priority), so this module never hard-codes which skill belongs to which
regime.  On top of that mapping it adds two things the agent path gets for
free by running several skills at once:

* a per-stock regime from the stock's own MA alignment, and
* a precondition filter that skips candidates whose entry premise the stock
  cannot meet (e.g. ``shrink_pullback`` requires a full bull alignment), so a
  single routed skill is always one that can actually apply.

Rules (one primary skill per report):

1. Open paper position: keep the skill frozen at entry (legacy positions
   without one use the default skill).
2. Market-opportunity candidate: routed by the pool's own setup tag, not by
   source. A ``pullback`` setup uses ``shrink_pullback`` when its premise holds;
   everything else falls through to the stock-trend rules below. The theme
   stays in ``selection_context`` as background, and ``hot_theme`` is no longer
   the default lens: its buys backtested worst (18.8% hit rate).
3. Otherwise by trend status:
   STRONG_BULL / BULL -> ``trending_up``;
   WEAK_BULL (MA5 > MA10, MA10 < MA20, an emerging up-trend) -> ``trending_up``
   candidates, where the full-alignment skills are filtered out;
   CONSOLIDATION / WEAK_BEAR -> ``sideways``;
   BEAR / STRONG_BEAR -> ``trending_down``.
4. No candidate passes, or trend data missing -> default skill.

Only price-rule skills that give an entry/stop/target framework are routable
(``ROUTABLE_SKILL_IDS``); interpretive frameworks (chan/wave/event...) are not.
Routing is skipped when skills were requested explicitly or
``AGENT_SKILL_ROUTING=manual``.
"""

from __future__ import annotations

import re
from typing import Any, Dict, Iterable, List, Mapping, Optional

ROUTING_POLICY_VERSION = "analysis-skill-routing-v2"
DEFAULT_SKILL_ID = "bull_trend"
ROUTABLE_SKILL_IDS = (
    "bull_trend",
    "shrink_pullback",
    "ma_golden_cross",
    "volume_breakout",
    "box_oscillation",
    "bottom_volume",
    "hot_theme",
)
# Backward-compatible alias used by earlier callers/tests.
ENTRY_SAFE_SKILL_IDS = ROUTABLE_SKILL_IDS

_FULL_BULL = {"STRONG_BULL", "BULL"}
_BEAR = {"BEAR", "STRONG_BEAR"}
_TREND_REGIME = {
    "STRONG_BULL": "trending_up",
    "BULL": "trending_up",
    "WEAK_BULL": "trending_up",
    "CONSOLIDATION": "sideways",
    "WEAK_BEAR": "sideways",
    "BEAR": "trending_down",
    "STRONG_BEAR": "trending_down",
}
_ETF_PREFIXES = ("51", "52", "56", "58", "15", "16", "18")


def routing_enabled(config: Any, *, requested_skills: Optional[Iterable[str]] = None) -> bool:
    """Per-stock routing only applies to the implicit default skill path."""

    if requested_skills:
        return False
    configured = getattr(config, "agent_skills", None) or []
    if configured and list(configured) != ["all"]:
        return False
    return str(getattr(config, "agent_skill_routing", "auto") or "auto").strip().lower() == "auto"


def is_cn_etf_code(code: Optional[str]) -> bool:
    """A-share ETF/LOF by code prefix; accepts ``513980.SH`` and ``SZ159915``."""

    text = str(code or "").strip().upper()
    if not text or re.search(r"[A-Z]{3,}", text.replace(".SH", "").replace(".SZ", "")):
        return False
    digits = re.sub(r"\D", "", text)
    return len(digits) == 6 and digits.startswith(_ETF_PREFIXES)


def _name(value: Any) -> Optional[str]:
    name = getattr(value, "name", None)
    return str(name) if name else None


def _precondition_failure(skill_id: str, *, trend_status: Optional[str], volume_status: Optional[str], is_etf: bool) -> Optional[str]:
    """Return why ``skill_id`` cannot apply to this stock, or None if it can."""

    if skill_id in {"bull_trend", "shrink_pullback"} and trend_status not in _FULL_BULL:
        return "requires_full_bull_alignment"
    if skill_id == "volume_breakout" and volume_status != "HEAVY_VOLUME_UP":
        return "requires_heavy_volume_up"
    if skill_id == "bottom_volume":
        if trend_status not in _BEAR:
            return "requires_bear_trend"
        if is_etf:
            return "not_for_etf"
    return None


def _regime_candidates(regime: str, skill_catalog: Optional[Iterable[object]], available: Optional[set]) -> List[str]:
    from src.agent.skills.defaults import get_regime_skill_ids

    return list(get_regime_skill_ids(regime, skill_catalog, available_skill_ids=available or None) or [])


def route_analysis_skill(
    *,
    trend_result: Any,
    code: Optional[str] = None,
    selection_context: Optional[Mapping[str, Any]] = None,
    portfolio_context: Optional[Mapping[str, Any]] = None,
    available_skill_ids: Optional[Iterable[str]] = None,
    skill_catalog: Optional[Iterable[object]] = None,
) -> Dict[str, Any]:
    """Return the routing decision; never raises and always yields a routable skill."""

    catalog = list(skill_catalog) if skill_catalog is not None else None
    available = set(available_skill_ids) if available_skill_ids is not None else None
    trend_status = _name(getattr(trend_result, "trend_status", None))
    volume_status = _name(getattr(trend_result, "volume_status", None))
    is_etf = is_cn_etf_code(code)
    evidence: Dict[str, Any] = {
        "trend_status": trend_status,
        "trend_strength": getattr(trend_result, "trend_strength", None),
        "signal_score": getattr(trend_result, "signal_score", None),
        "volume_status": volume_status,
        "is_etf": is_etf,
    }

    def usable(skill_id: str) -> bool:
        return skill_id in ROUTABLE_SKILL_IDS and (available is None or skill_id in available)

    def decision(skill_id: str, regime: str, source: str, reason: str) -> Dict[str, Any]:
        if not usable(skill_id):
            reason = f"{reason}|fallback_unavailable:{skill_id}"
            skill_id = DEFAULT_SKILL_ID
        return {
            "skill_id": skill_id,
            "regime": regime,
            "source": source,
            "reason": reason,
            "policy_version": ROUTING_POLICY_VERSION,
            "evidence": evidence,
        }

    if isinstance(portfolio_context, Mapping) and portfolio_context.get("holding_state") == "holding":
        frozen = str(portfolio_context.get("entry_skill_id") or "").strip()
        if frozen:
            routed = decision(frozen, "position_frozen", "frozen_position_entry", "keep_entry_skill")
            if portfolio_context.get("entry_skill_conflict"):
                routed["entry_skill_conflict"] = True
            return routed
        return decision(DEFAULT_SKILL_ID, "position_frozen", "legacy_position_default", "no_frozen_entry_skill")

    from_opportunity = (
        isinstance(selection_context, Mapping)
        and str(selection_context.get("source") or "").strip().lower() == "market_opportunity"
    )
    if from_opportunity:
        components = selection_context.get("score_components")
        setup_type = str((components or {}).get("setup_type") or "") if isinstance(components, Mapping) else ""
        evidence["opportunity_setup_type"] = setup_type or None
        if setup_type == "pullback" and usable("shrink_pullback") and not _precondition_failure(
            "shrink_pullback", trend_status=trend_status, volume_status=volume_status, is_etf=is_etf,
        ):
            return decision("shrink_pullback", "opportunity_pullback", "market_opportunity_setup", "opportunity_setup:pullback")
    if trend_status in _TREND_REGIME:
        regime = _TREND_REGIME[trend_status]
        source = "market_opportunity_trend" if from_opportunity else "stock_trend"
    else:
        return decision(DEFAULT_SKILL_ID, "unknown", "default", "trend_unavailable")

    try:
        candidates = _regime_candidates(regime, catalog, available)
    except Exception:
        candidates = []
    skipped: Dict[str, str] = {}
    chosen: Optional[str] = None
    for skill_id in candidates:
        if not usable(skill_id):
            skipped[skill_id] = "not_routable"
            continue
        if from_opportunity and skill_id == "hot_theme":
            skipped[skill_id] = "theme_is_context_not_primary_for_opportunity"
            continue
        failure = _precondition_failure(
            skill_id, trend_status=trend_status, volume_status=volume_status, is_etf=is_etf,
        )
        if failure:
            skipped[skill_id] = failure
            continue
        chosen = skill_id
        break
    evidence["regime_candidates"] = candidates
    if skipped:
        evidence["skipped_candidates"] = skipped
    if chosen is None:
        return decision(DEFAULT_SKILL_ID, regime, source, f"no_candidate_applicable:{trend_status or regime}")
    return decision(chosen, regime, source, f"{source}:{trend_status or regime}")
