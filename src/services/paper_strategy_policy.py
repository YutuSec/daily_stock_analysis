# -*- coding: utf-8 -*-
"""Pure policy helpers for paper-trading strategy contracts."""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any, Dict, Mapping, Optional, Sequence


SUPPORTED_SETUP_TYPES = frozenset({"breakout", "pullback", "trend_continuation"})
POLICY_VERSION = "paper-strategy-policy-v1"


STYLE_GEOMETRY_DEFAULTS: Dict[str, Dict[str, float]] = {
    "short_swing": {
        "min_stop_atr_multiple": 0.75,
        "min_stop_pct": 0.012,
        "max_entry_above_support_pct": 0.08,
    },
    "position": {
        "min_stop_atr_multiple": 1.0,
        "min_stop_pct": 0.018,
        "max_entry_above_support_pct": 0.12,
    },
    "trend": {
        "min_stop_atr_multiple": 1.25,
        "min_stop_pct": 0.025,
        "max_entry_above_support_pct": 0.18,
    },
}


def safe_float(value: Any) -> Optional[float]:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) and number > 0 else None


def normalize_setup_type(value: Any) -> Optional[str]:
    key = str(value or "").strip().lower().replace("-", "_").replace(" ", "_")
    aliases = {
        "break": "breakout",
        "breakthrough": "breakout",
        "突破": "breakout",
        "pull_back": "pullback",
        "回踩": "pullback",
        "回调": "pullback",
        "trend": "trend_continuation",
        "continuation": "trend_continuation",
        "趋势延续": "trend_continuation",
    }
    normalized = aliases.get(key, key)
    return normalized if normalized in SUPPORTED_SETUP_TYPES else None


def extract_explicit_setup(raw_report: Mapping[str, Any]) -> Dict[str, Any]:
    """Return only an explicitly structured setup declaration."""

    candidates = []
    paper = raw_report.get("paper_trading") if isinstance(raw_report, Mapping) else None
    if isinstance(paper, Mapping):
        candidates.extend([paper.get("setup"), paper.get("strategy_setup"), paper])
    dashboard = raw_report.get("dashboard") if isinstance(raw_report, Mapping) else None
    if isinstance(dashboard, Mapping):
        battle = dashboard.get("battle_plan")
        if isinstance(battle, Mapping):
            candidates.extend([battle.get("setup"), battle.get("strategy_setup")])
            sniper = battle.get("sniper_points")
            if isinstance(sniper, Mapping):
                candidates.extend([sniper.get("setup"), sniper.get("strategy_setup")])
    for candidate in candidates:
        if isinstance(candidate, Mapping):
            raw_type = (
                candidate.get("setup_type")
                or candidate.get("type")
                or candidate.get("entry_setup")
                or candidate.get("strategy_setup_type")
            )
            setup_type = normalize_setup_type(raw_type)
            if setup_type:
                return {
                    "setup_type": setup_type,
                    "source": "explicit_structured_report",
                    "raw": dict(candidate),
                    "policy_version": POLICY_VERSION,
                }
            if raw_type:
                return {
                    "setup_type": None,
                    "source": "explicit_structured_report",
                    "raw": dict(candidate),
                    "policy_version": POLICY_VERSION,
                    "error": "unsupported_strategy_setup_type",
                }
    return {
        "setup_type": None,
        "source": "missing",
        "policy_version": POLICY_VERSION,
        "error": "missing_strategy_setup_type",
    }


def infer_legacy_setup_from_rules(rules: Sequence[Mapping[str, Any]]) -> Dict[str, Any]:
    """Conservative legacy inference from structured rule geometry only."""

    typed = [rule for rule in rules if isinstance(rule, Mapping)]
    has_prior_high = any(rule.get("type") == "close_above_prior_high" for rule in typed)
    has_sma = any(rule.get("type") == "close_above_prior_sma" for rule in typed)
    has_bounded_price = any(rule.get("type") == "close_between" for rule in typed)
    if has_prior_high:
        setup_type = "breakout"
    elif has_sma and has_bounded_price:
        setup_type = "trend_continuation"
    elif has_bounded_price:
        setup_type = "pullback"
    else:
        return {
            "setup_type": None,
            "source": "legacy_structured_rules",
            "policy_version": POLICY_VERSION,
            "error": "unsupported_strategy_setup_type",
        }
    return {
        "setup_type": setup_type,
        "source": "legacy_structured_rules",
        "policy_version": POLICY_VERSION,
        "inference_basis": "structured_price_rule_geometry",
    }


def setup_contract(raw_report: Mapping[str, Any], rules: Sequence[Mapping[str, Any]]) -> Dict[str, Any]:
    explicit = extract_explicit_setup(raw_report)
    if explicit.get("setup_type") or explicit.get("source") == "explicit_structured_report":
        return explicit
    return infer_legacy_setup_from_rules(rules)


def setup_factor_policy(setup_type: Optional[str]) -> Dict[str, Any]:
    if setup_type == "breakout":
        return {
            "required_domains": ["momentum", "volume", "breakout"],
            "optional_domains": ["trend"],
            "description": "breakout requires price through structured resistance plus confirmation factors",
        }
    if setup_type == "pullback":
        return {
            "required_domains": ["trend"],
            "alternative_confirmations": [["support_confirmation", "shrinking_volume"]],
            "optional_domains": ["momentum"],
            "description": "pullback may be confirmed by support hold with contracted/shrinking volume",
        }
    if setup_type == "trend_continuation":
        return {
            "required_domains": ["trend", "momentum"],
            "optional_domains": ["volume", "breakout"],
            "description": "trend continuation requires trend alignment and non-exhausted momentum",
        }
    return {
        "required_domains": [],
        "optional_domains": [],
        "error": "unsupported_strategy_setup_type",
    }


def horizon_duration_sessions(horizon: Any, *, default_sessions: int) -> int:
    key = str(horizon or "").strip().lower()
    mapping = {
        "intraday": 1,
        "1d": 1,
        "3d": 3,
        "5d": 5,
        "10d": 10,
        "swing": 20,
        "long": 60,
    }
    return int(mapping.get(key, default_sessions))


def plan_holding_sessions_for_horizon(
    horizon: Any,
    style_settings: Mapping[str, Any],
    *,
    horizon_source: Any = None,
) -> Dict[str, Any]:
    default_sessions = int(style_settings.get("default_holding_sessions") or 10)
    max_sessions = int(style_settings.get("max_holding_sessions") or default_sessions)
    normalized_horizon = str(horizon or "").strip().lower()
    normalized_source = str(horizon_source or "").strip().lower()
    default_signal_horizon = str(style_settings.get("default_signal_horizon") or "").strip().lower()
    uses_style_default = normalized_source in {
        "paper_trading_style_default",
        "style_default",
        "trading_style_default",
    } or bool(default_signal_horizon and normalized_horizon == default_signal_horizon)
    requested = (
        default_sessions
        if uses_style_default
        else horizon_duration_sessions(horizon, default_sessions=default_sessions)
    )
    return {
        "horizon": normalized_horizon or None,
        "horizon_source": normalized_source or None,
        "requested_sessions": requested,
        "max_sessions": max_sessions,
        "applied_sessions": min(requested, max_sessions),
        "duration_source": "style_default_holding_sessions" if uses_style_default else "explicit_horizon",
        "policy_version": POLICY_VERSION,
    }


def _indicator_value(snapshot: Mapping[str, Any], keys: Sequence[str]) -> Optional[float]:
    for key in keys:
        value = safe_float(snapshot.get(key))
        if value is not None:
            return value
    for container_key in ("latest", "volatility", "moving_averages", "structure"):
        nested = snapshot.get(container_key)
        if not isinstance(nested, Mapping):
            continue
        for key in keys:
            value = safe_float(nested.get(key))
            if value is not None:
                return value
    nested = snapshot.get("latest") if isinstance(snapshot.get("latest"), Mapping) else None
    if nested:
        for key in keys:
            value = safe_float(nested.get(key))
            if value is not None:
                return value
    return None


def entry_geometry_guard(
    *,
    style: str,
    style_settings: Mapping[str, Any],
    indicator_snapshot: Optional[Mapping[str, Any]],
    entry_reference: Optional[float],
    stop_loss: Optional[float],
) -> Dict[str, Any]:
    thresholds = {
        **STYLE_GEOMETRY_DEFAULTS.get(style, STYLE_GEOMETRY_DEFAULTS["position"]),
        **(
            style_settings.get("geometry_guard")
            if isinstance(style_settings.get("geometry_guard"), Mapping)
            else {}
        ),
    }
    evidence: Dict[str, Any] = {
        "policy_version": POLICY_VERSION,
        "style": style,
        "thresholds": thresholds,
        "passed": True,
        "reasons": [],
    }
    entry = safe_float(entry_reference)
    stop = safe_float(stop_loss)
    if entry is None or stop is None:
        evidence["passed"] = False
        evidence["reasons"].append("missing_entry_or_stop_for_geometry_guard")
        return evidence
    risk_distance = float(entry) - float(stop)
    evidence["risk_distance"] = risk_distance
    if risk_distance <= 0:
        evidence["passed"] = False
        evidence["reasons"].append("stop_not_below_entry")
        return evidence
    min_pct_distance = float(entry) * float(thresholds["min_stop_pct"])
    evidence["min_pct_distance"] = min_pct_distance
    if risk_distance < min_pct_distance:
        evidence["passed"] = False
        evidence["reasons"].append("stop_within_minimum_price_noise")
    snapshot = indicator_snapshot if isinstance(indicator_snapshot, Mapping) else {}
    atr = _indicator_value(snapshot, ("atr", "atr14", "atr_14", "atr20", "atr_20"))
    evidence["atr"] = atr
    if atr is not None:
        min_atr_distance = float(atr) * float(thresholds["min_stop_atr_multiple"])
        evidence["min_atr_distance"] = min_atr_distance
        if risk_distance < min_atr_distance:
            evidence["passed"] = False
            evidence["reasons"].append("stop_within_atr_noise")
    support = _indicator_value(snapshot, ("support", "support_price", "nearest_support"))
    evidence["support"] = support
    if support is not None:
        max_above_support = float(entry) * float(thresholds["max_entry_above_support_pct"])
        evidence["max_entry_above_support"] = max_above_support
        if abs(float(entry) - float(support)) > max_above_support:
            evidence["passed"] = False
            evidence["reasons"].append("entry_structure_too_far_from_support")
    return evidence


@dataclass(frozen=True)
class RiskRevisionValidation:
    passed: bool
    reason: str
    evidence: Dict[str, Any]


def validate_risk_revision_geometry(
    *,
    current_price: Optional[float],
    old_stop_loss: Optional[float],
    proposed_stop_loss: Optional[float],
    proposed_target_price: Optional[float],
) -> RiskRevisionValidation:
    evidence = {
        "policy_version": POLICY_VERSION,
        "current_price": current_price,
        "old_stop_loss": old_stop_loss,
        "proposed_stop_loss": proposed_stop_loss,
        "proposed_target_price": proposed_target_price,
        "no_implicit_immediate_exit": True,
        "preserve_hard_existing_stop": True,
    }
    if proposed_stop_loss is None and proposed_target_price is None:
        return RiskRevisionValidation(False, "invalid_missing_risk_values", evidence)
    if old_stop_loss is not None and proposed_stop_loss is not None and proposed_stop_loss < old_stop_loss:
        return RiskRevisionValidation(False, "lower_stop_loss_rejected", evidence)
    if current_price is None:
        return RiskRevisionValidation(False, "missing_validated_reference_price_rejected", evidence)
    if current_price is not None:
        if proposed_stop_loss is not None and proposed_stop_loss >= current_price:
            return RiskRevisionValidation(False, "stop_above_or_at_current_price_rejected", evidence)
        if proposed_target_price is not None and proposed_target_price <= current_price:
            return RiskRevisionValidation(False, "target_below_or_at_current_price_rejected", evidence)
    return RiskRevisionValidation(True, "accepted", evidence)


# ---------------------------------------------------------------------------
# Entry-timing evidence shared by opportunity selection and paper entries.
# Validated on the opportunity-pool history (fwd 10/20d excess vs CSI300) and
# consistent with A-share literature (short-term reversal, MAX effect):
#   * 60d down + 20d surge: strongly negative in every month;
#   * recent big single-day gain / limit-up: strongest negative factor;
#   * extension above MA20 (ATR units): negative.
# ---------------------------------------------------------------------------

ENTRY_TIMING_POLICY_VERSION = "entry-timing-v1"
MAX_GAIN_PENALTY_POINTS = 10.0
VOLUME_SURGE_PENALTY_POINTS = 5.0
VOLUME_SURGE_RATIO = 1.9


def is_medium_down_short_spike(ret60_pct: Any, ret20_pct: Any, *, spike_ret20_pct: float = 10.0) -> bool:
    """Medium-term downtrend with a short-term surge: the worst-performing entry bucket."""

    try:
        r60, r20 = float(ret60_pct), float(ret20_pct)
    except (TypeError, ValueError):
        return False
    if not (math.isfinite(r60) and math.isfinite(r20)):
        return False
    return r60 < 0 and r20 >= float(spike_ret20_pct)


def daily_limit_pct(stock_code: Any) -> float:
    """Approximate A-share daily limit (minus a small tolerance) by board."""

    code = "".join(ch for ch in str(stock_code or "") if ch.isdigit())[-6:]
    if code.startswith(("300", "301", "688", "689")):
        return 19.5
    if code.startswith(("8", "4", "92")):
        return 29.5
    return 9.5


def recent_spike_evidence(closes: Sequence[float], volumes: Optional[Sequence[float]], *, stock_code: Any) -> Dict[str, Any]:
    """MAX / limit-up / volume-surge evidence from oldest->newest daily bars."""

    values = [float(v) for v in closes if v is not None and math.isfinite(float(v)) and float(v) > 0]
    returns = [(values[i] / values[i - 1] - 1.0) * 100.0 for i in range(1, len(values))]
    limit_pct = daily_limit_pct(stock_code)
    last20 = returns[-20:]
    max_gain_20 = max(last20) if last20 else None
    limit_up_5 = any(r >= limit_pct for r in returns[-5:])
    ret20 = (values[-1] / values[-21] - 1.0) * 100.0 if len(values) >= 21 else None
    volume_ratio = None
    vols = [float(v) for v in (volumes or []) if v is not None and math.isfinite(float(v))]
    if len(vols) >= 65:
        prior = sum(vols[-65:-5]) / 60.0
        if prior > 0:
            volume_ratio = (sum(vols[-5:]) / 5.0) / prior
    max_gain_flag = bool(max_gain_20 is not None and max_gain_20 >= limit_pct) or limit_up_5
    volume_surge_flag = bool(volume_ratio is not None and volume_ratio >= VOLUME_SURGE_RATIO and ret20 is not None and ret20 >= 10.0)
    return {
        "policy_version": ENTRY_TIMING_POLICY_VERSION,
        "daily_limit_pct": limit_pct,
        "max_gain_20_pct": round(max_gain_20, 4) if max_gain_20 is not None else None,
        "limit_up_last_5": limit_up_5,
        "volume_ratio_5_60": round(volume_ratio, 4) if volume_ratio is not None else None,
        "max_gain_flag": max_gain_flag,
        "volume_surge_flag": volume_surge_flag,
        "score_penalty": (MAX_GAIN_PENALTY_POINTS if max_gain_flag else 0.0)
        + (VOLUME_SURGE_PENALTY_POINTS if volume_surge_flag else 0.0),
    }


def extension_atr_units(closes: Sequence[float], highs: Sequence[float], lows: Sequence[float], *, price: float) -> Optional[float]:
    """(price - MA20) / ATR14 using completed bars plus the observed price."""

    if len(closes) < 20 or len(highs) < 15 or len(lows) < 15:
        return None
    ma20 = sum(float(c) for c in closes[-20:]) / 20.0
    trs = []
    for i in range(len(closes) - 14, len(closes)):
        prev = float(closes[i - 1])
        trs.append(max(float(highs[i]) - float(lows[i]), abs(float(highs[i]) - prev), abs(float(lows[i]) - prev)))
    atr = sum(trs) / len(trs) if trs else 0.0
    if atr <= 0:
        return None
    return (float(price) - ma20) / atr


# ---------------------------------------------------------------------------
# Entry anchors: the LLM chooses the entry band (a judgment call); this code
# deterministically maps that band onto the market structure it sits on, so
# the band can follow the structure on later sessions instead of being a
# number frozen on the report date.  No LLM involvement.
# ---------------------------------------------------------------------------

ENTRY_ANCHOR_POLICY_VERSION = "entry-anchor-v1"
ENTRY_ANCHOR_MAX_DISTANCE_PCT = 1.5
ENTRY_ANCHOR_RECOMPUTE_CLAMP_PCT = 3.0
ENTRY_MODE_PULLBACK = "pullback"
ENTRY_MODE_BREAKOUT = "breakout"
ENTRY_MODE_AT_MARKET = "at_market"

# Fallback validity in trading sessions (failure conditions end a plan earlier).
ENTRY_VALIDITY_SESSIONS: Dict[str, Dict[str, int]] = {
    ENTRY_MODE_PULLBACK: {"short_swing": 3, "position": 5, "trend": 10},
    ENTRY_MODE_BREAKOUT: {"short_swing": 2, "position": 3, "trend": 5},
    ENTRY_MODE_AT_MARKET: {"short_swing": 2, "position": 3, "trend": 5},
}
UNANCHORED_VALIDITY_SESSIONS = 1

_SUPPORT_LEVELS = ("ma5", "ma10", "ma20", "ma60", "low_20", "low_60")
_PIVOT_LEVELS = ("high_20", "high_60")


def _bar_values(bars: Sequence[Mapping[str, Any]], key: str) -> list:
    values = []
    for bar in bars:
        values.append(safe_float(bar.get(key)) if isinstance(bar, Mapping) else None)
    return values


def structure_levels(bars: Sequence[Mapping[str, Any]]) -> Dict[str, Optional[float]]:
    """Moving averages, recent lows and recent highs from oldest->newest completed bars."""

    closes = [c for c in _bar_values(bars, "close") if c is not None]
    highs = [h for h in _bar_values(bars, "high") if h is not None] or closes
    lows = [low for low in _bar_values(bars, "low") if low is not None] or closes

    def ma(window: int) -> Optional[float]:
        return sum(closes[-window:]) / window if len(closes) >= window else None

    return {
        "ma5": ma(5),
        "ma10": ma(10),
        "ma20": ma(20),
        "ma60": ma(60),
        "low_20": min(lows[-20:]) if len(lows) >= 20 else None,
        "low_60": min(lows[-60:]) if len(lows) >= 60 else None,
        "high_20": max(highs[-20:]) if len(highs) >= 20 else None,
        "high_60": max(highs[-60:]) if len(highs) >= 60 else None,
    }


def classify_entry_mode(
    entry_low: Optional[float],
    entry_high: Optional[float],
    reference_price: Optional[float],
    levels: Mapping[str, Optional[float]],
) -> Optional[str]:
    """Pullback when the band is below the price, breakout when it is above the recent high."""

    low, high, ref = safe_float(entry_low), safe_float(entry_high), safe_float(reference_price)
    if low is None or high is None or ref is None:
        return None
    if high < ref * 0.995:
        return ENTRY_MODE_PULLBACK
    pivot = safe_float(levels.get("high_20"))
    if pivot is not None and low >= pivot:
        return ENTRY_MODE_BREAKOUT
    return ENTRY_MODE_AT_MARKET


def derive_entry_anchor(
    bars: Sequence[Mapping[str, Any]],
    *,
    entry_low: Optional[float],
    entry_high: Optional[float],
    reference_price: Optional[float],
    max_distance_pct: float = ENTRY_ANCHOR_MAX_DISTANCE_PCT,
) -> Dict[str, Any]:
    """Map the report's entry band onto the nearest structural level.

    Pullback bands are matched to supports (MAs, recent lows), breakout bands to
    pivots (recent highs).  When no level is within ``max_distance_pct`` of the
    band midpoint the band stays a fixed price (``anchor`` is None).
    """

    low, high = safe_float(entry_low), safe_float(entry_high)
    if low is not None and high is not None and low > high:
        low, high = high, low
    levels = structure_levels(bars)
    mode = classify_entry_mode(low, high, reference_price, levels)
    result: Dict[str, Any] = {
        "policy_version": ENTRY_ANCHOR_POLICY_VERSION,
        "entry_mode": mode,
        "anchor": None,
        "anchor_value": None,
        "offset_pct": None,
        "half_width_pct": None,
        "distance_pct": None,
        "max_distance_pct": max_distance_pct,
        "reference_price": safe_float(reference_price),
        "report_band": [low, high] if low is not None and high is not None else None,
        "levels": {key: (round(value, 4) if value is not None else None) for key, value in levels.items()},
        "bars_observed": len(bars),
    }
    if mode is None or low is None or high is None:
        return result
    mid = (low + high) / 2.0
    if mode == ENTRY_MODE_BREAKOUT:
        names = _PIVOT_LEVELS
    elif mode == ENTRY_MODE_AT_MARKET:
        names = _SUPPORT_LEVELS + _PIVOT_LEVELS
    else:
        names = _SUPPORT_LEVELS
    best: Optional[tuple] = None
    for name in names:
        level = safe_float(levels.get(name))
        if level is None:
            continue
        distance = abs(mid / level - 1.0) * 100.0
        if best is None or distance < best[0]:
            best = (distance, name, level)
    if best is None:
        return result
    distance, name, level = best
    result["distance_pct"] = round(distance, 4)
    if distance > max_distance_pct:
        return result
    result.update({
        "anchor": name,
        "anchor_value": round(level, 4),
        "offset_pct": round((mid / level - 1.0) * 100.0, 4),
        "half_width_pct": round((high - low) / 2.0 / mid * 100.0, 4),
    })
    return result


def recompute_anchored_band(
    anchor: Mapping[str, Any],
    bars: Sequence[Mapping[str, Any]],
    *,
    clamp_pct: float = ENTRY_ANCHOR_RECOMPUTE_CLAMP_PCT,
) -> Optional[Dict[str, Any]]:
    """Today's band from the anchor's current value, clamped around the report band."""

    name = anchor.get("anchor") if isinstance(anchor, Mapping) else None
    band = anchor.get("report_band") if isinstance(anchor, Mapping) else None
    if not name or not band or len(band) != 2:
        return None
    level = safe_float(structure_levels(bars).get(str(name)))
    report_low, report_high = safe_float(band[0]), safe_float(band[1])
    offset = anchor.get("offset_pct")
    half = anchor.get("half_width_pct")
    if level is None or report_low is None or report_high is None or offset is None or half is None:
        return None
    mid = level * (1.0 + float(offset) / 100.0)
    low = mid * (1.0 - float(half) / 100.0)
    high = mid * (1.0 + float(half) / 100.0)
    floor = report_low * (1.0 - clamp_pct / 100.0)
    ceiling = report_high * (1.0 + clamp_pct / 100.0)
    clamped = low < floor or high > ceiling
    # Slide (not shrink) the band to the clamp boundary when the anchor drifted
    # far away, so the band keeps the report's width.
    width = high - low
    if high > ceiling:
        high, low = ceiling, max(floor, ceiling - width)
    if low < floor:
        low, high = floor, min(ceiling, floor + width)
    return {
        "low": round(low, 4),
        "high": round(high, 4),
        "anchor": name,
        "anchor_value": round(level, 4),
        "clamped": clamped,
    }


def entry_validity_sessions(entry_mode: Optional[str], trading_style: Optional[str], *, anchored: bool) -> int:
    """Fallback lifetime of an unfilled entry plan, in trading sessions."""

    if not anchored or entry_mode not in ENTRY_VALIDITY_SESSIONS:
        return UNANCHORED_VALIDITY_SESSIONS
    by_style = ENTRY_VALIDITY_SESSIONS[entry_mode]
    return int(by_style.get(str(trading_style or ""), by_style["position"]))
