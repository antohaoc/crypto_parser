"""Locked-in 2026 Binance USDT.P CryptoAttack strategy rules & hard stop-filters."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Callable, Iterable, List, Optional, Set

from parser import CexTrackSignal


@dataclass(frozen=True)
class StrategySpec:
    code: str
    name: str
    alert_side: str  # "buying" | "selling"
    direction: str  # "SHORT" | "LONG"
    limit_offset_pct: float  # +2.0 for SHORT above alert price; -4.0 for LONG below
    limit_expiry_min: int
    tp_pct: float
    sl_pct: float
    timeout_min: int
    require_binance_spot: bool
    min_vol_usd: Optional[float] = None
    max_vol_usd: Optional[float] = None
    min_window_min: Optional[float] = None
    max_window_min: Optional[float] = None
    max_abs_price_chg_pct: Optional[float] = None


STRATEGIES = {
    "1A": StrategySpec(
        code="1A",
        name="Buying Limit Short +2% (TP 5% / SL 5%, 3h)",
        alert_side="buying",
        direction="SHORT",
        limit_offset_pct=2.0,
        limit_expiry_min=60,
        tp_pct=5.0,
        sl_pct=5.0,
        timeout_min=180,
        require_binance_spot=True,
        min_vol_usd=1_000_000.0,
        max_vol_usd=10_000_000.0,
    ),
    "1B": StrategySpec(
        code="1B",
        name="Buying Limit Short +3% (TP 6% / SL 5%, 6h)",
        alert_side="buying",
        direction="SHORT",
        limit_offset_pct=3.0,
        limit_expiry_min=60,
        tp_pct=6.0,
        sl_pct=5.0,
        timeout_min=360,
        require_binance_spot=True,
        min_vol_usd=1_000_000.0,
        max_vol_usd=10_000_000.0,
        min_window_min=6.0,
        max_window_min=15.0,
    ),
    "2B": StrategySpec(
        code="2B",
        name="Selling Limit Long -4% (TP 6% / SL 5%, 3h)",
        alert_side="selling",
        direction="LONG",
        limit_offset_pct=-4.0,
        limit_expiry_min=60,
        tp_pct=6.0,
        sl_pct=5.0,
        timeout_min=180,
        require_binance_spot=False,
        min_window_min=6.0,
        max_window_min=15.0,
        max_abs_price_chg_pct=15.0,
    ),
}


@dataclass
class StrategyDecision:
    strategy_code: str
    passed: bool
    direction: str
    limit_price: Optional[float] = None
    tp_price: Optional[float] = None
    sl_price: Optional[float] = None
    expiry_min: int = 60
    timeout_min: int = 180
    badges: List[str] = field(default_factory=list)
    rejection_reasons: List[str] = field(default_factory=list)


@dataclass
class EvaluationResult:
    signal: CexTrackSignal
    passed_decisions: List[StrategyDecision] = field(default_factory=list)
    rejected_decisions: List[StrategyDecision] = field(default_factory=list)
    global_rejection_reasons: List[str] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        return bool(self.passed_decisions)

    @property
    def all_rejection_reasons(self) -> List[str]:
        if self.global_rejection_reasons:
            return list(self.global_rejection_reasons)
        reasons: List[str] = []
        for d in self.rejected_decisions:
            reasons.append(f"{d.strategy_code}: {'; '.join(d.rejection_reasons)}")
        return reasons


def evaluate_signal(
    signal: CexTrackSignal,
    *,
    has_binance_futures: bool,
    has_binance_spot: bool,
    is_duplicate: bool = False,
    enabled_strategies: Optional[Iterable[str]] = None,
    round_price: Optional[Callable[[float], float]] = None,
) -> EvaluationResult:
    """Evaluate a parsed #CEXTrack signal against all enabled 2026 USDT.P strategies."""
    result = EvaluationResult(signal=signal)
    enabled: Set[str] = {
        s.upper() for s in (enabled_strategies if enabled_strategies is not None else STRATEGIES.keys())
    }

    # --- Global hard stop-filters ---
    if signal.exchange.lower() != "binance futures":
        result.global_rejection_reasons.append(f"Non-Futures exchange ({signal.exchange})")
        return result

    if is_duplicate:
        result.global_rejection_reasons.append("Duplicate (symbol, side) within 10 min")
        return result

    if signal.side == "activity":
        result.global_rejection_reasons.append("Side 'activity' disabled (unprofitable on 2026 USDT.P)")
        return result

    if signal.price is None or signal.price <= 0:
        result.global_rejection_reasons.append("Missing or invalid alert price")
        return result

    if not has_binance_futures:
        result.global_rejection_reasons.append(f"Pair {signal.pair} not listed on Binance USDT.P Futures")
        return result

    vol_ratio = signal.vol_ratio_pct
    if vol_ratio is not None and vol_ratio >= 20.0:
        result.global_rejection_reasons.append(f"Vol/Vol24h = {vol_ratio:.1f}% >= 20% (news breakout spike)")
        return result

    rounder = round_price or (lambda p: round(p, 6))

    # --- Per-strategy evaluation ---
    for code, spec in STRATEGIES.items():
        if code not in enabled:
            continue
        if signal.side != spec.alert_side:
            continue

        reasons: List[str] = []

        if spec.require_binance_spot and not has_binance_spot:
            reasons.append("Perp-only (no Binance Spot)")

        if spec.min_vol_usd is not None and signal.vol_usd < spec.min_vol_usd:
            reasons.append(f"Volume ${signal.vol_usd / 1e6:.2f}M < ${spec.min_vol_usd / 1e6:.0f}M")
        if spec.max_vol_usd is not None and signal.vol_usd > spec.max_vol_usd:
            reasons.append(f"Volume ${signal.vol_usd / 1e6:.2f}M > ${spec.max_vol_usd / 1e6:.0f}M")

        if spec.min_window_min is not None and signal.window_min < spec.min_window_min:
            reasons.append(f"Window {signal.window_min:g}m < {spec.min_window_min:g}m (fast spike)")
        if spec.max_window_min is not None and signal.window_min > spec.max_window_min:
            reasons.append(f"Window {signal.window_min:g}m > {spec.max_window_min:g}m")

        if spec.max_abs_price_chg_pct is not None:
            if signal.price_change_pct is None:
                reasons.append("Missing price change %")
            elif abs(signal.price_change_pct) >= spec.max_abs_price_chg_pct:
                reasons.append(f"|dP| {abs(signal.price_change_pct):.2f}% >= {spec.max_abs_price_chg_pct:g}%")

        if reasons:
            result.rejected_decisions.append(
                StrategyDecision(
                    strategy_code=code,
                    passed=False,
                    direction=spec.direction,
                    expiry_min=spec.limit_expiry_min,
                    timeout_min=spec.timeout_min,
                    rejection_reasons=reasons,
                )
            )
            continue

        limit_p = rounder(signal.price * (1.0 + spec.limit_offset_pct / 100.0))
        if spec.direction == "SHORT":
            tp_p = rounder(limit_p * (1.0 - spec.tp_pct / 100.0))
            sl_p = rounder(limit_p * (1.0 + spec.sl_pct / 100.0))
        else:
            tp_p = rounder(limit_p * (1.0 + spec.tp_pct / 100.0))
            sl_p = rounder(limit_p * (1.0 - spec.sl_pct / 100.0))

        badges: List[str] = []
        if code == "1B" and signal.last_ago_hours is not None and signal.last_ago_hours < 6.0:
            badges.append("⭐ Repeat alert <6h (WR 59.5%, PF 1.71)")
        if code == "2B" and has_binance_spot:
            badges.append("⭐ Has Binance Spot (WR 57.8%, PF 1.50)")
        if signal.is_spot_and_perp:
            badges.append("Spot+Perp combo")

        result.passed_decisions.append(
            StrategyDecision(
                strategy_code=code,
                passed=True,
                direction=spec.direction,
                limit_price=limit_p,
                tp_price=tp_p,
                sl_price=sl_p,
                expiry_min=spec.limit_expiry_min,
                timeout_min=spec.timeout_min,
                badges=badges,
            )
        )

    return result
