"""Early Impulse Pro: deterministic market-feature evaluator, scanner scoring and risk gates.

All features are computed from supplied quote/price observations. This module does
not fabricate market inputs, subscribe to feeds, or place broker orders.
"""
from __future__ import annotations

from math import isfinite
from typing import Any, Mapping, Sequence

from app.scanner.early_impulse_option_context import (
    build_option_pair_context, option_context_diagnostics,
)

WEIGHTS = {"absorption": 30, "synthetic_spot": 20, "failed_auction": 15, "market_impact": 20, "cross_instrument": 15}
GRADE_THRESHOLDS = {"A": 85, "B": 75, "WATCH": 65}
TRADE_THRESHOLD = 75


def _number(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        out = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return out if isfinite(out) else None


def _clamp(value: float, low: float = 0.0, high: float = 1.0) -> float:
    return max(low, min(high, value))


def _score(value: Any) -> int:
    numeric = _number(value)
    return int(round(numeric * 100)) if numeric is not None and 0 <= numeric <= 1 else 0


def _direction_from_sign(value: float, epsilon: float = 1e-9) -> str:
    return "BUY" if value > epsilon else "SELL" if value < -epsilon else "NEUTRAL"


def _price_series(values: Any) -> tuple[list[float], bool]:
    """Validate a chronological price series without compressing missing samples."""
    if not isinstance(values, Sequence) or isinstance(values, (str, bytes)) or not values:
        return [], False
    parsed = [_number(value) for value in values]
    if any(value is None or value <= 0 for value in parsed):
        return [], False
    return [float(value) for value in parsed], True


def _valid_prices(values: Any) -> list[float]:
    # Compatibility helper: an invalid member invalidates the entire series.
    return _price_series(values)[0]


def _normalized_range_position(price: float, low: float, high: float) -> float:
    if high <= low:
        return 0.5
    return _clamp((price - low) / (high - low))


def evaluate_early_impulse(snapshot: Mapping[str, Any]) -> dict[str, Any]:
    """Score normalized engine confidence (0..1) and enforce mandatory gates."""
    raw = snapshot.get("engines") if isinstance(snapshot.get("engines"), Mapping) else {}
    components = {key: _score(raw.get(key)) for key in WEIGHTS}
    weighted = round(sum(components[key] * weight / 100 for key, weight in WEIGHTS.items()))
    direction = str(snapshot.get("direction", "NEUTRAL")).upper()
    if direction not in {"BUY", "SELL", "NEUTRAL"}:
        direction = "NEUTRAL"
    gates = {
        "data_valid": snapshot.get("data_valid") is True,
        "spread_ok": snapshot.get("spread_ok") is True,
        "entry_not_extended": snapshot.get("entry_not_extended") is True,
        "invalidation_defined": snapshot.get("invalidation_defined") is True,
        "no_strong_opposite": snapshot.get("no_strong_opposite") is True,
    }
    passed = all(gates.values())
    grade = "A" if weighted >= 85 else "B" if weighted >= 75 else "WATCH" if weighted >= 65 else "REJECT"
    eligible = passed and direction in {"BUY", "SELL"} and weighted >= TRADE_THRESHOLD
    reasons = [key.upper() for key, ok in gates.items() if not ok]
    if direction == "NEUTRAL":
        reasons.append("NO_DIRECTION")
    if weighted < TRADE_THRESHOLD:
        reasons.append("SCORE_BELOW_TRADE_THRESHOLD")
    return {
        "strategy": "EARLY_IMPULSE_PRO", "direction": direction, "score": weighted,
        "grade": grade, "eligible": eligible, "components": components,
        "weights": dict(WEIGHTS), "gates": gates, "rejection_reasons": reasons,
        "mode": "SCANNER_ONLY", "order_routing_enabled": False,
    }


def _evaluate_absorption_engine(
    prices: list[float], price_series_valid: bool, bid_qty: float | None,
    ask_qty: float | None,
) -> tuple[float, str, float, bool, float]:
    """Evaluate depth-backed absorption without inventing missing depth."""
    price_move = (prices[-1] - prices[0]) / prices[0] if len(prices) >= 2 else 0.0
    depth_valid = (
        bid_qty is not None and ask_qty is not None
        and bid_qty >= 0 and ask_qty >= 0 and bid_qty + ask_qty > 0
    )
    imbalance = ((bid_qty - ask_qty) / (bid_qty + ask_qty)) if depth_valid else 0.0
    response = price_move * 10000
    confidence = (
        _clamp(abs(imbalance) * 0.65 + min(abs(response), 8) / 8 * 0.35)
        if depth_valid and price_series_valid else 0.0
    )
    direction = (
        _direction_from_sign(imbalance if abs(imbalance) >= 0.08 else price_move)
        if depth_valid and price_series_valid else "NEUTRAL"
    )
    return confidence, direction, imbalance, depth_valid, price_move


def _evaluate_synthetic_spot_engine(
    fut: list[float], spot: list[float], future_series_valid: bool,
    spot_series_valid: bool,
) -> tuple[bool, float, str, float]:
    """Evaluate synchronized future/spot basis and lead-lag evidence."""
    valid = future_series_valid and spot_series_valid and len(fut) == len(spot)
    basis_change, direction, confidence = 0.0, "NEUTRAL", 0.0
    if valid and len(fut) >= 2:
        basis0, basis1 = fut[0] - spot[0], fut[-1] - spot[-1]
        basis_change = basis1 - basis0
        fut_move = (fut[-1] - fut[0]) / fut[0]
        spot_move = (spot[-1] - spot[0]) / spot[0]
        lead_lag = fut_move - spot_move
        direction = _direction_from_sign(fut_move + spot_move)
        confidence = _clamp(abs(lead_lag) * 5000 + min(abs(fut_move + spot_move) * 10000, 1) * 0.5)
    return valid, basis_change, direction, confidence


def _evaluate_failed_auction_engine(
    prices: list[float], reference_high: float | None, reference_low: float | None,
) -> tuple[str, float]:
    """Evaluate rejection at explicit auction levels only."""
    direction, confidence = "NEUTRAL", 0.0
    if len(prices) >= 3 and reference_high is not None and reference_low is not None and reference_high > reference_low:
        last, prior = prices[-1], prices[-2]
        if prior > reference_high and reference_low < last < reference_high:
            direction, confidence = "SELL", _clamp((prior - last) / max(prior - reference_low, 1e-9) * 4)
        elif prior < reference_low and reference_low < last < reference_high:
            direction, confidence = "BUY", _clamp((last - prior) / max(reference_high - prior, 1e-9) * 4)
    return direction, confidence


def _evaluate_market_impact_engine(
    prices: list[float], price_series_valid: bool, volumes: list[float | None],
    elapsed_seconds: float | None = None,
) -> tuple[bool, float, str, float]:
    """Evaluate price impact only against a complete paired volume series."""
    valid = (
        price_series_valid and len(prices) >= 2 and len(volumes) == len(prices)
        and all(value is not None and value >= 0 for value in volumes)
    )
    price_move = (prices[-1] - prices[0]) / prices[0] if len(prices) >= 2 else 0.0
    total_volume = sum(float(value) for value in volumes) if valid else 0.0
    direction = _direction_from_sign(price_move) if valid and total_volume > 0 else "NEUTRAL"
    confidence = 0.0
    if valid and total_volume > 0:
        # Legacy standalone calls use sample count; the production elapsed
        # window uses units/second independent of quote cadence.
        denominator = elapsed_seconds if elapsed_seconds is not None and elapsed_seconds > 0 else len(prices)
        confidence = _clamp(abs(price_move) * 10000 / max(total_volume / denominator, 1) * 100)
    return valid, total_volume, direction, confidence


def _evaluate_cross_instrument_engine(
    values: Any, absorption_direction: str,
) -> tuple[bool, str, float, bool]:
    """Evaluate synchronized cross-instrument agreement and conflict penalty."""
    prices, valid = _price_series(values)
    moves = [((prices[i] - prices[i - 1]) / prices[i - 1]) for i in range(1, len(prices))] if valid and len(prices) >= 2 else []
    direction = _direction_from_sign(sum(moves)) if moves else "NEUTRAL"
    confidence = _clamp(abs(sum(moves)) * 10000) if moves else 0.0
    conflict = direction != "NEUTRAL" and absorption_direction != "NEUTRAL" and direction != absorption_direction
    if conflict:
        confidence *= 0.25
    return valid, direction, confidence, conflict


def evaluate_option_evidence(snapshot: Mapping[str, Any], *, latest_available: bool = False):
    """Reuse exact option identity and quote validation without weighted engines."""
    option_rows = snapshot.get("option_quotes", ())
    raw_option_max_age = _number(snapshot.get("option_max_age_seconds"))
    option_max_age = 2.0 if raw_option_max_age is None else raw_option_max_age
    option_pairs: dict[tuple[str, float, str, str], dict[str, Mapping[str, Any]]] = {}
    invalid_option_pairs: set[tuple[str, float, str, str]] = set()
    now_received = _number(snapshot.get("option_now_received_ns"))
    now_exchange = _number(snapshot.get("option_now_exchange_ns"))
    selected_underlying = str(snapshot.get("option_underlying") or "").upper()
    for row in option_rows if isinstance(option_rows, (list, tuple)) else ():
        if not isinstance(row, Mapping):
            continue
        side = str(row.get("option_type") or "").upper()
        underlying = str(row.get("underlying") or "").upper()
        expiry = str(row.get("expiry") or "")
        expiry_type = str(row.get("expiry_type") or "").strip().upper()
        strike = _number(row.get("strike"))
        received = _number(row.get("received_at_monotonic_ns"))
        exchanged = _number(row.get("exchange_timestamp_ns"))
        if side not in {"CE", "PE"} or underlying not in {"NIFTY", "BANKNIFTY"} or (selected_underlying and underlying != selected_underlying) or not expiry or not expiry_type or strike is None or (not latest_available and (received is None or exchanged is None)):
            continue
        if not latest_available and (
            now_received is None or now_received < received
            or (now_received - received) / 1e9 > option_max_age
            or now_exchange is None or now_exchange < exchanged
            or (now_exchange - exchanged) / 1e9 > option_max_age
        ):
            continue
        pair_key = (underlying, strike, expiry, expiry_type)
        # Standalone evaluation must enforce the same quote-quality contract
        # as the live cache: valid LTP, complete non-crossed BBO and usable
        # displayed depth on each option leg.
        ltp, leg_bid, leg_ask = (_number(row.get(name)) for name in ("ltp", "bid", "ask"))
        leg_bid_qty, leg_ask_qty = (_number(row.get(name)) for name in ("bid_qty", "ask_qty"))
        if (
            ltp is None or ltp <= 0 or leg_bid is None or leg_bid <= 0
            or leg_ask is None or leg_ask <= 0 or leg_bid > leg_ask
            or leg_bid_qty is None or leg_bid_qty < 0
            or leg_ask_qty is None or leg_ask_qty < 0
            or leg_bid_qty + leg_ask_qty <= 0
        ):
            invalid_option_pairs.add(pair_key)
            continue
        pair_rows = option_pairs.setdefault(pair_key, {})
        if side in pair_rows:
            # Duplicate CE or PE records are ambiguous; never let list order
            # choose which contract contributes to confirmation.
            invalid_option_pairs.add(pair_key)
            pair_rows.pop(side, None)
            continue
        if pair_key not in invalid_option_pairs:
            pair_rows[side] = row
    raw_option_max_skew_ms = _number(snapshot.get("option_max_skew_ms"))
    option_max_skew_ms = 500.0 if raw_option_max_skew_ms is None else raw_option_max_skew_ms
    # Invalid negative limits must not silently widen the acceptance window.
    # A negative value makes every candidate pair fail the skew comparison.
    option_max_skew_ns = int(option_max_skew_ms * 1_000_000)

    def valid_synchronized_pair(pair: Mapping[str, Mapping[str, Any]]) -> bool:
        ce, pe = pair["CE"], pair["PE"]
        if latest_available:
            # Provenance, not clock proximity, identifies the same lifecycle.
            for field in ("feed_epoch", "consumer_generation"):
                if field in ce or field in pe:
                    if (type(ce.get(field)) is not int or type(pe.get(field)) is not int
                            or ce[field] != pe[field]):
                        return False
            return True
        ce_received = ce.get("received_at_monotonic_ns")
        pe_received = pe.get("received_at_monotonic_ns")
        ce_exchange = ce.get("exchange_timestamp_ns")
        pe_exchange = pe.get("exchange_timestamp_ns")
        timestamps = (ce_received, pe_received, ce_exchange, pe_exchange)
        if any(not isinstance(value, int) or isinstance(value, bool) or value <= 0 for value in timestamps):
            return False
        return (
            abs(ce_received - pe_received) <= option_max_skew_ns
            and abs(ce_exchange - pe_exchange) <= option_max_skew_ns
        )

    # The live runner supplies the receive timestamp of the synchronized
    # spot/future/cross frame. When present, both option legs must be close to
    # that exact frame as well as close to one another. This prevents a fresh
    # CE/PE pair from a different market moment being attached to a newer frame.
    raw_option_frame_received_ns = snapshot.get("option_frame_received_ns")
    option_frame_received_ns = (
        raw_option_frame_received_ns
        if isinstance(raw_option_frame_received_ns, int)
        and not isinstance(raw_option_frame_received_ns, bool)
        and raw_option_frame_received_ns > 0
        else None
    )
    option_frame_alignment_checked = "option_frame_received_ns" in snapshot
    def pair_matches_frame(pair: Mapping[str, Mapping[str, Any]]) -> bool:
        if latest_available or not option_frame_alignment_checked:
            return True  # Backward-compatible standalone evaluation.
        if option_frame_received_ns is None:
            return False
        return all(
            abs(int(pair[side]["received_at_monotonic_ns"]) - option_frame_received_ns)
            <= option_max_skew_ns
            for side in ("CE", "PE")
        )

    # The standalone evaluator repeats the pair-skew check instead of relying
    # solely on the live runner. Live callers additionally bind both legs to
    # the synchronized underlying frame; absent or invalid frame time fails closed.
    complete_pairs = [
        pair
        for key, pair in option_pairs.items()
        if key not in invalid_option_pairs
        and set(pair) == {"CE", "PE"}
        and valid_synchronized_pair(pair)
        and pair_matches_frame(pair)
    ]
    option_imbalance = None
    option_confirmation = "UNAVAILABLE"
    option_confidence = 0.0
    option_spread_ok = False
    option_volume_delta = None
    option_oi_delta = None
    option_flow_direction = "UNAVAILABLE"
    # The live adapter selects exactly one ATM pair from the active Shared
    # Runner universe. A standalone caller that supplies multiple complete
    # identities is ambiguous: freshness alone cannot prove which strike is
    # the intended ATM contract, so fail closed instead of choosing one.
    pair = complete_pairs[0] if len(complete_pairs) == 1 else None
    if pair is not None:
        ce, pe = pair["CE"], pair["PE"]
    option_context = build_option_pair_context(
        pair,
        frame_received_ns=option_frame_received_ns,
        timestamps_required=not latest_available,
        unavailable_reason=(
            "OPTION_PAIR_AMBIGUOUS"
            if len(complete_pairs) > 1
            else "OPTION_PAIR_FRAME_MISALIGNED"
            if option_frame_alignment_checked
            else "OPTION_PAIR_UNAVAILABLE"
        ),
    )
    # All five engine slots receive the exact same immutable context object.
    # Scoring remains evidence-specific: option data is not fabricated into
    # synthetic-spot, failed-auction, or cross-instrument evidence.
    engine_option_contexts = {
        name: option_context for name in (
            "absorption", "synthetic_spot", "failed_auction",
            "market_impact", "cross_instrument",
        )
    }
    if pair is not None:
        # CE and PE have opposite directional exposure. Adding their displayed
        # bid/ask quantities together destroys that distinction and can label
        # two call/put bid-heavy books as bullish. Require complementary pressure:
        # CE bid-heavy + PE ask-heavy => BUY; the reverse => SELL.
        ce_bid, ce_ask, pe_bid, pe_ask = (
            _number(ce.get("bid_qty")), _number(ce.get("ask_qty")),
            _number(pe.get("bid_qty")), _number(pe.get("ask_qty")),
        )
        spreads = []
        for row in (ce, pe):
            px, b, a = _number(row.get("ltp")), _number(row.get("bid")), _number(row.get("ask"))
            if px is not None and px > 0 and b is not None and a is not None and 0 < b <= a:
                spreads.append((a - b) / px * 100)
        option_spread_ok = len(spreads) == 2 and max(spreads) <= 1.0
        if all(value is not None and value >= 0 for value in (ce_bid, ce_ask, pe_bid, pe_ask)):
            ce_total, pe_total = ce_bid + ce_ask, pe_bid + pe_ask
            if ce_total > 0 and pe_total > 0:
                ce_imbalance = (ce_bid - ce_ask) / ce_total
                pe_imbalance = (pe_bid - pe_ask) / pe_total
                # A complete, liquid pair is still only corroborating evidence;
                # one-sided or contradictory books remain unavailable/neutral.
                if option_spread_ok and ce_imbalance >= 0.08 and pe_imbalance <= -0.08:
                    option_confirmation = "BUY"
                    option_imbalance = min(abs(ce_imbalance), abs(pe_imbalance))
                elif option_spread_ok and ce_imbalance <= -0.08 and pe_imbalance >= 0.08:
                    option_confirmation = "SELL"
                    option_imbalance = -min(abs(ce_imbalance), abs(pe_imbalance))
                if option_imbalance is not None:
                    option_confidence = _clamp(abs(option_imbalance))
        volume_values = [_number(ce.get("volume_delta")), _number(pe.get("volume_delta"))]
        oi_values = [_number(ce.get("oi_delta")), _number(pe.get("oi_delta"))]
        if all(value is not None and value >= 0 for value in volume_values):
            option_volume_delta = sum(volume_values)
        if all(value is not None for value in oi_values):
            option_oi_delta = sum(oi_values)
        if option_volume_delta is not None and option_volume_delta > 0 and option_oi_delta is not None:
            option_flow_direction = "NET_OI_INCREASE" if option_oi_delta > 0 else "NET_OI_DECREASE" if option_oi_delta < 0 else "VOLUME_ONLY"
    return (option_confirmation, option_imbalance, option_confidence, option_spread_ok, option_volume_delta, option_oi_delta, option_flow_direction, pair, option_context, engine_option_contexts, option_frame_alignment_checked)


def confirmation_option_features(snapshot: Mapping[str, Any]) -> dict[str, Any]:
    """Small standalone option corroboration payload for confirmation-only admission."""
    (option_confirmation, option_imbalance, option_confidence, option_spread_ok, option_volume_delta, option_oi_delta, option_flow_direction, pair, option_context, engine_option_contexts, option_frame_alignment_checked) = evaluate_option_evidence(snapshot, latest_available=True)
    from .early_impulse_option_record import paired_premium_shift
    premium_shift = paired_premium_shift(pair) if option_spread_ok else {"state":"UNAVAILABLE","direction":None}
    return {"option_confirmation": option_confirmation,
            "option_premium_shift": premium_shift,
            "option_depth_imbalance": round(option_imbalance, 4) if option_imbalance is not None else None,
            "option_pair_available": pair is not None,
            "option_pair_spread_ok": option_spread_ok,
            "option_frame_alignment_checked": option_frame_alignment_checked,
            "option_pair_frame_alignment_checked": option_frame_alignment_checked,
            "option_pair_frame_aligned": (pair is not None) if option_frame_alignment_checked else None,
            "option_rejection_reasons": dict(snapshot.get("option_rejection_reasons") or {}),
            "option_volume_delta": option_volume_delta, "option_oi_delta": option_oi_delta,
            "option_flow": option_flow_direction,
            "option_pair_context": option_context_diagnostics(option_context)}


def evaluate_market_features(snapshot: Mapping[str, Any], *, latest_available: bool = False,
                             futures_pressure=None, use_futures_intelligence: bool = False) -> dict[str, Any]:
    """Calculate the five signal engines from quote history and synchronized instruments.

    Expected fields:
      prices: chronological positive LTP list; volumes: same-length volume deltas
      bid_qty, ask_qty: current displayed depth; future_prices, spot_prices:
      synchronized chronological series; reference_high/low: auction levels.
      current_price, bid, ask, quote_age_seconds, feed_ready, cross_prices:
      other synchronized instruments (e.g. confirming indices).
    Missing/invalid evidence makes relevant engines neutral and gates fail closed.
    """
    prices, price_series_valid = _price_series(snapshot.get("prices", []))
    raw_volumes = snapshot.get("volumes", [])
    volumes = [_number(v) for v in raw_volumes] if isinstance(raw_volumes, Sequence) and not isinstance(raw_volumes, (str, bytes)) else []
    raw_current = snapshot.get("current_price")
    current = _number(raw_current) if raw_current is not None else (prices[-1] if prices else None)
    current_valid = current is not None and current > 0
    bid, ask = _number(snapshot.get("bid")), _number(snapshot.get("ask"))
    bid_qty, ask_qty = _number(snapshot.get("bid_qty")), _number(snapshot.get("ask_qty"))
    execution_prices, execution_valid = _price_series(snapshot.get("execution_prices", prices))
    impact_prices, impact_valid = _price_series(snapshot.get("impact_prices", execution_prices))
    quote_reference = _number(snapshot.get("quote_reference_price", current))
    # Engine 1: depth-backed absorption.
    absorption_raw, absorption_dir, imbalance, depth_valid, price_move = _evaluate_absorption_engine(
        execution_prices, execution_valid, bid_qty, ask_qty,
    )

    fut, future_series_valid = _price_series(snapshot.get("future_prices", []))
    spot, spot_series_valid = _price_series(snapshot.get("spot_prices", []))
    # Engine 2: synchronized future/spot basis and lead-lag.
    future_spot_series_valid, basis_change, basis_dir, synthetic_confidence = _evaluate_synthetic_spot_engine(
        fut, spot, future_series_valid, spot_series_valid,
    )

    # Failed auction/rejection: close near one edge then reverse inside the prior
    # range. No auction signal without explicit levels and at least 3 prices.
    ref_high, ref_low = _number(snapshot.get("reference_high")), _number(snapshot.get("reference_low"))
    failed_dir, failed_score = _evaluate_failed_auction_engine(prices, ref_high, ref_low)

    # Market impact: directional move per unit volume, capped and normalized.
    # Market impact needs a complete, nonnegative volume-delta series paired
    # one-to-one with the price samples. Partial counters are not zero volume.
    # Engine 4: price impact requires a complete volume-delta series.
    volume_series_valid, total_vol, impact_dir, impact_conf = _evaluate_market_impact_engine(
        impact_prices, impact_valid, volumes, None if latest_available else _number(snapshot.get("impact_elapsed_seconds")),
    )

    # Cross-instrument: direction must agree across at least one independent,
    # synchronized symbol; otherwise score zero or penalize conflict.
    # Optional ATM option confirmation. Only a complete, fresh CE/PE pair
    # with identical underlying/strike/expiry may influence the signal.
    (option_confirmation, option_imbalance, option_confidence, option_spread_ok, option_volume_delta, option_oi_delta, option_flow_direction, pair, option_context, engine_option_contexts, option_frame_alignment_checked) = evaluate_option_evidence(snapshot, latest_available=latest_available)
    # Engine 5: independent synchronized cross-instrument confirmation.
    cross_series_valid, cross_dir, cross_conf, cross_conflict = _evaluate_cross_instrument_engine(
        snapshot.get("cross_prices", []), absorption_dir,
    )

    engines = {
        "absorption": absorption_raw,
        "synthetic_spot": synthetic_confidence,
        "failed_auction": failed_score,
        "market_impact": impact_conf,
        "cross_instrument": cross_conf,
    }
    directional_votes = [d for d in (absorption_dir, basis_dir, failed_dir, impact_dir, cross_dir) if d in {"BUY", "SELL"}]
    buys, sells = directional_votes.count("BUY"), directional_votes.count("SELL")
    # Two or more independent votes on each side indicate a material conflict.
    # Do not let a narrow majority turn contradictory evidence into a direction.
    opposite = buys >= 2 and sells >= 2
    direction = (
        "NEUTRAL" if not price_series_valid or opposite or buys == sells
        else "BUY" if buys > sells else "SELL"
    )

    # Option data is corroboration only: it may adjust a component only when
    # it agrees with the independently derived underlying direction. A
    # contradictory option pair must not raise or lower trade eligibility.
    if option_confirmation in {"BUY", "SELL"} and option_confirmation == direction:
        if option_confirmation == absorption_dir:
            engines["absorption"] = _clamp(engines["absorption"] * 0.8 + option_confidence * 0.2)
        # Option liquidity can corroborate market impact only when its
        # direction also agrees with the underlying volume-derived direction.
        if (
            option_confirmation == impact_dir
            and option_spread_ok and volume_series_valid and total_vol > 0
        ):
            engines["market_impact"] = _clamp(engines["market_impact"] * 0.9 + option_confidence * 0.1)

    spread_pct = ((ask - bid) / quote_reference * 100) if quote_reference is not None and quote_reference > 0 and bid is not None and ask is not None and 0 < bid <= ask else None
    age = _number(snapshot.get("quote_age_seconds"))
    data_valid = ((snapshot.get("feed_ready") is True or snapshot.get("feed_authenticated") is True) and (latest_available or (age is not None and 0 <= age <= 2.0)) and price_series_valid and len(prices) >= 3 and current_valid)
    spread_ok = spread_pct is not None and spread_pct <= 0.15
    recent_high, recent_low = (max(prices[-10:]), min(prices[-10:])) if prices else (None, None)
    if "entry_reference_high" in snapshot or "entry_reference_low" in snapshot:
        # Production uses a fixed elapsed-time structure rather than the
        # last ten irregularly spaced observations.
        high, low = _number(snapshot.get("entry_reference_high")), _number(snapshot.get("entry_reference_low"))
        recent_high, recent_low = (high, low) if high is not None and low is not None and 0 < low <= high else (None, None)
    extension = ((current - recent_low) / max(recent_high - recent_low, 1e-9)) if current_valid and recent_high and recent_low else 0.5
    entry_not_extended = (extension <= 0.85 if direction == "BUY" else extension >= 0.15 if direction == "SELL" else False)
    invalidation = (recent_low if direction == "BUY" else recent_high if direction == "SELL" else None)
    # A defined stop must be on the loss side of entry. Equality (zero risk
    # distance) or a stop on the profitable side is not a valid trade setup.
    risk_distance = (
        current - invalidation if direction == "BUY" and current_valid and invalidation is not None
        else invalidation - current if direction == "SELL" and current_valid and invalidation is not None
        else None
    )
    invalidation_valid = risk_distance is not None and isfinite(risk_distance) and risk_distance > 0
    engine_directions = dict(zip(WEIGHTS, (absorption_dir, basis_dir, failed_dir, impact_dir, cross_dir)))
    directional_engines = {name: confidence if direction != "NEUTRAL" and engine_directions[name] == direction else 0.0
                           for name, confidence in engines.items()}
    gates_input = {
        "engines": directional_engines, "direction": direction, "data_valid": data_valid,
        "spread_ok": spread_ok, "entry_not_extended": entry_not_extended,
        "invalidation_defined": invalidation_valid,
        "no_strong_opposite": not opposite,
    }
    result = evaluate_early_impulse(gates_input)
    if latest_available and use_futures_intelligence:
        from .early_impulse_futures_intelligence import apply_pressure_decision
        result = apply_pressure_decision(result, futures_pressure)
    result.update({
        "features": {"price_move_pct": round(price_move * 100, 5),
            "execution_price_series_valid": execution_valid,
            "impact_price_series_valid": impact_valid,
            "impact_total_volume": total_vol,
            "auction_reference_high": ref_high, "auction_reference_low": ref_low,
            "engine_directions": engine_directions,
            "raw_engine_confidences": engines, "depth_imbalance": round(imbalance, 4),
            "price_series_valid": price_series_valid,
            "future_spot_series_valid": future_spot_series_valid,
            "cross_series_valid": cross_series_valid,
            "depth_valid": depth_valid, "volume_series_valid": volume_series_valid,
            "basis_change": round(basis_change, 4), "spread_pct": round(spread_pct, 5) if spread_pct is not None else None,
            "cross_direction": cross_dir, "cross_direction_conflict": cross_conflict,
            "directional_vote_counts": {"buy": buys, "sell": sells},
            "auction_rejection_direction": failed_dir,
            "option_confirmation": option_confirmation,
            "option_depth_imbalance": round(option_imbalance, 4) if option_imbalance is not None else None,
            "option_pair_available": pair is not None,
            "option_frame_alignment_checked": option_frame_alignment_checked,
            "option_pair_frame_alignment_checked": option_frame_alignment_checked,
            "option_pair_frame_aligned": (pair is not None) if option_frame_alignment_checked else None,
            "option_pair_spread_ok": option_spread_ok,
            "option_rejection_reasons": dict(snapshot.get("option_rejection_reasons") or {}),
            "option_volume_delta": option_volume_delta, "option_oi_delta": option_oi_delta,
            "option_flow": option_flow_direction,
            "option_pair_context": option_context_diagnostics(option_context),
            "engine_option_contexts": {
                name: option_context_diagnostics(context)
                for name, context in engine_option_contexts.items()
            }},
        "entry": current if result["eligible"] else None,
        "invalidation": invalidation if result["eligible"] else None,
        "target_1": (current + (current - invalidation) if direction == "BUY" else current - (invalidation - current)) if result["eligible"] and invalidation is not None else None,
        "risk_distance": risk_distance if result["eligible"] else None,
        "risk_reward": 1.0 if result["eligible"] else None,
        "data_valid": data_valid,
    })
    return result

