"""Opt-in offline research collector, never a live decision engine.

Records candidates qualified by existing rules before publication ranking.
Does not enumerate condition-failed setups or infer missed market moves.
Outcome observations are source-ordered and strictly after decision time.
"""
from collections import Counter
from math import isfinite
from .research_features import accepted_signal_features
from .research_labels import DirectionalLabelPolicy

HORIZONS = (1, 3, 5, 15, 30)
MAX_CANDIDATES = 20_000
NS = 10**9


def _key(candidate):
    return (candidate.strategy, candidate.underlying, candidate.expiry,
            candidate.strike, candidate.direction, candidate.option_type)


class QualifiedSetupResearch:
    def __init__(self, *, max_candidates=MAX_CANDIDATES, label_policy=None):
        if type(max_candidates) is not int or not 1 <= max_candidates <= MAX_CANDIDATES:
            raise ValueError("invalid qualified research limit")
        self.label_policy = DirectionalLabelPolicy(label_policy) if label_policy is not None else None
        self.limit = max_candidates
        self.rows = []
        self.active = {"NIFTY": [], "BANKNIFTY": []}
        self.counts = Counter()
        self._last_spot = {"NIFTY": 0, "BANKNIFTY": 0}

    def observe(self, *, qualified, selected, persisted, conflicts, conflict_records,
                publication_block, structure, futures_shadow, futures_directional,
                now_ns, spot_price, spot_timestamp_ns):
        if len(self.rows) + len(qualified) > self.limit:
            raise ValueError("qualified research limit exceeded; no partial dataset returned")
        if not qualified:
            return
        all_keys = [_key(c) for c in qualified]
        selected_keys = [_key(c) for c in selected]
        if (len(set(all_keys)) != len(all_keys) or len(set(selected_keys)) != len(selected_keys)
                or not set(selected_keys) <= set(all_keys)):
            raise ValueError("ambiguous qualified setup identity")
        if conflicts:
            if persisted or len(conflict_records) != len(selected) or list(conflicts) != list(selected):
                raise ValueError("inconsistent conflict research records")
            decisions = {k: ("CONFLICT", "OPPOSING_QUALIFIED_PRESSURE", None)
                         for k in selected_keys}
        else:
            if conflict_records or len(persisted) != len(selected):
                raise ValueError("inconsistent publication research records")
            decisions = {k: ("ACCEPTED" if result.get("accepted") else "STORE_REJECTED",
                             None if result.get("accepted") else str(result.get("reason") or "UNKNOWN"),
                             result.get("event_id") if result.get("accepted") else None)
                         for k, result in zip(selected_keys, persisted)}
        eligible_reference = (
            structure.get("quality") in {"OBSERVED", "WARMING"}
            and type(spot_timestamp_ns) is int and 0 < spot_timestamp_ns <= now_ns
            and type(spot_price) in (int, float) and isfinite(spot_price) and spot_price > 0
            and structure.get("spot") == spot_price and structure.get("spot_timestamp_ns") == spot_timestamp_ns
            and publication_block in (None, "FUTURES_DIRECTION_CONFLICT"))
        for candidate, key in zip(qualified, all_keys):
            if key in decisions:
                decision, reason, event_id = decisions[key]
            elif publication_block:
                decision, reason, event_id = "PUBLICATION_BLOCKED", publication_block, None
            else:
                decision, reason, event_id = "RANKED_OUT", "NOT_SELECTED_FOR_PUBLICATION", None
            metadata = {**candidate.metadata, "market_structure": structure,
                        "futures_positioning_shadow": futures_shadow,
                        "futures_directional_alignment": futures_directional[candidate.direction]}
            feature_input = {"strategy": candidate.strategy, "direction": candidate.direction,
                "spot": candidate.spot, "strike": candidate.strike,
                "iv_change_points": candidate.iv_change_points, "volume_ratio": candidate.volume_ratio,
                "metadata": metadata}
            row = {"candidate_id": len(self.rows)+1, "underlying": candidate.underlying,
                   "expiry": candidate.expiry, "strategy": candidate.strategy,
                   "direction": candidate.direction, "strike": candidate.strike,
                   "option_type": candidate.option_type, "decision_ns": now_ns,
                   "candidate_spot": candidate.spot,
                   "reference_spot": spot_price if eligible_reference else None,
                   "reference_source_ns": spot_timestamp_ns if eligible_reference else None,
                   "decision": decision, "decision_reason": reason, "accepted_event_id": event_id,
                   "features": accepted_signal_features(feature_input), "outcomes": {},
                   "observations": 0, "first_nonflat_direction": None,
                   "outcome_status": "INCOMPLETE" if eligible_reference else "REFERENCE_UNAVAILABLE"}
            self.rows.append(row)
            self.counts[decision] += 1
            label = self.label_policy.start(candidate.underlying) if self.label_policy else None
            if label is not None:
                row["directional_labels"] = label.result()
            if eligible_reference:
                self.active[candidate.underlying].append({
                    "row": row, "mfe": 0.0, "mae": 0.0, "label": label})

    def advance(self, symbol, spot):
        stamp = spot.timestamp_ns
        if stamp <= self._last_spot[symbol]:
            return
        self._last_spot[symbol] = stamp
        remaining = []
        for pending in self.active[symbol]:
            row = pending["row"]
            # A delayed pre-decision observation cannot label a future outcome.
            if stamp <= row["decision_ns"]:
                remaining.append(pending)
                continue
            side = 1 if row["direction"] == "BULLISH" else -1
            move = (spot.price-row["reference_spot"])*side
            pending["mfe"] = max(pending["mfe"], move)
            pending["mae"] = max(pending["mae"], -move)
            row["observations"] += 1
            if pending["label"] is not None:
                pending["label"].observe(signed_bps=move*10000/row["reference_spot"],source_ns=stamp)
                row["directional_labels"] = pending["label"].result()
            if row["first_nonflat_direction"] is None and move != 0:
                row["first_nonflat_direction"] = "FAVORABLE" if move > 0 else "ADVERSE"
            count = row["observations"]
            if count in HORIZONS:
                scale = 10_000/row["reference_spot"]
                row["outcomes"][str(count)] = {
                    "signed_move_bps": round(move*scale, 8),
                    "mfe_bps": round(pending["mfe"]*scale, 8),
                    "mae_bps": round(pending["mae"]*scale, 8),
                    "source_ns": stamp,
                    "elapsed_seconds": (stamp-row["decision_ns"])/NS}
            if count == HORIZONS[-1]:
                row["outcome_status"] = "COMPLETE"
            else:
                remaining.append(pending)
        self.active[symbol] = remaining

    def report(self):
        result = {"contract": "iv-qualified-setup-research-v1",
                "population": "QUALIFIED_CANDIDATES_BEFORE_PUBLICATION",
                "feature_contract": "iv-accepted-signal-features-v1",
                "condition_failed_candidates_included": False,
                "missed_market_moves_measured": False,
                "live_accuracy_certified": False,
                "horizons_distinct_spot_updates": HORIZONS,
                "decisions": dict(self.counts), "rows": self.rows,
                "outcome_reference": "OBSERVED_SPOT_AT_EVALUATION",
                "training_ready": False}
        if self.label_policy is not None:
            result["directional_label_contract"] = "iv-directional-outcome-labels-v1"
            result["directional_label_policy"] = self.label_policy.manifest()
            result["label_summary"] = {}
            for symbol in self.active:
                labels = [row["directional_labels"] for row in self.rows if row["underlying"]==symbol]
                result["label_summary"][symbol] = {
                    target: {"positive":sum(x[target] is True for x in labels),
                             "negative":sum(x[target] is False for x in labels),
                             "censored":sum(x[target] is None for x in labels)}
                    for target in ("early_adverse_target","strong_move_target")}
        return result
