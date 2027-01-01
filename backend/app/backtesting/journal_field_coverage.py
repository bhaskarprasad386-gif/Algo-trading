"""Field-level evidence for NIFTY/BANKNIFTY archives, not scanner execution.

Single pass; bounded per-token counters and minute bitmaps. Null/missing/invalid
remain distinct; zero is valid for cumulative volume/OI/size but is not an
executable quote. Does not infer active option rosters or native IV from prices.
"""
from collections import Counter
from datetime import date
from math import isfinite

SYMBOLS = ("NIFTY", "BANKNIFTY")
KINDS = ("index", "future", "option")
MAX_TOKENS = 4096

CORE = ("ltp", "exchange_timestamp_ns", "received_at_wall_ns")
DERIVATIVE = ("bid", "ask", "bid_qty", "ask_qty", "volume", "oi", "expiry")
OPTION = ("strike", "option_type", "lot_size")
OPTIONAL = ("open", "high", "low", "close", "tick_size", "expiry_type",
            "provider_sequence_number", "provider_session_id", "received_at_monotonic_ns",
            "journal_received_at_ns", "payload", "iv", "iv_source", "iv_timestamp_ns")
REQUIRED = {"index": CORE, "future": CORE + DERIVATIVE,
            "option": CORE + DERIVATIVE + OPTION}


def _number(v, minimum=0, strict=False):
    try:
        return (type(v) in (int, float) and isfinite(v) and
                (v > minimum if strict else v >= minimum))
    except OverflowError:
        return False


def _valid(field, value):
    if field in ("exchange_timestamp_ns", "received_at_wall_ns", "received_at_monotonic_ns",
                 "journal_received_at_ns", "iv_timestamp_ns", "provider_sequence_number", "lot_size"):
        return type(value) is int and value > 0
    if field in ("volume", "oi"):
        return type(value) is int and value >= 0
    if field in ("bid_qty", "ask_qty"):
        return _number(value)
    if field in ("ltp", "bid", "ask", "strike", "tick_size", "open", "high", "low", "close", "iv"):
        return _number(value, strict=True)
    if field == "expiry":
        try:
            return isinstance(value, str) and date.fromisoformat(value).isoformat() == value
        except ValueError:
            return False
    if field == "option_type":
        return value in ("CE", "PE")
    if field == "payload":
        return isinstance(value, dict) and bool(value)
    return isinstance(value, str) and bool(value.strip())


def _status(payload, field):
    if field not in payload:
        return "missing"
    if payload[field] is None:
        return "null"
    return "valid" if _valid(field, payload[field]) else "invalid"


def _minutes(bitmap):
    return bitmap.bit_count()


class FieldCoverage:
    def __init__(self):
        self.rows = {}
        self.unknown_rows = 0

    def observe(self, key, minute, payload):
        symbol, kind = payload.get("underlying"), payload.get("instrument_type")
        if symbol not in SYMBOLS or kind not in KINDS:
            self.unknown_rows += 1
            return
        identity = (symbol, kind, payload.get("expiry"), payload.get("strike"),
                    payload.get("option_type"))
        if key not in self.rows:
            if len(self.rows) >= MAX_TOKENS:
                raise ValueError("field audit token bound exceeded")
            self.rows[key] = dict(identity=identity, rows=0, row_minutes=0,
                                  complete_minutes=0, complete_rows=0,
                                  crossed_books=0, fields={f: Counter() for f in REQUIRED[kind]+OPTIONAL})
        row = self.rows[key]
        if row["identity"] != identity:
            raise ValueError("conflicting instrument field identity")
        row["rows"] += 1
        row["row_minutes"] |= 1 << minute
        statuses = {f: _status(payload, f) for f in row["fields"]}
        for name, status in statuses.items():
            row["fields"][name][status] += 1
        crossed = kind != "index" and statuses["bid"] == statuses["ask"] == "valid" and payload["bid"] > payload["ask"]
        row["crossed_books"] += int(crossed)
        if not crossed and all(statuses[f] == "valid" for f in REQUIRED[kind]):
            row["complete_rows"] += 1
            row["complete_minutes"] |= 1 << minute

    def finish(self, start, end, session):
        expected = ((1 << end) - 1) ^ ((1 << start) - 1)
        groups = {symbol:{kind:[] for kind in KINDS} for symbol in SYMBOLS}
        instruments = {}
        for key, row in sorted(self.rows.items()):
            symbol, kind, expiry, strike, side = row["identity"]
            groups[symbol][kind].append(key)
            fields = {name: {k: counts[k] for k in ("valid","missing","null","invalid")}
                      for name, counts in row["fields"].items()}
            instruments[key] = dict(underlying=symbol, instrument_type=kind, expiry=expiry,
                                    strike=strike, option_type=side, rows=row["rows"],
                                    observed_minutes=_minutes(row["row_minutes"]),
                                    all_required_valid_rows=row["complete_rows"],
                                    all_required_valid_minutes=_minutes(row["complete_minutes"]),
                                    crossed_books=row["crossed_books"],
                                    required_fields=list(REQUIRED[kind]), fields=fields)
        indices = {}
        for symbol, grouped in groups.items():
            spots = grouped["index"]
            # Calendar month is not contract identity: after monthly expiry,
            # the active future may already expire next month. Do not infer
            # the active roster when multiple unexpired contracts are observed.
            futures = [k for k in grouped["future"]
                       if _valid("expiry", instruments[k]["expiry"])
                       and instruments[k]["expiry"] >= session]
            current_month = [k for k in futures if instruments[k]["expiry"][:7] == session[:7]]
            common = 0
            if len(spots) == len(futures) == 1:
                common = self.rows[spots[0]]["complete_minutes"] & self.rows[futures[0]]["complete_minutes"] & expected
            raw_status = ("MISSING_OR_AMBIGUOUS_CORE_ROSTER" if len(spots) != 1 or len(futures) != 1
                          else "CORE_FIELD_MINUTE_GAPS" if common != expected
                          else "CORE_FIELDS_OBSERVED_EACH_MINUTE")
            options = grouped["option"]
            ce = [k for k in options if instruments[k]["option_type"] == "CE"]
            pe = [k for k in options if instruments[k]["option_type"] == "PE"]
            # Count only observed exact strike/expiry pairs. This is NOT same-
            # timestamp pairing or evidence of the expected active ATM roster.
            pairs = {}
            for k in options:
                entry = instruments[k]
                if not (_valid("expiry", entry["expiry"]) and _valid("strike", entry["strike"])
                        and entry["option_type"] in ("CE", "PE")):
                    continue
                identity = (entry["expiry"], entry["strike"])
                lanes = pairs.setdefault(identity, {"CE": [], "PE": []})
                lanes[entry["option_type"]].append(k)
            pair_minutes = {}
            for (expiry, strike), lanes in pairs.items():
                if len(lanes["CE"]) == len(lanes["PE"]) == 1:
                    minutes = (self.rows[lanes["CE"][0]]["complete_minutes"]
                               & self.rows[lanes["PE"][0]]["complete_minutes"] & expected)
                    by_expiry = pair_minutes.setdefault(expiry, {"observed_strike_pairs":0, "minutes":0})
                    by_expiry["observed_strike_pairs"] += 1
                    by_expiry["minutes"] |= minutes
            pair_summary = {expiry: dict(observed_strike_pairs=item["observed_strike_pairs"],
                                          minutes_with_any_valid_field_pair=_minutes(item["minutes"]))
                            for expiry,item in sorted(pair_minutes.items())}
            scanner = {}
            for name, extra in {
                "vpt-x": "accepted mailbox/arrival lineage and decision history",
                "bi-directional-system": "same VPT-X backend; accepted mailbox and decision history",
                "positioning": "exact active futures roster, scanner decisions and delivery history",
                "early-impulse-pro": "causal active option roster, daily context, scanner decisions and delivery history",
                "volatility-pulse-pro": "native Angel One REST receipts, exact CE/PE roster, IV samples and alerts",
                "custom-alert": "historical rule versions, evaluations and delivery receipts",
            }.items():
                scanner[name] = dict(raw_core_status=raw_status,
                                     additional_evidence_required=extra,
                                     historical_capture_certified=False)
            indices[symbol] = dict(raw_core_status=raw_status, core_common_valid_minutes=_minutes(common),
                                   expected_window_minutes=end-start, spot_tokens=spots,
                                   current_month_future_tokens=current_month, observed_unexpired_future_tokens=futures, option_ce_tokens=ce,
                                   option_pe_tokens=pe, observed_ce_pe_by_expiry=pair_summary,
                                   option_roster_verified=False, scanners=scanner)
        return dict(contract="scanner-raw-field-coverage-v1", instruments=instruments,
                    indices=indices, outside_scope_or_unknown_rows=self.unknown_rows,
                    replay_qualified=False, native_iv_receipts_verified=False,
                    note="Field presence and minute coverage only; no strategy or signal execution.")
