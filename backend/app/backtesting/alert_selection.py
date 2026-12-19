"""Operator-defined post-replay alert selection.

Conditions filter signals produced by an offline scanner replay. They never
change scanner rules, thresholds, or event processing.
"""
from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from typing import Any, Iterable, Mapping

from .scanner_registry import ReplaySignal

_FIELDS = {"scanner", "session", "timestamp_ns", "instrument", "direction", "pattern"}
_OPERATORS = {"eq", "ne", "in", "not_in", "gt", "gte", "lt", "lte", "contains", "exists"}


@dataclass(frozen=True)
class SignalCondition:
    """One operator-supplied predicate over a signal or metadata field.

    Standard fields are listed in _FIELDS. Additional fields use
    metadata.<key>[.<nested_key>...]. Values are JSON-like scalars/lists.
    """

    field: str
    operator: str
    value: Any


@dataclass(frozen=True)
class AlertSelectionReport:
    matched: int
    total_replayed: int
    match_mode: str
    conditions: tuple[SignalCondition, ...]
    by_scanner: dict[str, int]
    by_session: dict[str, int]
    by_direction: dict[str, int]
    by_pattern: dict[str, int]


def _field_value(signal: ReplaySignal, field: str) -> tuple[bool, Any]:
    if field in _FIELDS:
        return True, getattr(signal, field)
    if not field.startswith("metadata."):
        raise ValueError("field must be a signal field or metadata.<key>")
    path = field.split(".")[1:]
    if not path or any(not part or part.startswith("_") for part in path):
        raise ValueError("invalid metadata field path")
    current: Any = signal.metadata
    for part in path:
        if not isinstance(current, Mapping) or part not in current:
            return False, None
        current = current[part]
    return True, current


def _matches(actual: Any, operator: str, expected: Any, exists: bool) -> bool:
    if operator == "exists":
        if type(expected) is not bool:
            raise ValueError("exists condition value must be boolean")
        return exists is expected
    if not exists:
        return False
    if operator == "eq":
        return actual == expected
    if operator == "ne":
        return actual != expected
    if operator in {"in", "not_in"}:
        if not isinstance(expected, (list, tuple, set, frozenset)):
            raise ValueError(f"{operator} condition value must be a collection")
        result = actual in expected
        return result if operator == "in" else not result
    if operator == "contains":
        if isinstance(actual, (str, list, tuple, set, frozenset)):
            return expected in actual
        if isinstance(actual, Mapping):
            return expected in actual
        return False
    if operator in {"gt", "gte", "lt", "lte"}:
        if (isinstance(actual, bool) or isinstance(expected, bool)
                or not isinstance(actual, (int, float))
                or not isinstance(expected, (int, float))):
            return False
        return {
            "gt": actual > expected,
            "gte": actual >= expected,
            "lt": actual < expected,
            "lte": actual <= expected,
        }[operator]
    raise ValueError("unsupported condition operator")


def select_alert_signals(
    signals: Iterable[ReplaySignal],
    *,
    conditions: Iterable[SignalCondition] = (),
    match_mode: str = "all",
) -> tuple[ReplaySignal, ...]:
    """Select emitted signals using a caller-defined AND/OR predicate set."""
    if match_mode not in {"all", "any"}:
        raise ValueError("match_mode must be 'all' or 'any'")
    rules = tuple(conditions)
    for rule in rules:
        if not isinstance(rule, SignalCondition):
            raise TypeError("conditions must contain SignalCondition values")
        if not isinstance(rule.field, str) or not rule.field:
            raise ValueError("condition field required")
        if rule.operator not in _OPERATORS:
            raise ValueError("unsupported condition operator")
        # Validate field path even when the input signal list is empty.
        if rule.field not in _FIELDS and not rule.field.startswith("metadata."):
            raise ValueError("field must be a signal field or metadata.<key>")
        if rule.field.startswith("metadata.") and any(
            not part or part.startswith("_") for part in rule.field.split(".")[1:]
        ):
            raise ValueError("invalid metadata field path")
        if rule.operator in {"in", "not_in"} and not isinstance(
            rule.value, (list, tuple, set, frozenset)
        ):
            raise ValueError(f"{rule.operator} condition value must be a collection")
        if rule.operator == "exists" and type(rule.value) is not bool:
            raise ValueError("exists condition value must be boolean")

    selected = []
    for signal in signals:
        if not isinstance(signal, ReplaySignal):
            raise TypeError("ReplaySignal required")
        checks = []
        for rule in rules:
            exists, actual = _field_value(signal, rule.field)
            checks.append(_matches(actual, rule.operator, rule.value, exists))
        accepted = (all(checks) if match_mode == "all" else any(checks)) if checks else True
        if accepted:
            selected.append(signal)
    return tuple(selected)


def build_alert_selection_report(
    all_signals: Iterable[ReplaySignal],
    *,
    conditions: Iterable[SignalCondition] = (),
    match_mode: str = "all",
) -> AlertSelectionReport:
    source = tuple(all_signals)
    rules = tuple(conditions)
    selected = select_alert_signals(source, conditions=rules, match_mode=match_mode)
    def counts(field: str) -> dict[str, int]:
        counter = Counter(str(getattr(signal, field)) for signal in selected)
        return dict(sorted(counter.items()))
    return AlertSelectionReport(
        matched=len(selected), total_replayed=len(source), match_mode=match_mode,
        conditions=rules, by_scanner=counts("scanner"), by_session=counts("session"),
        by_direction=counts("direction"), by_pattern=counts("pattern"),
    )
