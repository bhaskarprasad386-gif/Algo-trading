"""Bounded, deterministic IV shadow work cannot authorize live alerts."""
from types import SimpleNamespace

from app.scanner.iv_skew_flip.alerts.orchestrator import _bounded_shadow_pairs


def test_shadow_caps_pairs_and_history_without_changing_live_rows():
    by_strike = {}
    histories = {}
    live = {}
    for strike in range(100, 140):
        ce, pe = f"{strike}-CE", f"{strike}-PE"
        by_strike[strike] = {"CE": ce, "PE": pe}
        histories[ce] = tuple(range(1000))
        histories[pe] = tuple(range(1000))
        live[ce] = SimpleNamespace(token=ce)
        live[pe] = SimpleNamespace(token=pe)

    before = dict(histories)
    selected = list(_bounded_shadow_pairs(
        dict(reversed(list(by_strike.items()))), histories, live))
    assert len(selected) == 16
    assert [strike for strike, *_ in selected] == list(range(100, 116))
    assert all(eligible == 40 for _, _, _, eligible in selected)
    assert all(len(ce) == len(pe) == 32 for _, ce, pe, _ in selected)
    assert selected[0][1][:-1] == tuple(range(969, 1000))
    assert selected[0][1][-1] is live["100-CE"]
    assert histories == before


def test_shadow_skips_incomplete_pairs():
    by_strike = {100: {"CE": "ce"}, 101: {"CE": "ce1", "PE": "pe1"}}
    selected = list(_bounded_shadow_pairs(
        by_strike, {"ce1": (1, 2), "pe1": (3,)},
        {"ce1": 4, "pe1": 5}))
    assert selected == [(101, (1, 2, 4), (3, 5), 1)]
