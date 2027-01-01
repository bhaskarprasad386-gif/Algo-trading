"""Compatibility import for the detached, standard-library tape reader."""
from app.backtesting.iv_tape_verification import (
    IST, NS, MINUTE, MAX_BYTES, MAX_LINE, MAX_FRAMES, SYMBOLS, HEX, GEN,
    _reject, _pairs, _load, _open_regular, _identity, _seal, _frames,
    _coverage, verified_tape,
)
