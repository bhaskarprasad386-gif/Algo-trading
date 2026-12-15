"""Deprecated compatibility import for the retired Shoonya observer path.

The active Early Impulse runtime imports the broker-neutral signal runner.
This module remains only so older observer tests/callers can migrate safely.
"""
from app.scanner.early_impulse_signal_runner import EarlyImpulseLiveRunner

__all__ = ["EarlyImpulseLiveRunner"]
