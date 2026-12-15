"""Scalar projection equivalent to asdict for immutable pressure fields.

A shared event projection is read-only by convention; no consumer may mutate
nested evidence. Independent calls produce independent dictionaries.
"""
from dataclasses import fields
from .common_futures_evidence import Evidence
from .common_futures_pressure import Pressure

_EVIDENCE_FIELDS = tuple(f.name for f in fields(Evidence))
_PRESSURE_FIELDS = tuple(f.name for f in fields(Pressure) if f.name != "evidence")


def pressure_projection(pressure: Pressure):
    result = {name:getattr(pressure,name) for name in _PRESSURE_FIELDS}
    result["evidence"] = {name:getattr(pressure.evidence,name) for name in _EVIDENCE_FIELDS}
    return result
