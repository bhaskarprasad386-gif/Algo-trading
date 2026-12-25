"""Isolated IV Skew / IV Flip scanner analytics and feed adapter."""
from importlib import import_module

_EXPORTS = {
    "ResolvedOptionContract": (".universe", "ResolvedOptionContract"),
    "ResolvedOptionUniverse": (".universe", "ResolvedOptionUniverse"),
    "resolve_option_universe": (".universe", "resolve_option_universe"),
    "DEFAULT_CONFIGS": (".engine", "DEFAULT_CONFIGS"),
    "OptionQuote": (".engine", "OptionQuote"),
    "ScannerConfig": (".engine", "ScannerConfig"),
    "Signal": (".engine", "Signal"),
    "confluence": (".engine", "confluence"),
    "evaluate_flip": (".engine", "evaluate_flip"),
    "evaluate_gamma_blast": (".engine", "evaluate_gamma_blast"),
    "evaluate_skew": (".engine", "evaluate_skew"),
    "implied_volatility": (".engine", "implied_volatility"),
    "IVSkewFlipFeedAdapter": (".feed", "IVSkewFlipFeedAdapter"),
    "IVSpotFeedAdapter": (".spot_feed", "IVSpotFeedAdapter"),
    "BasisHistory": (".basis", "BasisHistory"),
    "IndexFutureContract": (".basis", "IndexFutureContract"),
    "calculate_basis": (".basis", "calculate_basis"),
    "resolve_index_future_contracts": (".basis", "resolve_index_future_contracts"),
    "IVSkewFlipRuntime": (".runtime", "IVSkewFlipRuntime"),
    "IVOneSecondSampler": (".sampler", "IVOneSecondSampler"),
    "OptionMetricSample": (".sampler", "OptionMetricSample"),
    "SpotSnapshot": (".sampler", "SpotSnapshot"),
}

__all__ = list(_EXPORTS)


def __getattr__(name: str):
    target = _EXPORTS.get(name)
    if target is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    module_name, attr_name = target
    value = getattr(import_module(module_name, __name__), attr_name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(__all__))

