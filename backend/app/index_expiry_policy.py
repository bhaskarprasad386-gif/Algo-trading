"""Data-only locked-index contract policy, safe in isolated workers."""

def locked_option_expiry_type_allowed(underlying: str, expiry_type: str | None) -> bool:
    """NIFTY front expiry may be weekly or monthly; BANKNIFTY remains monthly."""
    return isinstance(expiry_type, str) and expiry_type in ({"WEEKLY", "MONTHLY"} if underlying == "NIFTY"
                           else {"MONTHLY"} if underlying == "BANKNIFTY" else set())
