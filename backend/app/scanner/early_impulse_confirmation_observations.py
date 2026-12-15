"""Forward-only feature view, not an admission filter on the shared tick feed."""
from .early_impulse_structure import session_matches

def forward_quotes(quotes,session):
    """Retain delayed same-session observations in non-regressing source order.

    All input remains in the existing raw bounded history. A non-forward
    latest quote cannot be used as current directional evidence; no age cutoff.
    """
    rows=[]
    source=0
    latest=None
    for quote in quotes:
        latest=quote
        stamp=quote.exchange_timestamp_ns
        if not session_matches(stamp,session) or stamp<source:
            continue
        rows.append(quote)
        source=stamp
    return rows if rows and rows[-1] is latest else []
