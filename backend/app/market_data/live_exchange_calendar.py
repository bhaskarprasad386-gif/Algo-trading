"""Compatibility exports; pure calendar implementation lives outside market_data.

Importing market_data executes the existing transport lifecycle setup. Isolated
consumers must import app.core.live_exchange_calendar directly instead.
"""
from app.core.live_exchange_calendar import (
    IST, NFO_HOLIDAYS_2026, BFO_HOLIDAYS_2026, MCX_HOLIDAY_SESSIONS_2026,
    UNSCHEDULED_SPECIAL_SESSION_DATES, SUPPORTED_YEARS, _mcx_close_time,
    exchange_is_open, any_exchange_open,
)
