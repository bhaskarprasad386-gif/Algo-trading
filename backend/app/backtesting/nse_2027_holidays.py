"""NSE 2027 F&O segment trading calendar.

Source:
- NSE Circular NSE/FAOP/78112 (Circular Ref. No: 179/2026) dated 2026-12-22
  (https://nsearchives.nseindia.in/content/circulars/FAOP78112.pdf).

Weekend holidays (Mahashivratri 2027-03-06, Maharashtra Day 2027-05-01,
Independence Day 2027-08-15, Ganesh Chaturthi 2027-09-04, Mahatma Gandhi
Jayanti 2027-10-02, Dussehra 2027-10-09, Diwali-Balipratipada 2027-10-30,
Guru Nanak Jayanti 2027-11-14, Christmas 2027-12-25) are already closed as
weekends. Muhurat Trading on 2027-10-29 has timings notified separately by NSE.
"""

from datetime import date

NSE_FNO_TRADING_HOLIDAYS_2027 = frozenset(
    {
        date(2027, 1, 26),   # Republic Day (Tuesday)
        date(2027, 3, 10),   # Id-Ul-Fitr / Ramadan Eid (Wednesday)
        date(2027, 3, 22),   # Holi (Monday)
        date(2027, 3, 26),   # Good Friday (Friday)
        date(2027, 4, 14),   # Dr. Baba Saheb Ambedkar Jayanti (Wednesday)
        date(2027, 4, 15),   # Shri Ram Navami (Thursday)
        date(2027, 4, 19),   # Shri Mahavir Jayanti (Monday)
        date(2027, 5, 17),   # Bakri Id (Monday)
        date(2027, 6, 16),   # Muharram (Wednesday)
        date(2027, 10, 29),  # Diwali Laxmi Pujan (Friday; Muhurat timings separate)
    }
)

NSE_MUHURAT_TRADING_DATES_2027 = frozenset({date(2027, 10, 29)})
