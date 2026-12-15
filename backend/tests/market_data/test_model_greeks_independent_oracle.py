"""Independent risk-neutral payoff quadrature; no production pricing helpers."""
from itertools import product
import math
import unittest

from app.analytics.model_greeks import black_scholes_greeks, build_volatility_surface
from app.analytics.model_iv import implied_volatility


def _payoff_integral(side, spot, strike, years, vol, rate, dividend):
    # Integrate the discounted payoff directly against the standard normal
    # density. Split at the exercise boundary; the integrand is smooth on
    # the in-the-money interval. No closed-form price or Greek is reused.
    scale = vol * math.sqrt(years)
    boundary = (math.log(strike / spot) - (rate - dividend - vol**2 / 2) * years) / scale
    lo, hi = (boundary, 10.0) if side == "CE" else (-10.0, boundary)
    lo, hi = max(lo, -10.0), min(hi, 10.0)
    if hi <= lo:
        return 0.0
    n = 2048
    step = (hi - lo) / n
    sign = 1 if side == "CE" else -1

    def integrand(z):
        payoff = sign * strike * math.expm1(scale * (z - boundary))
        return max(0.0, payoff) * math.exp(-z * z / 2)

    total = math.fsum(
        (1 if i in (0, n) else 4 if i % 2 else 2) * integrand(lo + i * step)
        for i in range(n + 1)
    )
    return math.exp(-rate * years) * step * total / (3 * math.sqrt(2 * math.pi))


class IndependentGreekAcceptance(unittest.TestCase):
    def test_all_seven_greeks_against_numerical_payoff(self):
        # Synthetic, representative weekly/monthly European contracts;
        # this validates numerical correctness, not market IV conventions.
        for (spot, days, vol), moneyness, side in product(
            [(25000.0, 7, 0.17), (55000.0, 30, 0.25)], [0.97, 1.0, 1.03], ["CE", "PE"]
        ):
            with self.subTest(spot=spot, days=days, strike_ratio=moneyness, side=side):
                strike, years, rate, dividend = spot * moneyness, days / 365, 0.06, 0.012
                hs, hv, ht, hr = spot * 0.0002, 0.0005, 0.000005, 0.00001

                def p(ds=0.0, dv=0.0, dt=0.0, dr=0.0):
                    return _payoff_integral(side, spot + ds, strike, years + dt, vol + dv, rate + dr, dividend)

                base = p()
                recovered = implied_volatility(side, spot, strike, years, base, rate, dividend)
                self.assertAlmostEqual(recovered.volatility, vol, places=7)
                oracle = {
                    "delta": ((p(ds=hs) - p(ds=-hs)) / (2 * hs), 1e-5),
                    "gamma": ((p(ds=hs) - 2 * base + p(ds=-hs)) / hs**2, 1e-8),
                    "vega_per_volatility_unit": ((p(dv=hv) - p(dv=-hv)) / (2 * hv), 0.02),
                    "theta_per_year": (-(p(dt=ht) - p(dt=-ht)) / (2 * ht), 0.1),
                    "rho_per_rate_unit": ((p(dr=hr) - p(dr=-hr)) / (2 * hr), 0.02),
                    "vanna_per_volatility_unit": (
                        (p(ds=hs, dv=hv) - p(ds=hs, dv=-hv) - p(ds=-hs, dv=hv) + p(ds=-hs, dv=-hv))
                        / (4 * hs * hv), 0.0005,
                    ),
                    "vomma_per_volatility_unit": ((p(dv=hv) - 2 * base + p(dv=-hv)) / hv**2, 0.1),
                }
                actual = black_scholes_greeks(side, spot, strike, years, vol, rate, dividend)
                for field, (expected, abs_tol) in oracle.items():
                    with self.subTest(greek=field):
                        self.assertTrue(
                            math.isclose(getattr(actual, field), expected, rel_tol=0.002, abs_tol=abs_tol),
                            f"{field}: analytic={getattr(actual, field)} independent={expected}",
                        )

    def test_surface_rejects_duplicate_canonical_expiry(self):
        point = {"expiry": "2026-12-31", "strike": 25000, "option_type": "CE", "implied_volatility": 0.2}
        padded = {**point, "expiry": " 2026-12-31 ", "option_type": "ce"}
        self.assertEqual(build_volatility_surface([padded])["points"][0]["expiry"], point["expiry"])
        with self.assertRaisesRegex(ValueError, "duplicate expiry/strike/option_type"):
            build_volatility_surface([point, padded])
