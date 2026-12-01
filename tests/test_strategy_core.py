"""Unit tests for lending strategy helpers (no network).

Expectations aligned with STRATEGY / start.py behavior:
  - Credits: single rollup (count rows + sum abs(amount)), no loan subclasses.
  - Preposition touch: sliding-window avg hit-count vs threshold r*.
  - Preposition tenor: below LONG_MIN_RATE rest the short period; at/above lock the long period.
  - Spike: disjoint recent vs baseline windows and level rules.
"""


import ast
import time
import unittest
from unittest import mock

import start as s


class _Cred:
    __slots__ = ("amount",)

    def __init__(self, amount):
        self.amount = amount


class TestSourceNoLegacyLoanClassifier(unittest.TestCase):
    def test_classify_loans_removed(self):
        root = ast.parse(open(s.__file__, encoding="utf-8").read())
        names = {n.name for n in root.body if isinstance(n, ast.FunctionDef)}
        self.assertNotIn("classify_loans", names)


class TestActiveCreditsRollups(unittest.TestCase):
    def test_sums_absolute_amounts_and_count(self):
        rows = [_Cred("-100"), _Cred(40.5), _Cred(0)]
        n, total = s._active_credits_rollups(rows)
        self.assertEqual(n, 3)
        self.assertAlmostEqual(total, 140.5)

    def test_empty_and_none(self):
        self.assertEqual(s._active_credits_rollups([]), (0, 0.0))
        self.assertEqual(s._active_credits_rollups(None), (0, 0.0))

    def test_bad_amount_skips_value_keeps_row_count(self):
        class Bad:
            amount = None

        n, total = s._active_credits_rollups([_Cred(10), Bad()])
        self.assertEqual(n, 2)
        self.assertAlmostEqual(total, 10.0)


class TestPrepositionTouchMath(unittest.TestCase):
    def test_avg_hits_flat_highs_means_full_window_touch(self):
        w = s.PREPOSITION_TOUCH_WINDOW_HOURS
        highs = [1e-4] * (w + 10)
        avg = s._preposition_avg_hourly_hits(highs, w, 1e-4)
        self.assertAlmostEqual(avg, float(w))

    def test_binary_search_returns_max_feasible_r_on_flat_curve(self):
        h = 0.000731
        w = s.PREPOSITION_TOUCH_WINDOW_HOURS
        need = len(highs_needed := [h] * max(s.PREPOSITION_MIN_SAMPLES + 3, w + 3))
        self.assertGreaterEqual(need, s.PREPOSITION_MIN_SAMPLES)
        rs = s._preposition_max_rate_for_touch_budget(highs_needed, w, s.PREPOSITION_MIN_AVG_TOUCHES)
        self.assertIsNotNone(rs)
        self.assertAlmostEqual(rs, h, delta=1e-12)
        clipped = min(rs * s.PREPOSITION_P99_MULT, s.PREPOSITION_RATE_CEIL)
        self.assertLess(clipped, s.PREPOSITION_RATE_CEIL + 1e-12)


class _Offer:
    def __init__(self, period, rate, offer_id, mts_created=None, amount=1000.0, symbol="fUSD"):
        self.period = period
        self.rate = rate
        self.id = offer_id
        self.mts_created = mts_created
        self.amount = amount
        self.symbol = symbol


def _apy(pct: float) -> float:
    return pct / 100.0 / 365.0


class TestPrepositionTenor(unittest.TestCase):
    def test_defaults_match_low_rate_lock_guard(self):
        self.assertEqual(s.PREPOSITION_PERIOD, 120)
        self.assertEqual(s.PREPOSITION_LOW_RATE_PERIOD, 10)
        self.assertAlmostEqual(s.PREPOSITION_LONG_MIN_RATE, 0.09 / 365.0)

    def test_period_switches_at_long_min_rate(self):
        floor = s.PREPOSITION_LONG_MIN_RATE
        self.assertEqual(s.preposition_period_for_rate(floor * 0.99), s.PREPOSITION_LOW_RATE_PERIOD)
        self.assertEqual(s.preposition_period_for_rate(_apy(7.11)), s.PREPOSITION_LOW_RATE_PERIOD)
        self.assertEqual(s.preposition_period_for_rate(floor), s.PREPOSITION_PERIOD)
        self.assertEqual(s.preposition_period_for_rate(_apy(12.8)), s.PREPOSITION_PERIOD)

    def _prep_orders(self, orders):
        return [o for o in orders if o[2] not in (2, 30)]

    def test_base_low_target_rests_short_period(self):
        rate = _apy(7.11)
        orders = s.build_base_orders(10_000.0, 0.0, rate, (rate, rate * 1.05))
        prep = self._prep_orders(orders)
        self.assertEqual(len(prep), 1)
        self.assertEqual(prep[0][2], s.PREPOSITION_LOW_RATE_PERIOD)
        self.assertAlmostEqual(prep[0][1], rate)

    def test_base_high_target_rests_long_period(self):
        rate = s.PREPOSITION_LONG_MIN_RATE
        orders = s.build_base_orders(10_000.0, 0.0, rate, (_apy(7), _apy(8)))
        prep = self._prep_orders(orders)
        self.assertEqual(len(prep), 1)
        self.assertEqual(prep[0][2], s.PREPOSITION_PERIOD)
        self.assertAlmostEqual(prep[0][1], rate)

    def test_spike_low_target_also_rests_short_period(self):
        rate = _apy(7.2)
        orders = s.build_spike_orders(
            10_000.0, 2, 0.0, rate, (_apy(7), _apy(8)), (_apy(7), _apy(8))
        )
        prep = self._prep_orders(orders)
        self.assertEqual(len(prep), 1)
        self.assertEqual(prep[0][2], s.PREPOSITION_LOW_RATE_PERIOD)

    def test_spike_high_target_rests_long_period(self):
        rate = _apy(12.8)
        orders = s.build_spike_orders(
            10_000.0, 1, 0.0, rate, (_apy(7), _apy(8)), (_apy(7), _apy(8))
        )
        prep = self._prep_orders(orders)
        self.assertEqual(len(prep), 1)
        self.assertEqual(prep[0][2], s.PREPOSITION_PERIOD)


class TestClassifyOffersTenor(unittest.TestCase):
    def _buckets(self, offers, target):
        out = s.classify_offers(offers, "fUSD", target)
        return out["kept_prep"], out["cancel_queue"]

    def test_low_target_cancels_long_offer_below_floor(self):
        offer = _Offer(s.PREPOSITION_PERIOD, _apy(7.69), 1)
        kept, cancel = self._buckets([offer], _apy(7.11))
        self.assertEqual(kept, [])
        self.assertEqual(cancel, [offer])

    def test_low_target_keeps_long_offer_at_or_above_floor_past_refresh(self):
        stale = int(time.time() * 1000) - (s.PREPOSITION_REFRESH_HOURS + 5) * 3_600_000
        offer = _Offer(s.PREPOSITION_PERIOD, _apy(12.0), 2, mts_created=stale)
        kept, cancel = self._buckets([offer], _apy(7.11))
        self.assertEqual(kept, [offer])
        self.assertEqual(cancel, [])

    def test_low_target_cancels_long_offer_past_long_keep_hours(self):
        hours = max(s.PREPOSITION_LONG_KEEP_HOURS, s.PREPOSITION_REFRESH_HOURS) + 1
        stale = int(time.time() * 1000) - hours * 3_600_000
        offer = _Offer(s.PREPOSITION_PERIOD, _apy(12.0), 8, mts_created=stale)
        kept, cancel = self._buckets([offer], _apy(7.11))
        self.assertEqual(kept, [])
        self.assertEqual(cancel, [offer])

    def test_long_keep_shorter_than_refresh_falls_back_to_refresh(self):
        with mock.patch.object(s, "PREPOSITION_LONG_KEEP_HOURS", 1):
            hours = s.PREPOSITION_REFRESH_HOURS - 1
            fresh_enough = int(time.time() * 1000) - hours * 3_600_000
            offer = _Offer(s.PREPOSITION_PERIOD, _apy(12.0), 9, mts_created=fresh_enough)
            kept, cancel = self._buckets([offer], _apy(7.11))
        self.assertEqual(kept, [offer])
        self.assertEqual(cancel, [])

    def test_low_target_keeps_fresh_short_offer_near_target(self):
        fresh = int(time.time() * 1000) - 60_000
        offer = _Offer(s.PREPOSITION_LOW_RATE_PERIOD, _apy(7.2), 3, mts_created=fresh)
        kept, cancel = self._buckets([offer], _apy(7.11))
        self.assertEqual(kept, [offer])
        self.assertEqual(cancel, [])

    def test_low_target_refreshes_stale_short_offer(self):
        stale = int(time.time() * 1000) - (s.PREPOSITION_REFRESH_HOURS + 2) * 3_600_000
        offer = _Offer(s.PREPOSITION_LOW_RATE_PERIOD, _apy(7.2), 4, mts_created=stale)
        kept, cancel = self._buckets([offer], _apy(7.11))
        self.assertEqual(kept, [])
        self.assertEqual(cancel, [offer])

    def test_high_target_cancels_short_offer_and_keeps_long(self):
        fresh = int(time.time() * 1000) - 60_000
        short = _Offer(s.PREPOSITION_LOW_RATE_PERIOD, _apy(8.9), 5, mts_created=fresh)
        long = _Offer(s.PREPOSITION_PERIOD, _apy(12.0), 6, mts_created=fresh)
        kept, cancel = self._buckets([short, long], _apy(12.0))
        self.assertEqual(kept, [long])
        self.assertEqual(cancel, [short])

    def test_ladder_tenor_stays_on_cancel_queue(self):
        offer = _Offer(2, _apy(7.11), 7)
        kept, cancel = self._buckets([offer], _apy(7.11))
        self.assertEqual(kept, [])
        self.assertEqual(cancel, [offer])


class TestPrepositionTenorValidation(unittest.TestCase):
    def test_defaults_validate(self):
        s._validate_config()

    def test_rejects_ladder_tenors(self):
        for name in ("PREPOSITION_LOW_RATE_PERIOD", "PREPOSITION_PERIOD"):
            for period in s._LADDER_PERIODS:
                with self.subTest(name=name, period=period):
                    with mock.patch.object(s, name, period):
                        with self.assertRaisesRegex(ValueError, "ladder tenor"):
                            s._validate_config()


class TestSpikeLevels(unittest.TestCase):
    """Trade rows: [id, mts, amount, rate, period]"""

    def _mk_trades_flat(self, now_ms):
        baseline_start = now_ms - s.SPIKE_BASELINE_WINDOW_SEC * 1000
        recent_start = now_ms - s.SPIKE_RECENT_WINDOW_SEC * 1000
        out = []
        for i in range(80):
            mts = baseline_start + i * max(1, (recent_start - baseline_start - 5000) // 80)
            out.append([0, mts, 0, 0.00025, 2])
        for i in range(15):
            mts = recent_start + i * 100
            out.append([0, mts, 0, 0.00030, 2])
        return out

    def test_ratio_below_multiplier_is_level_zero(self):
        now_ms = 5_000_000_000_000
        trades = self._mk_trades_flat(now_ms)
        level, info = s.detect_spike_level(trades, now_ms)
        self.assertEqual(level, 0)
        self.assertIn("ratio", info or {})

    def test_level_one_when_ratio_and_long_trade_in_recent(self):
        now_ms = 6_000_000_000_000
        baseline_cut = now_ms - s.SPIKE_BASELINE_WINDOW_SEC * 1000
        recent_cut = now_ms - s.SPIKE_RECENT_WINDOW_SEC * 1000
        baseline_end = recent_cut - 1
        span = baseline_end - baseline_cut
        self.assertGreater(span, 0)
        trades = []
        for i in range(60):
            mts = baseline_cut + i * span // max(59, 1)
            trades.append([0, mts, 0, 0.00010, 2])
        for i in range(25):
            mts = recent_cut + i * 100
            trades.append([0, mts, 0, 0.00025, int(s.SPIKE_L1_MIN_LONG_PERIOD)])

        level, info = s.detect_spike_level(trades, now_ms)
        self.assertGreaterEqual(level, 1)
        self.assertAlmostEqual(info["baseline_avg"], 0.00010)
        self.assertAlmostEqual(info["recent_avg"], 0.00025)
        self.assertGreaterEqual(info["recent_avg"], info["baseline_avg"] * s.SPIKE_L1_MULTIPLIER)


if __name__ == "__main__":
    unittest.main()
