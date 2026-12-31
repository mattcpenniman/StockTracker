"""Corporate-action receipts, coverage and split protection. Synthetic input only."""

import json
import tempfile
import unittest
from datetime import datetime
from pathlib import Path

from research.actions import append, boundaries, check, harness, load, report, resolve
from research.daily import CLOSE, breaks, build
from research.store import verify

DAYS = list(CLOSE)[:260]
LATE = "2018-01-01T00:00:00+00:00"


def action(kind, effective, number="1", **kwargs):
    return dict(
        dict(
            kind="action",
            source="vendor",
            source_id=number,
            symbol="XYZ",
            action_type=kind,
            effective_date=effective,
            observed_at=CLOSE[DAYS[210]],
        ),
        **kwargs,
    )


def looked(family, start=DAYS[0], end=DAYS[-1], **kwargs):
    return dict(
        dict(
            kind="coverage",
            source="vendor",
            symbol="XYZ",
            family=family,
            start=start,
            end=end,
            observed_at=LATE,
        ),
        **kwargs,
    )


def bars(price, change=None, factor=1.0):
    """Flat prices that switch units at `change`."""
    rows = []
    for i, d in enumerate(DAYS):
        p = (price + i % 3) * (factor if change and d >= change else 1)
        rows.append(
            dict(session=d, observed_at=CLOSE[d], o=p, h=p * 1.01, l=p * 0.99, c=p, v=100)
            | dict(feed="sip", adjustment="raw", final=True)
        )
    return rows


class Actions(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name)
        for name in ("actions", "daily"):
            (self.dir / name).mkdir(mode=0o700)
        self.root = self.dir / "actions"

    def one(self, cutoff=LATE, days=DAYS):
        return next(report(load(self.root), ["XYZ"], days, cutoff))

    def daily(self, rows, actions=True):
        request = dict(
            session=DAYS[-1],
            cutoff=LATE,
            symbols=dict(XYZ=dict(bars=rows, actions=[]), SPY=dict(bars=bars(50), actions=[])),
        )
        out = build(self.dir / "daily", request, None, self.root if actions else None)
        verify(self.dir / "daily", out["version"])
        path = self.dir / "daily" / out["version"] / "XYZ.json"
        return json.loads(path.read_bytes()), out

    def test_unknown_is_not_none(self):
        self.assertEqual(self.one()["split"]["coverage"], "unknown")
        append(self.root, [looked("split")])
        record = self.one()
        self.assertEqual(record["split"]["coverage"], "none_in_window")
        self.assertEqual(record["dividend"]["coverage"], "unknown")
        self.assertEqual(record["windows"]["sma_200"], "dividend_unknown")
        append(self.root, [looked("dividend", start=DAYS[100])])
        record = self.one()
        self.assertEqual(record["dividend"]["coverage"], "partial")
        self.assertEqual(record["windows"]["sma_50"], "clear")
        self.assertEqual(record["windows"]["sma_200"], "dividend_unknown")
        # Nobody had looked yet at the earlier cutoff.
        self.assertEqual(self.one(CLOSE[DAYS[-1]])["split"]["coverage"], "unknown")

    def test_windows(self):
        split = action("forward_split", DAYS[-30], new_rate=2, old_rate=1)
        cash = action("cash_dividend", DAYS[-8], "2", cash_rate=0.5)
        append(self.root, [split, cash, looked("split"), looked("dividend")])
        w = self.one()["windows"]
        self.assertEqual(w["sma_50"], "distorted_split")
        self.assertEqual(w["return_20_pct"], "excludes_dividend")
        self.assertEqual(w["return_5_pct"], "clear")
        # An action on the first session of a window is already in every price.
        self.assertEqual(self.one(days=DAYS[-30:])["windows"]["return_20_pct"], "excludes_dividend")
        self.assertEqual(self.one(days=DAYS[-31:])["windows"]["sma_200"], "short_calendar")

    def test_duplicate_correction_and_cutoff(self):
        first = action("cash_dividend", DAYS[200], cash_rate=0.5)
        self.assertEqual(append(self.root, [first, first])["added"], 1)
        self.assertEqual(append(self.root, [first])["added"], 0)
        before = self.one(CLOSE[DAYS[220]])
        late = dict(first, cash_rate=0.55, observed_at=CLOSE[DAYS[240]])
        append(self.root, [late, looked("dividend")])
        self.assertEqual(self.one(CLOSE[DAYS[220]]), before)
        self.assertEqual(self.one()["dividend"]["actions"][0]["cash_rate"], 0.55)
        append(self.root, [dict(late, status="cancelled", observed_at=CLOSE[DAYS[250]])])
        self.assertEqual(self.one()["dividend"]["coverage"], "none_in_window")
        self.assertEqual(self.one(CLOSE[DAYS[220]]), before)
        self.assertEqual(len(load(self.root)), 4)
        with self.assertRaisesRegex(ValueError, "two versions"):
            append(self.root, [dict(first, cash_rate=9)])
        self.assertEqual(len(load(self.root)), 4)

    def test_sources_agree_or_conflict(self):
        a = action("reverse_split", DAYS[220], new_rate=1, old_rate=10, issuer="CIK1")
        b = dict(a, source="issuer", source_id="8-K", observed_at=CLOSE[DAYS[215]])
        merged = resolve([check(a), check(b)], LATE)
        self.assertEqual(len(merged), 1)
        self.assertFalse(merged[0]["conflict"])
        self.assertEqual(harness(merged[0])["source"], "issuer+vendor")
        clash = resolve([check(a), check(dict(b, old_rate=20))], LATE)
        self.assertTrue(clash[0]["conflict"])
        with self.assertRaisesRegex(ValueError, "disagree"):
            harness(clash[0])

    def test_invalid_receipts(self):
        good = action("forward_split", DAYS[220], new_rate=2, old_rate=1)
        for change in (
            dict(new_rate=0),
            dict(announced_date=DAYS[221]),
            dict(guess=1),
            dict(source=""),
            dict(source_id=None),
            dict(status="maybe"),
            dict(symbol="../x"),
        ):
            with self.assertRaises(ValueError):
                append(self.root, [dict(good, **change)])
        with self.assertRaises(ValueError):
            append(self.root, [looked("split", observed_at=CLOSE[DAYS[5]])])
        self.assertEqual(load(self.root), [])

    def test_ticker_change_is_a_boundary(self):
        append(
            self.root,
            [action("symbol_change", DAYS[-50], new_symbol="NEW"), looked("identity")],
        )
        self.assertEqual(boundaries(load(self.root), "NEW", LATE), [])
        self.assertEqual(self.one()["windows"]["sma_100"], "distorted_identity")
        row, _ = self.daily(bars(100))
        self.assertEqual(row["provenance"]["continuous_sessions"], 50)

    def test_missing_split_does_not_reach_indicators(self):
        rows = bars(100, DAYS[-30], 0.5)
        row, out = self.daily(rows, actions=False)
        self.assertEqual(row["provenance"]["continuous_sessions"], 30)
        self.assertIsNone(row["indicators"]["sma_50"])
        self.assertAlmostEqual(row["indicators"]["sma_20"], 50.5, delta=0.5)
        self.assertEqual(out["price_breaks"]["XYZ"][0]["kind"], "split_like")
        # The same dates with a recorded split give the same window.
        append(self.root, [action("forward_split", DAYS[-30], new_rate=2, old_rate=1)])
        recorded, _ = self.daily(rows)
        self.assertEqual(recorded["indicators"], row["indicators"])
        self.assertEqual(recorded["provenance"]["split_source"], "recorded")

    def test_real_crash_is_kept(self):
        rows = bars(100, DAYS[-30], 0.42)
        row, out = self.daily(rows, actions=False)
        self.assertEqual(out["price_breaks"]["XYZ"][0]["kind"], "unexplained")
        self.assertEqual(row["provenance"]["continuous_sessions"], 200)
        # A split-sized fall is also kept once a source says there was no split.
        append(self.root, [looked("split")])
        halved, out = self.daily(bars(100, DAYS[-30], 0.5))
        self.assertEqual(halved["provenance"]["continuous_sessions"], 200)
        self.assertEqual(out["price_breaks"], {})
        self.assertEqual(breaks(bars(100)), [])

    def test_action_on_closed_day(self):
        saturday = "2016-12-31"
        self.assertNotIn(saturday, CLOSE)
        append(self.root, [action("forward_split", saturday, new_rate=2, old_rate=1)])
        row, _ = self.daily(bars(100, "2017-01-03", 0.5))
        self.assertEqual(
            row["provenance"]["continuous_sessions"], len([d for d in DAYS if d > saturday])
        )

    def test_harness_reconciliation(self):
        """Values worked out here must equal Harness derive_series."""
        try:
            from alpaca_harness.corporate_actions import CorporateAction, derive_series
            from alpaca_harness.market_calendar import ExchangeCalendar
            from alpaca_harness.models import Bar
        except ImportError:
            self.skipTest("Harness not installed")
        raw = bars(100, DAYS[-30], 0.5)
        rows = [
            action("forward_split", DAYS[-30], new_rate=2, old_rate=1),
            action("cash_dividend", DAYS[-10], "2", cash_rate=1.0),
            action("reverse_split", DAYS[50], "3", new_rate=1, old_rate=10),
        ]
        known = [CorporateAction.from_dict(harness(a)) for a in resolve(map(check, rows), LATE)]
        series = [
            Bar("XYZ", datetime.fromisoformat(CLOSE[r["session"]]), *(r[k] for k in "ohlcv"))
            for r in raw
        ]
        for mode in ("split", "total_return"):
            derived = derive_series(series, known, mode=mode, calendar=ExchangeCalendar())
            self.assertEqual(derived.unavailable, ())
            paid = 1 - 1.0 / raw[-11]["c"] if mode == "total_return" else 1
            for i, (r, d) in enumerate(zip(raw, derived.bars, strict=True)):
                units = (0.5 if i < 230 else 1) * (10 if i < 50 else 1)
                self.assertAlmostEqual(
                    d.close, r["c"] * units * (paid if i < 250 else 1), places=9
                )
                self.assertAlmostEqual(d.volume, r["v"] / units / (paid if i < 250 else 1), places=6)


if __name__ == "__main__":
    unittest.main()
