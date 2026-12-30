import io
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, MagicMock, patch

from history import adjusted, collect, history_api as api

DAY = "2025-11-28"
T = api.stamp(DAY)
REQUEST = dict(
    schema="alpaca:sip:raw:1Day:v1",
    sessions=[DAY, "2025-11-27"],
    symbols=["A"],
    cutoff="2025-11-28T18:15:00Z",
)


class HistoryTest(unittest.TestCase):
    def test_denied(self):
        with self.assertRaises(PermissionError):
            api.serve(io.BytesIO(), {})
        for change in [
            dict(symbols=["A"] * 13),
            dict(schema="alpaca:sip:split:1Day:v1"),
            dict(path="/"),
            dict(cutoff="2025-11-28"),
        ]:
            with self.assertRaises((ValueError, KeyError)):
                api.read(REQUEST | change)

    def test_cold_conflict_and_cutoff(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with sqlite3.connect(root / "cold-2826.sqlite") as db:
                db.execute(
                    "CREATE TABLE archived(symbol,feed,stamp,o,h,l,c,v,cached_at)"
                )
                db.execute(
                    "INSERT INTO archived VALUES('A','sip',?,1,3,1,1,4,'2025-12-01T00:00:00')",
                    (T[:19],),
                )
            self.assertEqual(api.read(REQUEST, root)["stored"], 1)
            self.assertEqual(
                api.read(REQUEST | dict(schema="alpaca:iex:raw:1Day:v1"), root)["rows"],
                [],
            )
            with (
                sqlite3.connect(root / "history.sqlite") as db,
                patch.object(
                    collect, "fetch", return_value={("A", T): (1, 3, 1, 2, 4)}
                ),
            ):
                collect.run(db, "sip", ["A"], [DAY])
                collect.run(db, "sip", ["A"], [DAY])
                self.assertEqual(db.total_changes, 1)
            result = api.read(REQUEST, root)
            self.assertEqual(result["rows"][0][-2], 2)
            self.assertEqual(result["conflicts"], [("A", T)])
            self.assertEqual(result["gaps"], [["A", "2025-11-27"]])
            self.assertFalse(
                api.read(REQUEST | dict(cutoff="2025-11-28T18:14:59Z"), root)["rows"]
            )

    @patch("history.collect.time.sleep")
    def test_retry_and_page(self, sleep):
        replies = [
            (429, "3", None),
            (200, None, dict(bars={}, next_page_token="abc")),
            (200, None, dict(bars={"A": [dict(t=T, o=1, h=2, l=1, c=2, v=5)]})),
        ]
        with patch.object(collect, "get", side_effect=replies):
            self.assertEqual(collect.fetch("sip", ["A"], [DAY])[("A", T)][-1], 5)
        sleep.assert_any_call(3)

    def test_restart(self):
        db = sqlite3.connect(":memory:")
        syms = list("ABCDEFGHIJKLM")
        page = {("A", T): (1, 2, 1, 2, 5)}
        with patch.object(collect, "fetch", side_effect=[page, RuntimeError, page, {}]):
            with self.assertRaises(RuntimeError):
                collect.run(db, "sip", syms, [DAY])
            report = collect.run(db, "sip", syms, [DAY])
        self.assertEqual(report[DAY]["unavailable"], syms[1:])
        self.assertEqual(db.total_changes, 1)

    def test_scheduled_close(self):
        app = Mock(ALPACA_BAR_ADJUSTMENT="split")
        app._portfolio_symbols.return_value = ["SPY", "QQQ"]
        conn = MagicMock()
        app._get_conn.return_value.__enter__ = Mock(return_value=conn)
        app._get_conn.return_value.__exit__ = Mock(return_value=False)
        conn.cursor.return_value.__enter__.return_value.fetchall.return_value = [
            (api.instant(T),)
        ]
        app._prepare_daily_coverage.side_effect = [
            {"fetched_window_count": n} for n in (1, 1, 0, 0)
        ]
        for windows in (1, 0):
            report = adjusted.repair(app, DAY, api.instant(REQUEST["cutoff"]))
            self.assertEqual(report["SPY"], dict(windows=windows, missing=[]))
