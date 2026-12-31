"""Windows, protected dates, estimates and the archive sample. Offline."""

import json
import shutil
import sqlite3
import tempfile
import unittest
from pathlib import Path

from research.archive import resume
from research.daily import CLOSE
from research.plan import DAYS, PLAN, estimate, gap_map, report, sample, span
from research.store import verify


class Plan(unittest.TestCase):
    def setUp(self):
        self.plan = json.loads(PLAN.read_bytes())
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name)

    def test_window_needs(self):
        row = span(dict(name="x", start=DAYS[220], end=DAYS[300]), 220, 20)
        self.assertEqual(row["needs"], [DAYS[0], DAYS[320]])
        self.assertEqual((row["signal_sessions"], row["sessions"]), (81, 321))
        early = span(dict(name="x", start=DAYS[219], end=DAYS[300]), 220, 20)
        self.assertEqual(early["missing_warmup"], 1)
        late = span(dict(name="x", start=DAYS[300], end=DAYS[-20]), 220, 20)
        self.assertEqual(late["missing_maturity"], 1)
        with self.assertRaisesRegex(ValueError, "no sessions"):
            span(dict(name="2008", start="2008-01-02", end="2008-12-31"), 220, 20)

    def test_protected_even_through_outcomes(self):
        rows = {r["name"]: r for r in gap_map(self.plan)}
        usable = [n for n, r in rows.items() if r["usable"]]
        self.assertEqual(len(usable), 5)
        self.assertIn("protected", rows["2022 decline"]["reasons"])
        # Snapshots of the index are never presented as complete membership.
        self.assertIn("membership_incomplete", rows["2018 decline"]["labels"])
        # One more signal day would put its outcomes inside the 2022 holdout.
        window = dict(self.plan["windows"][4])
        window["end"] = DAYS[DAYS.index(window["end"]) + 1]
        row = next(gap_map(dict(self.plan, windows=[window])))
        self.assertEqual(row["reasons"], ["protected"])

    def test_gaps(self):
        plan = dict(
            self.plan,
            protected=[],
            windows=[dict(name="w", start=DAYS[400], end=DAYS[500])],
            holdings=[dict(kind="bars", name="b", start=DAYS[300], end=DAYS[600])],
        )
        row = next(gap_map(plan))
        self.assertEqual(row["coverage"], {"b": "partial"})
        self.assertEqual(row["reasons"], ["no_bars"])
        self.assertIn("delistings_missing", row["labels"])

    def test_estimate(self):
        limits = dict(self.plan["limits"], copies=2, bytes_per_row=10)
        item = dict(self.plan["acquisitions"][0], start=DAYS[0], end=DAYS[999], symbols=13)
        out = estimate(item, limits)
        # 12 symbols need two pages, the last symbol one, and 13 action requests.
        self.assertEqual((out["rows"], out["requests"], out["bytes"]), (13000, 16, 260000))
        self.assertIn("approval", report(self.plan)["collection"])

    def test_sample_resume_restore(self):
        database = self.dir / "cold.sqlite"
        db = sqlite3.connect(database)
        db.execute(
            "CREATE TABLE archived(symbol text,feed text,stamp text,o real,h real,l real,"
            "c real,v real,cached_at text)"
        )
        for s in ("AAA", "BBB"):
            for i, d in enumerate(DAYS[:320], 100):
                db.execute(
                    "INSERT INTO archived VALUES(?,'sip',?,?,?,?,?,9,'2020-01-01T00:00:00')",
                    (s, d + "T05:00:00", i, i + 1, i - 1, i),
                )
        db.commit()
        db.close()
        with self.assertRaisesRegex(ValueError, "protected"):
            sample(database, ["AAA"], DAYS[0], "2022-01-03", self.plan, "x")
        plan = sample(database, ["AAA", "BBB"], DAYS[0], DAYS[319], self.plan, "test")
        first, second = self.dir / "a", self.dir / "b"
        for root in (first, second):
            root.mkdir(mode=0o700)
        self.assertIn("pending", resume(first, plan, 1))
        done = resume(first, plan, 1)["version"]
        self.assertEqual(resume(first, plan)["version"], done)
        self.assertEqual(resume(second, plan)["version"], done)
        restored = self.dir / "restore"
        shutil.copytree(first / done, restored / done)
        self.assertEqual(verify(restored, done)["coverage"], {"AAA": 320, "BBB": 320})
        (restored / done / "BBB.json").write_text("x")
        with self.assertRaisesRegex(ValueError, "checksum"):
            verify(restored, done)
        self.assertLess(DAYS[319], max(CLOSE))


if __name__ == "__main__":
    unittest.main()
