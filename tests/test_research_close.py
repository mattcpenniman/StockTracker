"""Repeatable publication: refusal, correction, interruption and rollback. Synthetic."""

import fcntl
import json
import os
import shutil
import sqlite3
import subprocess
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import patch

from research import close
from research.daily import CLOSE

DAYS = list(CLOSE)[:221]
LAST = DAYS[-2]
NOW = datetime.fromisoformat(CLOSE[LAST]) + timedelta(hours=1)
SEEN = (NOW - timedelta(minutes=30)).isoformat()


class Close(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name)
        self.root = self.dir / "daily"
        self.root.mkdir(mode=0o700)
        self.db = sqlite3.connect(self.dir / "history.sqlite")
        self.addCleanup(self.db.close)
        self.db.execute(
            "CREATE TABLE bars(symbol TEXT,feed TEXT,stamp TEXT,o REAL,h REAL,"
            "l REAL,c REAL,v REAL,fetched TEXT,PRIMARY KEY(symbol,feed,stamp))"
        )
        for s, days in dict(
            SPY=DAYS[:-1],
            AAA=DAYS[:-1],
            WBD=DAYS[:-6],
            HOLE=[d for d in DAYS[:-1] if d != DAYS[100]],
        ).items():
            self.db.executemany(
                "INSERT INTO bars VALUES(?,?,?,?,?,?,?,?,?)",
                [
                    (s, "sip", d + "T05:00:00+00:00", i, i + 1, i - 1, i, 10, SEEN)
                    for i, d in enumerate(days, 100)
                ],
            )
        self.db.commit()
        (self.dir / "names").write_text("# dated list\nSPY\nAAA\nWBD\nHOLE\nNEW\n")
        self.receipt()

    def receipt(self, **changes):
        data = dict(
            ok=True,
            feed="sip",
            latest_session=LAST,
            refreshed_at=SEEN,
            symbols=["SPY", "AAA", "WBD", "HOLE"],
        )
        (self.dir / "receipt").write_text(json.dumps(data | changes))

    def publish(self, now=NOW, sec=None):
        return close.publish_close(
            self.root,
            self.dir / "history.sqlite",
            self.dir / "receipt",
            self.dir / "names",
            sec,
            now=now,
        )

    def pinned(self):
        return (self.root / "CURRENT").read_text().strip()

    def test_publish_duplicate_correction(self):
        first = self.publish()
        self.assertEqual(first["state"], "published")
        self.assertEqual(first["session"], LAST)
        self.assertEqual(first["minutes_after_close"], 30)
        self.assertEqual(first["not_collected"], ["NEW"])
        self.assertEqual(
            first["readback"], dict(files=5, current=3, full_windows=2)
        )
        again = self.publish(NOW + timedelta(hours=1))
        self.assertEqual((again["state"], again["changed"]), ("unchanged", 0))
        self.db.execute(
            "UPDATE bars SET v=20 WHERE symbol='AAA' AND stamp LIKE ?", (LAST + "%",)
        )
        self.db.commit()
        fixed = self.publish(NOW + timedelta(hours=2))
        self.assertEqual((fixed["state"], fixed["changed"]), ("published", 1))
        self.assertNotEqual(fixed["version"], first["version"])
        back = close.rollback(self.root, first["version"])
        self.assertEqual(self.pinned(), first["version"])
        self.assertEqual(back["previous"], fixed["version"])
        self.assertEqual(
            [r["state"] for r in close.runs(self.root)],
            ["published", "unchanged", "published", "rolled_back"],
        )

    def test_causes_need_matching_dates(self):
        gaps = self.publish()["coverage"]["gaps"]
        self.assertEqual(gaps["NEW"]["shape"], "no_bars")
        self.assertEqual((gaps["HOLE"]["shape"], gaps["HOLE"]["missing"]), ("interior", 1))
        # The recorded cause is for October 2026, so these 2016 dates stay unknown.
        self.assertEqual((gaps["WBD"]["shape"], gaps["WBD"]["cause"]), ("ended", "unknown"))
        known = dict(WBD=dict(kind="ended", last_session=DAYS[-7], cause="x", source="y"))
        day = datetime.fromisoformat(CLOSE[LAST]).isoformat()
        sources = close.stored(self.dir / "history.sqlite", ["WBD"], LAST)
        report = close.coverage(sources, LAST, max(day, SEEN), known)
        self.assertEqual(report["gaps"]["WBD"]["cause"], "x")
        self.assertEqual(report["unknown_causes"], [])

    def test_refusals_keep_last_good(self):
        good = self.publish()["version"]
        for change in (
            dict(latest_session=DAYS[-3]),
            dict(ok=False),
            dict(feed="iex"),
            dict(refreshed_at=(NOW + timedelta(days=1)).isoformat()),
            dict(refreshed_at=CLOSE[DAYS[-3]]),
        ):
            self.receipt(**change)
            with self.assertRaises(close.Refused):
                self.publish()
            self.assertEqual(self.pinned(), good)
        self.receipt()
        # The next session has closed, so yesterday's receipt is stale.
        with self.assertRaisesRegex(close.Refused, "stale receipt"):
            self.publish(datetime.fromisoformat(CLOSE[DAYS[-1]]) + timedelta(hours=1))
        self.assertEqual(self.pinned(), good)
        self.assertEqual(close.runs(self.root)[-1]["state"], "refused")

    def test_expired_sec_matches_keep_last_good(self):
        good = self.publish()["version"]
        sec = self.dir / "sec"
        sec.mkdir(mode=0o700)
        day = datetime.fromisoformat(SEEN).date()

        def write(ends):
            for i, end in enumerate(ends):
                match = dict(symbol=f"S{i}", cik="1", verified=True)
                match.update(start=str(day - timedelta(days=7)), end=str(end))
                match["observed_at"] = SEEN
                (sec / f"S{i}.json").write_text(
                    json.dumps(dict(mappings=[match], documents=[]))
                )

        old = day - timedelta(days=1)
        write([old] * 2 + [day] * 8)
        with self.assertRaisesRegex(close.Refused, "expired for 2 of 10"):
            self.publish(sec=sec)
        self.assertEqual(self.pinned(), good)
        self.assertEqual(close.runs(self.root)[-1]["state"], "refused")
        # One bad company must not stop the rest; the last valid day still counts.
        write([old] + [day] * 9)
        self.assertIn(self.publish(sec=sec)["state"], ("published", "unchanged"))

    def test_before_cutoff_expects_previous_session(self):
        closed = datetime.fromisoformat(CLOSE[LAST])
        self.assertEqual(close.expected_session(closed + timedelta(minutes=14)), DAYS[-3])
        self.assertEqual(close.expected_session(closed + timedelta(minutes=15)), LAST)

    def test_interrupted_and_corrupt(self):
        good = self.publish()["version"]
        self.db.execute("UPDATE bars SET v=30 WHERE symbol='AAA'")
        self.db.commit()
        with patch("research.store.activate", side_effect=OSError("disk")):
            with self.assertRaises(OSError):
                self.publish()
        self.assertEqual(self.pinned(), good)
        with patch("research.close.readback", side_effect=ValueError("bad read")):
            with self.assertRaises(ValueError):
                self.publish()
        self.assertEqual(self.pinned(), good)
        newer = self.publish()["version"]
        (self.root / newer / "AAA.json").write_text("broken")
        with self.assertRaisesRegex(ValueError, "checksum mismatch"):
            self.publish()
        self.assertEqual(close.runs(self.root)[-1]["state"], "failed")
        with self.assertRaises(ValueError):
            close.rollback(self.root, newer)
        close.rollback(self.root, good)
        self.assertEqual(self.pinned(), good)

    def test_single_writer(self):
        with (self.root / ".writer.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            with self.assertRaisesRegex(close.Refused, "another publication"):
                self.publish()
        self.assertFalse((self.root / "CURRENT").exists())

    @unittest.skipUnless(shutil.which("flock"), "flock command required")
    def test_pull(self):
        """The copy script with ssh replaced by a local shell."""
        first = self.publish()["version"]
        bin_dir, dest = self.dir / "bin", self.dir / "copy"
        bin_dir.mkdir()
        dest.mkdir(mode=0o700)
        fake = bin_dir / "ssh"
        fake.write_text('#!/bin/bash\nwhile [[ $1 == -o ]]; do shift 2; done\nshift\n"$@"\n')
        fake.chmod(0o755)
        script = Path(close.__file__).with_name("pull_close.sh")
        env = dict(
            os.environ,
            PATH=f"{bin_dir}:{os.environ['PATH']}",
            RESEARCH_REMOTE=str(self.root),
        )

        def pull():
            return subprocess.run(
                ["bash", script, dest], env=env, capture_output=True, text=True
            )

        for _ in range(2):
            result = pull()
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual((dest / "CURRENT").read_text().strip(), first)
        self.receipt(ok=False)
        with self.assertRaises(close.Refused):
            self.publish()
        self.assertIn("did not publish", pull().stderr)
        self.assertEqual((dest / "CURRENT").read_text().strip(), first)
        self.assertEqual({p.name for p in dest.iterdir()}, {first, "CURRENT"})
        self.assertEqual(list(self.dir.glob("copy.incoming*")), [])


if __name__ == "__main__":
    unittest.main()
