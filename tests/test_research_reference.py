"""Dated membership, identity and industry. Synthetic input only."""

import subprocess
import tempfile
import unittest
from datetime import date
from pathlib import Path

from research.list_history import receipts
from research.reference import View, append, check, export, load
from research.store import verify

NOW = "2020-01-01T00:00:00+00:00"


def row(kind, number, **kwargs):
    base = dict(kind=kind, source="index-notice", record_id=str(number), observed_at=NOW)
    if kind != "snapshot":
        base["start"] = "2016-01-04"
    return base | kwargs


def ticker(number, name, security, issuer="CIK1", **kwargs):
    return row("ticker", number, symbol=name, security_id=security, issuer_id=issuer, **kwargs)


def member(number, security, **kwargs):
    return row("member", number, index="idx", security_id=security, **kwargs)


def snap(number, day, names, **kwargs):
    known = day + "T12:00:00Z"
    return row("snapshot", number, index="idx", day=day, symbols=names, known_at=known, **kwargs)


class Reference(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name) / "reference"
        self.root.mkdir(mode=0o700)

    def view(self, *rows, cutoff=NOW, **kwargs):
        return View([check(r) for r in rows], cutoff, **kwargs)

    def test_entry_exit_and_relisting(self):
        rows = [
            row("complete", 1, index="idx"),
            ticker(2, "AAA", "S1"),
            member(3, "S1", end="2017-01-03"),
            member(4, "S1", start="2018-01-02"),
            # The same letters were used by another company while S1 was away.
            ticker(5, "BBB", "S2", "CIK2", end="2016-06-01"),
            ticker(6, "BBB", "S3", "CIK3", start="2017-06-01"),
            member(7, "S2", end="2016-06-01"),
        ]
        view = self.view(*rows)
        seen = {
            d: view.members("idx", d)["symbols"]
            for d in ("2016-02-01", "2016-06-01", "2017-01-03", "2018-01-02")
        }
        self.assertEqual(list(seen.values()), [["AAA", "BBB"], ["AAA"], [], ["AAA"]])
        self.assertEqual(view.members("idx", "2015-12-31")["state"], "unknown")
        self.assertEqual(view.security("BBB", "2016-02-01")[0], ("S2", "CIK2"))
        self.assertEqual(view.security("BBB", "2018-01-02")[0], ("S3", "CIK3"))
        self.assertEqual(view.security("BBB", "2017-01-03"), (None, "no_dated_mapping"))

    def test_overlap_is_not_guessed(self):
        view = self.view(ticker(1, "AAA", "S1"), ticker(2, "AAA", "S2", "CIK2"))
        self.assertEqual(view.security("AAA", "2017-01-03"), (None, "ambiguous_mapping"))
        self.assertEqual(
            view.industry("AAA", "2017-01-03", "sec-sic")["reason"], "ambiguous_mapping"
        )

    def test_rename_and_reclassification(self):
        kind = dict(taxonomy="sec-sic", issuer_id="CIK1", label="x")
        view = self.view(
            ticker(1, "OLD", "S1", end="2017-01-03"),
            ticker(2, "NEW", "S1", start="2017-01-03"),
            row("issuer", 3, issuer_id="CIK1", name="Old Co", end="2017-01-03"),
            row("issuer", 4, issuer_id="CIK1", name="New Co", start="2017-01-03"),
            row("class", 5, code="3571", end="2018-01-02", **kind),
            row("class", 6, code="7372", start="2018-01-02", **kind),
            row("complete", 7, index="idx"),
            member(8, "S1"),
        )
        self.assertEqual(view.members("idx", "2016-12-30")["symbols"], ["OLD"])
        self.assertEqual(view.members("idx", "2017-01-03")["symbols"], ["NEW"])
        self.assertEqual(view.industry("NEW", "2017-06-01", "sec-sic")["code"], "3571")
        self.assertEqual(view.industry("NEW", "2018-06-01", "sec-sic")["code"], "7372")
        # A SIC code is never offered as another taxonomy.
        self.assertEqual(
            view.industry("NEW", "2018-06-01", "gics")["reason"], "no_dated_class"
        )

    def test_delayed_receipt_does_not_leak(self):
        late = member(
            2,
            "S1",
            start="2017-01-03",
            known_at="2017-03-01T00:00:00Z",
            observed_at="2019-01-01T00:00:00Z",
        )
        base = dict(known_at="2016-01-04T00:00:00Z")
        rows = [row("complete", 1, index="idx", **base), ticker(3, "AAA", "S1", **base), late]

        def names(cutoff, **kwargs):
            return self.view(*rows, cutoff=cutoff, **kwargs).members("idx", "2017-01-04")["symbols"]

        self.assertEqual(names("2017-02-01T00:00:00Z"), [])
        self.assertEqual(names("2017-03-02T00:00:00Z"), ["AAA"])
        self.assertEqual(names("2018-01-01T00:00:00Z", received_only=True), [])

    def test_revision_and_withdrawal(self):
        first = ticker(1, "AAA", "S1", observed_at="2018-01-01T00:00:00Z")
        fixed = dict(first, issuer_id="CIK9", observed_at="2019-01-01T00:00:00Z")
        self.assertEqual(append(self.root, [first, first, fixed])["added"], 2)
        self.assertEqual(append(self.root, [first])["added"], 0)
        with self.assertRaisesRegex(ValueError, "two versions"):
            append(self.root, [dict(first, issuer_id="CIK5")])
        rows = load(self.root)
        self.assertEqual(View(rows, "2018-06-01T00:00:00Z").security("AAA", "2017-01-03")[0][1], "CIK1")
        self.assertEqual(View(rows, NOW).security("AAA", "2017-01-03")[0][1], "CIK9")
        append(self.root, [dict(fixed, status="withdrawn", observed_at="2019-06-01T00:00:00Z")])
        self.assertEqual(View(load(self.root), NOW).security("AAA", "2017-01-03")[1], "no_dated_mapping")

    def test_snapshots_bracket(self):
        view = self.view(
            snap(1, "2017-01-03", ["AAA", "BBB"]), snap(2, "2017-03-01", ["AAA", "CCC"])
        )
        middle = view.members("idx", "2017-02-01")
        self.assertEqual(
            (middle["state"], middle["symbols"], middle["uncertain"], middle["gap_days"]),
            ("bracketed", ["AAA"], ["BBB", "CCC"], 57),
        )
        self.assertEqual(view.members("idx", "2017-03-01")["uncertain"], [])
        self.assertEqual(view.members("idx", "2016-12-30")["state"], "unknown")
        later = view.members("idx", "2017-12-29")
        self.assertEqual((later["state"], later["stale"]), ("carried", True))
        # Before the second list was public, it cannot narrow anything.
        early = self.view(
            snap(1, "2017-01-03", ["AAA", "BBB"]),
            snap(2, "2017-03-01", ["AAA", "CCC"]),
            cutoff="2017-02-01T00:00:00Z",
        )
        self.assertEqual(early.members("idx", "2017-02-01")["state"], "carried")
        with self.assertRaisesRegex(ValueError, "no complete dated history"):
            list(view.harness_events("idx"))

    def test_export_and_coverage(self):
        view = self.view(
            snap(1, "2017-01-03", ["AAA", "BBB"]),
            snap(2, "2017-03-01", ["AAA"]),
            ticker(3, "AAA", "S1"),
        )
        result = export(self.root, view, "idx", "2017-02-01", ["sec-sic"])
        meta = verify(self.root, result["version"])
        self.assertIn("survivorship_bias", meta["required_labels"])
        self.assertIn("retrospective_receipts", meta["required_labels"])
        self.assertEqual(set(meta["files"]), {"AAA", "BBB"})
        report = next(view.coverage("idx", ["2017-02-01"], ["sec-sic"]))
        self.assertEqual(report["identity"], {"known": 1})
        self.assertEqual(report["sec-sic"], {"no_dated_class": 1})
        with self.assertRaisesRegex(ValueError, "unknown on that day"):
            export(self.root, view, "idx", "2015-01-05", [])

    def test_invalid(self):
        for bad in (
            ticker(1, "AAA", "S1", end="2016-01-04"),
            ticker(1, "aaa", "S1"),
            snap(1, "2017-01-03", ["AAA", "AAA"]),
            snap(1, "2017-01-03", ["AAA"], extra=1),
            row("member", 1, index="idx"),
            ticker(1, "AAA", "S1", known_at="2021-01-01T00:00:00Z"),
        ):
            with self.assertRaises(ValueError):
                check(bad)

    def test_harness_join(self):
        try:
            from alpaca_harness.universe_membership import membership_from_rows
        except ImportError:
            self.skipTest("Harness not installed")
        view = self.view(
            row("complete", 1, index="idx"),
            ticker(2, "OLD", "S1", end="2017-01-03"),
            ticker(3, "NEW", "S1", start="2017-01-03"),
            ticker(4, "BBB", "S2", "CIK2"),
            member(5, "S1"),
            member(6, "S2", start="2016-05-02", end="2018-01-02"),
            member(7, "S2", start="2019-01-02"),
        )
        (table,) = membership_from_rows(view.harness_events("idx"), source="test")
        for day in ("2016-01-04", "2016-05-02", "2017-01-03", "2018-01-02", "2019-01-02"):
            self.assertEqual(
                sorted(table.members_as_of(date.fromisoformat(day))),
                view.members("idx", day)["symbols"],
            )
        self.assertFalse(table.is_covered(date(2016, 1, 3)))

    def test_list_history(self):
        clone = self.root.parent / "clone"
        (clone / "data").mkdir(parents=True)

        def git(*args, day=None):
            env = dict(PATH="/usr/bin:/bin:/opt/homebrew/bin", HOME=str(clone))
            if day:
                env.update(GIT_AUTHOR_DATE=day, GIT_COMMITTER_DATE=day)
            who = ["-c", "user.name=t", "-c", "user.email=t@example.org"]
            subprocess.run(["git", "-C", clone, *who, *args], check=True, env=env, capture_output=True)

        def commit(day, names):
            lines = [f"{s},GICS words,{cik}" for s, cik in names]
            text = "\n".join(["Symbol,GICS Sector,CIK", *lines]) + "\n"
            (clone / "data/constituents.csv").write_text(text)
            git("add", ".")
            git("commit", "-m", "x", day=day + "T12:00:00Z")

        rest = [(f"X{i}", 1000 + i) for i in range(490)]
        git("init")
        commit("2017-01-03", [("OLD", 1), ("TWOA", 2), ("TWOB", 2), *rest])
        commit("2017-02-01", [("BROKEN", 1)])
        commit("2017-03-01", [("NEW", 1), ("TWOA", 2), ("TWOB", 2), *rest])
        rows, skipped = receipts(clone, "idx", "git:test", "CC-BY-SA-4.0", NOW)
        self.assertEqual([s[1][:10] for s in skipped], ["2017-02-01"])
        self.assertNotIn("GICS", str(rows))
        append(self.root, rows)
        view = View(load(self.root), NOW)
        self.assertEqual(view.security("OLD", "2017-01-03")[0][0], "CIK0000000001:OLD")
        self.assertEqual(view.security("NEW", "2017-03-01")[0][0], "CIK0000000001:OLD")
        self.assertEqual(view.security("OLD", "2017-03-01")[1], "no_dated_mapping")
        self.assertNotEqual(
            view.security("TWOA", "2017-03-01")[0], view.security("TWOB", "2017-03-01")[0]
        )


if __name__ == "__main__":
    unittest.main()
