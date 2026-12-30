import json
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from research.archive import inventory, resume
from research.daily import CLOSE, build, features
from research.sec import Client, evidence
from research.store import activate, verify

DAYS = list(CLOSE)[:321]
CUTOFF = "2018-01-01T00:00:00Z"


def sample():
    return dict(
        actions=[],
        bars=[
            dict(
                session=d,
                observed_at=CLOSE[d],
                o=i,
                h=i + 1,
                l=i - 1,
                c=i,
                v=10,
                feed="sip",
                adjustment="raw",
                final=True,
            )
            for i, d in enumerate(DAYS, 100)
        ],
    )


def folder():
    return Path(tempfile.mkdtemp())


def filing(form, number, **kwargs):
    stamp = f"2017-06-{number:02}T16:00:00Z"
    return dict(
        form=form,
        accession=str(number),
        accepted_at=stamp,
        observed_at=stamp,
        cik="123",
        source_hash="a" * 64,
        **kwargs,
    )


def source(*docs):
    return dict(
        mappings=[
            dict(
                symbol="XYZ",
                verified=True,
                start="2016-01-01",
                end="2019-01-01",
                cik="123",
                observed_at=CLOSE[DAYS[0]],
            )
        ],
        documents=docs,
    )


class Research(unittest.TestCase):
    def test_close(self):
        root = folder()
        data = sample()
        req = dict(
            session=DAYS[-1], cutoff=CUTOFF, symbols=dict(XYZ=data, SPY=sample())
        )
        report = build(root, req)
        print("daily:", report)
        version = report["version"]
        self.assertEqual(build(root, req)["changed"], 0)
        first = json.loads((root / version / "XYZ.json").read_bytes())["indicators"]
        self.assertEqual(
            [first[k] for k in ("rsi_14", "atr_14", "beta_20", "sma_200")],
            [100, 2, 1, 320.5],
        )
        correction = dict(data["bars"][-1], c=419, observed_at="2017-12-01T16:00:00Z")
        data["bars"].append(correction)
        with patch("research.store.activate", side_effect=OSError):
            with self.assertRaises(OSError):
                build(root, req)
        self.assertEqual((root / "CURRENT").read_text().strip(), version)
        verify(root, version)
        report = build(root, req)
        self.assertEqual(report["changed"], 1)

        def metrics(path, v):
            return json.loads((path / v / "XYZ.json").read_bytes())["indicators"]

        other = folder()
        self.assertEqual(
            metrics(root, report["version"]),
            metrics(other, build(other, req)["version"]),
        )
        req["symbols"]["SPY"]["bars"].pop()
        result = build(root, req)
        self.assertEqual(result["changed"], 2)
        self.assertIsNone(metrics(root, result["version"])["beta_20"])
        data["actions"] = [
            dict(session=DAYS[-2], observed_at=CLOSE[DAYS[-2]], kind="split")
        ]
        self.assertIsNone(metrics(root, build(root, req)["version"])["sma_5"])
        self.assertIsNone(features([], [])[0]["atr_14"])
        activate(root, version)

    def test_archive(self):
        root = folder()
        data = sample()
        data["bars"].pop(30)
        data["actions"] = [dict(session=DAYS[40], kind="split", ratio=2)]
        plan = dict(
            start=DAYS[0], end=DAYS[-1], symbols=dict(XYZ=data, ZZZ=dict(bars=[]))
        )
        print("inventory:", inventory(plan))
        self.assertIn("survivorship_bias", inventory(plan)["required_labels"])
        self.assertIn("pending", resume(root, plan, 1))
        v = resume(root, plan, 1)["version"]
        self.assertEqual(resume(root, plan)["version"], v)
        replica = folder()
        shutil.copytree(root / v, replica / v)
        self.assertEqual(verify(replica, v)["coverage"]["XYZ"], 320)
        self.assertEqual(resume(folder(), plan)["version"], v)
        (replica / v / "XYZ.json").write_text("tampered")
        with self.assertRaises(ValueError):
            verify(replica, v)

    def test_facts(self):
        def fact(concept, val, unit="USD"):
            return dict(
                taxonomy="us-gaap",
                concept=concept,
                val=val,
                unit=unit,
                start="2017-01-01",
                end="2017-03-31",
            )

        facts = [
            fact("Revenues", 100),
            fact("Revenues", 100),
            fact("Revenues", 20, "EUR"),
            fact("NetIncomeLoss", 12),
            fact("NetCashProvidedByUsedInOperatingActivities", 30),
        ]
        q = filing("10-Q", 2, end="2017-03-31", fy=2017, fp="Q2", facts=facts)
        a = filing(
            "10-Q/A",
            3,
            end=q["end"],
            fy=2017,
            fp="Q2",
            facts=facts + [fact("PaymentsToAcquirePropertyPlantAndEquipment", 5)],
        )
        annual = filing(
            "10-K",
            1,
            end="2016-09-30",
            fy=2016,
            fp="FY",
            facts=[dict(facts[0], start="2015-10-01", end="2016-09-30")],
        )
        src = source(annual, q, a, a)
        old = evidence("XYZ", src, q["accepted_at"])["fundamentals"]
        self.assertIsNone(old["free_cash_flow"])
        self.assertEqual(old["net_margin_pct"], 12)
        new = evidence("XYZ", src, CUTOFF)
        self.assertEqual(new["fundamentals"]["free_cash_flow"], 25)
        self.assertEqual(len(new["fundamental_history"]), 3)
        self.assertEqual(
            new["fundamental_history"][0]["selected"]["revenue"]["val"], 100
        )
        src["mappings"].append(dict(src["mappings"][0], cik="456"))
        with self.assertRaises(ValueError):
            evidence("XYZ", src, CUTOFF)

    def test_filings(self):
        tx = dict(
            date="2017-05-01",
            security="stock",
            shares=1,
            code="P",
            ownership="D",
            derivative=False,
        )
        owners = ["a", "b"]
        original = filing("4", 1, owners=owners, transactions=[tx])
        amended = filing(
            "4/A", 2, owners=owners, replaces="1", transactions=[tx, dict(tx, code="Z")]
        )
        src = source(
            original,
            amended,
            amended,
            filing("10-K", 3, sections={"Risk Factors": "old"}),
            filing("10-K", 4, sections={"Risk Disclosures": "<script"}),
            filing("8-K", 5),
        )
        output = evidence("XYZ", src, CUTOFF)
        self.assertEqual(len(output["insider_activity"]), 2)
        self.assertIsNone(output["insider_activity"][0]["price"])
        self.assertEqual(output["insider_activity"][1]["category"], "unknown")
        self.assertEqual(output["filing_changes"][0]["after"]["excerpt"], "&lt;script")
        self.assertEqual(output["filing_changes"][1]["kind"], "event")
        self.assertEqual(
            len(evidence("XYZ", src, original["accepted_at"])["insider_activity"]), 1
        )
        delays = []
        replies = iter([(429, b""), (200, b"{}")])
        client = Client(
            "Example test@example.org", lambda *args: next(replies), delays.append
        )
        url = "https://data.sec.gov/example"
        self.assertEqual(client.fetch(url), client.fetch(url))
        self.assertEqual(delays, [0.25, 2])

    def test_harness(self):
        try:
            from alpaca_harness.analysis import _rsi
            from alpaca_harness.features import _true_ranges
        except ModuleNotFoundError as exc:
            self.skipTest(str(exc))
        from research.archive import derive

        root = folder()
        data = sample()
        data["actions"] = [
            dict(
                symbol="XYZ",
                action_type="forward_split",
                effective_date=DAYS[50],
                new_rate=2,
                old_rate=1,
                source="fixture",
            )
        ]
        plan = dict(
            start=DAYS[0],
            end=DAYS[-1],
            symbols=dict(XYZ=data),
            action_sources=["fixture"],
        )
        outputs = derive(root, resume(root, plan)["version"], "XYZ")
        for series in outputs.values():
            self.assertEqual(series.bars[0].close, 50)
            metrics = features(data["bars"], [])[0]
            self.assertEqual(metrics["rsi_14"], _rsi([b.close for b in series.bars]))
            self.assertEqual(
                metrics["atr_14"], sum(_true_ranges(series.bars)[-14:]) / 14
            )
