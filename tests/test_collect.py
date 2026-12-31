import contextlib
import io
import json
import os
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import mkdtemp
from unittest.mock import patch

from research import collect
from research.collect import Archive, facts_url, fetch, filing_url, normalize
from research.daily import CLOSE, build, still_matched
from research.sec import Client, evidence

NOW = datetime.now(timezone.utc)
CIK = 849399
AGENT = "Test contact@example.org"


def ago(days):
    return (NOW - timedelta(days=days)).date().isoformat()


def later(minutes=5):
    return (datetime.now(timezone.utc) + timedelta(minutes=minutes)).isoformat()


def filing(number, form, days, name="doc.htm", report=""):
    return dict(
        accessionNumber=f"0000849399-26-{number:06}",
        filingDate=ago(days),
        reportDate=report,
        acceptanceDateTime=ago(days) + "T21:05:12.000Z",
        form=form,
        primaryDocument=name,
    )


def quarter(risk, commentary):
    return f"""<html><head><title>hidden</title></head><body>
    <table><tr><td>Item 2.</td><td>Management&#8217;s Discussion and Analysis</td><td>9</td></tr>
    <tr><td>Item 1A.</td><td>Risk Factors</td><td>30</td></tr></table>
    <p>Part I</p><p>Item 1. Financial Statements</p><p>numbers</p>
    <p>Item 2. Management&#8217;s Discussion and Analysis</p><p>{commentary * 9}</p>
    <p>Part II</p><p>Item 1A. Risk Factors</p><p>{risk * 9}</p>
    <p>Item 2. Unregistered Sales</p><p>none</p><p>Signatures</p><p>name</p></body></html>""".encode()


def form4(form="4", cik=CIK, codes=("S",), original="", extra=""):
    rows = "".join(
        f"""<nonDerivativeTransaction><securityTitle><value>Common</value></securityTitle>
        <transactionDate><value>{ago(20)}</value></transactionDate>
        <transactionCoding><transactionCode>{c}</transactionCode></transactionCoding>
        <transactionAmounts><transactionShares><value>10</value></transactionShares>
        <transactionPricePerShare><value>27.5</value></transactionPricePerShare></transactionAmounts>
        <ownershipNature><directOrIndirectOwnership><value>D</value></directOrIndirectOwnership></ownershipNature>
        </nonDerivativeTransaction>"""
        for c in codes
    )
    if original:
        extra = f"<dateOfOriginalSubmission>{original}</dateOfOriginalSubmission>"
    return f"""<?xml version="1.0"?><ownershipDocument><documentType>{form}</documentType>{extra}
    <issuer><issuerCik>{cik:010}</issuerCik></issuer><reportingOwner><reportingOwnerId>
    <rptOwnerCik>7</rptOwnerCik><rptOwnerName>Owner</rptOwnerName></reportingOwnerId></reportingOwner>
    <nonDerivativeTable>{rows}</nonDerivativeTable></ownershipDocument>""".encode()


class Site:
    """Offline stand-in for the SEC hosts; records every request."""

    def __init__(self):
        self.pages, self.calls, self.status = {}, [], 200
        self.filings = []
        self.older = [filing(99, "10-K", 900)]  # before every window
        self.facts = {}
        old, new = (430, 65)
        self.add(
            filing(1, "10-Q", old - 30, report=ago(old)),
            quarter("Old risk. ", "Old view. "),
        )
        self.add(
            filing(2, "10-Q", new - 30, report=ago(new)),
            quarter("New risk. ", "New view. "),
        )
        self.fact(1, 2025, old, 1000)
        self.fact(2, 2026, new, 1100)
        self.add(
            filing(3, "8-K", 30),
            b"<p>Item 2.02 Results of Operations</p><p>Results released.</p>"
            b"<p>Item 9.01 Exhibits</p><p>99.1</p>",
        )
        self.add(filing(4, "4", 18, "xslF345X05/own.xml"), form4())

    def add(self, row, body):
        self.filings.append(row)
        self.pages[filing_url(CIK, row)] = body

    def fact(self, number, fy, end, value):
        self.facts.setdefault("Revenues", []).append(
            dict(
                accn=f"0000849399-26-{number:06}",
                form="10-Q",
                fy=fy,
                fp="Q2",
                start=ago(end + 89),
                end=ago(end),
                val=value,
            )
        )

    def get(self, url, headers, timeout, limit):
        self.calls.append(url)
        if self.status != 200:
            return self.status, b""
        if url == collect.TICKERS:
            body = {
                "0": dict(cik_str=CIK, ticker="GEN"),
                "1": dict(cik_str=5, ticker="BRK-B"),
            }
        elif url == collect.submissions_url(CIK):
            listed = self.filings + self.older
            columns = {k: [f[k] for f in listed] for k in listed[0]}
            body = dict(
                cik=str(CIK), tickers=["GEN"], filings=dict(recent=columns, files=[])
            )
        elif url == facts_url(CIK):
            tags = {t: dict(units=dict(USD=r)) for t, r in self.facts.items()}
            body = dict(cik=CIK, facts={"us-gaap": tags})
        elif url in self.pages:
            return 200, self.pages[url]
        else:
            return 404, b""
        return 200, json.dumps(body).encode()


class Collect(unittest.TestCase):
    def setUp(self):
        self.site, self.root = Site(), Path(mkdtemp())

    def fetch(self, tickers=("GEN",), limit=100):
        client = Client(AGENT, self.site.get, lambda delay: None)
        return fetch(Archive(self.root), client, list(tickers), limit)

    def result(self):
        cutoff = later()
        source = normalize(Archive(self.root), "GEN", cutoff)
        return source, evidence("GEN", source, cutoff)

    def test_fetch_and_reduce(self):
        report = self.fetch()
        self.assertEqual((report["problems"], report["stopped"]), ({}, None))
        self.assertEqual(report["requests"], 7)
        source, out = self.result()
        self.assertEqual(out["fundamentals"]["revenue"], 1100)
        self.assertAlmostEqual(out["fundamentals"]["growth_pct"], 10)
        self.assertEqual(out["basis"], "0000849399-26-000002")
        self.assertEqual(out["insider_activity"][0]["category"], "sale")
        changes = out["filing_changes"]
        self.assertEqual(
            [(c["kind"], c.get("topic")) for c in changes],
            [("text_change", "commentary"), ("text_change", "risk"), ("event", None)],
        )
        # The body, not the table of contents, and not the next item.
        self.assertTrue(
            changes[1]["after"]["excerpt"].startswith("Risk Factors New risk.")
        )
        self.assertNotIn("Unregistered", changes[1]["after"]["excerpt"])
        self.assertEqual(
            {k: v["status"] for k, v in out["sec_coverage"]["families"].items()},
            dict(periodic="complete", events="complete", insider="complete"),
        )
        self.assertNotIn(b"example.org", (self.root / "receipts.jsonl").read_bytes())

    def test_resume_and_new_filing(self):
        first = self.fetch(limit=5)
        self.assertIn("request limit", first["stopped"])
        self.assertEqual(first["remaining"], ["GEN"])
        source, out = self.result()
        self.assertEqual(out["reasons"]["insider_activity"], "partial_collection")
        self.assertIsNone(self.fetch()["stopped"])
        with (self.root / "receipts.jsonl").open("ab") as f:
            f.write(b'{"url": "interrupted')
        self.site.calls.clear()
        # A filing that appears later costs three index reads plus itself.
        self.site.add(filing(9, "4", 1, "own.xml"), form4(codes=("P",)))
        self.assertEqual(self.fetch()["requests"], 4)
        self.assertEqual(len(self.result()[1]["insider_activity"]), 2)
        with self.assertRaises(ValueError):
            normalize(Archive(self.root), "GEN", "2020-01-01T00:00:00Z")

    def test_throttled(self):
        self.site.status = 429
        report = self.fetch(["GEN", "BRK.B"])
        self.assertIn("SEC unavailable", report["stopped"])
        self.assertEqual(len(self.site.calls), 3)

    def test_bad_filings_are_reported_not_fatal(self):
        self.site.add(filing(10, "4", 5, "a.xml"), b"<ownershipDocument>")
        self.site.add(filing(11, "4", 5, "b.xml"), form4(cik=99))
        self.site.add(filing(12, "4", 5, "c.xml"), form4(codes=()))
        self.site.filings.append(filing(13, "4", 5, "missing.xml"))
        self.site.filings.append(self.site.filings[3])  # the same accession twice
        report = self.fetch()
        self.assertEqual(
            report["problems"]["GEN"], ["missing.xml: invalid response 404"]
        )
        source, out = self.result()
        self.assertEqual(len(out["insider_activity"]), 1)
        family = source["coverage"]["families"]["insider"]
        self.assertEqual(
            (family["listed"], family["used"], family["status"]), (5, 1, "partial")
        )
        self.assertEqual(
            sorted(family["skipped"].values()),
            [
                "invalid ownership XML",
                "no supported transactions",
                "not downloaded",
                "ownership issuer",
            ],
        )

    def test_new_registrant_and_bank_revenue(self):
        self.site.filings.pop(0)
        self.site.older = []
        rows = self.site.facts.pop("Revenues")
        self.site.facts["RevenuesNetOfInterestExpense"] = rows
        self.fetch()
        source, out = self.result()
        families = source["coverage"]["families"]
        self.assertEqual(families["periodic"]["status"], "short_history")
        self.assertEqual(families["periodic"]["history_starts"], ago(35))
        self.assertEqual(families["insider"]["status"], "short_history")
        self.assertEqual(out["reasons"]["filing_changes"], "short_history")
        self.assertEqual(out["fundamentals"]["revenue"], 1100)
        self.assertIsNone(out["fundamentals"]["growth_pct"])

    def test_report_missing_from_company_facts(self):
        start, end = ago(65 + 89), ago(65)

        def context(name, cik, extra=""):
            return (
                f'<xbrli:context id="{name}"><xbrli:entity><xbrli:identifier scheme="x">{cik:010}'
                f"</xbrli:identifier>{extra}</xbrli:entity><xbrli:period><xbrli:startDate>{start}"
                f"</xbrli:startDate><xbrli:endDate>{end}</xbrli:endDate></xbrli:period></xbrli:context>"
            )

        def tag(name, context, value, extra=""):
            return (
                f'<ix:nonFraction unitRef="u" contextRef="{context}" name="us-gaap:{name}" '
                f'scale="6"{extra}>{value}</ix:nonFraction>'
            )

        tags = (
            context("all", CIK)
            + context(
                "part",
                CIK,
                "<xbrldi:explicitMember>a:SomeMember</xbrldi:explicitMember>",
            )
            + context("other", 99)
            + '<xbrli:unit id="u"><xbrli:measure>iso4217:USD</xbrli:measure></xbrli:unit>'
            # Combined reports nest one registrant's tag inside the other's.
            + '<ix:nonNumeric name="dei:DocumentFiscalYearFocus" contextRef="other">'
            + '<ix:nonNumeric name="dei:DocumentFiscalYearFocus" contextRef="all">'
            + "<span>2026</span></ix:nonNumeric></ix:nonNumeric>"
            + '<ix:nonNumeric name="dei:DocumentFiscalPeriodFocus" contextRef="all">Q2</ix:nonNumeric>'
            + tag("Revenues", "other", tag("Revenues", "all", "1,<b>100</b>.5"))
            + tag("Revenues", "part", "7")
            + tag("Revenues", "other", "8")
            + tag("NetIncomeLoss", "all", "12", ' sign="-"')
        )
        self.site.facts["Revenues"].pop()
        self.fetch()
        out = self.result()[1]
        self.assertEqual(out["reasons"]["fundamentals"], "newer_report_without_facts")
        self.assertEqual(out["fundamentals"]["revenue"], 1000)
        url = filing_url(CIK, self.site.filings[1])
        self.site.pages[url] += tags.encode()
        Archive(self.root).add(url, self.site.pages[url], NOW.isoformat())
        source, out = self.result()
        self.assertEqual(out["fundamentals"]["revenue"], 1100500000)
        self.assertEqual(out["fundamentals"]["income"], -12000000)
        self.assertNotIn("fundamentals", out["reasons"])
        self.assertEqual(
            source["coverage"]["families"]["periodic"]["facts_from_filing"],
            [out["basis"]],
        )

    def test_other_issuer_only_is_complete(self):
        self.site.filings.pop()
        self.site.add(filing(11, "4", 5, "b.xml"), form4(cik=99))
        self.fetch()
        self.assertEqual(
            self.result()[1]["reasons"]["insider_activity"], "none_in_window"
        )

    def test_amendments(self):
        self.site.add(
            filing(20, "4/A", 10, "a.xml"),
            form4("4/A", codes=("S", "F"), original=ago(18)),
        )
        self.fetch()
        out = self.result()[1]
        self.assertEqual([t["code"] for t in out["insider_activity"]], ["S", "F"])
        self.assertEqual(len(out["insider_superseded"]), 1)
        # One that repeats only some rows must not erase the original.
        self.site.add(
            filing(21, "4/A", 9, "b.xml"), form4("4/A", codes=("F",), original=ago(10))
        )
        self.fetch()
        source, out = self.result()
        self.assertEqual(len(out["insider_activity"]), 2)
        self.assertIn(
            "not linked", str(source["coverage"]["families"]["insider"]["skipped"])
        )
        # Amended facts replace the original period.
        self.site.add(
            filing(22, "10-Q/A", 8, report=ago(65)), quarter("New risk. ", "New view. ")
        )
        self.site.fact(22, 2026, 65, 1200)
        self.site.facts["Revenues"][-1]["form"] = "10-Q/A"
        self.fetch()
        out = self.result()[1]
        self.assertEqual(out["fundamentals"]["revenue"], 1200)
        self.assertEqual(len(out["fundamental_history"]), 3)

    def test_total_revenue_and_missing_section(self):
        tag = "RevenueFromContractWithCustomerExcludingAssessedTax"
        self.site.facts[tag] = [dict(self.site.facts["Revenues"][1], val=300)]
        self.site.pages[filing_url(CIK, self.site.filings[1])] = b"<p>Item 1. Other</p>"
        self.fetch()
        out = self.result()[1]
        self.assertEqual(out["fundamentals"]["revenue"], 1100)
        self.assertEqual(
            {c["kind"] for c in out["filing_changes"]}, {"section_not_found", "event"}
        )

    def test_contract_revenue_that_is_only_a_slice(self):
        rows = self.site.facts.pop("Revenues")
        self.site.facts["RevenueFromContractWithCustomerExcludingAssessedTax"] = rows
        lease = self.site.facts["OperatingLeaseLeaseIncome"] = [dict(rows[1], val=200)]
        self.fetch()
        self.assertEqual(self.result()[1]["fundamentals"]["revenue"], 1100)
        lease[0]["val"] = 90000
        self.fetch()
        out = self.result()[1]
        self.assertIsNone(out["fundamentals"]["revenue"])
        self.assertIsNone(out["fundamentals"]["growth_pct"])
        self.assertIn("revenue", out["reasons"])
        # A utility's stated total wins over its contract revenue.
        self.site.facts["RegulatedAndUnregulatedOperatingRevenue"] = [
            dict(r, val=r["val"] + 10) for r in rows
        ]
        self.fetch()
        self.assertEqual(self.result()[1]["fundamentals"]["revenue"], 1110)

    def test_revenues_only_in_the_segment_note(self):
        name = "RevenueFromContractWithCustomerExcludingAssessedTax"
        self.site.facts[name] = [
            dict(r, val=r["val"] - 100) for r in self.site.facts["Revenues"]
        ]

        def page(*tags):
            return (
                f'<xbrli:context id="all"><xbrli:entity><xbrli:identifier scheme="x">{CIK:010}'
                f"</xbrli:identifier></xbrli:entity><xbrli:period><xbrli:startDate>{ago(154)}"
                f"</xbrli:startDate><xbrli:endDate>{ago(65)}</xbrli:endDate></xbrli:period></xbrli:context>"
                + "".join(
                    f'<ix:nonFraction contextRef="all" name="us-gaap:{t}">1</ix:nonFraction>'
                    for t in tags
                )
            ).encode()

        url = filing_url(CIK, self.site.filings[1])
        for tags, expected in [
            ((name, "EarningsPerShareDiluted", "Revenues"), 1000),
            ((name, "Revenues", "EarningsPerShareDiluted"), 1100),
            ((name, "Revenues"), 1100),
        ]:
            self.site.pages[url] = page(*tags)
            self.fetch()
            Archive(self.root).add(url, self.site.pages[url], NOW.isoformat())
            self.assertEqual(
                self.result()[1]["fundamentals"]["revenue"], expected, tags
            )

    def test_saved_filings_survive_an_expired_match(self):
        self.fetch()
        source = self.result()[0]
        cutoff = datetime.now(timezone.utc).isoformat()
        today = cutoff[:10]
        match = source["mappings"][0]
        past = dict(match, start=ago(30), end=ago(20))
        with self.assertRaisesRegex(ValueError, "CIK"):
            evidence("GEN", dict(source, mappings=[past]), cutoff)
        kept, expired = still_matched("GEN", dict(source, mappings=[past]), cutoff)
        self.assertEqual(expired, ago(20))
        self.assertEqual(kept["mappings"][0]["end"], today)
        found = evidence("GEN", kept, cutoff)
        self.assertEqual(found["fundamentals"]["revenue"], 1100)
        # The SEC check keeps its own date, so readers can see how old the data is.
        self.assertEqual(found["sec_coverage"], source["coverage"])
        # A valid match is untouched; an unsafe one still gives nothing.
        self.assertEqual(still_matched("GEN", source, cutoff), (source, None))
        for bad in (
            [past, dict(past, cik="0000000009", end=ago(25))],
            [dict(past, verified=False)],
            [dict(past, symbol="OLD")],
            [dict(past, observed_at="2999-01-01T00:00:00+00:00")],
            [],
        ):
            other = dict(source, mappings=bad)
            self.assertEqual(still_matched("GEN", other, cutoff), (other, None))
            with self.assertRaises(ValueError):
                evidence("GEN", other, cutoff)

    def test_daily_and_harness(self):
        self.fetch()
        out, daily = Path(mkdtemp()), Path(mkdtemp())
        argv = [
            "normalize",
            "GEN",
            "BRK.B",
            "--root",
            str(self.root),
            "--output",
            str(out),
        ]
        with contextlib.redirect_stdout(io.StringIO()) as text:
            self.assertEqual(collect.main(argv), 0)
        report = json.loads(text.getvalue())
        self.assertEqual(report["failed"], {"BRK.B": "filing list not collected"})
        (out / "BAD.json").write_text(json.dumps(dict(mappings=[], documents=[])))
        cutoff = datetime.now(timezone.utc).isoformat()
        day = [d for d in CLOSE if CLOSE[d] <= cutoff][-1]
        empty = dict(bars=[], actions=[])
        request = dict(
            session=day, cutoff=cutoff, symbols=dict(GEN=empty, BAD=empty, XYZ=empty)
        )
        result = build(daily, request, out)
        self.assertEqual(result["sec_rejected"], {"BAD": "ambiguous or absent CIK"})
        self.assertEqual(build(daily, request, out)["changed"], 0)
        rows = {
            t: json.loads((daily / result["version"] / f"{t}.json").read_bytes())
            for t in ("GEN", "BAD", "XYZ")
        }
        self.assertEqual(rows["GEN"]["fundamentals"]["revenue"], 1100)
        self.assertEqual(rows["BAD"]["null_reasons"]["sec"], "rejected")
        self.assertEqual(rows["XYZ"]["null_reasons"]["sec"], "not_collected")
        try:
            from alpaca_harness.analysis_exports import financial, read_export
        except ModuleNotFoundError as exc:
            self.skipTest(str(exc))
        row, _ = read_export("GEN", datetime.now(timezone.utc), daily)
        shown = financial(row, "get_company_fundamentals", "detailed")
        self.assertEqual(shown["fundamentals"]["revenue"], 1100)
        self.assertEqual(shown["period"]["form"], "10-Q")
        self.assertEqual(
            financial(row, "get_insider_activity", "summary")["insider_activity_count"],
            1,
        )

    def test_identity_required(self):
        with patch.dict(os.environ), contextlib.redirect_stderr(io.StringIO()):
            os.environ.pop("SEC_USER_AGENT", None)
            stored = self.root / "contact"
            with patch.object(collect, "CONTACT", stored):
                with self.assertRaises(SystemExit):
                    collect.main(["fetch", "GEN", "--root", str(self.root)])
                stored.write_text(AGENT + "\n")
                self.assertEqual(collect.contact(), AGENT)
