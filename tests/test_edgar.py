import json
import unittest
from pathlib import Path
from tempfile import mkdtemp
from unittest.mock import patch

from research.edgar import document
from research.sec import Client, evidence
from research.store import publish, replicate, sha

STAMP = "2024-05-01T20:00:00Z"
META = dict(
    accession="123",
    cik="0000123456",
    accepted_at=STAMP,
    form="10-Q",
    fy=2024,
    fp="Q1",
    end="2024-03-31",
)


def receipt(raw, seen=STAMP):
    return raw, sha(raw), seen


class Edgar(unittest.TestCase):
    def test_facts(self):
        row = dict(
            accn="123",
            form="10-Q",
            fy=2024,
            fp="Q1",
            start="2024-01-01",
            end=META["end"],
            val=1200,
            filed="2024-05-01",
        )
        raw = json.dumps(
            {
                "cik": 123456,
                "facts": {
                    "us-gaap": {
                        "Revenues": {
                            "units": {"USD": [row, dict(row, accn="999", val=1)]}
                        }
                    }
                },
            }
        ).encode()
        body = (
            b"<h1>Item 1A. Risk Factors</h1><script>secret</script><p>A &amp; B <i>open"
        )
        doc = document(META, receipt(body), facts=receipt(raw, "2024-05-02T00:00:00Z"))
        self.assertEqual(doc["sections"], {"Item 1A. Risk Factors": "A & B open"})
        source = dict(
            mappings=[
                dict(
                    verified=True,
                    symbol="X",
                    cik=META["cik"],
                    start="2020",
                    end="2030",
                    observed_at=STAMP,
                )
            ],
            documents=[doc],
        )
        self.assertFalse(evidence("X", source, STAMP)["fundamentals"])
        out = evidence("X", source, "2024-05-03T00:00:00Z")
        self.assertEqual(out["fundamentals"]["revenue"], 1200)
        self.assertEqual(out["fundamental_history"][0]["facts_hash"], sha(raw))
        with self.assertRaises(ValueError):
            document(META, (body, "0" * 64, STAMP))

    def test_xml(self):
        xml = b"""<ownershipDocument xmlns="example"><documentType>4</documentType><issuer><issuerCik>123456</issuerCik></issuer>
        <reportingOwner><reportingOwnerId><rptOwnerCik>1</rptOwnerCik><rptOwnerName>A</rptOwnerName></reportingOwnerId></reportingOwner>
        <derivativeTable><derivativeTransaction><securityTitle><value>Option</value></securityTitle>
        <transactionDate><value>2024-04-30</value></transactionDate><transactionCoding><transactionCode>M</transactionCode></transactionCoding>
        <transactionAmounts><transactionShares><value>50</value><footnoteId id="F1"/></transactionShares></transactionAmounts>
        <ownershipNature><directOrIndirectOwnership><value>I</value></directOrIndirectOwnership></ownershipNature>
        </derivativeTransaction></derivativeTable><footnotes><footnote id="F1">Terms</footnote></footnotes></ownershipDocument>"""
        meta = dict(META, form="4")
        tx = document(meta, receipt(xml))["transactions"][0]
        self.assertTrue(tx["derivative"])
        self.assertEqual(tx["footnotes"], ["Terms"])
        self.assertIsNone(tx["price"])
        for bad in (xml[:-5], b"<!DOCTYPE foo>" + xml, xml.replace(b"123456", b"2")):
            with self.assertRaises(ValueError):
                document(meta, receipt(bad))

    @patch("research.sec.http.client.HTTPSConnection")
    def test_transport(self, connect):
        response = connect.return_value.getresponse.return_value
        response.getheader.side_effect = lambda k, default=None: default
        response.status = 200
        response.read.return_value = b"{}"
        url = "https://data.sec.gov/api/example.json"
        agent = "Test contact@example.org"
        c = Client(agent, sleep=lambda delay: None)
        for bad in (
            "http://www.sec.gov/a",
            "https://data.sec.gov.invalid/a",
            "https://www.sec.gov/../a",
        ):
            with self.assertRaises(ValueError):
                c.fetch(bad)
        connect.assert_not_called()
        self.assertEqual(c.fetch(url), c.fetch(url))
        connect.return_value.request.assert_called_once_with(
            "GET", "/api/example.json", headers={"User-Agent": agent}
        )
        response.read.assert_called_once_with(16 * 1024**2 + 1)
        response.status = 302
        with self.assertRaises(ValueError):
            c.fetch(url, refresh=True)
        response.status = 200
        response.getheader.side_effect = lambda k, default=None: (
            "99999999" if k == "Content-Length" else default
        )
        with self.assertRaises(ValueError):
            c.fetch(url, refresh=True)
        response.status = 429
        with self.assertRaises(TimeoutError):
            c.fetch(url, refresh=True)
        self.assertEqual(connect.return_value.close.call_count, 6)

    def test_replica(self):
        src, dst = Path(mkdtemp()), Path(mkdtemp())
        pin = publish(src, [dict(symbol="X")], {})
        self.assertEqual(replicate(src, dst, pin), pin)
        other = publish(src, [dict(symbol="Y")], {})
        (src / other / "Y.json").write_bytes(b"bad")
        with self.assertRaises(ValueError):
            replicate(src, dst, other)
        self.assertEqual((dst / "CURRENT").read_text().strip(), pin)
