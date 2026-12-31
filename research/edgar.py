"""Decode raw SEC receipts; caller supplies verified filing metadata, not inferred dates."""

import json
import math
import re
from datetime import date
from html.parser import HTMLParser
from xml.etree import ElementTree as ET

from .sec import KEPT
from .store import sha, utc


def _text(body):
    if not 0 < len(body) <= 16 * 1024**2:
        raise ValueError("receipt size")
    return body.decode("utf-8-sig")


def _number(value):
    n = float(value)
    if not math.isfinite(n):
        raise ValueError("invalid number")
    return n


def company_facts(body, meta):
    data = json.loads(_text(body))
    if int(data["cik"]) != int(meta["cik"]):
        raise ValueError("Company Facts issuer")
    result = []
    for tag, entry in data["facts"].get("us-gaap", {}).items():
        if tag not in KEPT:
            continue
        for unit, rows in entry["units"].items():
            for row in rows:
                if row["accn"] != meta["accession"]:
                    continue
                if (
                    row["form"] != meta["form"]
                    or row["fy"] != meta["fy"]
                    or row["fp"] != meta["fp"]
                ):
                    raise ValueError("inconsistent fiscal identity")
                fact = {
                    k: row[k] for k in ("start", "end", "filed", "frame") if k in row
                }
                result.append(
                    dict(
                        fact,
                        taxonomy="us-gaap",
                        concept=tag,
                        unit=unit,
                        val=_number(row["val"]),
                    )
                )
    return result


def _attributes(text):
    return dict(re.findall(r'([\w:-]+)\s*=\s*"([^"]*)"', text))


def _tagged(text, name):
    """(attributes, content) of each element in document order, including one nested in
    another: combined reports wrap a shared value once per registrant."""
    found, opened = [], []
    for m in re.finditer(rf"<ix:{name}\s([^>]*)>|</ix:{name}\s*>", text):
        if m[1] is None:
            if opened:
                start, attributes = opened.pop()
                found.append((start, attributes, text[start : m.start()]))
        elif not m[1].endswith("/"):
            opened.append((m.end(), m[1]))
    return [(_attributes(a), content) for _, a, content in sorted(found)]


def _contexts(text, issuer):
    """Dates of each company-wide context, by id."""
    contexts = {}
    for m in re.finditer(
        r"<(?:\w+:)?context\s([^>]*)>(.*?)</(?:\w+:)?context>", text, re.S
    ):
        dates = dict(
            re.findall(
                r"<(?:\w+:)?(startDate|endDate|instant)>\s*(\d{4}-\d\d-\d\d)", m[2]
            )
        )
        cik = re.search(r"<(?:\w+:)?identifier[^>]*>\s*(\d+)", m[2])
        # Segment members, and co-registrants in a combined report, are not the issuer.
        if "ember" in m[2] or not cik or int(cik[1]) != int(issuer):
            continue
        contexts[_attributes(m[1]).get("id")] = dates
    return contexts


def segment_total(body, doc):
    """True when `Revenues` is absent from the income statement but contract revenue is
    there: that `Revenues` is a segment-note total, before sales between units or for
    one business. The statement is what is tagged ahead of the first per-share figure."""
    text = _text(body)
    contexts, seen = _contexts(text, doc["cik"]), set()
    for m in re.finditer(r"<ix:nonFraction\s([^>]*)>", text):
        a = _attributes(m[1])
        dates = contexts.get(a.get("contextRef")) or {}
        if "startDate" not in dates or dates.get("endDate") != doc["end"]:
            continue
        tag = a.get("name", "").partition(":")[2]
        if tag.startswith("EarningsPerShare"):
            return "Revenues" not in seen and any(
                t.startswith("RevenueFromContract") for t in seen
            )
        seen.add(tag)
    return False


def inline_facts(body, meta):
    """Company-wide facts tagged in the filing itself, for accessions that Company
    Facts omits. Returns (fiscal year, fiscal period, facts) or None."""
    text = _text(body)
    contexts, units, facts, labels = _contexts(text, meta["cik"]), {}, [], {}
    for m in re.finditer(r"<(?:\w+:)?unit\s([^>]*)>(.*?)</(?:\w+:)?unit>", text, re.S):
        names = re.findall(r"<(?:\w+:)?measure>\s*(?:\w+:)?(\w+)", m[2])
        units[_attributes(m[1]).get("id")] = "/".join(names)
    for a, content in _tagged(text, "nonNumeric"):
        if a.get("contextRef") in contexts and a.get("name") in (
            "dei:DocumentFiscalYearFocus",
            "dei:DocumentFiscalPeriodFocus",
        ):
            labels[a["name"]] = re.sub(r"<[^>]*>", "", content).strip()
    for a, content in _tagged(text, "nonFraction"):
        namespace, _, tag = a.get("name", "").partition(":")
        dates = contexts.get(a.get("contextRef"))
        if namespace != "us-gaap" or not dates or tag not in KEPT:
            continue
        shown = re.sub(r"<[^>]*>", "", content).replace(",", "").strip()
        if not re.fullmatch(r"\d+(\.\d+)?|\.\d+", shown):
            continue  # a dash or words: leave it missing rather than guess
        value = _number(f"{shown}e{int(a.get('scale') or 0)}")
        fact = dict(
            taxonomy="us-gaap",
            concept=tag,
            unit=units.get(a.get("unitRef")),
            end=dates.get("endDate") or dates.get("instant"),
            val=-value if a.get("sign") == "-" else value,
        )
        if "startDate" in dates:
            fact["start"] = dates["startDate"]
        if fact not in facts:
            facts.append(fact)
    year = labels.get("dei:DocumentFiscalYearFocus", "")
    period = labels.get("dei:DocumentFiscalPeriodFocus", "")
    if not facts or not re.fullmatch(r"\d{4}", year) or not period:
        return None
    return int(year), period, facts


class _Blocks(HTMLParser):
    blocks = {"div", "p", "br", "tr", "h1", "h2", "h3", "h4", "li"}
    hidden = {"script", "style", "ix:hidden", "ix:header", "head"}

    def __init__(self):
        super().__init__()
        self.lines = []
        self.skip = []

    def handle_starttag(self, tag, attrs):
        if tag in self.hidden:
            self.skip.append(tag)
        if tag in self.blocks:
            self.lines.append("\n")
        elif tag in ("td", "th"):
            self.lines.append(" ")

    def handle_endtag(self, tag):
        if self.skip and tag == self.skip[-1]:
            self.skip.pop()
        if tag in self.blocks:
            self.lines.append("\n")

    def handle_data(self, data):
        if not self.skip:
            self.lines.append(data)


def filing_html(body):
    parser = _Blocks()
    parser.feed(_text(body))
    parser.close()
    sections = {}
    key = None
    for line in "".join(parser.lines).splitlines():
        line = " ".join(line.split())
        if not line:
            continue
        if len(line) <= 180 and re.match(
            r"^(item\s+\d+(?:\.\d+)?[a-z]?\b|risk factors|risk disclosures|management.s discussion|md&a|acquisitions|debt|issuance)",
            line,
            re.I,
        ):
            key = line
            sections.setdefault(key, [])
        elif key:
            sections[key].append(line)
    return {title: " ".join(parts) for title, parts in sections.items() if parts}


def ownership(body, meta):
    text = _text(body)
    if "<!DOCTYPE" in text or "<!ENTITY" in text or "\x00" in text:
        raise ValueError("DTD not allowed")
    try:
        root = ET.fromstring(text)
    except ET.ParseError as exc:
        raise ValueError("invalid ownership XML") from exc
    for node in root.iter():
        node.tag = node.tag.split("}")[-1]
    if root.tag != "ownershipDocument" or root.findtext("documentType") != meta["form"]:
        raise ValueError("ownership identity")
    if int(root.findtext("issuer/issuerCik", "0")) != int(meta["cik"]):
        raise ValueError("ownership issuer")
    owners = []
    for owner in root.findall("reportingOwner/reportingOwnerId"):
        owners.append(
            owner.findtext("rptOwnerCik") + " " + owner.findtext("rptOwnerName")
        )
    if not owners:
        raise ValueError("missing reporting owner")
    notes = {
        n.attrib["id"]: "".join(n.itertext())
        for n in root.findall("footnotes/footnote")
    }
    transactions = []
    for table in ("nonDerivative", "derivative"):
        for row in root.findall(f"{table}Table/{table}Transaction"):
            price = row.findtext("transactionAmounts/transactionPricePerShare/value")
            security = row.findtext("securityTitle/value")
            code = row.findtext("transactionCoding/transactionCode")
            mode = row.findtext("ownershipNature/directOrIndirectOwnership/value")
            if not security or not code or mode not in ("D", "I"):
                raise ValueError("incomplete transaction")
            transactions.append(
                dict(
                    security=security,
                    code=code,
                    ownership=mode,
                    derivative=table == "derivative",
                    date=date.fromisoformat(
                        row.findtext("transactionDate/value", "")
                    ).isoformat(),
                    shares=_number(
                        row.findtext("transactionAmounts/transactionShares/value", "")
                    ),
                    price=_number(price) if price else None,
                    footnotes=[notes[n.attrib["id"]] for n in row.iter("footnoteId")],
                )
            )
    if not transactions:
        raise ValueError("no supported transactions")
    return dict(owners=owners, transactions=transactions)


def document(meta, receipt, *, facts=None, sections=None):
    """Build one evidence() input from Client.fetch tuples or archived equivalents."""
    body, digest, seen = receipt
    if sha(body) != digest:
        raise ValueError("receipt mismatch")
    doc = {k: meta[k] for k in ("accession", "form", "cik", "accepted_at")}
    doc.update(observed_at=utc(seen), source_hash=digest)
    if utc(doc["accepted_at"]) > doc["observed_at"]:
        raise ValueError("receipt before acceptance")
    if doc["form"] in ("4", "4/A"):
        if doc["form"] == "4/A":
            doc["replaces"] = meta["replaces"]
        doc.update(ownership(body, meta))
    elif doc["form"] in ("10-Q", "10-K", "10-Q/A", "10-K/A", "8-K", "8-K/A"):
        doc["sections"] = filing_html(body) if sections is None else sections
        if facts is not None:
            raw, pin, received = facts
            if sha(raw) != pin or not doc["form"].startswith("10-"):
                raise ValueError("facts mismatch")
            doc.update({k: meta[k] for k in ("end", "fy", "fp")})
            doc.update(
                facts=company_facts(raw, meta),
                facts_hash=pin,
                filing_observed_at=doc["observed_at"],
                facts_observed_at=utc(received),
            )
            doc["observed_at"] = max(doc["observed_at"], utc(received))
    else:
        raise ValueError("unsupported form")
    return doc
