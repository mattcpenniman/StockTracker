"""Bounded, resumable SEC receipt collection and its offline normalization.

fetch:     identified network reads -> append-only raw receipt archive
normalize: archive -> one evidence() source per symbol, no network
"""

import argparse
import fcntl
import http.client
import json
import os
import re
import sys
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from .edgar import _Blocks, _text, document, inline_facts, segment_total
from .sec import Client, evidence
from .store import atomic, encode, require_private, sha, symbol, utc

TICKERS = "https://www.sec.gov/files/company_tickers.json"
DATA = "https://data.sec.gov/"
# family -> forms, days back, most filings read. 460 days reaches the same quarter
# (or annual report) one year before the latest one.
FAMILIES = dict(
    periodic=(("10-K", "10-Q", "10-K/A", "10-Q/A"), 460, 12),
    events=(("8-K", "8-K/A"), 90, 25),
    insider=(("4", "4/A"), 90, 80),
)
MAPPING_DAYS = 7  # a ticker/CIK check expires unless a later run repeats it

CONTACT = Path("~/.config/stocktracker/sec-user-agent")  # private, never committed


def contact():
    """The owner's stored SEC contact; SEC_USER_AGENT overrides it."""
    path = CONTACT.expanduser()
    stored = path.read_text().strip() if path.is_file() else ""
    return os.environ.get("SEC_USER_AGENT") or stored


class Budget(Exception):
    pass


class Archive:
    """Raw bytes by digest plus an append-only journal of when each was received."""

    def __init__(self, root):
        require_private(root)
        self.root, self.journal = root, root / "receipts.jsonl"
        self.rows = {}
        if self.journal.exists():
            # An interrupted append leaves a last line without a newline: ignore it.
            for line in self.journal.read_bytes().split(b"\n")[:-1]:
                row = json.loads(line)
                self.rows.setdefault(row["url"], []).append(row)

    def add(self, url, body, seen):
        digest = sha(body)
        path = self.root / "raw" / digest
        if not path.exists():
            atomic(path, body)
        row = dict(url=url, sha256=digest, seen=utc(seen))
        with self.journal.open("ab+") as f:
            f.seek(0)
            data = f.read()
            if data and not data.endswith(b"\n"):
                f.truncate(data.rfind(b"\n") + 1)
            f.write(encode(row) + b"\n")
            f.flush()
            os.fsync(f.fileno())
        self.rows.setdefault(url, []).append(row)

    def get(self, url, cutoff=None):
        """Newest receipt by cutoff as (bytes, digest, first time these bytes were seen)."""
        rows = [
            r for r in self.rows.get(url, []) if cutoff is None or r["seen"] <= cutoff
        ]
        if not rows:
            return None
        digest = rows[-1]["sha256"]
        body = (self.root / "raw" / digest).read_bytes()
        if sha(body) != digest:
            raise ValueError("damaged receipt")
        return body, digest, min(r["seen"] for r in rows if r["sha256"] == digest)

    def last_seen(self, url, cutoff=None):
        return max(
            (
                r["seen"]
                for r in self.rows.get(url, [])
                if cutoff is None or r["seen"] <= cutoff
            ),
            default=None,
        )


def ciks(body):
    result = {}
    for row in json.loads(body).values():
        result.setdefault(row["ticker"].upper(), set()).add(int(row["cik_str"]))
    return result


def submissions_url(cik):
    return f"{DATA}submissions/CIK{cik:010}.json"


def facts_url(cik):
    return f"{DATA}api/xbrl/companyfacts/CIK{cik:010}.json"


def rows(columns):
    return [dict(zip(columns, values)) for values in zip(*columns.values())]


def listing(cik, body, today, read):
    """(raw list, filings, whether every page for the longest window was read)."""
    data = json.loads(body)
    if int(data["cik"]) != cik:
        raise ValueError("submissions issuer")
    oldest = (today - timedelta(days=max(f[1] for f in FAMILIES.values()))).isoformat()
    filings = rows(data["filings"]["recent"])
    complete = True
    pages = [p for p in data["filings"].get("files", []) if p["filingTo"] >= oldest]
    for number, page in enumerate(pages):
        if not re.fullmatch(r"CIK[0-9]{10}-submissions-[0-9]{3}\.json", page["name"]):
            raise ValueError("submissions page")
        # Newest pages first; four hold thousands of filings, enough for any window.
        older = read(DATA + "submissions/" + page["name"]) if number < 4 else None
        if older is None:
            complete = False
        else:
            filings.extend(rows(json.loads(older)))
    return data, list({f["accessionNumber"]: f for f in filings}.values()), complete


def select(filings, today):
    chosen = {}
    for family, (forms, days, limit) in FAMILIES.items():
        since = (today - timedelta(days=days)).isoformat()
        found = sorted(
            (f for f in filings if f["form"] in forms and f["filingDate"] >= since),
            key=lambda f: f["acceptanceDateTime"],
            reverse=True,
        )
        chosen[family] = dict(since=since, listed=len(found), filings=found[:limit])
    return chosen


def filing_url(cik, filing):
    name = filing["primaryDocument"]
    if filing["form"] in ("4", "4/A"):
        name = re.sub(r"^xsl[A-Za-z0-9]+/", "", name)  # raw XML, not the styled view
    accession = filing["accessionNumber"]
    if not re.fullmatch(r"\d{10}-\d{2}-\d{6}", accession) or not name:
        raise ValueError("filing address")
    return (
        f"https://www.sec.gov/Archives/edgar/data/{cik}/"
        f"{accession.replace('-', '')}/{name}"
    )


def issuer(archive, ticker, cutoff=None):
    listed = archive.get(TICKERS, cutoff)
    found = ciks(listed[0]).get(ticker.replace(".", "-"), set()) if listed else set()
    return found.pop() if len(found) == 1 else None


def fetch(archive, client, tickers, limit):
    """Refresh the changing indexes once, then download only filings not yet archived."""
    fresh, failed = set(), {}
    count = 0

    def read(url, refresh=False):
        nonlocal count
        if url in fresh or (not refresh and url in archive.rows):
            return archive.get(url)[0]
        if count >= limit:
            raise Budget
        count += 1
        body, _, seen = client.fetch(url, refresh=True)
        archive.add(url, body, seen)
        fresh.add(url)
        return body

    done, stopped = [], None
    try:
        read(TICKERS, refresh=True)
        for ticker in tickers:
            cik = issuer(archive, ticker)
            if cik is None:
                failed[ticker] = ["no single CIK for ticker"]
                continue
            problems = []

            def optional(url, refresh=False):
                try:
                    return read(url, refresh)
                except ValueError as exc:
                    problems.append(f"{url.rsplit('/', 1)[-1]}: {exc}")

            body = optional(submissions_url(cik), True)
            if body is not None:
                try:
                    today = datetime.now(timezone.utc).date()
                    _, filings, _ = listing(
                        cik, body, today, lambda u: optional(u, True)
                    )
                    optional(facts_url(cik), True)
                    for group in select(filings, today).values():
                        for filing in group["filings"]:
                            optional(filing_url(cik, filing))
                except (ValueError, KeyError, TypeError) as exc:
                    problems.append(f"filing list: {exc}")
            if problems:
                failed[ticker] = problems
            done.append(ticker)
    except Budget:
        stopped = "request limit reached; run again to continue"
    except (OSError, http.client.HTTPException) as exc:
        # Includes repeated 403/429: stop everyone rather than keep asking.
        stopped = f"SEC unavailable ({type(exc).__name__}); run again later"
    return dict(
        requests=count,
        completed=done,
        remaining=[t for t in tickers if t not in done and t not in failed],
        problems=failed,
        stopped=stopped,
    )


ITEM = re.compile(
    r"^(?:part\s+i+\W+)?item\s+(\d+(?:\.\d+)?[a-z]?)\b[\s.:\u2013\u2014-]*(.*)", re.I
)


def item_sections(form, body):
    """Longest text under each heading, so a table of contents never wins."""
    parser = _Blocks()
    parser.feed(_text(body))
    parser.close()
    found, key = [], None
    for line in "".join(parser.lines).splitlines():
        line = " ".join(line.split())
        match = ITEM.match(line) if len(line) <= 180 else None
        if match:
            key = match[1].upper()
            found.append((key, [match[2]] if match[2] else []))
        elif line and re.fullmatch(r"signatures?", line, re.I):
            key = None
        elif line and key:
            found[-1][1].append(line)
    best = {}
    for key, parts in found:
        text = " ".join(parts)
        if form.startswith("8-K"):
            title = f"Item {key}" if "." in key else None
        elif key == "1A" and re.match(r"risk factors", text, re.I):
            title = "Risk factors"
        elif key in ("2", "7") and re.match(
            r"management.{0,3}s discussion", text, re.I
        ):
            title = "Management's discussion"
        else:
            title = None
        if title and len(text) > len(best.get(title, "")):
            best[title] = text
    if not form.startswith("8-K"):
        best = {k: v for k, v in best.items() if len(v) >= 100}  # contents entry only
    return best


def fiscal(facts, accession):
    """The one fiscal period SEC assigned to this accession, if it is unambiguous."""
    found = {
        (r["form"], r["fy"], r["fp"])
        for tag in facts["facts"].get("us-gaap", {}).values()
        for unit in tag["units"].values()
        for r in unit
        if r["accn"] == accession
    }
    return found.pop() if len(found) == 1 else None


def link(doc, body, originals):
    """Accession that a 4/A fully replaces, or None when that cannot be shown."""
    match = re.search(rb"<dateOfOriginalSubmission>\s*(\d{4}-\d{2}-\d{2})", body)
    if not match:
        return None

    def keys(d):
        return Counter(
            (t["security"], t["date"], t["code"], t["derivative"])
            for t in d["transactions"]
        )

    found = [
        o
        for o in originals
        if o["filed"] == match[1].decode()
        and sorted(o["doc"]["owners"]) == sorted(doc["owners"])
    ]
    # A partial amendment must not erase the rows it does not repeat.
    if len(found) == 1 and not keys(found[0]["doc"]) - keys(doc):
        return found[0]["doc"]["accession"]
    return None


def normalize(archive, ticker, cutoff):
    cutoff = utc(cutoff)
    cik = issuer(archive, ticker, cutoff)
    if cik is None:
        raise ValueError("no single CIK for ticker")
    submissions = archive.get(submissions_url(cik), cutoff)
    if submissions is None:
        raise ValueError("filing list not collected")
    checked = min(
        archive.last_seen(TICKERS, cutoff),
        archive.last_seen(submissions_url(cik), cutoff),
    )
    today = date.fromisoformat(checked[:10])

    def older(url):
        receipt = archive.get(url, cutoff)
        return receipt and receipt[0]

    data, filings, complete = listing(cik, submissions[0], today, older)
    if ticker.replace(".", "-") not in [t.upper() for t in data["tickers"]]:
        raise ValueError("ticker and CIK disagree")
    padded = f"{cik:010}"
    facts = archive.get(facts_url(cik), cutoff)
    parsed_facts = json.loads(facts[0]) if facts else None
    documents, coverage, originals = [], {}, []
    for family, group in select(filings, today).items():
        skipped, used, no_facts, from_filing = {}, 0, [], []
        # Oldest first, so an amended Form 4 is read after its original.
        for filing in reversed(group["filings"]):
            accession, form = filing["accessionNumber"], filing["form"]
            try:
                receipt = archive.get(filing_url(cik, filing), cutoff)
                if receipt is None:
                    raise ValueError("not downloaded")
                meta = dict(
                    accession=accession,
                    form=form,
                    cik=padded,
                    accepted_at=utc(filing["acceptanceDateTime"]),
                )
                if family == "insider":
                    doc = document(dict(meta, replaces=None), receipt)
                    if form == "4/A":
                        doc["replaces"] = link(doc, receipt[0], originals)
                        if doc["replaces"] is None:
                            raise ValueError("amendment not linked to its original")
                        originals = [
                            o
                            for o in originals
                            if o["doc"]["accession"] != doc["replaces"]
                        ]
                    originals.append(dict(filed=filing["filingDate"], doc=doc))
                else:
                    period = (
                        parsed_facts
                        and family == "periodic"
                        and fiscal(parsed_facts, accession)
                    )
                    if period and period[0] == form:
                        meta.update(
                            end=filing["reportDate"], fy=period[1], fp=period[2]
                        )
                    doc = document(
                        meta,
                        receipt,
                        facts=facts if "fy" in meta else None,
                        sections=item_sections(form, receipt[0]),
                    )
                    if family == "periodic" and "fy" not in meta:
                        tagged = inline_facts(receipt[0], meta)
                        if tagged:
                            fy, fp, found = tagged
                            doc.update(
                                end=filing["reportDate"], fy=fy, fp=fp, facts=found
                            )
                            from_filing.append(accession)
                        else:
                            no_facts.append(accession)
                    if doc.get("facts") and segment_total(receipt[0], doc):
                        doc["segment_total"] = True
                documents.append(doc)
                used += 1
            except (ValueError, KeyError, TypeError) as exc:
                skipped[accession] = str(exc) or type(exc).__name__
        coverage[family] = dict(
            since=group["since"], listed=group["listed"], used=used, skipped=skipped
        )
        if family == "periodic":
            coverage[family]["without_facts"] = no_facts
            coverage[family]["facts_from_filing"] = from_filing
        benign = ("no supported transactions", "ownership issuer")
        failures = [r for r in skipped.values() if r not in benign]
        if not complete or failures or group["listed"] > len(group["filings"]):
            coverage[family]["status"] = "partial"
        elif not used:
            coverage[family]["status"] = "none_in_window"
        else:
            coverage[family]["status"] = "complete"
        # A new registrant (listing or holding-company change) has no older filings
        # under this CIK; say so instead of calling the window complete.
        first = min((f["filingDate"] for f in filings), default=today.isoformat())
        if first > group["since"]:
            coverage[family]["history_starts"] = first
            if coverage[family]["status"] == "complete":
                coverage[family]["status"] = "short_history"
    source = dict(
        mappings=[
            dict(
                symbol=ticker,
                cik=padded,
                verified=True,
                start=today.isoformat(),
                end=(today + timedelta(days=MAPPING_DAYS)).isoformat(),
                observed_at=checked,
            )
        ],
        documents=documents,
        coverage=dict(observed_at=checked, families=coverage),
    )
    return source


def main(argv=None):
    parser = argparse.ArgumentParser(prog="python -m research.collect")
    parser.add_argument("operation", choices=("fetch", "normalize"))
    parser.add_argument("symbols", nargs="*")
    parser.add_argument("--symbols-file", type=Path)
    parser.add_argument("--root", type=Path, required=True, help="private archive")
    parser.add_argument("--max-requests", type=int, default=400)
    parser.add_argument("--output", type=Path, help="private folder for normalize")
    parser.add_argument("--cutoff", help="normalize as of this time (default: now)")
    a = parser.parse_args(argv)
    names = a.symbols + (a.symbols_file.read_text().split() if a.symbols_file else [])
    tickers = list(dict.fromkeys(symbol(n) for n in names))
    if not 1 <= len(tickers) <= 600:
        parser.error("1 to 600 symbols required")
    require_private(a.root)
    with (a.root / ".lock").open("w") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            parser.error("another collection is using this archive")
        archive = Archive(a.root)
        if a.operation == "fetch":
            try:
                client = Client(contact())
            except ValueError:
                parser.error(f'store "Name contact@domain" in {CONTACT}')
            result = fetch(archive, client, tickers, a.max_requests)
            print(json.dumps(result))
            return 1 if result["stopped"] else 0
        if not a.output:
            parser.error("normalize requires --output")
        require_private(a.output)
        cutoff = a.cutoff or datetime.now(timezone.utc).isoformat()
        report, failed = {}, {}
        for ticker in tickers:
            path = a.output / (ticker + ".json")
            try:
                source = normalize(archive, ticker, cutoff)
                evidence(ticker, source, cutoff)
                atomic(path, encode(source))
                report[ticker] = source["coverage"]["families"]
            except (ValueError, KeyError, TypeError) as exc:
                path.unlink(missing_ok=True)  # never leave an older source in place
                failed[ticker] = str(exc) or type(exc).__name__
        totals = {
            family: Counter(r[family]["status"] for r in report.values())
            for family in FAMILIES
        }
        print(
            json.dumps(
                dict(
                    requested=len(tickers),
                    normalized=len(report),
                    totals=totals,
                    failed=failed,
                    symbols=report,
                )
            )
        )
        return 0


if __name__ == "__main__":
    sys.exit(main())
