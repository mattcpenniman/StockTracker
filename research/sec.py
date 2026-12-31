"""Point-in-time reduction of accession-scoped SEC receipts."""

import html
import http.client
import re
import threading
import time
from datetime import date, datetime, timezone
from urllib.parse import urlsplit

from .store import encode, sha, utc


def _https(url, headers, timeout, limit):
    target = urlsplit(url)
    conn = http.client.HTTPSConnection(target.hostname, timeout=timeout)
    try:
        conn.request("GET", target.path, headers=headers)
        response = conn.getresponse()
        if response.status != 200:
            return response.status, b""
        if response.getheader("Content-Encoding", "identity") != "identity":
            raise ValueError("compressed SEC response")
        length = response.getheader("Content-Length")
        if length is not None and not 0 <= int(length) <= limit:
            raise ValueError("SEC length limit")
        body = response.read(limit + 1)
        if len(body) > limit or (length is not None and len(body) != int(length)):
            raise ValueError("invalid SEC length")
        return response.status, body
    finally:
        conn.close()


class Client:
    """One serialized worker. Transport must disable redirects and cap response bytes."""

    def __init__(self, agent, transport=_https, sleep=time.sleep):
        if (
            not re.fullmatch(
                r"[ -~]{1,120} [A-Za-z0-9._+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}", agent
            )
            or "\n" in agent
            or "\r" in agent
        ):
            raise ValueError("identified agent required")
        self.agent, self.transport, self.sleep = agent, transport, sleep
        self.cache = {}
        self.lock = threading.Lock()

    def fetch(self, url, refresh=False):
        with self.lock:
            return self._fetch(url, refresh)

    def _fetch(self, url, refresh):
        if (
            not re.fullmatch(r"https://(data|www)\.sec\.gov/[A-Za-z0-9_/.-]+", url)
            or ".." in url
        ):
            raise ValueError("not SEC")
        if refresh or url not in self.cache:
            for delay in (0.25, 2, 4):
                self.sleep(delay)
                try:
                    status, body = self.transport(
                        url, {"User-Agent": self.agent}, 10, 16 * 1024**2
                    )
                except (TimeoutError, ConnectionError, http.client.IncompleteRead):
                    continue
                if status == 200 and len(body) <= 16 * 1024**2:
                    if url not in self.cache and len(self.cache) >= 8:
                        self.cache.pop(next(iter(self.cache)))
                    self.cache[url] = (
                        body,
                        sha(body),
                        datetime.now(timezone.utc).isoformat(),
                    )
                    break
                if status not in (403, 429, 500, 502, 503, 504):
                    raise ValueError(f"invalid response {status}")
            else:
                raise TimeoutError("SEC retry exhausted")
        return self.cache[url]


TAGS = dict(
    revenue=[
        "Revenues",  # the total; contract revenue can be only a part of it
        "RevenuesNetOfInterestExpense",  # banks
        "RegulatedAndUnregulatedOperatingRevenue",  # utilities
        "RevenueFromContractWithCustomerExcludingAssessedTax",
        "RevenueFromContractWithCustomerIncludingAssessedTax",
        "SalesRevenueNet",
    ],
    income=["NetIncomeLoss"],
    eps=["EarningsPerShareDiluted"],
    operating_cash_flow=["NetCashProvidedByUsedInOperatingActivities"],
    capex=["PaymentsToAcquirePropertyPlantAndEquipment"],
    cash=["CashAndCashEquivalentsAtCarryingValue"],
    debt=["LongTermDebtNoncurrent"],
    shares=["CommonStockSharesOutstanding"],
)
# Revenue that customer contracts leave out. When one of these is larger, the contract
# figure is only a slice (a landlord's fees, a bank's service charges), not the total.
OTHER_REVENUE = [
    "InterestAndDividendIncomeOperating",
    "InterestIncomeExpenseNet",
    "NoninterestIncome",
    "OperatingLeaseLeaseIncome",
    "RegulatedOperatingRevenue",
]
KEPT = {tag for tags in TAGS.values() for tag in tags} | set(OTHER_REVENUE)


def partial_revenue(facts, chosen):
    return chosen["concept"].startswith("RevenueFromContract") and any(
        f["concept"] in OTHER_REVENUE
        and f["unit"] == chosen["unit"]
        and f.get("start") == chosen["start"]
        and f["end"] == chosen["end"]
        and f["val"] > chosen["val"]
        for f in facts
    )


def reduce_facts(doc):
    end = date.fromisoformat(doc["end"])
    annual = doc["form"].startswith("10-K")
    metrics = {}
    selected = {}
    for key, tags in TAGS.items():
        unit = {"eps": "USD/shares", "shares": "shares"}.get(key, "USD")
        metrics[key] = None
        for tag in tags:
            if tag == "Revenues" and doc.get("segment_total"):
                continue
            candidates = []
            for fact in doc["facts"]:
                if (fact["taxonomy"], fact["concept"], fact["unit"], fact["end"]) != (
                    "us-gaap",
                    tag,
                    unit,
                    doc["end"],
                ):
                    continue
                if key in ("cash", "debt", "shares"):
                    if fact.get("start"):
                        continue
                else:
                    if not fact.get("start"):
                        continue
                    days = (end - date.fromisoformat(fact["start"])).days + 1
                    if not (350 <= days <= 380 if annual else 80 <= days <= 100):
                        continue
                candidates.append(fact)
            if candidates:
                if len(
                    {(r.get("start"), r["val"]) for r in candidates}
                ) == 1 and not partial_revenue(doc["facts"], candidates[0]):
                    metrics[key] = candidates[0]["val"]
                    selected[key] = candidates[0]
                break
    for name, a, b in [
        ("free_cash_flow", "operating_cash_flow", "capex"),
        ("net_margin_pct", "income", "revenue"),
    ]:
        metrics[name] = None
        if (
            metrics[a] is not None
            and metrics[b] is not None
            and selected[a]["start"] == selected[b]["start"]
        ):
            if name == "free_cash_flow" and metrics[b] >= 0:
                metrics[name] = metrics[a] - metrics[b]
            if name == "net_margin_pct" and metrics[b]:
                metrics[name] = 100 * metrics[a] / metrics[b]
    return metrics, selected


def safe(value):
    return html.escape(" ".join(str(value).split())[:4096])


def sections(doc):
    result = {}
    for title, text in doc.get("sections", {}).items():
        name = title.lower().strip()
        for alias, key in [
            ("risk factors", "risk"),
            ("risk disclosures", "risk"),
            ("md&a", "commentary"),
            ("management's discussion", "commentary"),
            ("acquisitions", "acquisitions"),
            ("debt", "debt"),
            ("issuance", "issuance"),
        ]:
            if alias in name:
                name = key
                break
        if name in result:
            raise ValueError("ambiguous section")
        result[name] = dict(
            section=safe(title), excerpt=safe(text), hash=sha(text.encode())
        )
    return result


def transactions(doc, meta):
    classes = {
        "P": "purchase",
        "S": "sale",
        "A": "grant",
        "M": "exercise",
        "F": "tax_withholding",
        "G": "gift",
        "C": "conversion",
    }
    for i, t in enumerate(doc["transactions"]):
        yield dict(
            meta,
            index=i,
            owners=[safe(o) for o in doc["owners"]],
            security=safe(t["security"]),
            code=safe(t["code"]),
            category=classes.get(t["code"], "unknown"),
            derivative=t["derivative"],
            ownership=safe(t["ownership"]),
            date=date.fromisoformat(t["date"]).isoformat(),
            shares=float(t["shares"]),
            price=None if t.get("price") is None else float(t["price"]),
            footnotes=[safe(n) for n in t.get("footnotes", [])],
        )


def evidence(ticker, source, cutoff):
    result = dict(
        fundamentals={},
        fundamental_history=[],
        filing_changes=[],
        insider_activity=[],
        insider_superseded=[],
        reasons={},
    )
    if not source:
        result["reasons"]["sec"] = "not_collected"
        return result
    cutoff = utc(cutoff)
    ids = {
        m["cik"]
        for m in source["mappings"]
        if m["symbol"] == ticker
        and m["verified"] is True
        and m["start"] <= cutoff[:10] <= m["end"]
        and utc(m["observed_at"]) <= cutoff
    }
    if len(ids) != 1:
        raise ValueError("ambiguous or absent CIK")
    cik = ids.pop()
    docs = {}
    for d in source["documents"]:
        if max(utc(d["accepted_at"]), utc(d["observed_at"])) > cutoff:
            continue
        if d["cik"] != cik or not re.fullmatch("[a-f0-9]{64}", d["source_hash"]):
            raise ValueError("source mismatch")
        acc = d["accession"]
        if acc in docs and docs[acc] != d:
            raise ValueError("conflicting replay")
        docs[acc] = d
    previous = {}
    insiders = {}
    history = result["fundamental_history"]
    for d in sorted(
        docs.values(), key=lambda d: (utc(d["accepted_at"]), d["accession"])
    ):
        form = d["form"]
        meta = {
            k: d[k]
            for k in (
                "accession",
                "form",
                "accepted_at",
                "observed_at",
                "source_hash",
                "cik",
            )
        }
        for key in ("facts_hash", "filing_observed_at", "facts_observed_at"):
            if key in d:
                meta[key] = d[key]
        meta["revision"] = sha(encode(d))
        if form in ("4", "4/A"):
            if form == "4/A":
                original = d["replaces"]
                if original not in insiders:
                    raise ValueError("unlinked amendment")
                result["insider_superseded"].extend(insiders.pop(original))
                meta["replaces"] = original
            insiders[d["accession"]] = list(transactions(d, meta))
        elif form in ("10-K", "10-Q", "10-K/A", "10-Q/A", "8-K", "8-K/A"):
            current = sections(d)
            changes = result["filing_changes"]
            if form.endswith("/A") or form == "8-K":
                changes.append(
                    dict(
                        meta,
                        kind="amendment" if form.endswith("/A") else "event",
                        sections=list(current.values()),
                    )
                )
            else:
                if form in previous:
                    anchor, prior = previous[form]
                    for key in sorted(prior.keys() | current.keys()):
                        before, after = prior.get(key), current.get(key)
                        if before != after:
                            changes.append(
                                dict(
                                    meta,
                                    kind="text_change"
                                    if before and after
                                    else "section_not_found",
                                    topic=safe(key),
                                    previous=anchor,
                                    before=before,
                                    after=after,
                                )
                            )
                previous[form] = (meta, current)
            if form.startswith("10-") and d.get("facts"):
                values, selected = reduce_facts(d)
                history.append(
                    dict(
                        meta,
                        end=d["end"],
                        fy=d["fy"],
                        fp=d["fp"],
                        metrics=values,
                        selected=selected,
                        facts=d["facts"],
                    )
                )
    result["insider_activity"] = [t for group in insiders.values() for t in group]
    if history:
        latest = max(history, key=lambda h: (h["end"], utc(h["accepted_at"])))
        if any(
            d["form"] in ("10-K", "10-Q")
            and not d.get("facts")
            and utc(d["accepted_at"]) > utc(latest["accepted_at"])
            for d in docs.values()
        ):
            # The figures below are real but not the newest report.
            result["reasons"]["fundamentals"] = "newer_report_without_facts"
        values = latest["metrics"].copy()
        result["fundamentals"] = values
        result["basis"] = latest["accession"]
        prior = [
            h
            for h in history
            if h["fy"] == latest["fy"] - 1
            and h["fp"] == latest["fp"]
            and h["form"].split("/")[0] == latest["form"].split("/")[0]
            and 350
            <= (date.fromisoformat(latest["end"]) - date.fromisoformat(h["end"])).days
            <= 380
        ]
        for metric, name in [("revenue", "growth_pct"), ("shares", "dilution_pct")]:
            base = prior[-1]["metrics"][metric] if prior else None
            values[name] = (
                (values[metric] / base - 1) * 100
                if base and base > 0 and values[metric] is not None
                else None
            )
        result["reasons"].update(
            {
                k: "missing_ambiguous_or_incomparable"
                for k, v in values.items()
                if v is None
            }
        )
    else:
        result["reasons"]["fundamentals"] = "no_eligible_facts"
    coverage = source.get("coverage")
    if coverage and utc(coverage["observed_at"]) <= cutoff:
        # Say whether an empty list means "none filed" or "not fully collected".
        result["sec_coverage"] = coverage
        families = coverage["families"]
        for key, names in [
            ("filing_changes", ("periodic", "events")),
            ("insider_activity", ("insider",)),
        ]:
            states = {families[n]["status"] for n in names}
            if "partial" in states:
                result["reasons"][key] = "partial_collection"
            elif "short_history" in states:
                result["reasons"][key] = "short_history"
            elif not result[key]:
                result["reasons"][key] = "none_in_window"
    return result
