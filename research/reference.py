"""Dated index membership, security identity and industry evidence. No network.

`receipts.jsonl` is append-only. Every row names its source and two times: `known_at`, when
the source says it became public, and `observed_at`, when this archive received it. Reads
take a day (what was true) and a cutoff (what could be known). Intervals are [start, end).
"""

import argparse
import json
import os
from collections import Counter
from datetime import date, datetime, timezone
from pathlib import Path

from .store import atomic, encode, publish, require_private, sha, symbol, utc

FIELDS = {
    # One ticker of one security. A security keeps its id when the ticker changes.
    "ticker": {"security_id", "issuer_id", "symbol"},
    "issuer": {"issuer_id", "name"},
    # Sourced membership dates, for example an index announcement.
    "member": {"index", "security_id"},
    # `taxonomy` is part of the key: SEC SIC, a vendor sector and an ETF label never mix.
    "class": {"taxonomy", "issuer_id", "code", "label"},
    # A complete list as published once. It proves nothing about other days.
    "snapshot": {"index", "symbols"},
    # The source holds every change of this index in the interval.
    "complete": {"index"},
}
COMMON = {"kind", "source", "record_id", "observed_at", "known_at", "licence", "status"}
VERSION = ("source", "record_id", "known_at", "observed_at")
STALE_DAYS = 100  # A quarterly rebalance has been missed after this.


def iso(value):
    return date.fromisoformat(value).isoformat()


def check(row):
    row = dict(row)
    kind = row.get("kind")
    if kind not in FIELDS:
        raise ValueError("unknown receipt kind")
    dated = {"day"} if kind == "snapshot" else {"start", "end"}
    if row.keys() - (COMMON | FIELDS[kind] | dated):
        raise ValueError("unknown fields")
    for name in ("source", "record_id", *sorted(FIELDS[kind] - {"symbols", "label"})):
        if not isinstance(row.get(name), str) or not row[name].strip():
            raise ValueError(f"{name} required")
    row["observed_at"] = utc(row["observed_at"])
    row["known_at"] = utc(row.get("known_at") or row["observed_at"])
    if row["known_at"] > row["observed_at"]:
        raise ValueError("received before it was public")
    row.setdefault("licence", "unknown")
    if row.setdefault("status", "active") not in ("active", "withdrawn"):
        raise ValueError("invalid status")
    if kind == "snapshot":
        row["symbols"] = sorted(map(symbol, row["symbols"]))
        if not row["symbols"] or len(set(row["symbols"])) != len(row["symbols"]):
            raise ValueError("empty or duplicate snapshot")
        if iso(row["day"]) > row["known_at"][:10]:
            raise ValueError("snapshot is dated after it was public")
    else:
        row.setdefault("end", None)
        if row["end"] is not None and iso(row["end"]) <= iso(row["start"]):
            raise ValueError("empty interval")
        iso(row["start"])
    if kind == "ticker":
        symbol(row["symbol"])
    return row


def load(root):
    path = root / "receipts.jsonl"
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines()]


def append(root, rows):
    require_private(root)
    held = load(root)
    seen = {encode(r) for r in held}
    versions = {tuple(r[k] for k in VERSION) for r in held}
    new = []
    for row in map(check, rows):
        if encode(row) in seen:
            continue
        key = tuple(row[k] for k in VERSION)
        if key in versions:
            raise ValueError(f"two versions of {key} at one time")
        versions.add(key)
        seen.add(encode(row))
        new.append(row)
    if new:
        body = b"".join(encode(r) + b"\n" for r in held + new)
        atomic(root / "receipts.jsonl", body)
    return dict(added=len(new), held=len(held) + len(new))


class View:
    """Everything knowable at one cutoff.

    With `received_only`, a row counts from the day this archive got it. Otherwise it counts
    from its source's own publication time, and results are labelled retrospective.
    """

    def __init__(self, rows, cutoff, received_only=False):
        self.cutoff = utc(cutoff)
        self.clock = "observed_at" if received_only else "known_at"
        latest = {}
        for row in rows:
            if row[self.clock] > self.cutoff:
                continue
            key = row["source"], row["record_id"]
            order = row[self.clock], row["known_at"], row["observed_at"]
            if key not in latest or latest[key][0] < order:
                latest[key] = order, row
        self.rows = [r for _, r in latest.values() if r["status"] == "active"]
        self.rows.sort(key=lambda r: (r["source"], r["record_id"]))

    def at(self, kind, day, **match):
        return [
            r
            for r in self.rows
            if r["kind"] == kind
            and r["start"] <= day
            and (r["end"] is None or day < r["end"])
            and all(r[k] == v for k, v in match.items())
        ]

    def security(self, ticker, day):
        """(ids, reason). A ticker reused by two securities on one day is not resolved."""
        found = {(r["security_id"], r["issuer_id"]) for r in self.at("ticker", day, symbol=ticker)}
        if len(found) == 1:
            return found.pop(), None
        return None, "ambiguous_mapping" if found else "no_dated_mapping"

    def industry(self, ticker, day, taxonomy):
        ids, reason = self.security(ticker, day)
        if reason:
            return dict(code=None, label=None, reason=reason)
        rows = self.at("class", day, taxonomy=taxonomy, issuer_id=ids[1])
        found = {r["code"]: r for r in rows}
        if len(found) != 1:
            reason = "ambiguous_class" if found else "no_dated_class"
            return dict(code=None, label=None, reason=reason)
        row = found.popitem()[1]
        return dict(code=row["code"], label=row.get("label"), reason=None)

    def members(self, index, day):
        """Who was in the index, and how well that is known.

        `complete`: a source with every change covers the day. `bracketed`: snapshots exist on
        or before and after the day; names in both are listed, names in one are uncertain.
        `carried`: only an earlier snapshot exists. `unknown`: nothing earlier exists.
        A name that joined and left between two snapshots is invisible to `bracketed`.
        """
        result = dict(index=index, day=day, symbols=[], uncertain=[], unresolved=[], basis=[])
        if spans := self.at("complete", day, index=index):
            for row in self.at("member", day, index=index):
                ids = {
                    r["symbol"] for r in self.at("ticker", day, security_id=row["security_id"])
                }
                if len(ids) == 1:
                    result["symbols"].extend(ids)
                else:
                    result["unresolved"].append(row["security_id"])
            result["symbols"] = sorted(set(result["symbols"]))
            return dict(
                result, state="complete", basis=[[r["source"], r["record_id"]] for r in spans]
            )
        shots = sorted(
            (r for r in self.rows if r["kind"] == "snapshot" and r["index"] == index),
            key=lambda r: (r["day"], r["known_at"], r["record_id"]),
        )
        before = [r for r in shots if r["day"] <= day]
        after = [r for r in shots if r["day"] >= day]
        if not before:
            return dict(result, state="unknown")
        first = before[-1]
        last = after[0] if after else None
        if last and last["day"] == day:
            first = last = [r for r in after if r["day"] == day][-1]
        have = set(first["symbols"])
        result["basis"] = [[first["source"], first["record_id"]]]
        if last is None:
            age = (date.fromisoformat(day) - date.fromisoformat(first["day"])).days
            return dict(
                result, state="carried", symbols=sorted(have), age_days=age, stale=age > STALE_DAYS
            )
        other = set(last["symbols"])
        if last is not first:
            result["basis"].append([last["source"], last["record_id"]])
        return dict(
            result,
            state="bracketed",
            symbols=sorted(have & other),
            uncertain=sorted(have ^ other),
            gap_days=(date.fromisoformat(last["day"]) - date.fromisoformat(first["day"])).days,
        )

    def coverage(self, index, days, taxonomies):
        """Counts per date and taxonomy, unknowns included."""
        for day in days:
            m = self.members(index, day)
            row = dict(
                day=day,
                state=m["state"],
                members=len(m["symbols"]),
                uncertain=len(m["uncertain"]),
                unresolved=len(m["unresolved"]),
                gap_days=m.get("gap_days"),
                identity=dict(Counter(self.security(s, day)[1] or "known" for s in m["symbols"])),
            )
            for taxonomy in taxonomies:
                row[taxonomy] = dict(
                    Counter(
                        self.industry(s, day, taxonomy)["reason"] or "known" for s in m["symbols"]
                    )
                )
            yield row

    def harness_events(self, index):
        """Rows for Harness `--membership-file`. Refused unless a source is complete.

        The first day lists everyone already in, so earlier dates stay unknown there too.
        """
        spans = [r for r in self.rows if r["kind"] == "complete" and r["index"] == index]
        if len(spans) != 1:
            raise ValueError(
                "no complete dated history; use a snapshot with --membership-snapshot-date"
            )
        span = spans[0]
        source = f"{span['source']}:{span['record_id']}"
        change = {}
        for row in (r for r in self.rows if r["kind"] == "member" and r["index"] == index):
            names = [
                r
                for r in self.rows
                if r["kind"] == "ticker" and r["security_id"] == row["security_id"]
            ]
            for name in names:
                start = max(row["start"], name["start"], span["start"])
                ends = [x for x in (row["end"], name["end"], span["end"]) if x]
                end = min(ends, default=None)
                if end is None or start < end:
                    change[start, name["symbol"], "addition"] = row
                    if end and end != span["end"]:
                        change[end, name["symbol"], "removal"] = row
        for (day, ticker, event), row in sorted(change.items()):
            yield dict(
                index=index,
                symbol=ticker,
                event_type=event,
                effective_from=day,
                source=source,
                source_id=row["record_id"],
                note=f"known {row['known_at']}, received {row['observed_at']}",
            )


def snapshot_row(index, path, source, licence, day, observed_at, known_at=None):
    """A stored list file (one ticker a line, # comments) as a snapshot receipt."""
    body = path.read_bytes()
    lines = [x.strip() for x in body.decode().splitlines()]
    return dict(
        kind="snapshot",
        index=index,
        symbols=[x for x in lines if x and not x.startswith("#")],
        day=day,
        source=source,
        record_id=sha(body),
        licence=licence,
        observed_at=observed_at,
        known_at=known_at or observed_at,
    )


def main():
    parser = argparse.ArgumentParser(prog="python -m research.reference")
    commands = parser.add_subparsers(dest="command", required=True)
    add = commands.add_parser("import", help="append receipts from a JSONL file")
    add.add_argument("input", type=Path)
    cover = commands.add_parser("coverage", help="counts per date and taxonomy")
    out = commands.add_parser("export", help="publish one dated record per known symbol")
    events = commands.add_parser("harness-events", help="rows for --membership-file")
    for command in (cover, out):
        command.add_argument("--day", action="append", required=True, type=iso)
        command.add_argument("--taxonomy", action="append", default=[])
    out.add_argument("--output", type=Path, required=True)
    for command in (cover, out, events):
        command.add_argument("index")
        command.add_argument("--cutoff", required=True)
        command.add_argument("--received-only", action="store_true")
    for command in (add, cover, out, events):
        command.add_argument("--root", type=Path, required=True)
    a = parser.parse_args()
    if a.command == "import":
        lines = a.input.read_text().splitlines()
        print(json.dumps(append(a.root, [json.loads(line) for line in lines if line])))
        return
    if utc(a.cutoff) > datetime.now(timezone.utc).isoformat():
        parser.error("cutoff is in the future")
    view = View(load(a.root), a.cutoff, a.received_only)
    if a.command == "harness-events":
        for row in view.harness_events(a.index):
            print(json.dumps(row))
    elif a.command == "coverage":
        for row in view.coverage(a.index, a.day, a.taxonomy):
            print(json.dumps(row))
    else:
        if len(a.day) != 1:
            parser.error("export takes one --day")
        require_private(a.output)
        print(json.dumps(export(a.output, view, a.index, a.day[0], a.taxonomy)))


def export(root, view, index, day, taxonomies):
    m = view.members(index, day)
    if m["state"] == "unknown":
        raise ValueError("membership unknown on that day")
    records = []
    for ticker in sorted({*m["symbols"], *m["uncertain"]}):
        ids, reason = view.security(ticker, day)
        records.append(
            dict(
                symbol=ticker,
                member=True if ticker in m["symbols"] else None,
                security_id=ids and ids[0],
                issuer_id=ids and ids[1],
                identity_reason=reason,
                industry={t: view.industry(ticker, day, t) for t in taxonomies},
            )
        )
    labels = ["retrospective_receipts"] if view.clock == "known_at" else []
    if m["state"] != "complete":
        labels.append("survivorship_bias")
    meta = dict(
        schema_version="reference-1",
        index=index,
        day=day,
        cutoff=view.cutoff,
        clock=view.clock,
        membership={k: v for k, v in m.items() if k not in ("symbols", "uncertain")},
        required_labels=labels,
    )
    return dict(version=publish(root, records, meta), symbols=len(records), state=m["state"])


if __name__ == "__main__":
    os.umask(0o077)
    main()
