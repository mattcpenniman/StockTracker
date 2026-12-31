"""Dated corporate-action evidence, kept apart from raw bars. No network.

`receipts.jsonl` is append-only and holds two kinds of row. An `action` is one source's
statement about one event; a later receipt with the same source and source_id revises or
cancels it. A `coverage` row says a source was asked about a symbol, family and date range,
so "no actions" can be told apart from "nobody looked".
"""

import argparse
import json
import math
import os
from datetime import datetime, timezone
from pathlib import Path

from .store import atomic, encode, publish, require_private, symbol, utc

# action_type values are those of alpaca_harness.corporate_actions.CorporateActionType.
FAMILIES = {
    "split": ("forward_split", "reverse_split", "stock_dividend"),
    "dividend": ("cash_dividend",),
    "identity": ("spin_off", "merger", "symbol_change", "delisting"),
}
TYPES = {kind: family for family, kinds in FAMILIES.items() for kind in kinds}
RATES = {
    "forward_split": ("new_rate", "old_rate"),
    "reverse_split": ("new_rate", "old_rate"),
    "stock_dividend": ("stock_dividend_rate",),
    "cash_dividend": ("cash_rate",),
}
TERMS = ("new_rate", "old_rate", "stock_dividend_rate", "cash_rate", "currency", "new_symbol")
RETURNS = (1, 5, 10, 20, 60)
AVERAGES = (5, 10, 20, 50, 100, 200)


def day(value):
    return datetime.strptime(value, "%Y-%m-%d").date().isoformat()


def check(row):
    """Return a normalized receipt or raise. Unknown fields are refused, not dropped."""
    row = dict(row)
    kind = row.get("kind")
    common = {"kind", "source", "symbol", "observed_at"}
    if not str(row.get("source") or "").strip():
        raise ValueError("source required")
    symbol(row["symbol"])
    row["observed_at"] = utc(row["observed_at"])
    if kind == "coverage":
        allowed = common | {"family", "start", "end"}
        if row["family"] not in FAMILIES or day(row["start"]) > day(row["end"]):
            raise ValueError("invalid coverage")
        if row["end"] > row["observed_at"][:10]:
            raise ValueError("coverage cannot reach past its receipt")
    elif kind == "action":
        allowed = common | {"source_id", "action_type", "effective_date", *TERMS}
        allowed |= {"announced_date", "issuer", "status", "notes"}
        family = TYPES[row["action_type"]]
        if not str(row.get("source_id") or "").strip():
            raise ValueError("source_id required")
        if row.setdefault("status", "active") not in ("active", "cancelled"):
            raise ValueError("invalid status")
        day(row["effective_date"])
        if row.get("announced_date") and day(row["announced_date"]) > row["effective_date"]:
            raise ValueError("announced after effective")
        for name in RATES.get(row["action_type"], ()):
            rate = row.get(name)
            if type(rate) not in (int, float) or not math.isfinite(rate) or rate <= 0:
                raise ValueError(f"{name} required")
        if row["action_type"] == "symbol_change":
            if symbol(row["new_symbol"]) == row["symbol"]:
                raise ValueError("new_symbol must differ")
        if family == "dividend":
            row.setdefault("currency", "USD")
    else:
        raise ValueError("unknown receipt kind")
    if row.keys() - allowed:
        raise ValueError("unknown fields: " + ", ".join(sorted(row.keys() - allowed)))
    return row


def load(root):
    path = root / "receipts.jsonl"
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines()]


def append(root, rows):
    """Add receipts not already held. Earlier lines are never rewritten."""
    require_private(root)
    held = load(root)
    seen = {encode(r) for r in held}
    new = []
    for row in map(check, rows):
        if encode(row) not in seen:
            seen.add(encode(row))
            new.append(row)
    if new:
        resolve(held + new, "9999-12-31T00:00:00+00:00")
        body = b"".join(encode(r) + b"\n" for r in held + new)
        atomic(root / "receipts.jsonl", body)
    return dict(added=len(new), held=len(held) + len(new))


def resolve(rows, cutoff):
    """Actions as known at the cutoff: latest revision per source record, merged by event."""
    latest = {}
    versions = {}
    for row in rows:
        if row["kind"] != "action" or row["observed_at"] > cutoff:
            continue
        key = row["source"], row["source_id"]
        if versions.setdefault((*key, row["observed_at"]), row) != row:
            raise ValueError(f"two versions of {key} at one time")
        old = latest.get(key)
        if not old or old["observed_at"] < row["observed_at"]:
            latest[key] = row
    events = {}
    for row in latest.values():
        if row["status"] == "active":
            key = row["symbol"], row["action_type"], row["effective_date"]
            events.setdefault(key, []).append(row)
    result = []
    for key, reports in sorted(events.items()):
        reports.sort(key=lambda r: (r["observed_at"], r["source"], r["source_id"]))
        terms = {encode({k: r.get(k) for k in TERMS}) for r in reports}
        announced = [r["announced_date"] for r in reports if r.get("announced_date")]
        issuers = {r["issuer"] for r in reports if r.get("issuer")}
        result.append(
            dict(
                {k: reports[0][k] for k in TERMS if reports[0].get(k) is not None},
                symbol=key[0],
                action_type=key[1],
                effective_date=key[2],
                family=TYPES[key[1]],
                announced_date=min(announced, default=None),
                issuer=min(issuers) if len(issuers) == 1 else None,
                observed_at=reports[0]["observed_at"],
                revised_at=max(r["observed_at"] for r in reports),
                sources=[[r["source"], r["source_id"]] for r in reports],
                conflict=len(terms) > 1 or len(issuers) > 1,
            )
        )
    return result


def covered(rows, ticker, family, days, cutoff):
    """Whether some source looked at every requested session, and what it can prove."""
    spans = [
        (r["start"], r["end"])
        for r in rows
        if r["kind"] == "coverage"
        and (r["symbol"], r["family"]) == (ticker, family)
        and r["observed_at"] <= cutoff
    ]
    missing = [d for d in days if not any(a <= d <= b for a, b in spans)]
    if not missing:
        return "covered"
    return "unknown" if len(missing) == len(days) else "partial"


def harness(action):
    """The dictionary accepted by Harness CorporateAction.from_dict."""
    if action["conflict"]:
        raise ValueError("sources disagree; reconcile before deriving a series")
    fields = {k: action[k] for k in TERMS if action.get(k) is not None}
    return dict(
        fields,
        action_type=action["action_type"],
        symbol=action["symbol"],
        effective_date=action["effective_date"],
        announced_date=action["announced_date"],
        source="+".join(sorted({s for s, _ in action["sources"]})),
        source_id=action["sources"][0][1],
    )


def boundaries(rows, ticker, cutoff):
    """Events after which earlier raw prices are in different units or another company."""
    return [
        dict(
            session=a["effective_date"],
            observed_at=a["observed_at"],
            kind=a["action_type"],
        )
        for a in resolve(rows, cutoff)
        if a["symbol"] == ticker and a["family"] != "dividend"
    ]


def window(rows, events, ticker, days, cutoff):
    """How far a raw price statistic over these sessions can be trusted."""
    inside = [
        a
        for a in events
        if a["symbol"] == ticker and days[0] < a["effective_date"] <= days[-1]
    ]
    kinds = {a["family"] for a in inside}
    if "split" in kinds:
        return "distorted_split"
    if "identity" in kinds:
        return "distorted_identity"
    # The first session's own action is already in its prices, so ask after it.
    asked = days[1:] or days
    if covered(rows, ticker, "split", asked, cutoff) != "covered":
        return "split_unknown"
    if "dividend" in kinds:
        return "excludes_dividend"
    if covered(rows, ticker, "dividend", asked, cutoff) != "covered":
        return "dividend_unknown"
    return "clear"


def report(rows, tickers, days, cutoff):
    """One record per symbol. Splits and dividends are stated separately."""
    cutoff = utc(cutoff)
    if len(days) < 2:
        raise ValueError("two sessions required")
    events = resolve(rows, cutoff)
    for ticker in tickers:
        own = [a for a in events if a["symbol"] == symbol(ticker)]
        record = dict(symbol=ticker, session=days[-1], start=days[0], observed_at=cutoff)
        for family in FAMILIES:
            found = [
                a
                for a in own
                if a["family"] == family and days[0] <= a["effective_date"] <= days[-1]
            ]
            state = covered(rows, ticker, family, days, cutoff)
            if state == "covered" and not found:
                state = "none_in_window"
            record[family] = dict(coverage=state, actions=found)
        record["pending"] = [a for a in own if a["effective_date"] > days[-1]]
        record["windows"] = {
            name: window(rows, events, ticker, days[-size:], cutoff)
            if len(days) >= size
            else "short_calendar"
            for name, size in [
                *((f"return_{n}_pct", n + 1) for n in RETURNS),
                *((f"sma_{n}", n) for n in AVERAGES),
            ]
        }
        yield record


def main():
    from .daily import sessions

    parser = argparse.ArgumentParser(prog="python -m research.actions")
    commands = parser.add_subparsers(dest="command", required=True)
    add = commands.add_parser("import", help="append normalized receipts from a JSONL file")
    add.add_argument("input", type=Path)
    out = commands.add_parser("export", help="publish per-symbol action coverage")
    out.add_argument("symbols", nargs="+")
    out.add_argument("--start", required=True)
    out.add_argument("--end", required=True)
    out.add_argument("--cutoff", required=True)
    out.add_argument("--output", type=Path, required=True)
    for command in (add, out):
        command.add_argument("--root", type=Path, required=True)
    a = parser.parse_args()
    if a.command == "import":
        lines = a.input.read_text().splitlines()
        result = append(a.root, [json.loads(line) for line in lines if line])
    else:
        require_private(a.output)
        cutoff = utc(a.cutoff)
        if cutoff > datetime.now(timezone.utc).isoformat():
            parser.error("cutoff is in the future")
        records = list(report(load(a.root), a.symbols, sessions(a.start, a.end), cutoff))
        meta = dict(schema_version="actions-1", start=a.start, end=a.end, cutoff=cutoff)
        result = dict(version=publish(a.output, records, meta), symbols=len(records))
        for family in FAMILIES:
            states = [r[family]["coverage"] for r in records]
            result[family] = {s: states.count(s) for s in sorted(set(states))}
    print(json.dumps(result))


if __name__ == "__main__":
    os.umask(0o077)
    main()
