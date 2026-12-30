"""Bounded offline raw receipt importer, separate root from daily snapshots."""

import json
from datetime import datetime, timezone

from .daily import CALENDAR, CLOSE, sessions, valid
from .store import atomic, encode, publish, sha, symbol, utc, verify


def inventory(plan):
    days = sessions(plan["start"], plan["end"])
    if CLOSE[days[-1]] > datetime.now(timezone.utc).isoformat():
        raise ValueError("future sessions")
    rows = len(days) * len(plan["symbols"])
    labels = ["research_only", "retrospective_receipts"]
    if not plan.get("membership"):
        labels.append("survivorship_bias")
    if not plan.get("action_sources"):
        labels.append("unverified_actions")
    if not plan.get("delistings"):
        labels.append("delisting_coverage_unknown")
    return dict(
        start=days[0],
        end=days[-1],
        sessions=len(days),
        requested_rows=rows,
        feed="sip",
        adjustment="raw",
        license=plan.get("license", "unknown"),
        provider_limits=plan.get("provider_limits", "unknown"),
        estimated_bytes_per_copy=rows * 300,
        membership_mode="dated_input" if plan.get("membership") else "snapshot_only",
        required_labels=labels,
        calendar=sha(CALENDAR.read_bytes()),
    )


def resume(root, plan, budget=4):
    report = inventory(plan)
    if not 1 <= budget <= 20 or not 1 <= len(plan["symbols"]) <= 600:
        raise ValueError("batch limits")
    days = set(sessions(plan["start"], plan["end"]))
    version = sha(encode([plan, report]))
    work = root / "receipts" / version
    coverage = {}
    quarantine = 0
    for ticker, source in sorted(plan["symbols"].items()):
        path = work / (symbol(ticker) + ".json")
        if not path.exists():
            if not budget:
                return dict(pending=ticker, plan=version)
            budget -= 1
        found = set()
        bad = []
        for i, r in enumerate(source["bars"]):
            if (
                r["session"] not in days
                or not valid(r)
                or utc(r["observed_at"]) > datetime.now(timezone.utc).isoformat()
            ):
                bad.append(i)
            else:
                found.add(r["session"])
        coverage[ticker] = len(found)
        quarantine += len(bad)
        payload = encode(
            dict(
                symbol=ticker,
                source=source,
                missing=sorted(days - found),
                quarantine=bad,
            )
        )
        if len(payload) > 16 * 1024**2:
            raise ValueError("receipt limit")
        if path.exists():
            if path.read_bytes() != payload:
                raise ValueError("resume mismatch")
        else:
            atomic(path, payload)
    meta = dict(
        report,
        schema_version="raw-1",
        plan=version,
        coverage=coverage,
        quarantine_count=quarantine,
        unavailable=[k for k, v in coverage.items() if not v],
        inputs={k: v for k, v in plan.items() if k != "symbols"},
    )
    if (root / "CURRENT").exists():
        old = (root / "CURRENT").read_text().strip()
        if verify(root, old).get("plan") == version:
            return dict(version=old)
    return dict(
        version=publish(
            root,
            (json.loads((work / (k + ".json")).read_bytes()) for k in coverage),
            meta,
        )
    )


def derive(root, version, ticker):
    """Optional Harness-side consumer, not imported by StockTracker services."""
    from alpaca_harness.corporate_actions import CorporateAction, derive_series
    from alpaca_harness.market_calendar import ExchangeCalendar
    from alpaca_harness.models import Bar

    manifest = verify(root, version)
    if (
        manifest["schema_version"] != "raw-1"
        or ticker not in manifest["files"]
        or not manifest["inputs"].get("action_sources")
    ):
        raise ValueError("missing raw or action evidence")
    record = json.loads((root / version / (ticker + ".json")).read_bytes())
    if record["quarantine"] or record["missing"]:
        raise ValueError("incomplete history")
    source = record["source"]
    rows = {}
    for row in source["bars"]:
        day = row["session"]
        if (
            day in rows
            and utc(rows[day]["observed_at"]) == utc(row["observed_at"])
            and row != rows[day]
        ):
            raise ValueError("ambiguous correction")
        if day not in rows or utc(row["observed_at"]) > utc(rows[day]["observed_at"]):
            rows[day] = row
    bars = [
        Bar(ticker, datetime.fromisoformat(CLOSE[d]), *(r[k] for k in "ohlcv"))
        for d, r in sorted(rows.items())
    ]
    actions = [CorporateAction.from_dict(a) for a in source["actions"]]
    if any(a.symbol != ticker for a in actions):
        raise ValueError("issuer mismatch")
    return {
        mode: derive_series(bars, actions, mode=mode, calendar=ExchangeCalendar())
        for mode in ("split", "total_return")
    }
