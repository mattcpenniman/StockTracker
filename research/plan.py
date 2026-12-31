"""Research windows, gap map and dry-run acquisition estimate. No network, no collection.

`history_plan.json` states what is held, the windows wanted and the dates that are off limits.
"""

import argparse
import json
import math
import sqlite3
from contextlib import closing
from pathlib import Path

from .daily import CLOSE

DAYS = list(CLOSE)
PLAN = Path(__file__).with_name("history_plan.json")


def span(window, warmup, maturity):
    """Sessions a window needs: warm-up before the first signal, outcomes after the last."""
    inside = [d for d in DAYS if window["start"] <= d <= window["end"]]
    if not inside:
        raise ValueError("window has no sessions")
    first, last = DAYS.index(inside[0]) - warmup, DAYS.index(inside[-1]) + maturity
    return dict(
        name=window["name"],
        signals=[inside[0], inside[-1]],
        signal_sessions=len(inside),
        needs=[DAYS[max(first, 0)], DAYS[min(last, len(DAYS) - 1)]],
        # The calendar and the provider's SIP history both start in 2016.
        missing_warmup=max(-first, 0),
        missing_maturity=max(last - len(DAYS) + 1, 0),
        sessions=last - first + 1,
    )


def overlap(a, b):
    return a[0] <= b[1] and b[0] <= a[1]


def requirement(hold, needs):
    if hold["start"] <= needs[0] and needs[1] <= hold["end"]:
        return "held" if hold.get("complete", True) else "incomplete"
    return "partial" if overlap([hold["start"], hold["end"]], needs) else "missing"


def gap_map(plan):
    """One row per window: may it be used, and what is missing."""
    for window in plan["windows"]:
        row = span(window, plan["warmup_sessions"], plan["maturity_sessions"])
        blocked = [p["name"] for p in plan["protected"] if overlap(row["needs"], p["dates"])]
        row["protected_by"] = blocked
        row["coverage"] = {
            h["name"]: requirement(h, row["needs"])
            for h in plan["holdings"]
            if h["kind"] == "bars"
        }
        for kind in ("membership", "actions", "delistings"):
            states = [requirement(h, row["needs"]) for h in plan["holdings"] if h["kind"] == kind]
            row[kind] = next((s for s in ("held", "incomplete", "partial") if s in states), "missing")
        reasons = ["protected"] if blocked else []
        reasons += ["warmup_before_calendar"] if row["missing_warmup"] else []
        reasons += ["outcomes_not_available"] if row["missing_maturity"] else []
        reasons += ["no_bars"] if "held" not in row["coverage"].values() else []
        labels = [f"{k}_{row[k]}" for k in ("membership", "actions", "delistings")]
        yield dict(row, usable=not reasons, reasons=reasons, labels=labels)


def estimate(item, limits):
    """Requests, time and disk for one acquisition. Upper bounds: every session is stored."""
    days = [d for d in DAYS if item["start"] <= d <= item["end"]]
    rows = len(days) * item["symbols"] if item["bars"] else 0
    batch = limits["symbols_per_request"]
    requests = 0
    if item["bars"]:
        for n in [batch] * (item["symbols"] // batch) + [item["symbols"] % batch]:
            requests += math.ceil(n * len(days) / limits["rows_per_page"])
    if item["actions"]:
        requests += item["symbols"]
    copies = limits["copies"]
    size = rows * limits["bytes_per_row"] * copies
    return dict(
        name=item["name"],
        source=item["source"],
        interval=[days[0], days[-1]],
        symbols=item["symbols"],
        sessions=len(days),
        rows=rows,
        requests=requests,
        minutes=round(requests / limits["requests_per_minute"], 1),
        bytes=size,
        copies=copies,
        licence=item["licence"],
        cost=item["cost"],
        needs=item["needs"],
    )


def report(plan):
    limits = plan["limits"]
    steps = [estimate(x, limits) for x in plan["acquisitions"]]
    return dict(
        checked=plan["checked"],
        windows=list(gap_map(plan)),
        acquisitions=steps,
        bytes=sum(x["bytes"] for x in steps),
        unavailable=plan["unavailable"],
        collection="not started; every acquisition needs the owner's approval",
    )


def sample(database, symbols, start, end, plan, licence):
    """A `research resume` plan from the read-only cold archive. Protected dates are refused."""
    for p in plan["protected"]:
        if overlap([start, end], p["dates"]):
            raise ValueError(f"overlaps protected window {p['name']}")
    result = {}
    with closing(sqlite3.connect(f"file:{database}?mode=ro", uri=True)) as db:
        for s in symbols:
            rows = db.execute(
                "SELECT stamp,o,h,l,c,v,cached_at FROM archived WHERE symbol=? AND feed='sip' "
                "AND substr(stamp,1,10) BETWEEN ? AND ? ORDER BY stamp",
                (s, start, end),
            )
            bars = []
            for stamp, o, h, low, c, v, seen in rows:
                row = dict(session=stamp[:10], o=o, h=h, l=low, c=c, v=v, feed="sip")
                seen = seen if "+" in seen or seen.endswith("Z") else seen + "+00:00"
                bars.append(dict(row, adjustment="raw", final=True, observed_at=seen))
            result[s] = dict(bars=bars, actions=[])
    return dict(start=start, end=end, symbols=result, license=licence)


def main():
    parser = argparse.ArgumentParser(prog="python -m research.plan")
    parser.add_argument("--plan", type=Path, default=PLAN)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("report")
    take = commands.add_parser("sample", help="write input for `python -m research resume`")
    take.add_argument("symbols", nargs="+")
    take.add_argument("--database", type=Path, required=True)
    take.add_argument("--start", required=True)
    take.add_argument("--end", required=True)
    take.add_argument("--licence", default="unknown")
    a = parser.parse_args()
    plan = json.loads(a.plan.read_bytes())
    if a.command == "report":
        print(json.dumps(report(plan)))
    else:
        print(json.dumps(sample(a.database, a.symbols, a.start, a.end, plan, a.licence)))


if __name__ == "__main__":
    main()
