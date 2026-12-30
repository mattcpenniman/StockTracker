"""One bounded read per SSH invocation. No request-controlled paths or SQL."""

import json
import math
import os
import re
import sqlite3
import sys
from contextlib import closing
from datetime import UTC, date, datetime, time
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parent
NY = ZoneInfo("America/New_York")
SCHEMAS = {f"alpaca:{feed}:raw:1Day:v1": feed for feed in ("sip", "iex")}
AVAILABLE = {
    day: datetime.combine(date.fromisoformat(day), time(int(hour), 15), UTC)
    for day, hour in (
        line.split(",") for line in (ROOT / "sessions.csv").read_text().splitlines()
    )
}


def stamp(day):
    return (
        datetime.combine(date.fromisoformat(day), time.min, NY)
        .astimezone(UTC)
        .isoformat()
    )


def instant(value):
    dt = datetime.fromisoformat(value)
    if dt.tzinfo != UTC:
        raise ValueError("UTC required")
    return dt


def validate(values):
    o, h, low, c, v = values
    if not (
        all(type(n) in (float, int) and math.isfinite(n) for n in values)
        and 0 < low <= min(o, c) <= max(o, c) <= h
        and v >= 0
    ):
        raise ValueError("invalid bar")


def check(items, limit, pattern):
    if (
        not isinstance(items, list)
        or not 1 <= len(items) <= limit
        or len(set(items)) != len(items)
        or not all(re.fullmatch(pattern, item) for item in items)
    ):
        raise ValueError("invalid selection")
    return sorted(items)


def copies(root, feed, keys):
    sources = [("cold-2826.sqlite", "archived", "cached_at")]
    if feed == "sip":
        sources.append(("daily.sqlite", "raw_sip_daily", "fetched"))
    sources.append(("history.sqlite", "bars", "fetched"))
    for name, table, clock in sources:
        path = root / name
        if not path.exists():
            continue
        cold = table == "archived"
        sql = f"SELECT o,h,l,c,v,{clock} FROM {table} WHERE symbol=? AND stamp=?"
        extra = () if table == "raw_sip_daily" else (feed,)
        if extra:
            sql += " AND feed=?"
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
            db.execute("BEGIN")
            for sym, t in keys:
                row = db.execute(sql, (sym, t[:19] if cold else t, *extra)).fetchone()
                if row:
                    validate(row[:5])
                    fetched = instant(row[-1] + ("+00:00" if cold else ""))
                    yield (sym, t), name, row[:5], fetched


def read(request, root=ROOT):
    if set(request) != {"schema", "symbols", "sessions", "cutoff"}:
        raise ValueError("invalid request")
    schema = request["schema"]
    feed = SCHEMAS[schema]
    syms = check(request["symbols"], 12, r"[A-Z][A-Z0-9.-]{0,14}")
    days = check(request["sessions"], 300, r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
    now = datetime.now(UTC)
    cutoff = min(now, instant(request["cutoff"]))
    eligible = {
        d: AVAILABLE[d].isoformat()
        for d in days
        if d in AVAILABLE and AVAILABLE[d] <= cutoff
    }
    keys = [(s, stamp(d)) for s in syms for d in eligible]
    chosen = {}
    conflicts = set()
    for key, name, values, fetched in copies(root, feed, keys):
        if not AVAILABLE[key[1][:10]] <= fetched <= now:
            continue
        if key in chosen and chosen[key][1] != values:
            conflicts.add(key)
        # Last source wins: central corrections > bridge > historical cache.
        chosen[key] = (name, values, fetched.isoformat())
    rows = []
    provenance = []
    for (sym, t), (name, values, fetched) in sorted(chosen.items()):
        rows.append([sym, t, *values])
        provenance.append([name, fetched])
    return dict(
        schema=schema,
        rows=rows,
        provenance=provenance,
        retrieved_at=now.isoformat(),
        historical_visibility="unknown",
        available_at=eligible,
        conflicts=sorted(conflicts),
        corporate_actions="none applied",
        requested=len(syms) * len(days),
        stored=len(rows),
        gaps=[[sym, d] for sym in syms for d in days if (sym, stamp(d)) not in chosen],
    )


def serve(stream, env):
    if not env.get("SSH_CONNECTION"):
        raise PermissionError("SSH only")
    data = stream.read(16385)
    if len(data) > 16384:
        raise ValueError("oversize")
    return read(json.loads(data))


if __name__ == "__main__":
    try:
        print(
            json.dumps(
                serve(sys.stdin.buffer, os.environ),
                allow_nan=False,
                separators=(",", ":"),
            )
        )
    except Exception:
        sys.exit("history request failed")
