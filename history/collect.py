"""Run on .80, not in the serving process. Only GET historical market data."""

import argparse
import fcntl
import json
import os
import sqlite3
import subprocess
import time
from datetime import UTC, datetime

if __package__:
    from .history_api import AVAILABLE, ROOT, check, instant, stamp, validate
else:
    from history_api import AVAILABLE, ROOT, check, instant, stamp, validate

CONTEXT = "SPY XLC XLY XLP XLE XLF XLV XLI XLK XLB XLRE XLU".split()
# Use the app's existing provider environment in place. No files or imports
# from the running application; no credentials cross the container boundary.
GET = """
import json,os,sys,requests
params=json.load(sys.stdin)
headers={k:os.getenv(k) or os.environ[alt] for k,alt in (
 ('APCA-API-KEY-ID','ALPACA_API_KEY_ID'),('APCA-API-SECRET-KEY','ALPACA_API_SECRET_KEY'))}
r=requests.get('https://data.alpaca.markets/v2/stocks/bars',params=params,
 headers=headers,timeout=30,allow_redirects=False)
print(json.dumps([r.status_code,r.headers.get('Retry-After'),r.json() if r.status_code==200 else None]))
"""


def get(params):
    result = subprocess.run(
        [
            "docker",
            "exec",
            "-i",
            "-e",
            "ALPACA_PAPER=true",
            "stock-tracker-app",
            "python",
            "-B",
            "-c",
            GET,
        ],
        input=json.dumps(params),
        capture_output=True,
        text=True,
        timeout=50,
    )
    if result.returncode:
        raise RuntimeError("market data worker failed")
    return json.loads(result.stdout)


def fetch(feed, syms, days):
    params = dict(
        symbols=",".join(syms),
        feed=feed,
        adjustment="raw",
        timeframe="1Day",
        start=stamp(days[0]),
        end=stamp(days[-1]),
        limit=10000,
    )
    rows = {}
    allowed = set(map(stamp, days))
    for _ in range(10):
        for attempt in range(4):
            time.sleep(1)
            status, delay, payload = get(params)
            if status == 200:
                break
            if status not in (429, 500, 502, 503, 504) or attempt == 3:
                raise RuntimeError(f"market data HTTP {status}")
            wait = int(delay or (60 if status == 429 else 2**attempt))
            if not 0 <= wait <= 120:
                raise RuntimeError("defer to next run")
            time.sleep(wait)
        for sym, bars in payload["bars"].items():
            for bar in bars:
                t = instant(bar["t"]).isoformat()
                if sym not in syms or t not in allowed or (sym, t) in rows:
                    raise ValueError(f"unexpected bar {sym} {t}")
                values = tuple(bar[k] for k in "ohlcv")
                validate(values)
                rows[sym, t] = values
        if not payload.get("next_page_token"):
            return rows
        params["page_token"] = payload["next_page_token"]
    raise RuntimeError("pagination limit")


def run(db, feed, symbols, days, full=False):
    db.execute("""CREATE TABLE IF NOT EXISTS bars(symbol TEXT,feed TEXT,stamp TEXT,
        o REAL,h REAL,l REAL,c REAL,v REAL,fetched TEXT,PRIMARY KEY(symbol,feed,stamp))""")
    report = {
        d: dict(requested=len(symbols), stored=0, unavailable=[], omitted=[])
        for d in days
    }
    stamps = list(map(stamp, days))
    for offset in range(0, len(symbols), 12):
        syms = symbols[offset : offset + 12]
        known = {
            (sym, t)
            for sym in syms
            for (t,) in db.execute(
                "SELECT stamp FROM bars WHERE symbol=? AND feed=? AND stamp BETWEEN ? AND ?",
                (sym, feed, stamps[0], stamps[-1]),
            )
        }
        first = (
            0
            if full
            else next(
                (
                    i
                    for i, t in enumerate(stamps[:-5])
                    if any((s, t) not in known for s in syms)
                ),
                max(0, len(days) - 5),
            )
        )
        rows = fetch(feed, syms, days[first:])
        fetched = datetime.now(UTC).isoformat()
        with db:
            db.executemany(
                """INSERT INTO bars VALUES(?,?,?,?,?,?,?,?,?)
              ON CONFLICT(symbol,feed,stamp) DO UPDATE SET
              (o,h,l,c,v,fetched)=(excluded.o,excluded.h,excluded.l,excluded.c,excluded.v,excluded.fetched)
              WHERE (o,h,l,c,v)!=(excluded.o,excluded.h,excluded.l,excluded.c,excluded.v)""",
                [(s, feed, t, *v, fetched) for (s, t), v in rows.items()],
            )
        for i, (day, t) in enumerate(zip(days, stamps)):
            for s in syms:
                if (s, t) in known or (s, t) in rows:
                    report[day]["stored"] += 1
                else:
                    report[day]["unavailable"].append(s)
                if i >= first and (s, t) not in rows:
                    report[day]["omitted"].append(s)
    return report


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--feed", choices=["sip", "iex"], default="sip")
    parser.add_argument("--full", action="store_true")
    parser.add_argument("--context-only", action="store_true")
    args = parser.parse_args()
    symbols = CONTEXT.copy()
    if not args.context_only:
        lines = (ROOT / "sp500.txt").read_text().splitlines()
        names = check(
            [s.strip() for s in lines if s.strip() and not s.startswith("#")],
            600,
            r"[A-Z][A-Z0-9.-]{0,9}",
        )
        if len(names) < 450:
            raise ValueError("short inventory")
        symbols.extend(sorted(set(names) - set(symbols)))
    now = datetime.now(UTC)
    days = [d for d, t in AVAILABLE.items() if t <= now][-300:]
    if now.year > 2030 or len(days) != 300:
        raise ValueError("calendar unavailable")
    with (ROOT / "collector.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        db = sqlite3.connect(ROOT / "history.sqlite")
        report = run(db, args.feed, symbols, days, args.full or now.weekday() == 5)
        payload = json.dumps(
            dict(
                feed=args.feed,
                symbols=symbols,
                sessions=report,
                ok=True,
                latest_session=days[-1],
                refreshed_at=datetime.now(UTC).isoformat(),
            )
        )
        if args.feed == "sip" and not args.context_only:
            if not report[days[-1]]["stored"] or set(report[days[-1]]["omitted"]) & set(
                CONTEXT
            ):
                raise RuntimeError("latest context not refreshed")
            tmp = ROOT / "coverage.json.tmp"
            tmp.write_text(payload + "\n")
            tmp.replace(ROOT / "coverage.json")
        print(payload)


if __name__ == "__main__":
    os.umask(0o077)
    main()
