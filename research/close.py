"""One repeatable daily publication from .80's stored raw history. No network.

Reads history.sqlite and the collector's coverage.json, never writes to either.
Every attempt, including a refused or failed one, adds a line to runs.jsonl.
CURRENT moves only after a complete generation verifies.
"""

import argparse
import fcntl
import json
import os
import sqlite3
import time
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path

from .actions import load
from .daily import CLOSE, build, valid
from .store import activate, atomic, encode, require_private, sha, symbol, utc, verify

KNOWN = Path(__file__).with_name("known_gaps.json")
WINDOW = 200


class Refused(ValueError):
    """The inputs do not support a publication; the last good one stays."""


def clock():
    return datetime.now(timezone.utc)


def expected_session(now):
    """Newest session whose close is at least 15 minutes old."""
    limit = (now - timedelta(minutes=15)).isoformat()
    return max(d for d, closed in CLOSE.items() if closed <= limit)


def names(path):
    lines = (line.strip() for line in path.read_text().splitlines())
    result = [symbol(s) for s in lines if s and not s.startswith("#")]
    if not result or len(set(result)) != len(result):
        raise Refused("symbol list is empty or has duplicates")
    return result


def receipt(path, session, now):
    """The collector's own record that this session was collected successfully."""
    data = json.loads(path.read_bytes())
    seen = utc(data["refreshed_at"])
    if data["ok"] is not True or data["feed"] != "sip":
        raise Refused("collection receipt is not a successful SIP run")
    if data["latest_session"] != session:
        raise Refused(f"stale receipt: {data['latest_session']}, expected {session}")
    if not CLOSE[session] <= seen <= now.isoformat():
        raise Refused("receipt time is before the close or in the future")
    return data, seen


def newest_sec(folder):
    """Latest SEC receipt time, so the cutoff does not hide collected filings."""
    seen = []
    for path in folder.glob("*.json") if folder else ():
        data = json.loads(path.read_bytes())
        for row in [*data.get("mappings", []), *data.get("documents", [])]:
            seen.append(utc(row["observed_at"]))
    return max(seen, default="")


def expired_matches(folder, cutoff):
    """Companies whose verified ticker/CIK match does not cover the cutoff date."""
    late = total = 0
    for path in folder.glob("*.json") if folder else ():
        total += 1
        late += not any(
            m["verified"] is True and m["start"] <= cutoff[:10] <= m["end"]
            for m in json.loads(path.read_bytes()).get("mappings", [])
        )
    return late, total


def newest_action(folder):
    return max((r["observed_at"] for r in load(folder)), default="") if folder else ""


def stored(history, wanted, session):
    days = [d for d in CLOSE if d <= session][-300:]
    result = {s: dict(bars=[], actions=[]) for s in wanted}
    with closing(sqlite3.connect(f"file:{history}?mode=ro", uri=True)) as db:
        for s, stamp, o, h, low, c, v, seen in db.execute(
            "SELECT symbol,stamp,o,h,l,c,v,fetched FROM bars WHERE feed='sip' "
            "AND substr(stamp,1,10) BETWEEN ? AND ? ORDER BY symbol,stamp",
            (days[0], session),
        ):
            if s in result:
                row = dict(session=stamp[:10], o=o, h=h, l=low, c=c, v=v)
                row.update(feed="sip", adjustment="raw", final=True, observed_at=seen)
                result[s]["bars"].append(row)
    return result


def coverage(sources, session, cutoff, known):
    """Missing sessions per symbol. A cause is stated only when the dates match it."""
    days = [d for d in CLOSE if d <= session][-WINDOW:]
    gaps = {}
    latest = complete = 0
    for ticker, source in sources.items():
        have = {
            r["session"]
            for r in source["bars"]
            if r["session"] in CLOSE and utc(r["observed_at"]) <= cutoff and valid(r)
        }
        missing = [d for d in days if d not in have]
        latest += session in have
        complete += not missing
        if not missing:
            continue
        fact = known.get(ticker, {})
        first, last = min(have, default=None), max(have, default=None)
        if not have:
            shape = "no_bars"
        elif missing == [d for d in days if d > last]:
            shape = "ended"
        elif missing == [d for d in days if d < first]:
            shape = "started"
        else:
            shape = "interior"
        edge = {"ended": last, "started": first}.get(shape)
        matched = (
            edge is not None
            and fact.get("kind") == shape
            and fact.get("last_session" if shape == "ended" else "first_session") == edge
        )
        gaps[ticker] = dict(
            shape=shape,
            missing=len(missing),
            first_session=first,
            last_session=last,
            cause=fact["cause"] if matched else "unknown",
            source=fact["source"] if matched else None,
            successor=fact.get("successor") if matched else None,
        )
    return dict(
        requested=len(sources),
        latest=latest,
        complete_windows=complete,
        window_sessions=WINDOW,
        gaps=gaps,
        unknown_causes=sorted(k for k, v in gaps.items() if v["cause"] == "unknown"),
    )


def readback(root, version, session):
    """Open every published file again and count what a reader would see."""
    files = verify(root, version)["files"]
    current = full = 0
    for ticker in files:
        record = json.loads((root / version / (ticker + ".json")).read_bytes())
        if record["symbol"] != ticker or record["session"] != session:
            raise ValueError("readback mismatch")
        count = record["provenance"]["continuous_sessions"]
        current += count > 0
        full += count == WINDOW
    return dict(files=len(files), current=current, full_windows=full)


def runs(root):
    path = root / "runs.jsonl"
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines()]


def record(root, entry):
    """Append by atomic replacement, so a crash cannot leave half a line."""
    path = root / "runs.jsonl"
    old = path.read_bytes() if path.exists() else b""
    atomic(path, old + encode(entry) + b"\n")


def pin(root):
    path = root / "CURRENT"
    return path.read_text().strip() if path.exists() else None


def publish_close(
    root, history, receipt_path, symbols, sec=None, now=None, actions=None
):
    require_private(root)
    for folder in (sec, actions):
        if folder:
            require_private(folder)
    with (root / ".writer.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise Refused("another publication is running") from None
        now = now or clock()
        begun = time.monotonic()
        before = pin(root)
        entry = dict(started_at=now.isoformat(), previous=before, state="failed")
        try:
            session = expected_session(now)
            entry["session"] = session
            data, seen = receipt(receipt_path, session, now)
            wanted = names(symbols)
            cutoff = max(seen, newest_sec(sec), newest_action(actions))
            late, total = expired_matches(sec, cutoff)
            if late * 10 > total:
                # Publishing would drop the SEC data of these companies without an error.
                raise Refused(f"SEC company matches expired for {late} of {total}")
            entry.update(
                receipt=sha(receipt_path.read_bytes()),
                collected_at=seen,
                minutes_after_close=round(
                    (
                        datetime.fromisoformat(seen)
                        - datetime.fromisoformat(CLOSE[session])
                    ).total_seconds()
                    / 60
                ),
                cutoff=cutoff,
                not_collected=sorted(set(wanted) - set(data["symbols"])),
            )
            sources = stored(history, wanted, session)
            entry["coverage"] = coverage(
                sources, session, cutoff, json.loads(KNOWN.read_bytes())
            )
            if not entry["coverage"]["latest"]:
                raise Refused("no symbol has the expected session")
            result = build(
                root, dict(session=session, cutoff=cutoff, symbols=sources), sec, actions
            )
            entry.update(
                version=result["version"],
                changed=result["changed"],
                sec_rejected=result["sec_rejected"],
                price_breaks=result["price_breaks"],
                bytes=result["bytes"],
                readback=readback(root, result["version"], session),
                state="published" if result["version"] != before else "unchanged",
            )
        except Exception as exc:
            entry["state"] = "refused" if isinstance(exc, Refused) else "failed"
            entry["error"] = f"{type(exc).__name__}: {exc}"[:300]
            if pin(root) != before and before:
                activate(root, before)
            raise
        finally:
            entry["current"] = pin(root)
            entry["seconds"] = round(time.monotonic() - begun, 3)
            record(root, entry)
        return entry


def rollback(root, version):
    """Return to a generation this folder already holds, and say so in the log."""
    require_private(root)
    with (root / ".writer.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        before = pin(root)
        activate(root, version)
        entry = dict(
            started_at=clock().isoformat(),
            state="rolled_back",
            previous=before,
            current=version,
        )
        record(root, entry)
        return entry


def main():
    parser = argparse.ArgumentParser(prog="python -m research.close")
    commands = parser.add_subparsers(dest="command", required=True)
    publish = commands.add_parser("publish")
    for name in ("history", "receipt", "symbols"):
        publish.add_argument("--" + name, type=Path, required=True)
    publish.add_argument("--sec", type=Path)
    publish.add_argument("--actions", type=Path)
    back = commands.add_parser("rollback")
    back.add_argument("version")
    log = commands.add_parser("runs")
    log.add_argument("--last", type=int, default=5)
    for command in (publish, back, log):
        command.add_argument("--root", type=Path, required=True)
    a = parser.parse_args()
    if a.command == "publish":
        try:
            result = publish_close(
                a.root, a.history, a.receipt, a.symbols, a.sec, actions=a.actions
            )
        except Refused as exc:
            parser.exit(3, f"refused: {exc}\n")
    elif a.command == "rollback":
        result = rollback(a.root, a.version)
    else:
        result = runs(a.root)[-a.last :]
    print(json.dumps(result))


if __name__ == "__main__":
    os.umask(0o077)
    main()
