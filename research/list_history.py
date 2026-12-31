"""Turn a local git clone of a published index list into dated receipts. No network.

    git clone https://github.com/datasets/s-and-p-500-companies CLONE
    python -m research.list_history CLONE --index sp500 --received 2026-12-31T14:00:00Z

Each revision of data/constituents.csv is one snapshot, dated and known at its commit. Where
the file has a CIK column, unbroken runs of the same ticker and CIK become dated mappings.
The sector columns are never read: they are GICS, which that repository cannot license.
"""

import argparse
import csv
import io
import json
import subprocess
from pathlib import Path

from .store import symbol, utc

FILE = "data/constituents.csv"


def git(clone, *args):
    done = subprocess.run(["git", "-C", clone, *args], capture_output=True, text=True, check=True)
    return done.stdout


def revisions(clone):
    """(commit, UTC time, [(ticker, cik or None)]), oldest first. Bad files are reported."""
    log = git(clone, "log", "--format=%H %cI", "--", FILE).split("\n")
    found = sorted((utc(when), sha) for sha, when in (x.split() for x in log if x))
    for when, commit in found:
        rows = []
        try:
            for row in csv.DictReader(io.StringIO(git(clone, "show", f"{commit}:{FILE}"))):
                cik = (row.get("CIK") or "").strip()
                rows.append(
                    (symbol(row["Symbol"].strip()), f"{int(cik):010}" if cik.isdigit() else None)
                )
        except (ValueError, KeyError, AttributeError, subprocess.CalledProcessError):
            rows = []
        names = {s for s, _ in rows}
        yield commit, when, rows if 480 <= len(names) == len(rows) <= 520 else None


def receipts(clone, index, source, licence, received):
    """Snapshots, ticker mappings, and the commits that were not a usable list."""
    base = dict(source=source, licence=licence, observed_at=utc(received))
    open_rows, skipped, result = {}, [], []
    for commit, when, rows in revisions(clone):
        day = when[:10]
        if rows is None:
            skipped.append([commit, when])
            continue
        snap = dict(base, kind="snapshot", index=index, record_id=commit, day=day, known_at=when)
        result.append(dict(snap, symbols=[s for s, _ in rows]))
        now = {(s, cik) for s, cik in rows if cik}
        gone = {k: v for k, v in open_rows.items() if k not in now and v["start"] < day}
        came = now - open_rows.keys()
        for key, row in gone.items():
            result.append(dict(row, end=day, known_at=when))
            del open_rows[key]
        for ticker, cik in sorted(came):
            # Same company, one ticker out and one in at once: the security was renamed.
            old = [v for k, v in gone.items() if k[1] == cik]
            new = [k for k in came if k[1] == cik]
            security = f"CIK{cik}:{ticker}"
            if len(old) == len(new) == 1:
                security = old[0]["security_id"]
            row = dict(
                base,
                kind="ticker",
                symbol=ticker,
                issuer_id=f"CIK{cik}",
                security_id=security,
                record_id=f"{ticker}:{cik}:{day}",
                start=day,
                end=None,
                known_at=when,
            )
            open_rows[ticker, cik] = row
            result.append(row)
    return result, skipped


def main():
    parser = argparse.ArgumentParser(prog="python -m research.list_history")
    parser.add_argument("clone", type=Path)
    parser.add_argument("--index", required=True)
    parser.add_argument("--received", required=True)
    parser.add_argument("--source", default="github:datasets/s-and-p-500-companies")
    parser.add_argument("--licence", default="CC-BY-SA-4.0 (from Wikipedia)")
    parser.add_argument("--skipped", type=Path, help="write unusable commits here")
    a = parser.parse_args()
    rows, skipped = receipts(a.clone, a.index, a.source, a.licence, a.received)
    for row in rows:
        print(json.dumps(row))
    if a.skipped:
        a.skipped.write_text(json.dumps(skipped))


if __name__ == "__main__":
    main()
