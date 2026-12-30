#!/bin/bash
# Stream only the worker into a temporary private directory. No image/restart.
set -euo pipefail
umask 077
cd "$HOME/market-history"
exec 9>adjusted.lock
flock -n 9
out=$(mktemp adjusted.XXXXXXXX)
# Do not interpose sh inside the container (drops hyphenated env names).
tar cf - adjusted.py history_api.py sessions.csv | docker exec -i -e ALPACA_PAPER=true stock-tracker-app python -B -c '
import pathlib, runpy, sys, tarfile, tempfile
with tempfile.TemporaryDirectory() as tmp:
    root=pathlib.Path(tmp)/"history"
    root.mkdir()
    with tarfile.open(fileobj=sys.stdin.buffer, mode="r|") as archive:
        for entry in archive:
            if entry.name in ("adjusted.py","history_api.py","sessions.csv") and entry.isfile():
                (root/entry.name).write_bytes(archive.extractfile(entry).read())
    sys.path.insert(0,tmp)
    runpy.run_module("history.adjusted",run_name="__main__")
' "$@" > "$out" || rc=$?
if test -s "$out"; then mv "$out" adjusted.json; fi
exit "${rc:-0}"
