#!/bin/bash
# Run on .79. Copy the generation .80 last published, verify it, then switch to it.
# Usage: pull_close.sh DESTINATION   (existing mode-0700 folder; no pruning)
set -euo pipefail
umask 077
dest=$1
host=${RESEARCH_HOST:-192.168.1.80}
remote=${RESEARCH_REMOTE:-stocktracker-research/daily}
code=$(cd "$(dirname "$0")/.." && pwd)
exec 9>"$dest.pull.lock"
flock -n 9 || { echo "another copy is running" >&2; exit 1; }
remote(){ ssh -o BatchMode=yes -o StrictHostKeyChecking=yes -o ConnectTimeout=8 "$host" "$@"; }
pin=$(remote tail -n 1 "$remote/runs.jsonl" | python3 -c '
import json, sys
run = json.load(sys.stdin)
if run["state"] not in ("published", "unchanged", "rolled_back"):
    sys.exit("last run on the source did not publish: " + run["state"])
print(run["current"])')
[[ $pin =~ ^[a-f0-9]{64}$ ]] || { echo "invalid pin" >&2; exit 1; }
incoming=$(mktemp -d "$dest.incoming.XXXXXX")
trap 'rm -rf "$incoming"' EXIT
if [[ ! -d $dest/$pin ]]; then
  remote tar -C "$remote" -cf - "$pin" | tar -C "$incoming" -xf -
  cd "$code" && python3 -m research replicate "$pin" --root "$incoming" --destination "$dest"
else
  cd "$code" && python3 -m research activate "$pin" --root "$dest"
fi
