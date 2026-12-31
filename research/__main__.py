import argparse
import json
from pathlib import Path

from .archive import inventory, resume
from .daily import build
from .store import activate, replicate, require_private, verify

parser = argparse.ArgumentParser()
parser.add_argument(
    "operation",
    choices=("inventory", "resume", "daily", "verify", "activate", "replicate"),
)
parser.add_argument("input", help="JSON filename or pinned generation digest")
parser.add_argument("--root", type=Path)
parser.add_argument("--destination", type=Path, help="private local replica root")
parser.add_argument("--sec", type=Path, help="private research.collect output (daily)")
parser.add_argument("--actions", type=Path, help="private research.actions folder (daily)")
a = parser.parse_args()
if a.sec and a.operation != "daily":
    parser.error("--sec only applies to daily")
if a.actions and a.operation != "daily":
    parser.error("--actions only applies to daily")
for folder in (a.sec, a.actions):
    if folder:
        require_private(folder)
if a.operation != "inventory" and not (a.root and a.root.is_dir()):
    parser.error("existing private --root required")
if a.operation != "inventory":
    require_private(a.root)
if a.operation == "replicate":
    if not a.destination:
        parser.error("replicate requires --destination")
    result = dict(version=replicate(a.root, a.destination, a.input))
elif a.destination:
    parser.error("--destination only applies to replicate")
elif a.operation in ("verify", "activate"):
    result = (verify if a.operation == "verify" else activate)(a.root, a.input)
else:
    path = Path(a.input)
    if path.stat().st_size > 128 * 1024**2:
        parser.error("split inputs into smaller plans")
    data = json.loads(path.read_bytes())
    if a.operation == "daily":
        result = build(a.root, data, a.sec, a.actions)
    else:
        result = inventory(data) if a.operation == "inventory" else resume(a.root, data)
print(json.dumps(result))
