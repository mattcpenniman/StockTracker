import argparse
import json
from pathlib import Path

from .archive import inventory, resume
from .daily import build
from .store import activate, verify

parser = argparse.ArgumentParser()
parser.add_argument(
    "operation", choices=("inventory", "resume", "daily", "verify", "activate")
)
parser.add_argument("input", help="JSON filename or pinned generation digest")
parser.add_argument("--root", type=Path)
a = parser.parse_args()
if a.operation != "inventory" and not (a.root and a.root.is_dir()):
    parser.error("existing private --root required")
if a.operation in ("verify", "activate"):
    result = (verify if a.operation == "verify" else activate)(a.root, a.input)
else:
    path = Path(a.input)
    if path.stat().st_size > 128 * 1024**2:
        parser.error("split inputs into smaller plans")
    data = json.loads(path.read_bytes())
    result = (
        inventory(data)
        if a.operation == "inventory"
        else (resume if a.operation == "resume" else build)(a.root, data)
    )
print(json.dumps(result))
