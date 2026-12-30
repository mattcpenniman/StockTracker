"""Offline publication drill through the operator CLI, synthetic input only."""

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from research.daily import CLOSE
from research.store import publish


class Deployment(unittest.TestCase):
    def cli(self, *args, error=None):
        result = subprocess.run(
            [sys.executable, "-m", "research", *args], capture_output=True, text=True
        )
        if error:
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(error, result.stderr)
        else:
            self.assertEqual(result.returncode, 0, result.stderr)
            return json.loads(result.stdout)

    def test_publication_cleanup(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            record = dict(symbol="ABC")
            pin = publish(root, [record], {})
            self.assertEqual(publish(root, [record], {}), pin)
            with self.assertRaises(ValueError):
                publish(root, [record, record], {})
            self.assertEqual({p.name for p in root.iterdir()}, {pin, "CURRENT"})
            self.assertEqual((root / "CURRENT").read_text().strip(), pin)

    def test_max_universe(self):
        days = list(CLOSE)[:200]
        bars = [
            dict(
                session=d,
                observed_at=CLOSE[d],
                o=i,
                h=i + 1,
                l=i - 1,
                c=i,
                v=100,
                feed="sip",
                adjustment="raw",
                final=True,
            )
            for i, d in enumerate(days, 100)
        ]
        symbols = {
            s: dict(actions=[], bars=bars)
            for s in ["SPY"] + [f"X{i}" for i in range(599)]
        }
        request = dict(session=days[-1], cutoff="2018-01-01T00:00:00Z", symbols=symbols)
        with tempfile.TemporaryDirectory() as tmp:
            src, dst, plan = (Path(tmp) / name for name in ("src", "dst", "plan"))
            src.mkdir(mode=0o700)
            dst.mkdir(mode=0o700)
            plan.write_text(json.dumps(request))
            first = self.cli("daily", plan, "--root", src)
            self.assertEqual(first["covered"], 600)
            pin = first["version"]
            copy = ("replicate", pin, "--root", src, "--destination", dst)
            dst.chmod(0o755)
            self.cli(*copy, error="private directories required")
            dst.chmod(0o700)
            for _ in range(2):
                self.assertEqual(self.cli(*copy)["version"], pin)
            self.assertEqual({p.name for p in dst.iterdir()}, {pin, "CURRENT"})
            self.assertEqual(len(self.cli("verify", pin, "--root", dst)["files"]), 600)
            self.assertEqual(self.cli("daily", plan, "--root", src)["changed"], 0)
            symbols["X0"]["bars"] = bars[:-1]
            plan.write_text(json.dumps(request))
            update = self.cli("daily", plan, "--root", src)
            self.assertEqual(update["changed"], 1)
            next_pin = update["version"]
            self.assertNotEqual(pin, next_pin)
            current = dst / "CURRENT"
            self.assertEqual(current.read_text().strip(), pin)
            self.cli("replicate", next_pin, "--root", src, "--destination", dst)
            self.assertEqual(current.read_text().strip(), next_pin)
            self.cli("activate", pin, "--root", dst)
            (dst / next_pin / "X0.json").write_text("broken")
            self.cli(
                "replicate",
                next_pin,
                "--root",
                src,
                "--destination",
                dst,
                error="checksum mismatch",
            )
            self.assertEqual(current.read_text().strip(), pin)
