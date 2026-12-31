"""Offline daily close snapshots from explicit raw SIP receipts."""

import json
import math
import statistics as stats
import time
from datetime import datetime, timezone
from pathlib import Path

from .actions import boundaries, covered, load
from .sec import evidence
from .store import encode, publish, sha, symbol, utc, verify

CALENDAR = Path(__file__).resolve().parents[1] / "history/sessions.csv"
CLOSE = {
    day: f"{day}T{int(hour):02}:00:00+00:00"
    for day, hour in (line.split(",") for line in CALENDAR.read_text().splitlines())
}


def sessions(start, end):
    if start not in CLOSE or end not in CLOSE or start > end:
        raise ValueError("outside session calendar")
    return [d for d in CLOSE if start <= d <= end]


def valid(row):
    values = [row[k] for k in "ohlcv"]
    return (
        all(type(x) in (float, int) and math.isfinite(x) for x in values)
        and 0
        < row["l"]
        <= min(row["o"], row["c"])
        <= max(row["o"], row["c"])
        <= row["h"]
        and row["v"] >= 0
        and row["final"] is True
        and row["feed"] == "sip"
        and row["adjustment"] == "raw"
        and utc(row["observed_at"]) >= CLOSE[row["session"]]
    )


# Raw prices jump by a whole ratio on a split. These bounds match the Harness
# discontinuity check: a 40% close-to-close move, and an open within 5% of the ratio.
JUMP = 0.40
TOLERANCE = 0.05
RATIOS = [r for n in range(2, 51) for r in (n, 1 / n)]


def split_like(before, row):
    """The simple split ratio this overnight jump matches, or None. Not proof of a split."""
    if abs(row["c"] / before["c"] - 1) < JUMP:
        return None
    move = row["o"] / before["c"]
    ratio = min(RATIOS, key=lambda r: abs(move / r - 1))
    return ratio if abs(move / ratio - 1) <= TOLERANCE else None


def breaks(rows, clear=()):
    """Jumps no action record explains. `split_like` ones end the window; others are listed."""
    found = []
    for before, row in zip(rows, rows[1:]):
        move = row["c"] / before["c"] - 1
        if abs(move) < JUMP or row["session"] in clear:
            continue
        ratio = split_like(before, row)
        found.append(
            dict(
                session=row["session"],
                close_change_pct=move * 100,
                ratio=ratio,
                kind="split_like" if ratio else "unexplained",
            )
        )
    return found


def contiguous(source, days, cutoff):
    rows = {}
    for row in source["bars"]:
        d = row["session"]
        if d in CLOSE and utc(row["observed_at"]) <= cutoff and valid(row):
            if (
                d in rows
                and utc(rows[d]["observed_at"]) == utc(row["observed_at"])
                and rows[d] != row
            ):
                raise ValueError("ambiguous revision")
            if d not in rows or utc(rows[d]["observed_at"]) < utc(row["observed_at"]):
                rows[d] = row
    boundaries = set()
    for action in source["actions"]:
        if utc(action["observed_at"]) <= cutoff:
            if action["session"] not in CLOSE:
                raise ValueError("action off calendar")
            boundaries.add(action["session"])
    result = []
    for day in reversed(days):
        if day not in rows:
            break
        result.append(rows[day])
        if day in boundaries:
            break
    return result[::-1]


def features(rows, spy):
    c = [r["c"] for r in rows]
    b = [r["c"] for r in spy]
    mean = stats.fmean
    values = {
        f"sma_{n}": mean(c[-n:]) if len(c) >= n else None
        for n in (5, 10, 20, 50, 100, 200)
    }
    for n in (1, 5, 10, 20, 60):
        values[f"return_{n}_pct"] = (
            (c[-1] / c[-n - 1] - 1) * 100 if len(c) > n else None
        )
    values.update(
        rsi_14=None,
        atr_14=None,
        relative_volume_20=None,
        volatility_20_pct=None,
        drawdown_20_pct=None,
        spy_relative_20_pp=None,
        beta_20=None,
        correlation_20=None,
    )
    if len(c) > 14:
        delta = [y - x for x, y in zip(c[-15:], c[-14:])]
        up = mean(max(d, 0) for d in delta)
        down = mean(max(-d, 0) for d in delta)
        values["rsi_14"] = 100 * up / (up + down) if up + down else 50
        values["atr_14"] = mean(
            max(r["h"], p) - min(r["l"], p) for p, r in zip(c[-15:], rows[-14:])
        )
    if len(c) >= 20:
        volume = mean(r["v"] for r in rows[-20:])
        values["relative_volume_20"] = rows[-1]["v"] / volume if volume else None
        values["drawdown_20_pct"] = (c[-1] / max(c[-20:]) - 1) * 100
    if len(c) > 20:
        ratios = [y / x for x, y in zip(c[-21:], c[-20:])]
        values["volatility_20_pct"] = (
            stats.stdev(map(math.log, ratios)) * math.sqrt(252) * 100
        )
        if len(b) > 20:
            market = [y / x for x, y in zip(b[-21:], b[-20:])]
            values["spy_relative_20_pp"] = (
                values["return_20_pct"] - (b[-1] / b[-21] - 1) * 100
            )
            if stats.variance(market):
                values["beta_20"] = stats.covariance(ratios, market) / stats.variance(
                    market
                )
                if stats.variance(ratios):
                    values["correlation_20"] = stats.correlation(ratios, market)
    reasons = {
        k: "warmup_gap_action_or_zero_denominator"
        for k, v in values.items()
        if v is None
    }
    if len(b) <= 20:
        for k in ("spy_relative_20_pp", "beta_20", "correlation_20"):
            reasons[k] = "missing_spy_window"
    return values, reasons


def usable(source, days, cutoff):
    """Continuous rows, also cut at a split-sized jump that no source accounts for."""
    rows = contiguous(source, days, cutoff)
    jumps = breaks(rows, source.get("split_checked", ()))
    cuts = [j["session"] for j in jumps if j["kind"] == "split_like"]
    return [r for r in rows if not cuts or r["session"] >= cuts[-1]], jumps


def with_actions(receipts, ticker, source, days, cutoff):
    """Add recorded actions, and the sessions where a source says there was no split."""
    if receipts is None:
        return source
    if source.get("actions"):
        raise ValueError("two action sources")
    checked = [d for d in days if covered(receipts, ticker, "split", [d], cutoff) == "covered"]
    # An action can fall on a day the exchange is closed; it applies from the next session.
    known = [dict(b, session=next((d for d in days if d >= b["session"]), None))
             for b in boundaries(receipts, ticker, cutoff)
             if days[0] <= b["session"] <= days[-1]]
    return dict(source, actions=known, split_checked=checked)


def attached(folder, ticker, source):
    """Add a research.collect source for this symbol, when one was collected."""
    path = folder / (ticker + ".json") if folder else None
    if path is None or not path.exists():
        return source
    if source.get("sec"):
        raise ValueError("two SEC sources")
    return dict(source, sec=json.loads(path.read_bytes()))


def still_matched(ticker, source, cutoff):
    """Keep saved SEC data usable after its ticker/CIK check expires.

    Returns the source and the date the check ran out, or None while it is valid. Only a ticker
    that was ever matched to one company is kept; nothing is re-checked and no date is changed.
    """
    seen = [
        m
        for m in (source or {}).get("mappings", [])
        if m["symbol"] == ticker
        and m["verified"] is True
        and m["start"] <= cutoff[:10]
        and utc(m["observed_at"]) <= cutoff
    ]
    if not seen or len({m["cik"] for m in seen}) != 1:
        return source, None
    last = max(seen, key=lambda m: m["end"])
    if cutoff[:10] <= last["end"]:
        return source, None
    return dict(source, mappings=[dict(last, end=cutoff[:10])]), last["end"]


def build(root, request, sec_root=None, actions_root=None):
    start = time.monotonic()
    now = datetime.now(timezone.utc).isoformat()
    cutoff = utc(request["cutoff"])
    day = request["session"]
    if not CLOSE[day] <= cutoff <= now:
        raise ValueError("invalid close cutoff")
    days = [d for d in CLOSE if d <= day][-200:]
    sources = request["symbols"]
    receipts = load(actions_root) if actions_root else None
    sources = {
        s: with_actions(receipts, s, source, days, cutoff) for s, source in sources.items()
    }
    benchmark = sources.get("SPY", {"bars": [], "actions": []})
    if not 1 <= len(sources) <= 600:
        raise ValueError("symbol limit")
    spy, _ = usable(benchmark, days, cutoff)
    meta = dict(
        schema_version=1,
        calendar=sha(CALENDAR.read_bytes()),
        feed="sip",
        adjustment="raw",
        session=day,
        cutoff=cutoff,
        continuity="split-like-1",
        benchmark_revision=sha(encode(benchmark)),
    )
    current = root / "CURRENT"
    previous = current.read_text().strip() if current.exists() else None
    old = verify(root, previous)["files"] if previous else {}
    changed = 0
    records = []
    rejected = {}
    for ticker, source in sources.items():
        symbol(ticker)
        source = attached(sec_root, ticker, source)
        revision = sha(encode([meta, source]))
        if ticker in old:
            cached = json.loads((root / previous / (ticker + ".json")).read_bytes())
            if cached["provenance"]["revision"] == revision:
                records.append(cached)
                continue
        rows, jumps = usable(source, days, cutoff)
        metrics, reasons = features(rows, spy)
        expired = None
        try:
            saved, expired = still_matched(ticker, source.get("sec"), cutoff)
            sec = evidence(ticker, saved, cutoff)
        except ValueError as exc:
            # One issuer's bad filing must not block every other symbol.
            rejected[ticker] = str(exc)
            sec = evidence(ticker, None, cutoff)
            sec["reasons"]["sec"] = "rejected"
        records.append(
            dict(
                schema_version=1,
                symbol=ticker,
                session=day,
                observed_at=cutoff,
                indicators=metrics,
                null_reasons={**reasons, **sec.pop("reasons")},
                provenance=dict(
                    meta,
                    revision=revision,
                    computed_at=now,
                    continuous_sessions=len(rows),
                    price_breaks=jumps,
                    **(dict(sec_match_expired=expired) if expired else {}),
                    split_source="recorded" if "split_checked" in source else "none",
                    available_at=max(
                        (utc(r["observed_at"]) for r in rows + spy), default=None
                    ),
                ),
                **sec,
            )
        )
        changed += 1
    version = (
        publish(root, records, meta)
        if changed or set(sources) != set(old)
        else previous
    )
    return dict(
        version=version,
        changed=changed,
        seconds=time.monotonic() - start,
        covered=sum(bool(r["provenance"]["continuous_sessions"]) for r in records),
        requested=len(records),
        sec_rejected=rejected,
        price_breaks={
            r["symbol"]: r["provenance"]["price_breaks"]
            for r in records
            if r["provenance"]["price_breaks"]
        },
        bytes=sum(p.stat().st_size for p in (root / version).iterdir()),
    )
