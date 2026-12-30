"""Opt-in StockTracker close job. Run via python -m history.adjusted."""

import argparse
import json
from datetime import UTC, datetime, timedelta

from .history_api import AVAILABLE, instant, stamp


def already_checked(app, symbol, start, days, now):
    # Daily receipts stop at the prior UTC midnight, before NY stamps.
    # Skip only a complete matching generation checked after the latest close.
    with app._get_conn() as conn, conn.cursor() as cur:
        cur.execute(
            """SELECT count(distinct b.bar_time) FROM stock_bars b
            JOIN symbol_metadata m ON m.id=b.symbol_id
            JOIN market_data_basis a ON a.symbol_id=m.id
            JOIN market_data_coverage c ON c.symbol_id=m.id
            WHERE m.symbol=%s AND b.timeframe='1Day' AND c.timeframe='1Day'
            AND a.source=%s AND c.adjustment_mode='split' AND a.revision=c.adjustment_revision
            AND a.checked_at BETWEEN %s AND %s AND c.window_start<=%s
            AND b.bar_time=ANY(%s)""",
            (
                symbol,
                app.ALPACA_DATA_BASE_URL,
                AVAILABLE[days[-1]],
                now,
                start,
                [instant(stamp(d)) for d in days],
            ),
        )
        return cur.fetchone()[0] == len(days)


def repair(app, first, now):
    if (
        app.ALPACA_BAR_ADJUSTMENT != "split"
        or first not in AVAILABLE
        or now.year > 2030
    ):
        raise ValueError("require split and a supported start session/calendar")
    days = [d for d, t in AVAILABLE.items() if d >= first and t <= now]
    if not days or len(days) > 250:
        raise ValueError("select 1-250 completed sessions")
    start = instant(stamp(first))
    end = instant(stamp(days[-1])) + timedelta(minutes=1)
    symbols = sorted(set(app._portfolio_symbols()) | {"SPY", "QQQ"})
    results = {}
    for symbol in symbols:
        try:
            if already_checked(app, symbol, start, days, now):
                results[symbol] = {"windows": 0, "missing": []}
                continue
            result = app._prepare_daily_coverage(symbol, start, end)
            with app._get_conn() as conn, conn.cursor() as cur:
                cur.execute(
                    """SELECT bar_time FROM stock_bars b JOIN symbol_metadata m
                    ON b.symbol_id=m.id WHERE m.symbol=%s AND b.timeframe='1Day'
                    AND bar_time BETWEEN %s AND %s""",
                    (symbol, start, end),
                )
                stored = {t for (t,) in cur.fetchall()}
            results[symbol] = dict(
                windows=result["fetched_window_count"],
                missing=[d for d in days if instant(stamp(d)) not in stored],
            )
        except Exception as exc:
            results[symbol] = dict(error=type(exc).__name__)
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--first", help="first eligible session; default trailing 60 sessions"
    )
    args = parser.parse_args()
    import app

    app._alpaca_headers()

    now = datetime.now(UTC)
    results = repair(
        app, args.first or [d for d, t in AVAILABLE.items() if t <= now][-60], now
    )
    print(json.dumps(results))
    if any(r.get("error") or r.get("missing") for r in results.values()):
        raise SystemExit(1)
