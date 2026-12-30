# Daily history operations (opt-in, no installer)

## Adjusted StockTracker

2026-12-30 13:20 UTC .80 read-only investigation: max PostgreSQL 1Day
bar and split receipt end Oct 16; latest daily ingestion Oct 22. 38 split
receipts and five without mode, 37 visible forecast symbols with daily receipts.
121 idle sync states, five error states last attempted in April. `is_active`
(126 metadata rows) is not a subscription. Chart and analytics demand drives
refresh, not a daily worker; no stock/apollo entry found in operator crontab
or system timer list. Evidence supports absent recurring demand, not a failed
scheduled job or proof an external client continued requesting data. Raw SIP
GET works now; that doesn't verify adjusted sync or historical entitlement.

After separate approval, backup and release, run in the app environment:
`python -m history.adjusted --first 2026-10-16` to catch up visible portfolio
plus SPY/QQQ. Uses existing per-symbol atomic refresh, adjustment provenance,
coverage checks and gap preparation. Budget for retained intraday refresh!
Schedule `python -m history.adjusted` after 21:30 UTC weekdays with external
non-overlap lock; defaults to trailing 60 sessions. Capture JSON, investigate
missing stamps (even verified empty windows) before marking healthy, use chart
refresh to revisit provider omissions. Repeat and check zero new windows for
covered symbols. No automatic production changes. Disable job to stop;
restore verified backup in isolation if rollback of data is required.

## Raw Harness staging

On .80 in private `~/market-history` (0700, Python 3.11+), stage collect.py,
history_api.py and sessions.csv alongside the existing bridge and cold archive.
Supply packaged `sp500.txt` one ticker per line (# comments accepted), not a
historical membership list. `python3 collect.py` requests SIP, 300 completed
sessions for those tickers plus SPY and 11 sector funds. `--context-only`
restricts to the 12. IEX requires separate `--feed iex`. No provider adjustment
or inferred corporate actions. GET runs via existing StockTracker container
with its own provider access. Only trusted operator may invoke collector.
After approval run daily at 22:00 UTC including Saturday (full refresh), retain
stdout per run. Batches of 12 commit independently; restart the same command
on failure. Revisit gaps and five closes; `--full` revisits everything.
`omitted` includes provider omissions on refreshed ranges even if previously
stored; `unavailable` counts only missing storage. No interpolation or deletion.
Keep bridge and schedules intact until consumer cutover and rollback verified.

## Private SSH protocol

Existing SSH account authentication and file permissions are the trust boundary,
not the SSH_CONNECTION sanity check. No new listener or credential. From .79:

```
ssh -oBatchMode=yes -oStrictHostKeyChecking=yes 192.168.1.80 'python3 ~/market-history/history_api.py' <<'JSON'
{"schema":"alpaca:sip:raw:1Day:v1","symbols":["SPY"],"sessions":["2026-12-29"],"cutoff":"2026-12-30T00:00:00Z"}
JSON
```

One JSON page (16 KiB input); partition larger requests into disjoint explicit
lists of ≤12 unique tickers × ≤300 unique ISO dates. Replace sip with iex for
IEX. Exit nonzero on error. No snapshot guarantee across pages or stores.
`rows` sorted by symbol then UTC ISO stamp (NY midnight): symbol, stamp,
open, high, low, close, volume. Parallel `provenance` entries give source and
UTC last change/cache time; retrieved_at is request time. Central history.sqlite
wins over SIP daily.sqlite over cold-2826.sqlite; conflicting keys reported.
`available_at` lists eligible sessions under DOC-246 close + 15 minutes through
min(cutoff,now); `gaps` lists omitted symbol/date pairs including ineligible
dates. This is latest corrected history, NOT revision-as-of: historical visibility
unknown, do not use as proof of knowledge at cutoff. Calendar snapshot is
Harness 682d994c ExchangeCalendar.sessions 2016–2030 (date, UTC close hour,
2026+ projected); regenerate from close_time on changes or before expiry.
Rollback by reverting clients to shared_daily.py; stop raw job, retain files.

## Approved host jobs (Dec 30)

The appended user cron entries are recorded in cron-80 (UTC host) and cron-79
(Eastern host). Remove only those lines to disable. On .80 the raw run starts
at 16:16 Eastern including DST, before the 16:22 mirror. It atomically replaces
`~/market-history/coverage.json` after a successful full-universe SIP run with
fresh latest context. Check `ok`, `latest_session` and `refreshed_at` before
use: a failed job leaves the prior report. `ok` is run success, not complete
coverage. See `sessions[date].unavailable` and `.omitted` for exceptions.

At 22:00 UTC weekdays `bash ~/market-history/adjusted.sh` runs the job in the
existing app container using transient worker files (no restart), with host
lock and `adjusted.json` per-symbol report. Do not wrap container Python in
sh: it can discard hyphenated environment names. Review `adjusted.log` and
report freshness and check for errors/missing timestamps. Repeat with the same
`--first` for catch-up verification. At 23:30 Eastern .79 runs recovery-2864.sh
from ~/backups/market-history. Require a fresh dated directory with VERIFIED,
check SHA256SUMS there and monitor disk: no expiry. Includes history.sqlite
and sp500.txt as well as bridge, cold files and PostgreSQL. Scratch verification
compares source counts after restore; concurrent ingestion may require a rerun.
