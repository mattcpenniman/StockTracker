# Repeatable daily publication (VEC-2909)

`python -m research.close` turns the raw history already stored on .80 into the daily
export. It makes no network request and never writes to `history.sqlite`, the 221-session
mirror, or an earlier generation.

```
python3 -m research.close publish --root "$DAILY" --history ~/market-history/history.sqlite \
  --receipt ~/market-history/coverage.json --symbols symbols.txt --sec "$SEC_SOURCES"
python3 -m research.close runs --root "$DAILY" --last 5
python3 -m research.close rollback PIN --root "$DAILY"
```

Exit 0: `published` or `unchanged`. Exit 3: refused, with the reason. Any other failure is
nonzero too. In every case CURRENT still names a complete, verified generation.

## Rules

- **One writer.** `.writer.lock` in the root; a second run is refused.
- **Session.** The newest session whose exchange close was at least 15 minutes ago, early
  closes included.
- **Receipt.** `coverage.json` must be a successful SIP run for that same session, received
  after its close. Yesterday's receipt is refused as stale, never relabelled.
- **Cutoff.** The later of the collection time and the newest SEC receipt, so repeating a run
  on the same inputs changes nothing.
- **Order.** Build, verify, reopen every file, then report. If any step fails, CURRENT stays
  at or returns to the previous pin.
- **Inventory.** `runs.jsonl` keeps one line per attempt that got the lock: session, receipt
  digest and time, counts, gaps, duration, size, previous and current pin, or the error.
- **Nothing is deleted.** Old generations are the rollback. Watch disk use: about 52 MB each.

If CURRENT itself is damaged, a run fails with `checksum mismatch`. Roll back to an earlier
pin from `runs.jsonl`, then publish again.

## Gaps

`coverage.gaps` gives the shape (`ended`, `started`, `interior`, `no_bars`), dates and cause.
Causes come from `known_gaps.json` and are used only when the recorded date equals the stored
edge; everything else is `unknown`. Add an entry only with a source. A listed successor is
information, not permission to join two histories.

`minutes_after_close` matters for volume. Collection runs 17 minutes after the close, and
volume can still rise that evening. The next day's run corrects it.

## Copying to .79

`research/pull_close.sh DESTINATION` on .79 reads the last run from .80 over the existing SSH
account, copies only that generation, verifies it and then switches. It refuses if the last
run on .80 failed. The pin arrives over the same authenticated connection as the files, so it
detects damage in transit, not a compromised .80.

## Schedule (approved by the owner on 2026-12-31)

.80 runs on UTC, .79 on Eastern. CODE is the installed copy of this repository.

```
# .80, after the 16:16 Eastern collection
40 20,21 * * 1-5 test "$(TZ=America/New_York date +\%H)" = 16 && /usr/bin/timeout 540 bash CODE/research/publish_close.sh >>$HOME/stocktracker-research/close.log 2>&1
# .79
50 16 * * 1-5 /usr/bin/timeout 300 bash CODE/research/pull_close.sh "$HOME/Documents/AlpacaHarness/data/context/research" >>$HOME/market-history/close.log 2>&1
```

On holidays the run repeats the last session. To stop, remove the two lines. Nothing alerts when
a run fails: read the two `close.log` files or `python3 -m research.close runs`.

**SEC data does not refresh itself, and does not have to (VEC-2950).** A ticker/CIK match is
checked at collection and lasts 7 days. After that the export keeps the saved SEC data with its
original dates: `sec_coverage.observed_at` is when the SEC was last asked, and
`provenance.sec_match_expired` is the day the match ran out. `runs.jsonl` counts them under
`sec_matches`. A ticker that was ever matched to two companies is still rejected. Newer filings
arrive when someone updates that company on the site, or after a new `research.collect` run.

## Measured on the 2026-12-30 close

Run on a copy of the .80 history on 2026-12-31 (Mac, not .80); nothing on .79 or .80 changed.

| Check | Result |
|---|---|
| Symbols requested / with the session / full 200 sessions | 515 / 510 / 508 |
| Time, size | 6.0 s, 52.3 MB |
| Files read back; accepted by the Harness reader | 515; 515 |
| Compared with the live export `bc29039e…` | 515 symbols equal; 69 `correlation_20` values differ by at most 3e-16 |
| Gaps | AES, KVUE, PSKY, TECH, WBD ended; FDXF, HONA started. None unknown |

This is one real close. It does not show unattended operation on consecutive days.
