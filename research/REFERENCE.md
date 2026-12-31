# Dated membership, identity and industry (VEC-2912)

A private folder with one append-only `receipts.jsonl`. No command here uses the network.

```
git clone https://github.com/datasets/s-and-p-500-companies CLONE
python3 -m research.list_history CLONE --index sp500 --received "$(date -u +%FT%TZ)" > rows.jsonl
python3 -m research.reference import rows.jsonl --root "$REF"
python3 -m research.reference coverage sp500 --root "$REF" --day 2018-06-28 --taxonomy sec-sic --cutoff 2026-12-31T00:00:00Z
python3 -m research.reference export sp500 --root "$REF" --day 2026-12-30 --taxonomy sec-sic --cutoff ... --output "$REF_EXPORT"
python3 -m research.reference harness-events INDEX --root "$REF" --cutoff ... > membership.jsonl
```

## Rules

- Every row has `known_at` (when its source made it public) and `observed_at` (when this
  archive got it). Reads use `known_at` and are labelled `retrospective_receipts`; with
  `--received-only` a row counts only from the day it arrived.
- A security keeps its id through a ticker change. A ticker reused by another company maps to
  a different security on different dates. Two answers for one day give `ambiguous_mapping`.
- Industry is always asked for by taxonomy. SEC SIC, a vendor's sectors and ETF proxy labels
  are separate and never fill in for each other. A code starts on the day it was observed.
- Revisions add rows; earlier cutoffs keep their earlier answer.

## How well membership is known

| State | Meaning |
|---|---|
| `complete` | A source holding every change covers that day |
| `bracketed` | Lists exist on both sides. Names in both are members, names in only one are `uncertain`. A name that joined and left in between is not visible |
| `carried` | Only an earlier list exists; `stale` after 100 days |
| `unknown` | No earlier list |

Only `complete` history can become a Harness `--membership-file`. Otherwise use
`--membership-snapshot-date` and keep the survivorship label.

## Sources and rights (checked 2026-12-31)

| Source | Dates | Terms |
|---|---|---|
| `datasets/s-and-p-500-companies` git history | 205 usable lists, 2012-12-27 to 2026-12-26; 2 commits unusable | States CC BY-SA 4.0, from Wikipedia: credit it, share derived data alike. "S&P 500" is a trademark. Its sector columns are GICS and are not read |
| Harness `docs/research` lists | Nasdaq-100 and Russell 1000: 2026-09-18 and 2026-12-31 | From Wikipedia, same terms |
| SEC submissions, already on .80 | SIC for 506 issuers, observed 2026-12-31 | US government data |
| GICS, S&P or Russell index files, delisting feeds | None | Need a licence. Not assumed, not bought |

Commit times come from the publisher and can be wrong. A list shows what Wikipedia said that
day, which can lag the effective date of a change.

## Measured S&P 500 coverage

| Day | State | Members | Uncertain | Days between lists | Identity known | SIC known |
|---|---|---|---|---|---|---|
| 2012-06-28 | unknown | – | – | – | – | – |
| 2014-06-28 | bracketed | 495 | 11 | 88 | 0 | 0 |
| 2016-06-28 | bracketed | 502 | 4 | 9 | 0 | 0 |
| 2018-06-28 | bracketed | 451 | 108 | 769 | 0 | 0 |
| 2020-06-28 | bracketed | 502 | 6 | 49 | 0 | 0 |
| 2022-06-28 | bracketed | 477 | 54 | 444 | 0 | 0 |
| 2024-06-28 | bracketed | 503 | 0 | 8 | 503 | 0 |
| 2026-01-15 | bracketed | 490 | 26 | 204 | 490 | 0 |
| 2026-12-31 | carried | 503 | 0 | – | 503 | 502 |

Weak periods: 2017-03 to 2020-05 and 2021-10 to 2022-12. Historical industry is unknown
before 2026-12-31 in every taxonomy. Nothing here records delistings.
