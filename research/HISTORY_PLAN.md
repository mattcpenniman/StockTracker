# Multi-cycle history: what is held and what is missing (VEC-2913)

`python3 -m research.plan report` prints the window map and dry-run estimates from
`history_plan.json`. It reads no bars, uses no network and starts no collection. Update the
JSON when holdings or holdouts change; it was checked on 2026-12-31 from dataset manifests
and the holdout ledger's window dates only.

## Windows

Each window needs 220 sessions before its first signal and 20 after its last.

| Window | Signal sessions | Data needed | Usable |
|---|---|---|---|
| 2016-11-16 to 2018-09-20, rise | 464 | 2016-01-05 to 2018-10-18 | yes |
| 2018-09-21 to 2018-12-24, decline | 65 | 2017-11-06 to 2019-01-24 | yes |
| 2018-12-26 to 2020-02-19, rise | 289 | 2018-02-09 to 2020-03-18 | yes |
| 2020-02-20 to 2020-08-18, crash and recovery | 126 | 2019-04-05 to 2020-09-16 | yes |
| 2020-08-19 to 2021-12-02, rise | 326 | 2019-10-04 to 2021-12-31 | yes |
| 2022-01-04 to 2022-10-12, decline | 195 | 2021-02-22 to 2022-11-09 | no, holdout |
| 2022-10-13 to 2026-12-16, rise | 1,048 | 2021-11-29 to 2027-01-15 | no, holdout |

"Usable" means bars are held and no recorded holdout is touched, including by warm-up or
outcomes. The bars come from sealed Harness datasets; using one there still follows its own
approval rules. The windows were chosen from known market turning points, so they describe
the past and are not a neutral test period.

## Main gap: companies that left the index

The sealed dataset holds the 503 names of September 2026. The public lists (VEC-2912) name 652
symbols between 2016 and 2021, and **237 of those are not in it** (256 through 2026). Some are
renames of names we do hold, so the number of missing companies is smaller. Until they are
added, every result on these windows carries survivorship bias.

## Dry-run estimates

| Acquisition | Requests | Time at 60 a minute | Disk, 3 copies |
|---|---|---|---|
| 237 former members, 2016 to 2021, bars and actions | 277 | about 5 min | 322 MB |
| Actions for the current 300 sessions, 526 symbols | 526 | about 9 min | under 10 MB |

The provider allows 200 requests a minute; the collector uses 60. Disk is 300 bytes a row
(sealed datasets measure 286) for archive, sealed copy and backup, and .80 has 795 GB free.
**Whether the account can read delisted symbols has not been checked**, so probe about five
first. Neither step has been started; both need the owner's approval.

Not obtainable from current sources: the 2000–2002 and 2007–2009 declines, complete dated
membership, and delisting dates with final values. These would need another licence.

## Storage

Cold research archives go in their own mode-0700 folder on .80 (`research resume`), never in
`history.sqlite` (300 sessions), the 221-session mirror or the daily export.

## Sealed sample

The only pre-2022 raw bars in the cold archive are AAPL's. That real sample:

```
python3 -m research.plan sample AAPL --database cold-2826.sqlite --start 2016-01-04 --end 2021-12-31 > plan.json
python3 -m research resume plan.json --root "$RAW"
```

gives 1,511 of 1,511 sessions, none quarantined, version
`e29c0cd9afc9ad180a5a0d0ee4f410f792f4775a459a36b8c861ab7b580e55d9`. A second separate build gave
the same version, and a copy restored to an empty folder verified. It has no action receipts,
so it is labelled `unverified_actions` and must not be used across the 2020 split.

One symbol proves the tooling on real data, not coverage. The 600-symbol tests elsewhere are
synthetic capacity checks. Interruption and tampering are covered by tests.
