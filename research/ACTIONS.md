# Corporate-action evidence (VEC-2911)

Raw bars are never edited. Actions live beside them, in a private folder with one
append-only file, `receipts.jsonl`.

```
python3 -m research.actions import receipts.jsonl --root "$ACTIONS"
python3 -m research.actions export AAPL SPY --root "$ACTIONS" --start 2026-03-17 \
  --end 2026-12-30 --cutoff 2026-12-31T00:00:00Z --output "$ACTION_EXPORT"
python3 -m research daily close.json --root "$DAILY" --actions "$ACTIONS"
python3 -m research.close publish ... --actions "$ACTIONS"
```

## Receipts

`action`: source, source_id, symbol, action_type (the Harness names), effective_date,
observed_at, the rates, and optionally announced_date, issuer, new_symbol and notes. A later
receipt with the same source and source_id revises it; `status: cancelled` withdraws it.
`announced_date` stays null when the source does not give one.

`coverage`: a source was asked about one symbol, one family (`split`, `dividend`, `identity`)
and one date range. This is what separates `none_in_window` from `unknown`. It cannot reach
past the day it was received.

A read at a cutoff ignores every later receipt, so a correction never changes an earlier
answer. Sources that agree are merged; sources that disagree are marked `conflict` and
cannot be used to derive a series.

## Export

One record per symbol with splits, dividends and identity events kept separate, actions not
yet effective under `pending`, and a state for each return and moving-average window:

| State | Meaning |
|---|---|
| `clear` | Both families were checked and nothing falls in the window |
| `distorted_split` | Prices on the two sides are in different units |
| `distorted_identity` | Spin-off, merger or ticker change inside the window |
| `excludes_dividend` | Correct price return; it leaves out a cash dividend |
| `split_unknown`, `dividend_unknown` | Nobody checked the whole window |

## Protection when no action record exists

The daily export used to receive no actions at all, so averages ran straight across splits.
A close-to-close move of 40% or more whose open is within 5% of a whole n:1 or 1:n ratio now
ends the window: longer indicators become null instead of wrong. It is recorded in
`provenance.price_breaks` as `split_like`, which is a match, not proof. Other moves of 40% or
more are listed as `unexplained` and kept, because a real fall must stay visible. A coverage
receipt for that day overrides the match. 3:2 splits, stock dividends and spin-offs do not
reach these limits and still need a recorded action.

## With the Harness

`actions.harness(row)` gives the dictionary `CorporateAction.from_dict` accepts. The test
suite derives split and total-return series through the Harness and compares each value with
one worked out independently. Total-return prices are research only, never an execution price.
The provider-adjusted PostgreSQL history stays separate and is not an input here.

## Sources found (2026-12-31)

| Source | What it holds | State |
|---|---|---|
| Alpaca corporate actions, through the Harness | Splits, dividends, mergers, name changes; no announcement date | Used by sealed Harness datasets: 14,488 actions for 503 symbols, 2016–2025; 1,513 for 2026-01-01 to 2026-12-16. Not collected here |
| Reviewed corrections in Harness `docs/reconciliation` | Issuer-checked fixes to that feed | Two files |
| `corporate_actions.py` | AZN unit conversion, SNX spin-off | Two hand-reviewed events |
| .80 raw history | Bars only | No action receipts |

Collecting actions for the current 300 sessions needs the owner's approval.
