# Private research v1 (Python 3.11+)

`python -m research` is offline only; `python -m research.collect fetch` is the one command that uses the network. No listener, scheduling, account access, or hot SQLite/adjusted PostgreSQL writes. Use separate existing mode-0700 roots outside the checkout, a single writer, trusted local inputs, umask 077. At most 600 symbols, 128 MiB CLI input, 16 MiB per symbol output. Examples of normalized input fields: `tests/test_research.py`.

```
python -m research inventory raw.json
python -m research resume raw.json --root "$RAW"
python -m research daily close.json --root "$DAILY"
python -m research verify "$PIN" --root "$COPY"
python -m research activate "$PIN" --root "$COPY"
```

Repeat resume until `version` (four new symbol receipts per run, rechecks earlier receipts, final seal processes whole plan). Retry daily with identical bytes after interruption. On .80 capture the returned version (= SHA256 of manifest.json), independently convey this pin and asynchronously copy just that directory to .79, not CURRENT or temporary files. Verify before activation; roll back by activating a prior pin. Never trust a digest supplied solely by the copy. Keep all generations and original receipts. A crash may leave staging files but CURRENT switches by atomic rename only after verification. Read CURRENT once and pin `<version>/<SYMBOL>.json` with plain hex `.json.sha256` appended to the symbol stem. No automatic cleanup or transport.

For the routine publication from stored history use `python -m research.close`; see [CLOSE.md](CLOSE.md).

## Daily

Supply `session`, UTC `cutoff` and `symbols` keyed by ticker, including SPY and desired ETFs. Each holds `bars` (session, o/h/l/c/v, feed sip, adjustment raw, final true, observed_at ISO with zone), `actions` (session, observed_at) and optional `sec`. Use actual receipt timestamps, not bar dates. Include complete known action boundaries; with no action record, only split-sized jumps are caught; see [ACTIONS.md](ACTIONS.md). Latest eligible finalized revision wins; stop at any known action or missing session in history/sessions.csv. A revision rebuilds that ticker's entire closing window; SPY or cutoff changes invalidate all. Rerun affected historical closes explicitly for retrospective corrections; no recursive state. Bump schema for formula changes.

`observed_at` is the as-of evidence cutoff, NOT computation time; provenance records actual computation time and latest input bar receipt. Flat indicators: trailing arithmetic close SMA 5/10/20/50/100/200 in USD; 14 changes (15 bars) for simple gain share RSI 0–100 (flat 50) and mean true range USD including previous close. Simple percentage returns 1/5/10/20/60 require N+1 closes. Volume divided by inclusive 20-bar mean and % below 20-close peak require 20. With 21 closes: sample log-return SD × √252 × 100; versus aligned SPY, 20-session excess percentage points, daily simple-return sample covariance divided by market variance and Pearson correlation. Missing windows or undefined divisions return null with grouped reasons. Synthetic two-symbol close ~8ms, 2944 bytes, coverage 2/2 locally; not production capacity evidence.

## SEC

Inputs are normalized accession envelopes, not raw HTML/XML. `sec.mappings` must supply verified ticker/CIK date ranges with first observations. `documents` require issuer cik, accession, form, accepted_at, observed_at (first receipt, never earlier than the actual collection), source_hash (original bytes SHA256). Both times must pass cutoff. Keep retrospective downloads separate from contemporaneous evidence. Source hashes and mapping verification are upstream attestations. Client accepts an injected bounded HTTPS transport (URL, headers, timeout seconds, byte cap → status, bytes), no redirects; serialized ≤4/s, per-process cache, explicit refresh and bounded retry. The default `research.sec.Client("Organization contact@example.org")` uses direct TLS GET only to data.sec.gov or www.sec.gov. Supply real operator identification only for an independently authorized collection. No redirects, compressed bodies or credentials; 16 MiB per receipt, 10s socket timeout (not a total deadline), three attempts, eight-entry memory cache. Use one shared client: no distributed throttling. Collection is the separate command below.

`research.edgar.document(meta, receipt, facts=optional_company_facts_receipt)` returns a normalized documents entry. Receipts are (UTF-8 bytes, pinned SHA256, ISO first observation) from archives or Client.fetch. Retain original receipts independently. Supply verified accession/form/cik/accepted_at, plus fy/fp/end for Company Facts or replaces for 4/A. Filing HTML section extraction uses block/Item heading heuristics, not a full inline XBRL parser. Review empty, duplicate or ambiguous sections and tables of contents before use. Facts filter on issuer, accession and supported US GAAP tags; combined documents use the later receipt time. Form 4 uses standalone ownership XML, rejects DTDs and requires transaction rows; no SGML extraction, holdings-only reports or automatic amendment linkage.

For mounted local copies use existing private roots and an independently communicated pin, never an untrusted CURRENT:

```
python -m research replicate "$PIN" --root "$DAILY" --destination "$COPY"
```

This verifies both sides, rejects symlinks and extra files, and activates only the pinned generation. Trusted single-writer directories only. No remote transfer, scheduling or pruning.

10-K/Q and /A: supply fy, fp, end and accession-specific facts (taxonomy, concept, unit, start for durations, end, val). See TAGS for US GAAP precedence; total `Revenues` comes before contract revenue, which can be only part of it. Contract revenue is null when a larger rent, interest, fee or regulated revenue line exists for the same period (see `OTHER_REVENUE`), and `Revenues` is ignored when the income statement tags contract revenue and `Revenues` appears only later, in the segment note (`segment_total`). Annual 350–380 or quarterly 80–100 days only, no cumulative YTD subtraction. USD unless diluted EPS USD/shares or instant shares; cash and noncurrent long-term debt are instants, not total debt. Signed income and operating cash flow; subtract positive capex outlay for FCF, net margin = income/revenue ×100. Growth/dilution = percent change from same fiscal period last year with positive base. Latest acceptance for latest period wins; no merging partial amendments. Missing, conflicting, unsupported or incomparable inputs are null. No extensions, FX conversion, segment reconciliation or SIC→GICS.

Supply sections as title→text. Compare successive same-form originals by normalized title, preserve changes and escaped 4096-character excerpts with hashes, not inferred significance. Separate 8-K events and amendments. Form 4 owners share one transaction array; 4/A requires a complete replacement referencing prior accession via replaces. Preserve individual rows, derivative flags, unknown codes and footnotes; never infer motive. Treat **all** output as untrusted data, render as text only. Other forms unsupported.

### Collecting real filings

```
python -m research.collect fetch GEN MSFT --root "$SEC" --max-requests 400
python -m research.collect normalize GEN MSFT --root "$SEC" --output "$SEC_SOURCES"
python -m research daily close.json --root "$DAILY" --sec "$SEC_SOURCES"
```

Use separate mode-0700 folders. `fetch` runs one request at a time (at most 4/s), refreshes the ticker list, filing list and Company Facts, then downloads only filings it does not have. It stops at the request limit or when the SEC keeps refusing; run it again to continue. The SEC contact ("Name contact@domain", chosen by the owner) is read from `~/.config/stocktracker/sec-user-agent` (mode 0600) and sent with every request; `SEC_USER_AGENT` overrides it. Create that file on each host that collects. It is never committed or written to the archive or output. Original bytes stay in `raw/`, with every receipt time in `receipts.jsonl`. `normalize` is offline; `--cutoff` ignores later receipts.

Windows: 10-K/10-Q and amendments 460 days (at most 12), 8-K 90 days (25), Form 4 90 days (80). A ticker/CIK match needs both SEC lists to agree and expires 7 days after its last check. The daily export then keeps the saved data and records `sec_match_expired`; see [CLOSE.md](CLOSE.md). A rejected symbol shows `sec: rejected` and does not stop the export.

Only risk factors and management's discussion are compared in 10-K/10-Q, and numbered items in 8-K. Headings are found by item number, taking the longest text so a table of contents is ignored; issuers without item headings give `section_not_found`. Company Facts are used only when the accession has one unambiguous fiscal period. The SEC omits some reports from Company Facts (often combined filings); those figures are read from the tags in the filing itself, company-wide values for that issuer only, and listed in `facts_from_filing`. If the newest report has neither, `null_reasons.fundamentals` is `newer_report_without_facts`. A 4/A replaces its original only when date and owners match exactly one filing and every original row is repeated; otherwise it is skipped and listed.

`sec_coverage` records, per family, the window and the listed, used and skipped filings. `short_history` means the company number is newer than the window (a new listing, or a holding-company change whose earlier filings are under the old number; these are not joined). `null_reasons` separates `none_in_window` (collected, nothing filed), `partial_collection` and `not_collected`.

## Archive and Harness

Supply start/end session dates and symbols as above; archive actions use Harness CorporateAction dictionaries instead of daily boundaries. Include inline membership, delistings, action_sources, license and provider_limits where verified. Inventory estimates 300 bytes/requested bar per copy; budget separately for receipts, seal, backup and revisions. Synthetic 2016-01-04–2017-04-11: 321 sessions, 320 stored for XYZ, ZZZ unavailable; 192600 estimated bytes/copy, snapshot-only survivorship bias, no verified license, provider limits, actions or delisting coverage. Not actual multi-cycle coverage.

With Harness installed, `research.archive.derive(Path(root), pin, ticker)` invokes existing split and research-only total_return pipeline on complete verified receipts with declared action sources. Check unavailable actions. This is retrospective, not execution data. StockTracker archive is **not** a Harness dataset. Separate provider-backed sealing only after independent authorization (not performed):

```
export ALPACA_PAPER=true
set -- --name research --start 2016-01-04 --end 2017-04-11 --feed sip --adjustment raw --symbols-file symbols.txt --membership-snapshot-date 2017-04-11 --corporate-actions-file actions.jsonl --dataset-root "$DATASETS"
stock-prices dataset-plan "$@"
stock-prices dataset-ingest "$@"
stock-prices dataset-verify "$DATASET_ID" --dataset-root "$DATASETS"
```

Use actual snapshot date or replace snapshot option with --membership-file for dated history. Record digest, coverage, quarantine and every bias label. Compare independently fetched rows before claiming parity. No holdouts, training or promotion.

## Offline release drill

Run `python -m unittest discover -s tests -p test_research_deploy.py -v` from the checkout (temporary roots only). Tests 600 symbols × 200 synthetic sessions, retry, correction, replica rollback and corrupt destination refusal. For separate hosts use an independently authenticated pin and a private incoming root containing only the transferred digest directory; substitute that root for `$DAILY` in `replicate`. Roots must not overlap. Replicate activates immediately after verification. Verify the intended coverage and session before invoking it. Never use the archive root as a daily destination.
