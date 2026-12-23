# Stock_DB_Updater — Kobo migration

This project stores Nigerian Exchange daily closing prices and volumes in the existing PostgreSQL
stock_prices table. TradingView Screener 3.0.0 became unavailable on December 2, 2026; the
workflow now uses Kobo Terminal's documented authenticated API instead. This change does not
require a database schema migration.

## Setup and deployment

Before enabling production, confirm that your use and retention of Kobo/NGX data are permitted
by the applicable API plan and data rights. A Free key is for personal/prototype use; API access
does not grant commercial redistribution rights. See https://koboterminal.com/terms and
https://koboterminal.com/docs. No purchase or subscription is made by this code.

Add your Kobo key to **Settings → Secrets and variables → Actions → New repository secret**
as **KOBO_API_KEY**. Never put the key in a command, repository file, issue, or pull request.
Keep the existing DATABASE_URL, TELEGRAM_API_KEY and TELEGRAM_CHAT_ID secrets. The workflow
only ingests on main (not a feature branch or PR). It runs weekdays at 17:00 WAT.
Production execution needs an authorized key, database credentials, and the right to
use and store the data.

For local execution create a private ignored .env file, set those environment variables,
and install:

    python -m pip install psycopg2-binary python-dotenv
    python -m unittest discover -s tests -v
    python daily_stock_ingest.py --dry-run

Dry-run makes authorized API reads, but no file/database writes or Telegram calls. A historical
dry-run additionally reads existing database dates to plan exact gaps. The tests use no
external service, no database, and no credentials. Pull-request validation runs these tests
with read-only repository permissions, never the ingestion job.

## Date safety and backfill

- The target date is explicit WAT, recorded before GitHub Actions setup. A delayed run or a
  stale/mixed-date snapshot is rejected, not relabeled. Weekend/holiday is a no-op.
- Latest equity snapshots are only considered after the documented final close refresh (after
  16:00 WAT), with closed-market status and matching provider session dates. Index timestamps
  must match the target session and be at or after market close. Prices must be finite and
  positive, volumes valid (null is allowed when unavailable). No forward-filling. An erroneous
  or incomplete overall snapshot is not a basis for lifecycle changes.
- Historical processing takes actual dated ASI observations as the market calendar. Compare
  these with PostgreSQL rows for stable instrument names, group gaps by effective ticker, fetch
  each symbol once using exact from/to bounds and verify response identity and dates. Reject
  duplicate, malformed or out-of-window bars, including the provider silently returning its
  latest session. Only insert known missing exact-date rows. History uses ON CONFLICT DO
  NOTHING, never overriding an existing row. A missing or denied result remains unfilled and
  is reported by symbol and date. No session is manufactured for a holiday or suspended stock.
- History needs an entitled plan. Free supports the latest session only; the code never tries
  to use latest values for older dates or evade plan limits. Kobo documentation:
  https://koboterminal.com/docs/api/prices and https://koboterminal.com/docs/api/index-history.
  Hobby allows a limited historical window; Starter and above include an ISIN reference feed.
  Confirm current access/rights before using either. On Free the daily job reports that
  historical verification is unavailable. An explicit historical run exits nonzero when
  denied. No claim is made about the number of missing database rows until the database and
  a dated historical calendar have been checked.
- Scheduled runs perform daily ingestion only; historical backfill is opt-in and is not
  automatically requested. Historical windows are bounded to 367 days and
  not before the existing identity baseline (November 18, 2026). Older data requires
  verified historical identities. A separate manual history-only run:

      python daily_stock_ingest.py --dry-run --backfill-only --backfill-from 2026-12-02 --backfill-to 2026-12-22

  Then (only after inspecting the report and authorizing production write) omit --dry-run.
  GitHub Actions manual dispatch accepts the historical dates as inputs and also runs the
  current-day ingestion. Backfill excludes today even when requested explicitly.
- The per-run default is 25 HTTP attempts (including retries), 15 historical symbol groups,
  and at least 6.5 seconds between requests. Live quota info reserves five requests below
  the daily limit; stricter advertised minute limits are respected. On 429 stop immediately.
  Remaining work is reported and revisited (rotating groups avoids repeatedly selecting
  only the same alphabetic subset). Increase limits deliberately, not beyond the plan.
  These bounds do not coordinate other programs sharing the same key.

## Self-maintaining universe, with identity safeguards

stock_mapping.json and stock_identities.json preserve the original stable PostgreSQL names,
symbols and stored ISINs. universe_events.json records official listing/suspension/resumption/
delisting/rename evidence and reviewed provider name aliases with source links. It includes
DANGREF (Dangote Petroleum Refinery & Petrochemicals FZE, listed Dec 1, 2026, ISIN
NGDANGREF000) and WAPIC (Coronation Insurance, suspended Nov 27, 2026). WAPIC history is
never deleted. The initial map is dated November 18, 2026.

Each complete daily equity snapshot automatically discovers unmapped symbols. It maintains
universe_state.json with pending candidates, first observations, and consecutive missing
sessions. A transient omission is not a delisting, even after three observations (it becomes
a review candidate). No unseen candidate is added or removed from pricing on a guessed name.
Add verified lifecycle evidence to universe_events.json in a reviewed commit; the effective
date controls when the automation adds, disables, resumes or renames an instrument. A rename
must preserve the same ISIN and DB name; no historical price rows are deleted or renamed.
An authorized separate listing/status source or reviewed official NGX notices is needed for
future lifecycle evidence; polling Kobo alone cannot verify suspensions or new stock ISINs.

Free and Hobby equity snapshots contain symbol and name, but no ISIN. They use the reviewed,
exact ticker + normalized name/explicit name aliases only, not automatic fuzzy identity
repair. Starter or higher additionally checks live security-master ISINs and rejects
mismatches. Even paid identity data cannot verify unknown historical ticker reuse without
effective dates/evidence. The seven existing index codes are retained, with null volume.
Extra ETFs can be added only with verified identity and compatible dated pricing; they are
not automatically imported by this equity-universe policy.

## Visibility and failure handling

Valid daily/historical rows can be written while other gaps remain unresolved; the job exits
nonzero for requested incomplete data or errors. The report includes exact missing dates and
candidate symbols, and Telegram includes the target/window and Actions run URL. If startup,
tests or dependencies fail before the script can notify, the final workflow step sends a
failure alert. GitHub Actions retains the report artifact for 30 days and saves only universe
observation state on main, never quote values or credentials. No force-push is used.

Existing database data, historic source files, Telegram setup and seven index names are
preserved. The prior TradingView dependency and redirect lookups are gone. The live free key
was verified against Kobo during market hours; no production DB, paid history, final-close
run or credentials-in-GitHub test was performed while preparing this migration.
