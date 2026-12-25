# CLI Restructure

## Status
<!-- draft | ready | in-progress | implemented -->
in-progress

> **v2 revision (2026-05-02, in-progress):** v1 of this spec is implemented. v2 supersedes the taxonomy decisions (dissolves the `track` group, introduces entity groups `accounts` and `transactions`, adds top-level `categories`, `merchants`, `assets`, `reports`, `system`, unifies the rule across CLI / MCP / future HTTP). Profile system, pipeline orchestration, and infrastructure command groups are unchanged. Implementation pass moves status `ready` → `in-progress`. See [Revision History](#revision-history) and [Migration v1 → v2](#migration-v1--v2).

## Goal

Define a single command taxonomy that holds across MoneyBin's three primary interfaces (CLI, MCP, future HTTP). Specifically: profiles as first-class entities, `import` as the magical golden path, **entity groups** (`accounts`, `transactions`) that own their per-instance workflows and aggregations, a **reports** group for cross-cutting analytical views, and infrastructure commands as top-level peers. Every future spec references this document for "where does my surface go?" — and the answer is the same shape regardless of which interface is being designed.

## Background

The current CLI grew organically during early development. Several pain points:

- **`config` is a grab bag.** Profile management, credential validation, and config display are conflated. There's no way to list profiles or manage their lifecycle.
- **`data` subgroup is incoherent.** It houses extractors (being superseded by smart import), SQLMesh transforms, and categorization — three unrelated concerns.
- **`data extract *` causes confusion.** Users see both `import file` and `data extract ofx/csv`. The old extractors should not compete with the smart importer.
- **Profiles are implicit.** Created as a side effect of `db init`, with no way to enumerate, create, or delete them intentionally.
- **`get_base_dir()` defaults to `cwd`.** This breaks for `pip install` users who have no repo checkout.
- **MCP lock management lives under `mcp`.** `mcp show`/`mcp kill` are about database connections, not MCP.

This spec establishes the target CLI surface that all other specs reference for command placement.

Related specs and docs:
- [`privacy-data-protection.md`](privacy-data-protection.md) — `db lock/unlock/rotate-key` commands
- [`smart-import-tabular.md`](smart-import-tabular.md) — `import file` flags and detection engine
- [`sync-overview.md`](sync-overview.md) — `sync` subcommands
- [`matching-same-record-dedup.md`](matching-same-record-dedup.md) / [`matching-transfer-detection.md`](matching-transfer-detection.md) — `matches` commands
- [`categorization-auto-rules.md`](categorization-auto-rules.md) — `categorize auto-*` commands
- [`reports-net-worth.md`](reports-net-worth.md) — `accounts balance` / `accounts networth` commands (v2)
- [`observability.md`](observability.md) — `logs` and `stats` commands
- [`database-migration.md`](database-migration.md) — `db migrate` commands
- [`mcp-architecture.md`](mcp-architecture.md) / [`moneybin-mcp.md`](moneybin-mcp.md) — MCP tool/prompt enumeration
- [`extension-contracts.md`](extension-contracts.md) — `extension validate`, `packages` subgroup, and package-contributed CLI subgroups (entry-points discovery)

## Design Principles

### One profile per session

A profile is an isolation boundary. Every CLI invocation and every MCP server instance is explicitly scoped to exactly one profile. There is no runtime profile switching — this is a security property, not a limitation. It prevents data leakage between profiles and simplifies the mental model: "everything I see belongs to this profile."

The global `--profile` flag provides ephemeral override without changing the default. MCP servers receive `--profile` via client config, baked in at setup time.

### Import is the golden path

`moneybin import files` and `moneybin sync pull` are the two ways data enters the system. Both automatically execute the full pipeline: load to raw, transform (SQLMesh), match (dedup + transfers), categorize. Users should never need to manually run pipeline stages in sequence.

Individual commands (`transactions matches run`, `transactions categorize rules apply`, `transform apply`) exist for configuration, troubleshooting, and power-user control — not as steps in a manual pipeline. The user-intent umbrella is `moneybin refresh` (CLI peer of MCP `refresh_run`, per PR #173); `refresh --step transform` maps to `refresh_run(steps=["transform"])`.

M1J.7 delivery slice 2 keeps that umbrella: it adds the selectable
`investment_match` refresh step, and `investments matches run` maps to the same
proposal-only operation as MCP `refresh_run` with `steps` set to
`investment_match`. Selecting `transform` runs that planner and then the
non-selectable membership-reconciliation prerequisite before rebuilding the
Golden ledger and its dependents.

### Entity groups own their workflows and aggregations

Top-level groups represent **entities** (`accounts`, `transactions`) or **cross-cutting concerns** (`reports`, `import`, `sync`, `export`, infrastructure). Per-instance workflows and aggregations live *under* their entity, not as siblings. This applies uniformly across CLI, MCP, and HTTP.

Concretely:

- `accounts` owns its per-account workflows (`balance`); the cross-account rollup is a report, so `net-worth` lives under `reports`
- `transactions` owns its per-transaction workflows (`matches`, `categorize`) and entity ops (`list`, `show`, `search`)
- `reports` holds analytical lenses on transaction-level data (spending, cashflow, budget vs actual) — cross-cutting, read-only

The rule replaces v1's "domain commands are top-level" principle, which produced a flat surface (`matches`, `categorize`, `track`) that hid the entity hierarchy and forced unrelated things (balance, budget, recurring) into one bucket.

### Sub-group naming

Sub-group names are the natural English name for the workflow or concept. Usually a noun (`balance`, `net-worth`, `matches`); a verb-form is fine when it names the workflow more clearly than the equivalent noun (`categorize` rather than `categorization`). Action verbs at the leaf are always imperative single-word: `list`, `show`, `assert`, `accept`, `reject`, `apply`, `delete`.

### Universal flags

All commands support these flags (per `mcp-architecture.md` CLI symmetry). `--profile` and `--verbose` attach to the root callback in `src/moneybin/cli/main.py`; the remaining flags attach per-subcommand. Pass them in that position: `moneybin --profile NAME --verbose <command> --output json --quiet --yes ARGS...`.

| Flag | Attaches to | Purpose |
|---|---|---|
| `--profile NAME` / `-p` | root | Specify active profile (ephemeral, does not change default) |
| `--verbose` / `-v` | root | Enable debug logging |
| `--output text\|json` (`-o`) | subcommand | Output format (default: `text` for humans, `json` for AI/script consumers). `db query` extends this to `text\|json\|csv\|markdown\|box`. |
| `--quiet` / `-q` | subcommand | Suppress informational chatter on read-only commands (result data is never suppressed) |
| `--json-fields FIELDS` | subcommand | Comma-separated field projection for `--output json` (read-only commands only). Available fields documented per-command in `--help`. |
| `--yes` / `-y` | subcommand | Non-interactive mode — auto-accept confirmations. `import files` is the exception: there it only stops questions (see below) |

### `--validate` not `--dry-run`

Import validation (`--validate`) parses the file, detects format, and reports what it found — without writing to the database. It cannot preview downstream effects (matching, categorization) because those require the data to exist in DuckDB. The name `--validate` sets honest expectations; `--dry-run` implies a full preview that isn't feasible.

## Command Tree

### Complete target surface

```
moneybin [--profile NAME] [--verbose] <command> [--output text|json] [--quiet] [--yes] ...
  # Note: --profile / --verbose attach to the root callback;
  # --output / --quiet / --yes / --json-fields attach per-subcommand.
|
+-- profile
|   +-- create <name>              -- Create profile + directory + DB + keychain
|   +-- list                       -- All profiles, active marked, status
|   +-- switch <name>              -- Set active profile
|   +-- delete <name>              -- Remove profile + data (confirm)
|   +-- show [name]                -- Resolved settings (defaults to active)
|   +-- set <key> <value>          -- Set config value
|
+-- demo                           -- Set up the demo profile with synthetic data + a first answer (leaf)
|     [--persona basic|family|freelancer|international]  Data shape (default: basic)
|     [--seed N] [--years N]
|     [--yes]                      Auto-accept the rebuild if the demo profile exists
|     [--output json] [--quiet]
|                                  Always targets the dedicated `demo` profile — no
|                                  --profile target, so it can never be pointed at a
|                                  real profile. Re-running rebuilds its database.
|
+-- import
|   +-- files <paths...>           -- Smart import with full pipeline (accepts one or more paths)
|   |     [--validate]               Parse and validate only
|   |     [--account ACCOUNT]        Existing account the file belongs to: name, handle or id
|   |     [--new-account NAME]       Name for a new account the file belongs to
|   |     [--format NAME]            Use saved tabular format
|   |     [--save-format NAME]       Save detection as reusable format
|   |     [--override MAPPING]       Override detected column mapping
|   |     [--mapping field=column]   Partial-merge override (alias of --override; repeatable)
|   |     [--confirm/--no-confirm] [--confirm-sign]   Accept a mapping and separately approve an inferred tabular sign inversion
|   |     [--sheet NAME]             Excel sheet selection
|   |     [--refresh/--no-refresh]   Run post-load pipeline (default on)
|   |     [--yes]                    Do not ask; accepts no mapping or account match
|   |     [--output text|json]       JSON emits the full ResponseEnvelope (incl. confirmation_required)
|   |   On TTY with an unknown layout: interactive confirmation prompt.
|   |   Non-TTY / --yes / --output json: returns confirmation_required envelope + exit 1.
|   +-- confirm <file>             -- Terminal step of the propose→review→confirm workflow
|   |     --accept                   Accept the detected mapping as-is
|   |     [--mapping field=column]   Partial-merge override (repeatable)
|   |     [--confirm-sign | --sign negative_is_expense|negative_is_income|split_debit_credit]
|   |                                  Approve an inferred tabular inversion, or explicitly override its convention
|   |     [--bridge-response FILE --confirm]  Apply an agent PDF recipe after human confirmation
|   |     [--save-format/--no-save-format]  Pin merged mapping for silent reuse (default on)
|   |     [--institution NAME]       Carry over an override the `import files` call needed to reach this gate (refused with --bridge-response)
|   |     [--new-account NAME]       Optional; omitting all account identifiers elicits account_confirmation (resolve via --account-binding/--new-account/--account)
|   |     [--account ACCOUNT]        Existing account: name, handle or id
|   |     [--account-binding REF=ACCOUNT|new]  Ratify an account_confirmation (repeatable); REF is the proposal_ref (@0) or its source_account_key
|   |     [--account-meta K:field=value]  Metadata for a 'new' account (repeatable); account_name settles its name
|   |     [--refresh/--no-refresh]   Run the refresh `import files` runs (default on)
|   |     [--force]                  Import a file the import log already holds
|   |     [--output text|json]       JSON emits the standard ResponseEnvelope
|   +-- history                    -- Show recent import batches
|   +-- preview                    -- Inspect a file without writing: tabular -> format
|   |                                 + column mapping; PDF -> extraction verdict, row
|   |                                 count, and any pending sign confirmation
|   |     [--output text|json]       JSON emits the standard ResponseEnvelope
|   |     [--allow-ai-disclosure ID] PDF only; releases a bridge-eligible PDF's redacted
|   |                                 content after the content-free run issued ID
|   |   Exit 1 when the predicted outcome is needs_help or unsupported, and for
|   |   OFX/QFX/QBO, which have no preview step.
|   +-- revert                     -- Undo a recent import batch by import_id
|   +-- status                     -- End-to-end import health and diagnostics
|   +-- formats                    -- Manage saved import format definitions (tabular + PDF)
|   |   +-- list [--type tabular|pdf|all]   PDF formats listed under separate section
|   |   +-- show <name>             Resolves across tabular and PDF namespaces
|   |   +-- delete <name>           Tabular only (PDF formats are auto-derived)
|   +-- inbox                      -- Drain the watched import inbox
|   +-- labels                     -- Manage labels on imports
|
+-- sync
|   +-- login                      -- Authenticate with moneybin-sync (device flow)
|   +-- logout                     -- Clear stored JWT from keychain
|   +-- link                       -- Link a bank via mediated provider (Plaid: opens Link UI)
|   +-- link-status                -- Poll the in-flight link session
|   +-- disconnect --institution NAME [--purge] -- Remove an institution; --purge also deletes Plaid local rows
|   +-- pull [--force] [--institution NAME] -- Pull data + full pipeline
|   +-- status                     -- Connected institutions, health, errors
|   +-- schedule
|   |   +-- set --time HH:MM      -- Install daily sync (launchd/systemd)
|   |   +-- show                   -- Current schedule details
|   |   +-- remove                 -- Uninstall scheduled job
|   +-- key
|       +-- rotate                 -- Rotate E2E encryption key pair
|
+-- gsheet                         -- Google Sheets live sync (user-controlled storage)
|   +-- auth [--force]             -- Run OAuth installed-app + PKCE; persist tokens to keychain.
|   |                                 Short-circuits when already authorized unless --force.
|   +-- connect <url>              -- Bind a Google Sheet for live sync. Detects column mapping,
|   |     [--adapter transactions|seed]   persists app.gsheet_connections, runs initial pull.
|   |     [--alias SLUG]                  Seed adapter requires --alias for the typed view.
|   |     [--account ACCOUNT]              Existing account every row belongs to: name, handle or id.
|   |     [--new-account NAME]             Name for a new account every row belongs to.
|   |     [--column-mapping JSON|KV...]   Override the inferred header→field mapping.
|   |     [--yes]                          Accept medium-confidence detection.
|   |     [--accept-seed-fallback]         Fall through to seed adapter on low-confidence.
|   |     [--no-initial-pull]              Skip the post-connect pull.
|   +-- pull                       -- Pull one connection (or all healthy ones if omitted).
|   |     [--connection-id ID]            Without it: per-connection iteration with isolation.
|   |     [--refresh / --no-refresh]      End-of-pull refresh pipeline. Default: --refresh.
|   +-- list                       -- List every connection with status + pull metadata.
|   +-- status [--connection-id ID]-- Status snapshot for one or all connections.
|   +-- reconnect <connection_id>  -- Re-detect sheet structure, re-pin mapping, run a pull.
|   |     [--yes]                          Accept medium-confidence remap.
|   +-- disconnect <connection_id> -- Soft-disconnect (default) or hard delete with --purge.
|         [--purge]                        Drops the seed view + deletes raw rows.
|         [--yes / -y]                     Required for --purge in non-TTY contexts.
|
+-- refresh                        -- Run gsheet -> match -> investment_match -> transform -> categorize -> identity -> rates (M1J.7)
|         [--step STEP]              Subset of canonical steps; repeatable.
|                                    Current choices: match, transform, categorize, identity, rates.
|                                    M1J.7 slice 2 adds: investment_match.
|                                    Default: full cascade. Steps execute in canonical
|                                    order regardless of flag order. `--step transform`
|                                    is the granular form formerly exposed as the
|                                    `refresh_run(steps=["transform"])` MCP path.
|                                    `rates` caches the exchange rates this profile's
|                                    transactions, balances and holdings imply, so a
|                                    later report converts without reaching the network.
|         [--output json] [-q]
|
+-- review                         -- What needs my attention? Pending counts across all review queues.
|     [--type all|matches|investment-matches|categorize|account-links|merchant-links|security-links|account-names|auto-rules|rule-conflicts|source-categories]   Default all
|     [--status]                        Counts — the default; the flag states it explicitly
|     [--interactive]                   Review pending items with explicit decisions, skip, or quit
|     [--confirm <id>]                  Non-interactive: confirm one review item by ID
|     [--reject <id>]                   Non-interactive: reject one review item by ID
|     [--field-choice <conflict-id>=<choice-id>]  Repeatable; investment-matches confirm only
|     [--confirm-all]                   Non-interactive: confirm all items in an eligible --type scope
|     [--limit N]                       Cap items per session (applies to --interactive)
|     [--output text|json] [-q]
|   One count per queue declared in `services/review_queues.py`, the single definition
|   `system_status` and MCP `reviews` also read. `total` sums the queues that need the
|   person; `suggestions` counts optional ones (`auto_rules_pending`) and is never part
|   of `total`.
|   The interactive loop decides every queue. A suggested rule the broad or
|   short-pattern guard refuses asks a second question before it is created, and an
|   investment match asks for each field its sources disagree on.
|   Shipped noninteractive review accepts --reject for matches or categorize;
|   categorization assignments use transactions categorize commit. Pending
|   categorization output includes nullable versioned decision_id for rejection.
|   Review counts include current pending attempts, excluding closed rejections.
|   categorize pending retains uncategorized inventory by default; --pending-only
|   filters canonical attempt eligibility before ordering and limiting.
|   Counts are what a bare invocation prints; drill into
|   `accounts links pending`, `merchants links pending`, `investments securities links pending`,
|   `investments matches pending`, `transactions matches pending`, or
|   `transactions categorize pending` for queue contents.
|   `--type account-names` lists the accounts to name; `accounts set <account>
|   --account-name <name>` settles one without a prompt (the current name keeps it).
|   At most one explicit primary action among `--status`, `--interactive`, `--confirm`,
|   `--reject`, and `--confirm-all` may be supplied; passing two is a usage error (exit 2),
|   while omitting all of them selects the default status/counts read. `--field-choice` is a
|   modifier, not a primary action: it requires `--type investment-matches` and exactly one
|   `--confirm`. Any other use, including with `--reject` or a non-investment type, is a usage
|   error (exit 2). `--confirm-all` with `--type investment-matches` or `--type all` is also a
|   usage error (exit 2), because silently skipping the mandatory-review queue would make a
|   partial batch look complete.
|   Investment rejection is available with audited undo. Investment confirmation requires
|   the complete observed field-choice set.
|
+-- accounts                       -- <account> is a name, handle or account_id everywhere
|   +-- list                       -- List accounts [--include-archived] [--type TYPE] [--wide]
|   +-- get <account>              -- Show one account's full settings + dim record
|   +-- set <account>              -- Partial update (structural + behavioral fields)
|   |   [--official-name NAME] [--last-four XXXX] [--subtype TYPE]
|   |   [--holder-category CAT] [--currency CODE] [--credit-limit AMT]
|   |   [--account-name NAME] [--include/--exclude] [--archive/--unarchive]
|   |   [--clear-official-name] [--clear-last-four] [--clear-subtype]
|   |   [--clear-holder-category] [--clear-currency] [--clear-credit-limit]
|   |   [--yes]
|   +-- resolve <query> [--limit N] -- Fuzzy resolve free-text reference to ranked candidates
|   +-- balance                    -- Per-account balance workflow (reports-net-worth.md)
|   |   +-- show [--account ACCOUNT] [--as-of DATE]
|   |   +-- assert <account> <date> <amount> [--notes] [--yes]
|   |   +-- list [--account ACCOUNT]
|   |   +-- assertion-delete <account> <date> [--yes]
|   |   +-- reconcile [--account ACCOUNT] [--threshold AMOUNT]
|   |   +-- history --account ACCOUNT [--from DATE] [--to DATE]
|   +-- links                      -- Review and manage account-link binding decisions
|       +-- pending [--output json] [--quiet]
|       |         List provisional accounts + candidate merge proposals; each group states
|       |         how many transactions the merge would move, and each candidate shows
|       |         decision_id, candidate_account_id, display name, ledger overlap, signal.
|       +-- set <decision_id> --into <account> | --standalone
|       |         [--keep-name survivor|absorbed] [--yes]
|       |         Merge the provisional into the candidate (--into) or keep as standalone
|       |         (--standalone). The two flags are mutually exclusive; omitting both exits 2.
|       |         --keep-name picks which account's name stays current (default survivor).
|       |         A merge prints what it moves and asks before committing; --yes answers
|       |         in advance. Standalone is never gated.
|       +-- history [--limit N] [--output json] [--quiet]
|       |         Recent decisions (all statuses), newest first.
|       +-- run [ACCOUNT CANDIDATE_ACCOUNT] [--output json]
|                 With no accounts, backfills pending link proposals for all existing accounts:
|                 finds cross-source twins (shared last four, or fuzzy name match) that have
|                 no pending proposal yet and writes pending decisions.
|                 With two accounts, proposes exactly that pair under signal `manual` — the escape
|                 hatch for a duplicate no signal reaches. One id alone exits 2.
|                 Prints count of new proposals written; hints user toward `accounts links pending`.
|   Note: `accounts links undo` is deliberately NOT YET registered (deferred to M1L audit-undo consumer).
|
+-- assets                         -- (future spec) Physical assets (real estate, vehicles, valuables)
|                                     Workflows defined in asset-tracking.md.
|                                     Contributes to reports net-worth alongside accounts.
|
+-- investments                    -- Investment ledger, positions, tax lots, realized gains, and
|                                     the manually-maintained securities catalog. Defined in
|                                     investments-data-model.md (Pillars A+B, implemented).
|                                     Positions carry market value from the broker-supplied close
|                                     (Pillar C.1) plus external feeds and user marks (C.2);
|                                     net-worth integration awaits Pillar D.
|   +-- add                        -- Record an investment event (buy/sell/dividend/transfer/...)
|   +-- list                       -- List ledger events
|   +-- holdings                   -- Current positions (cost basis + market value, unrealized gain, price age)
|   +-- lots [--open|--all]        -- Tax lots with remaining quantity + basis
|   |   +-- select <disposal_id> --lot <lot_id>:<qty> [--lot ...]  -- Replace lot selection (declarative set; multi-lot)
|   +-- gains                      -- Realized gain/loss (the 1099-B surface)
|   +-- matches                    -- Review-first cross-source investment-event matching (M1J.7)
|   |   +-- run                    -- Plan current whole-event candidates; never accepts automatically
|   |   +-- pending                -- Show pending Proposals, choices, alternatives, and expected effects
|   |   +-- history                -- Show accepted, rejected, stale, and reversed decisions
|   +-- prices                     -- Market prices for held securities (Pillar C.2)
|   |   +-- pull [--security REF]... [--since DATE] [--refresh]
|   |   |         Refresh stored closes for held positions from the configured feeds.
|   |   |         Fetch scope comes from open positions, not the whole catalog. A feed
|   |   |         key that cannot be derived with confidence is queued for review
|   |   |         rather than bound to a guess -- a ticker is not an identifier.
|   |   |         Closes land in raw.security_prices and holdings value from core, so
|   |   |         a pull alone changes no reported value. --refresh rebuilds the
|   |   |         transform step in the same command; without it the success line
|   |   |         names `refresh`. A failed apply exits 1 in both output modes --
|   |   |         the rows are already committed, so the retry is a bare `refresh`,
|   |   |         never a re-pull against the provider's rate limit.
|   |   |         --since further back than 365 days is refused for crypto, naming the
|   |   |         earliest date CoinGecko's keyless tier serves: narrowing the window
|   |   |         silently returned one year and reported a full backfill. The refusal
|   |   |         is per source, so equities still pull over the window you asked for.
|   |   |         --since after the last complete day is refused before any request:
|   |   |         a pull never asks for today's in-progress close, so `start > end`
|   |   |         reached Tiingo as an inverted range and CoinGecko as an empty
|   |   |         match, and every held security came back as a feed failure.
|   |   +-- set <security> <date> <price> [--currency CUR] [--note TEXT] [--refresh]
|   |   |         Record your own price. Outranks every provider close for that date
|   |   |         and leaves other dates untouched. A non-positive price is refused:
|   |   |         a worthless position is a ledger event, not a zero price.
|   |   |         Crosses the same app/core boundary `pull` does -- the mark lands in
|   |   |         app.security_price_overrides while holdings value from core -- so it
|   |   |         carries the same --refresh flag, the same `refresh` hint, and the
|   |   |         same non-zero exit on a failed apply.
|   |   |         --currency defaults to the currency the position is held in, not a
|   |   |         fixed USD: core.dim_holdings values a position only where the price's
|   |   |         quote_currency matches the position's currency_code, so a fixed
|   |   |         default wrote a mark, reported success, and valued nothing for every
|   |   |         non-USD holding. Refused when nothing is held or two denominations
|   |   |         are in use -- ambiguity asks rather than guesses. An explicit
|   |   |         --currency must be an ISO-4217 code: `USDX` would store and match
|   |   |         no position, so it exits 1 rather than reporting a mark that
|   |   |         values nothing. A non-finite PRICE (`NaN`, `Infinity`) exits 2.
|   |   |         --note is bounded at NOTE_MAX_LEN (2,000) characters and may not be
|   |   |         blank: DuckDB VARCHAR is unbounded, and every later correction copies
|   |   |         the note into its audit before/after image, so one oversized string
|   |   |         is stored repeatedly rather than once. Omit the flag for no note.
|   |   |         PRICE must fit DECIMAL(28,10) -- at most 18 digits before the point
|   |   |         and 10 after. Finer precision rounds on the way in, so the number
|   |   |         stored would differ from the one echoed back; below 1e-10 it rounds
|   |   |         to zero and trips the table's CHECK (close > 0) as an untyped DuckDB
|   |   |         error. Both are refused here as usage errors instead.
|   |   +-- delete <security> <date> [--currency CUR] [--refresh]
|   |   |         Remove a mark, returning that date to provider-derived valuation.
|   |   |         Load-bearing, not CRUD symmetry -- `set` can only change the number,
|   |   |         so without this a mark is unreachable once written. --refresh behaves
|   |   |         as on `set`, but is skipped when no mark existed to remove: nothing
|   |   |         changed, so there is nothing to propagate. --currency derives
|   |   |         identically to `set` -- a delete defaulting to USD could not reach a
|   |   |         mark `set` was right to write in EUR.
|   |   +-- list <security> [--since DATE] [--source SRC] [--output json] [--quiet]
|   |   |         The resolved series, newest first: the winning close and its source
|   |   |         per date, not every observation that competed for it.
|   |   +-- token [--token VALUE]
|   |             Store the Tiingo API token in the OS keychain. CLI-only under the
|   |             secret-material exemption; prompts without echo when --token is omitted.
|   +-- securities                 -- Security catalog
|       +-- list / add / set       -- Manage catalog (set carries --method per-security override)
|       +-- links                  -- Review security identity merge proposals (M1G.4 Task 12)
|           +-- pending [--output json] [--quiet]
|           |         List provider refs + candidate merge-survivor proposals; each candidate
|           |         shows decision_id, candidate_security_id, ticker, and name.
|           +-- set <decision_id> --accept | --reject
|           |         Merge the provisional security into the decision's candidate (--accept) or
|           |         keep it distinct (--reject). Mutually exclusive; omitting both exits 2.
|           +-- history [--limit N] [--output json] [--quiet]
|                     Recent decisions (all statuses), newest first.
|       Note: no `run` subcommand — proposals come from SecurityResolver during `sync pull`,
|             not a CLI-invoked harvest. `links undo` deferred to M1L (same as merchants links).
|
+-- transactions
|   +-- list                       -- List transactions [--account ACCOUNT] [--from] [--to]
|   +-- create                     -- Create a manual transaction
|   +-- audit                      -- Audit one transaction's curation history (notes, tags, splits)
|   +-- review                     -- DEPRECATED: use `moneybin review` (removed after one minor release)
|   |                                  Unified review queue (matches + investment-matches + categorize + account-links + merchant-links + security-links + account-names + auto-rules + rule-conflicts + source-categories)
|   |     [--type all|matches|investment-matches|categorize|account-links|merchant-links|security-links|account-names|auto-rules|rule-conflicts|source-categories]   Default all
|   |     [--status]                        Counts — the default; the flag states it explicitly
|   |     [--interactive]                   Review pending items with explicit decisions, skip, or quit
|   |     [--confirm <id>]                  Non-interactive: confirm one review item by ID
|   |     [--reject <id>]                   Non-interactive: reject one review item by ID
|   |     [--field-choice <conflict-id>=<choice-id>]  Repeatable; investment-matches confirm only
|   |     [--confirm-all]                   Non-interactive: confirm all items in an eligible --type scope
|   |     [--limit N]                       Cap items per session
|   |   Shipped --confirm/--confirm-all require --type matches; --reject supports
|   |   matches or categorize. Categorization assignments also use transactions
|   |   categorize commit. Investment-match decisions and --field-choice above
|   |   remain target-state plans.
|   +-- matches                    -- Transfer detection + dedup workflow (no review — see the top-level `review`)
|   |   +-- list [--type dedup|transfer] [--limit N] [-o json|text]
|   |   |         Pending proposals grouped by component_key (N-way dedup clusters appear
|   |   |         as one block each). --output json returns rows incl. component_key.
|   |   +-- run [--skip-transform] [--auto-accept-transfers]
|   |   +-- set <match_id> --status accepted|rejected  -- Accept or reject one pending match
|   |   +-- history [--type dedup|transfer] [--limit N]
|   |   +-- undo <match_id> [--yes]
|   |   +-- backfill [--skip-transform] [--auto-accept-transfers]
|   +-- categorize                 -- Categorization workflow + rules (taxonomy/merchants live in top-level groups; review lives at the top-level `review`)
|   |   +-- pending [--pending-only] [--limit N] [--sort date|impact]
|   |   |                           -- Inventory by default; pending-only filters before the limit
|   |   +-- commit                  -- Commit externally-decided categorizations (--input <path> or stdin '-')
|   |   +-- commit-from-file <path> -- Commit from a JSON file (convenience wrapper)
|   |   +-- run                     -- Run engine cascade (--methods rules,merchants)
|   |   +-- improve-ai              -- Upgrade AI-guessed rows to confident Plaid provider_native
|   |   +-- assist                  -- Emit redacted uncategorized rows for LLM workflows
|   |   +-- export-uncategorized    -- Export uncategorized rows to JSON for offline review
|   |   +-- stats                   -- Coverage metrics
|   |   +-- rules                   -- Rule management (list, create, apply, delete)
|   |   |   +-- list
|   |   |   +-- create <name> [--pattern --category --subcategory --match-type
|   |   |   |                  --priority --min-amount --max-amount --account
|   |   |   |                  --from-file --reapply --allow-broad]
|   |   |   +-- apply               -- Run rules against uncategorized
|   |   |   +-- delete <rule_id> [--reapply]
|   |   |   +-- list-conflicts      -- Rules refused because another rule owns the matcher
|   |   |   +-- resolve [<conflict_id>] [--replace | --reprioritize N | --cancel]
|   |   |   |           [--from-file] [--yes]
|   |   +-- auto                    -- Auto-rule proposals workflow
|   |   |   +-- review [--limit N]
|   |   |   +-- accept [--accept ID ...] [--reject ID ...] [--accept-all] [--reject-all]
|   |   |   |          [--allow-broad]
|   |   |   +-- rules [--limit N]
|   |   |   +-- stats
|   |   +-- ml                      -- ML-assisted categorization (stub)
|   |       +-- status
|   |       +-- train
|   |       +-- apply
|   +-- notes                      -- Notes on a transaction (add, list, edit, delete)
|   +-- tags                       -- Tags on a transaction (add, remove, list, rename)
|   +-- splits                     -- Splits on a transaction (add, list, remove, clear)
|
+-- categories                     -- Category taxonomy (reference data)
|   +-- list
|   +-- create <name> [--parent] [--icon] [--output text|json]
|   +-- set <category_id> --active/--inactive [--output text|json]
|   +-- delete <category_id> [--force]
|   +-- mappings                   -- Map a source's own category text to a MoneyBin category
|       +-- pending [--namespace <source_origin>] [--output json] [--quiet]
|       |         Distinct unmapped (source_origin, category, subcategory) terms, one row per
|       |         term with the count of uncategorized transactions mapping it would
|       |         categorize and up to 3 suggestions drawn from active categories;
|       |         largest count first. A term with nothing left to categorize is omitted.
|       +-- remove --namespace <source_origin> --category <text> [--subcategory <text>]
|       |         [--source-type <type>] [--output json]
|       |         Delete the term's mapping or ignore; withdraws what it categorized
|       |         and returns the term to pending. A term with no mapping is refused.
|       +-- set --namespace <source_origin> --category <text> [--subcategory <text>]
|                 --into <category_id> | --new <name> | --ignore
|                 Map one term to an existing category (--into), create a category and
|                 map the term to it in one transaction (--new), or ignore the term
|                 (--ignore): it leaves the pending list and categorizes nothing. The three
|                 flags are mutually exclusive; passing none or more than one exits 2. The
|                 mapping applies at once, and a changed mapping withdraws and re-evaluates
|                 the categorizations it produced; the receipt reports both counts.
|
+-- merchants                      -- Merchant mappings (reference data) and link-review
|   +-- list
|   +-- create <pattern> <canonical_name> [--default-category] [--output text|json]
|   +-- links                      -- Review and manage merchant-link binding decisions
|       +-- pending [--output json] [--quiet]
|       |         List provider entity ids + candidate merchant proposals; each candidate
|       |         shows decision_id, merchant_id, canonical name, and confidence.
|       +-- set <decision_id> --into <merchant_id> | --new
|       |         Bind the provider entity id to the given merchant (--into) or reject all
|       |         candidates so the resolver mints a new merchant on next run (--new).
|       |         The two flags are mutually exclusive; omitting both exits 2.
|       +-- history [--limit N] [--output json] [--quiet]
|       |         Recent decisions (all statuses), newest first.
|       +-- run [--output json]
|                 Harvest existing categorization facts into pending merchant-link proposals.
|                 Binds unambiguous entity id → merchant mappings; routes conflicts to review.
|                 Prints count of new proposals written; hints user toward `merchants links pending`.
|   Note: `merchants links undo` is deliberately NOT registered (deferred to M1L audit-undo
|         consumer; same as `accounts links undo`).
|
|
+-- reports                        -- Cross-domain analytical and aggregation views (read-only)
|   |   # Every report below — net-worth, net-worth-currencies, net-worth-accounts,
|   |   # cash-flow, spending-trend, recurring-subscriptions, merchant-activity,
|   |   # large-transactions, balance-drift, realized-fx — is framework-generated
|   |   # from `@report` runners in src/moneybin/reports/definitions/. Each flag
|   |   # is auto-derived from the runner's parameter name (e.g. `from_month` ->
|   |   # `--from-month`), and every generated command also carries `--output` /
|   |   # `--quiet`.
|   |
|   |   # The seven verbs below span every report tier — built-in, extension, and
|   |   # user-created (reports-dynamic.md). `list` / `run` / `explain` serve all
|   |   # three; `create` / `set` / `delete` / `reclassify` own only the user tier,
|   |   # because a built-in is a file in the repo. All seven are CLI-only: no MCP
|   |   # identity is named for a lifecycle or inspection verb, and the shipped
|   |   # `reports(report_id=..., parameters=...)` tool remains the only MCP
|   |   # identity. HANDLE is a report_id or a name, resolved in that order.
|   +-- list                       -- Every registered report, any tier
|   |     [--include-archived]       Adds archived saved reports, marked archived
|   |     [--tier builtin|extension|user]
|   |     [--output json] [--quiet]
|   +-- run <handle>               -- Run one report by ID or name
|   |     [--param key=value]        Repeatable; coerced to the declared type
|   |     [--limit N]                Default: 1,000,000; text output says when it bites
|   |     [--output json] [--quiet]
|   +-- explain <handle>           -- Query, class map, lineage, freshness, portability
|   |     [--param key=value]        Values render the executed SQL form; runs nothing
|   |     [--output json] [--quiet]
|   |     # Returns both SQL forms (executed / stored template), each output
|   |     # column's class with its provenance, upstream lineage, the drift
|   |     # fingerprint, and graduation eligibility with blockers. A parameter
|   |     # classed above the lowest tier keeps its placeholder in the executed
|   |     # form — rendering is not execution and gets no redaction pass.
|   +-- create <name>              -- Save a query as a durable report (user tier)
|   |     --sql TEXT | --sql-file PATH   Exactly one required
|   |     [--description TEXT]
|   |     [--param name[:type][=default]]  Repeatable; str|int|float|bool|date|decimal
|   |     [--output json]
|   |     # Classification is derived from the SQL and stored; never declared.
|   +-- set <handle>               -- Rename, re-describe, re-query, archive, restore
|   |     [--name TEXT] [--description TEXT]
|   |     [--sql TEXT | --sql-file PATH] [--param ...] [--clear-params]
|   |     [--archive] [--restore]
|   |     [--output json]
|   |     # --clear-params drops every declaration; --param and it are opposites.
|   |     # Changing SQL or parameters re-derives the privacy contract; only new
|   |     # SQL drops an approved downgrade — a re-declared parameter leaves the
|   |     # column and the query an approval covers exactly as approved.
|   +-- delete <handle>            -- Delete one saved report permanently
|   |     [--yes] [--output json]
|   |     # `system audit undo` restores it; `set --archive` hides without deleting.
|   +-- reclassify <handle>        -- Lower one column's masking floor, permanently
|   |     --column TEXT --to CLASS --reason TEXT   All required
|   |     [--yes] [--output json]
|   |     # The only path that durably lowers what is masked. The downgrade must
|   |     # drop the sensitivity tier; a same-tier weakening is refused whatever
|   |     # the reason. `--yes` states a human decision — an assistant driving
|   |     # this command must not supply it unasked. With no prompt available and
|   |     # no `--yes`, the command refuses and records that it could not ask.
|   |     # The audit row's `confirmed_via` names the path that confirmed
|   |     # (`prompt` or `flag`); `actor` is `cli` on both, so nothing else can
|   |     # tell an assistant's `--yes` from a human at the prompt.
|   |     # The prompt names the class derivation produces *now*, not the stored
|   |     # one, and the approval is bound to it: an upstream reclassification
|   |     # writes nothing, so the revision guard alone cannot see it.
|   |     # A blank or whitespace `--reason` is a usage error — it is the only
|   |     # durable record of why the floor was lowered.
|   +-- net-worth                  -- Day-grain, home-currency total [--from-date DATE] [--to-date DATE] [--interval daily|weekly|monthly]
|   +-- net-worth-currencies       -- Day x currency breakdown [--from-date DATE] [--to-date DATE]
|   +-- net-worth-accounts         -- Day x account breakdown [--from-date DATE] [--to-date DATE]
|   +-- cash-flow                  -- Inflow / outflow over a window [--from-month YYYY-MM] [--to-month YYYY-MM] [--by]
|   +-- spending-trend             -- Spending by category [--from-month YYYY-MM] [--to-month YYYY-MM] [--category] [--compare]
|   +-- recurring-subscriptions    -- Recurring transactions [--min-confidence] [--status] [--cadence] via `reports(report_id="core:recurring_subscriptions")`
|   +-- merchant-activity          -- Top merchants by spend [--top] [--sort]
|   +-- uncategorized              -- Uncategorized transactions roll-up
|   +-- large-transactions         -- Outlier amounts [--top] [--anomaly]
|   +-- balance-drift              -- Reconciliation drift across accounts [--account] [--status] [--since]
|   +-- realized-fx                -- Realized FX gain/loss per consumed Currency lot [--from-date] [--to-date] [--currency] [--coverage]
|
+-- system                         -- System / data status meta-view
|   +-- status                     -- What data exists, freshness, pending review queues
|   +-- doctor                     -- Run pipeline integrity checks (--full: whole-table app.* audit-coverage scan)
|   +-- audit                      -- Privacy / access audit utilities
|
+-- privacy                        -- Privacy utilities (consent ledger + redaction testing)
|   +-- redact                     -- Test the project redaction pipeline on a value
|   +-- grant <category>           -- Grant consent for an AI feature category
|   |     [--backend NAME]           Override the configured backend for this grant
|   |     [--recipient HOST]         Grant smart-import-parsing, or mcp-data-sharing over a
|   |                                 network, to an AI host (claude-ai, claude-code,
|   |                                 cursor); exclusive with --backend;
|   |                                 interactive only, refused inside an identified agent shell
|   |     [--mode persistent|one-time]  Consent duration (default: persistent)
|   |     [--output json]
|   |     [--yes]                    Non-interactive mode
|   +-- revoke <category>          -- Revoke a previously granted consent
|   |     [--backend NAME]           Scope revocation to a specific backend
|   |     [--recipient HOST]         Scope revocation to an AI host; exclusive with --backend
|   |     [--output json]
|   |     [--yes]
|   +-- revoke-all                 -- Revoke all active consent grants (nuclear option)
|   |     [--output json]
|   |     [--yes]
|   +-- status                     -- Show active consent grants, configured backend, and consent_policy
|   |     [--output json]
|   +-- log                        -- Query recent privacy-log events (consent grants/revokes + tool calls)
|         [--last N]                 Number of recent events to show (default: 50)
|         [--actor NAME]             Filter to a specific originating command or tool
|         [--output json]
|
+-- synthetic                      -- Generate and manage synthetic financial data for testing
|   +-- generate
|   +-- reset
|
+-- budget                         -- (future spec) Budget target management (mutation)
|   +-- set <category> <amount>
|   +-- delete <category>
|
+-- fx                             -- Exchange rates: inspect cached reference rates and
|                                     record corrections (multi-currency.md, M1K.2). What
|                                     `investments prices` is for securities: a feed supplies
|                                     most values, you correct a few, one precedence rule
|                                     decides which one a date reports. Converts no amounts --
|                                     the display currency that spends these rates lands with
|                                     the reports surface.
|   +-- rate <from> <to> [date]    -- Rate for one pair on one date, and where it came from
|   |     [--output text|json]        Precedence: your own correction, the cached provider
|   |     [--quiet]                   rate, the business day a weekend resolves back to, then
|   |                                 one live fetch cached to raw.exchange_rates. A pair the
|   |                                 provider never prices fails rather than reporting a
|   |                                 nearby one. An answer carried from an earlier day names
|   |                                 that day -- silent carry-forward is the failure this
|   |                                 command exists to prevent.
|   +-- list <from> <to>           -- Stored rate series for one pair, newest first
|   |     [--since DATE]              Reads disk and never fetches, so an empty result means
|   |     [--output text|json]        nothing is cached or corrected for this pair yet. One
|   |                                 row per date: the rate that applied, not every candidate
|   |                                 that competed for it.
|   +-- set <from> <to> <date> <rate>  -- Record your own rate, outranking the provider
|   |     [--note TEXT]               Writes app.exchange_rate_overrides with an audit row and
|   |     [--output text|json]        takes effect immediately -- no --refresh, unlike
|   |                                 `investments prices set`, because CurrencyService reads
|   |                                 the override table directly rather than through a
|   |                                 SQLMesh model. A non-positive rate is refused.
|   +-- delete <from> <to> <date>  -- Remove a correction, returning that date to the provider
|         [--output text|json]        An override outranks every cached provider rate for its
|                                     date and `set` only changes the number, so without this
|                                     a correction is unreachable once written.
|
+-- export                         -- Canonical bundle and registered-report delivery
|   +-- bundle
|   |     [--format csv|parquet|xlsx] [--to local:<name>|sheets:<name>]
|   |     [--compress zip] [--unredacted] [-y|--yes] [--output text|json]
|   +-- report <report-id>
|   |     [--param key=value] [--format csv|parquet|xlsx]
|   |     [--to local:<name>|sheets:<name>] [--compress zip]
|   |     [--unredacted] [-y|--yes] [--output text|json]
|   +-- destination
|       +-- list [--output text|json] [--quiet]
|       +-- add
|       |   +-- local <name> <path>
|       |   +-- sheets <name> <url>
|       +-- remove <name>
|
+-- logs
|   +-- clean --older-than <duration> [--dry-run]
|   +-- path                       -- Print log directory for current profile
|   +-- tail [--stream mcp|sqlmesh] [-f]
|
+-- stats                          -- Lifetime metric aggregates
|       [--since <duration>] [--metric <family>]
|
+-- sql                            -- Privacy-safe ad-hoc SQL (CLI↔MCP parity: sql_query)
|   +-- query <sql>                -- Read-only SQL over core/app/reports/raw/prep;
|         [--output text|json]        account and routing numbers read as stand-ins
|                                     (****5678~a3b54a21); raw/prep declare few columns.
|         [--json-fields a,b]         The privacy-safe counterpart to `db query`.
|
+-- db
|   +-- init [--passphrase]        -- Create encrypted DB (power user)
|   +-- shell                      -- Interactive DuckDB shell (raw; no masking)
|   +-- ui                         -- DuckDB web UI (raw; no masking)
|   +-- query <sql> [--output text|json|csv|markdown|box]  -- Raw direct-DB SQL,
|   |                                 NO masking (operator); use `sql query` for
|   |                                 the privacy-safe path
|   +-- info                       -- Show DB path, size, schema summary
|   +-- backup                     -- Snapshot encrypted database to a backup file
|   +-- restore                    -- Restore encrypted database from a backup file
|   +-- ps                         -- Show processes holding DB open
|   +-- kill                       -- Release DB locks (confirm)
|   +-- lock                       -- Clear cached encryption key
|   +-- unlock                     -- Prompt for passphrase, cache key
|   +-- key                        -- Manage the database encryption key
|   |   +-- show
|   |   +-- rotate                 -- Re-encrypt database with new key
|   |   +-- export
|   |   +-- import
|   |   +-- verify
|   +-- migrate
|       +-- apply [--dry-run]      -- Apply pending migrations
|       +-- status                 -- Show migration state
|
+-- mcp
|   +-- serve [--transport stdio|sse|streamable-http] [--insecure]
|   |     (non-stdio transports are UNAUTHENTICATED; refuse without --insecure)
|   |     (catches DB lock error -> recommends db ps / db kill)
|   +-- list-tools                 -- Show available MCP tools
|   +-- list-prompts               -- Show available MCP prompts
|   +-- config path                -- Print the install-target config path for a client
|   +-- install                    -- Install MoneyBin into a client's MCP config
|         [--client claude-desktop|claude-code|cursor|vscode|windsurf|codex|chatgpt-desktop|gemini-cli]
|         [--profile NAME]           Profile to configure (default: active)
|         [--print]                  Print the snippet instead of writing
|         [--yes]                    Skip the install confirmation prompt
|
+-- transform
|   +-- plan [--apply]             -- Preview pending SQLMesh changes
|   +-- apply                      -- Execute SQLMesh changes (operator-only; user-intent caller is `refresh --step transform`)
|   +-- seed                       -- Re-materialize seed models in isolation
|   +-- status                     -- Show current model state and environment
|   +-- validate                   -- Check model SQL parses and resolves
|   +-- audit --start DATE --end DATE -- Run data quality assertions over a window
|   +-- restate --model NAME --start DATE [--end DATE] -- Force recompute for a date range (confirm)
|
+-- extension                      -- (planned, extension-contracts.md) Extension authoring tools (operator/contributor)
|   +-- validate <path>            -- Run framework validators on an extension directory
|                                     (manifest schema, capability-vs-SQL match, prefix discipline,
|                                     Quality Scale claim, SQL compiles, prefix-collision check,
|                                     extension test suite). This remains a planned CLI authoring command;
|                                     no MCP identity has been admitted for it.
|
+-- packages                       -- (planned, extension-contracts.md) Inspect registered analysis packages (operator)
    +-- info <name>                -- Show manifest, declared capabilities, Quality Scale tier, verification status
    +-- search [--include-unverified] -- List installed packages (verified-only by default)
```

The shipped export leaves are exactly:

```text
moneybin export bundle
moneybin export report <report-id>
moneybin export destination list
moneybin export destination add local <name> <path>
moneybin export destination add sheets <name> <url>
moneybin export destination remove <name>
```

Bundle and report delivery default to redacted CSV at `local:exports`.
`--unredacted` applies to one run only. Sheets destinations use their native
format and reject `--format` and `--compress`; ZIP is limited to local CSV and
Parquet bundles.

**Exports carry original currency, deliberately — there is no
`--display-currency` here.** `moneybin reports run` and all ten generated report
commands take one — including the five that cannot convert, which accept it and
report why they stayed segmented rather than varying their signature per report;
`export report` does not, and
`ExportService.prepare_report` reads through `execute_raw` so no conversion can
reach a written artifact. Display conversion is presentation-time by
construction: nothing converted is ever stored, because a converted figure is
only meaningful beside the rate and date that produced it. A file outlives
both — reopen last year's export and nothing in it says what priced the
numbers, while the original amount stays checkable against the institution
forever. Convert at read time, where the rate travels with the answer
(`multi-currency.md` Requirement 10); export the original and convert
downstream if you need another currency.

#### Package-contributed subgroups

The hardcoded tree above is the in-tree CLI surface. **Analysis packages contribute their own top-level subgroups** dynamically at startup via `moneybin.packages` entry-points discovery (see [`extension-contracts.md`](extension-contracts.md) §"Registration via entry points"). The launch lineup adds:

| Package | Contributed subgroup | Examples |
|---|---|---|
| `assets` | `moneybin assets ...` | `moneybin assets holdings`, `moneybin assets set` |
| `us_tax` | `moneybin us-tax ...` | `moneybin us-tax schedule-d` |

Naming follows [`extension-contracts.md`](extension-contracts.md) §"Naming and prefix discipline": **kebab-case in the CLI** (`us-tax`), **snake_case in Python** (`us_tax`). The framework refuses to register a package whose CLI commands fall outside its `<pkg>` subgroup. Package subgroups inherit the same universal flags (`--profile`, `--verbose`, `--output`, `--quiet`, `--yes`) as in-tree commands.

### Mental model

```
Entity groups:  accounts (+ balance), transactions (+ matches, categorize, notes, tags, splits), assets
Reference data: categories, merchants (taxonomies that transactions reference)
Reports:        reports — per-report commands (net-worth, net-worth-currencies, net-worth-accounts, spending-trend, cash-flow, recurring-subscriptions, merchant-activity, uncategorized, large-transactions, balance-drift, realized-fx; budget read command de-registered pending the reports.budget view) plus seven verbs: list, run, explain span all three tiers; create, set, delete, reclassify own the user tier
System:         system (status, doctor, audit)
Privacy:        privacy (redaction testing); synthetic (testing data generation)
Data in:        import, sync
Data out:       export
Pipeline:       refresh (gsheet -> match -> investment_match -> transform -> categorize -> identity after M1J.7 slice 2)
Mutation:       budget (target management; the vs-actual `reports budget` read command is de-registered pending the reports.budget view)
Operational:    logs, stats
Ad-hoc query:   sql (privacy-safe SQL; raw operator access is db query/shell/ui)
Infrastructure: profile, demo (evaluator onboarding), db, mcp, transform
Extensibility:  extension, packages (planned, extension-contracts.md); plus dynamic per-package subgroups via entry-points
```

### Top-level command count

In-tree groups (26): `profile`, `demo`, `import`, `sync`, `gsheet`, `accounts`, `reports`, `review`, `transactions`, `assets`, `investments`, `categories`, `merchants`, `privacy`, `budget`, `fx`, `system`, `refresh`, `transform`, `synthetic`, `stats`, `sql`, `export`, `mcp`, `db`, `logs`.

Counted against the registered Typer tree on 2026-08-14. `assets` is counted because it is registered in-tree today; the note below records the positioning that moves it to the entry-points path at M2M.

Planned operator groups (2, pending [`extension-contracts.md`](extension-contracts.md)): `extension`, `packages`.

Dynamic per-package groups (pending [`extension-contracts.md`](extension-contracts.md)): will register at startup from `moneybin.packages` entry-points once the package framework lands; the M2M launch lineup adds `assets` and `us-tax`. Count grows as packages install.

> **Note on `assets`:** v2 of this spec originally listed `assets` among the in-tree top-level groups (per [`asset-tracking.md`](asset-tracking.md), still `draft`). [`extension-contracts.md`](extension-contracts.md) supersedes that positioning — `assets` is an Analysis Package at M2M, registered dynamically via the entry-points path above, not an in-tree group. Other places in this spec (the command tree, the per-protocol table, the migration history) still reflect the original v2 plan and will be reconciled when `asset-tracking.md` is updated to mark itself superseded by the package contract.

## Cross-Interface Taxonomy

CLI and MCP share capability IDs, service operations, and observable outcomes.
They do not require name or method equality. CLI subgroup nesting preserves
human and operator discoverability; MCP uses coarse operations plus explicit
selectors to preserve bounded agent context.

### The unified rule

> Start from the capability and user outcome. Give each surface the natural
> shape for its caller while preserving service ownership and result semantics.

### Encoding per protocol

| Protocol | Shape | Example |
|---|---|---|
| CLI | Space-separated groups and leaf commands | `accounts balance history` |
| MCP | Bounded operation with typed selectors | `accounts_balances(view="history", account=...)` |
| HTTP | URL path and HTTP method | `GET /accounts/{id}/balances` |

### Naming examples

| Concept | CLI | MCP | HTTP |
|---|---|---|---|
| List accounts | `accounts list` | `accounts(view="list")` | `GET /accounts` |
| Show one account | `accounts get <account>` | `accounts(view="detail", account=...)` | `GET /accounts/{id}` |
| Show current balances | `accounts balance show` | `accounts_balances(view="latest")` | `GET /accounts/balances` |
| Assert a balance | `accounts balance assert ...` | `accounts_balance_assert` | `POST /accounts/{id}/balances` |
| Balance history | `accounts balance history` | `accounts_balances(view="history", account=...)` | `GET /accounts/{id}/balances/history` |
| Net worth now | `reports net-worth` | `reports(report_id="core:net_worth")` | `GET /reports/net-worth` |
| Pending matches | `transactions matches pending` | `reviews(kind="matches", status="pending")` | `GET /transactions/matches/pending` |
| Match history | `transactions matches history` | `reviews(kind="matches", status="history")` | `GET /transactions/matches` |
| Locate an accepted match operation | `transactions matches history` | `system_audit(view="history", ...)` or `system_audit(view="events", ...)` | `GET /transactions/matches` |
| Undo a match | `transactions matches undo <match_id>` | `system_audit_undo(operation_id=<operation_id>)` after locating the audit operation | `POST /transactions/matches/{match_id}/undo` |
| Run matching | `transactions matches run` | `refresh_run(steps=["match"])` | `POST /refresh/match` |
| Run investment matching after M1J.7 slice 2 | `investments matches run` | `refresh_run`, with `steps` set to `investment_match` | `POST /refresh/investment-match` (after M1J.7 slice 2) |
| Spending report | `reports spending-trend` | `reports(report_id="core:spending_trend")` | `GET /reports/spending-trend` |

### Pluralization

Each protocol uses its own idiom:

| Protocol | Convention |
|---|---|
| CLI | Top-level groups plural (`accounts`, `transactions`, `reports`); sub-resource nouns named for the *concept* (singular for types: `balance`, `net-worth`; plural for relationship collections: `matches`); verbs always singular |
| MCP | Uses admitted domain nouns and operation verbs; compatible CLI leaves map through typed selectors |
| HTTP | Standard REST: plural for collections (`/accounts/{id}/balances`), singular for single instances (`/accounts/{id}/balances/{date}`) |

Capability symmetry is executable rather than nominal. The checked outcome map
owns the exact CLI paths and standard MCP operations.

Match undo illustrates why identifier equality is not part of that contract.
The CLI leaf accepts the domain `match_id`. MCP recovery is audit-oriented: call
`system_audit(view="events", ...)`, find the match event by its `target_id`, and
use that event's `operation_id` with
`system_audit_undo(operation_id=<operation_id>)`. Alternatively, browse
`system_audit(view="history", ...)` and inspect candidate operations with the
detail view before undoing. The identifiers are not interchangeable.

### Why this rule

Three justifications:

1. **Outcome parity is testable.** Equivalent requests reach the mapped services
   and preserve observable outcomes.
2. **CLI discoverability stays cheap.** Nested `--help` keeps surgical operator
   controls available without spending MCP slots.
3. **MCP selection stays bounded.** Coarse operations and selectors reduce
   permanent metadata without erasing safety or recovery boundaries.

## Profile System

### Concept

A profile is the top-level organizational unit in MoneyBin. It isolates databases, configuration, logs, and data. Profiles can represent users, companies, analysis scenarios, or anything that needs its own financial data boundary.

### Directory structure

```
~/.moneybin/
+-- config.yaml              -- Global: active profile only
+-- profiles/
    +-- default/
    |   +-- config.yaml      -- Profile-specific settings
    |   +-- moneybin.duckdb  -- Encrypted database
    |   +-- logs/
    |   +-- temp/
    +-- business/
        +-- config.yaml
        +-- moneybin.duckdb
        +-- logs/
        +-- temp/
```

### Global config (`~/.moneybin/config.yaml`)

Minimal — only tracks the active profile:

```yaml
active_profile: default
```

### Profile config (`~/.moneybin/profiles/{name}/config.yaml`)

Generated by `profile create`:

```yaml
# Profile: default
# Created: 2026-04-20

database:
  encryption_key_mode: auto    # auto (OS keychain) or passphrase

logging:
  level: INFO                  # DEBUG, INFO, WARNING, ERROR, CRITICAL
  log_to_file: true
```

`sync login` adds `sync.server_url` the first time it reaches a server (see
`sync-overview.md` → Server address).

**This file is a settings source.** Its `section.field` keys are the same names
`MoneyBinSettings` declares, and settings load it for the active profile. A
value is taken from the first source that supplies one:

1. the process environment (`MONEYBIN_<SECTION>__<FIELD>`);
2. the dotenv in the data home (`.env.<profile>`, else `.env`);
3. this file;
4. the built-in default.

So an environment variable overrides a saved value for one run without
rewriting the file.

Three rules keep the file honest:

- **`profile set` writes only keys that exist, with values the field accepts.**
  A `section.field` that `MoneyBinSettings` does not declare is refused with
  the list of valid fields in that section, and a value the field's type
  rejects is refused before the file is touched. So is a value that breaks a
  cross-field rule together with the section's other saved values, such as a
  `matching.review_threshold` above `matching.high_confidence_threshold`;
  saved, it would fail every later load. A write that changes nothing
  downstream is a bug, not a convenience. Section names match the environment
  variables, so the import settings are `import.<field>`.
- **Secrets never land here.** A field typed as a secret is refused by
  `profile set`, which names `SecretStore`-backed setup instead, and one written
  into the file by hand fails settings load like a bad value below. The file is
  plain text at the umask default.
- **A bad value fails loudly.** A value the field's type rejects fails settings
  load with the file path and the key, on the next command — never a silent
  fallback to the default. A key the settings no longer declare is ignored, so
  a file written by an older version still loads.

### `get_base_dir()` resolution

Replaces current logic entirely. Solves the `distribution-roadmap.md` concern.

| Priority | Source | Resolves to | Use case |
|---|---|---|---|
| 1 | `--home` global flag | Whatever the user passes | Per-invocation override; exports `MONEYBIN_HOME` so it reaches subprocesses and `mcp install`'s pinned config |
| 1 | `MONEYBIN_HOME` env var | Whatever the user sets | Explicit override (CI, custom installs) |
| 2 | `MONEYBIN_ENVIRONMENT=development` | `<repo-root>/.moneybin` inside a MoneyBin checkout; otherwise `<cwd>/.moneybin` | Developer working in repo checkout |
| 3 | Repo checkout detection (`.git` + `pyproject.toml` with `name = "moneybin"`) | `<cwd>/.moneybin` | Developer who didn't set env var |
| 4 | Default | `~/.moneybin/` | Installed package user (the common case) |

`--home` and `MONEYBIN_HOME` share priority 1 because the flag is implemented by
writing the environment variable before any config loads; the flag simply wins
when both are given. Branches 2 and 3 resolve a linked git worktree to its main
checkout, so every worktree of one repository shares that repository's data home.

Setting `MONEYBIN_HOME` in a `.env` file does **not** work and is refused at
startup: the dotenv is looked up inside `<base>` itself, so the home is already
resolved by the time that file is read.

This inverts the current default (which is `cwd`) to `~/.moneybin/`. Installed users get the right thing with zero config. Developers get the right thing automatically via repo detection.

### Profile resolution (unchanged priority)

`--profile` flag > `MONEYBIN_PROFILE` env var > saved default in `~/.moneybin/config.yaml` > prompt user

### Migration from current state

On first run after upgrade, if `~/.moneybin/config.yaml` exists with an old-format default profile, auto-migrate to the new directory structure. Existing `.env.*` files are read during migration but not created for new installs — all new profiles use per-profile `config.yaml`.

## Pipeline Orchestration

### `import files` golden path

When a user runs `moneybin import files`, the system executes a full pipeline:

1. **Detect & parse** — Identify format (smart-import heuristic engine), extract records
2. **Load to raw** — Write to `raw.*` tables via `Database.ingest_dataframe()`
3. **Transform** — Run SQLMesh (staging views -> core tables)
4. **Match** — Execute dedup + transfer detection against existing data
5. **Categorize** — Apply rules (manual -> user-defined -> auto-generated -> ML -> Plaid)

Default output:

```
$ moneybin import files march-statement.csv
⚙️  Importing march-statement.csv...
  Detected: CSV (Wells Fargo checking format)
  Loaded: 47 transactions (2026-03-01 -> 2026-03-31)
  Matched: 3 duplicates skipped, 2 transfers detected
  Categorized: 38 auto-classified, 4 need review
✅ Imported 44 new transactions
👀 4 uncategorized transactions and 2 transfers need review
💡 Run 'moneybin transactions categorize auto review' or 'moneybin transactions matches pending'
```

Error handling: if any pipeline stage fails, prior stages' data is preserved (raw data is already loaded). The error message identifies which stage failed and how to retry just that stage.

`import files`, `import preview` and `import confirm` report one of five
outcomes (or `already_imported` for a repeat file) with `row_count` and `row_kind`, in text and in JSON (error responses
carry them in `error.details`). `needs_help` and `unsupported` exit 1, a batch
continues past them, and it ends with a count per outcome. See
[`smart-import-recovery.md`](smart-import-recovery.md) requirements 1-3.

### `sync pull` follows the same pattern

After fetching new data from providers, `sync pull` runs the same transform -> match -> categorize pipeline and reports identically.
Any failed requested post-load refresh stage leaves the pull partial and exits
nonzero in both text and JSON modes; intentionally unrequested or cleanly
skipped stages do not change the exit status.

### `--validate` (parse-only preview)

`--validate` parses and validates without writing:
- What format was detected
- How many records were parsed
- What date range and accounts are present
- Whether the file looks valid

It cannot preview matching or categorization results — those require the data to exist in DuckDB. The name `--validate` (not `--dry-run`) sets honest expectations.

## MCP Enhancements

### `mcp serve` error handling

When the database is locked by another process:

```
$ moneybin mcp serve
❌ Database is locked by another process
💡 Run 'moneybin db ps' to see what's holding it, or 'moneybin db kill' to release
```

### `mcp list-tools` / `mcp list-prompts`

Enumerate registered MCP tools and prompts from the server. Essential for debugging "why can't Claude see this tool?" scenarios.

### `mcp install`

Install MoneyBin into a client's MCP config (default behavior). The verb matches user intent — the previous `mcp config generate --install` invocation surfaced the install action as a flag on a generation command, which obscured the dominant use case.

```
$ moneybin mcp install --client claude-desktop --profile alice
This will add MoneyBin (alice) to ~/.config/claude/claude_desktop_config.json
Proceed? [y/N]: y
✅ MoneyBin (alice) added to Claude Desktop config
💡 Restart Claude Desktop to pick up the change
```

Supported clients: `claude-desktop`, `claude-code`, `cursor`, `vscode`, `windsurf`, `codex`, `chatgpt-desktop`, `gemini-cli`. (`chatgpt-desktop` writes the same `~/.codex/config.toml` as `codex` — the ChatGPT desktop app hosts Codex and shares its MCP configuration, so one install serves both.) Each profile generates a separate MCP server entry in the client config (e.g., "MoneyBin (alice)" and "MoneyBin (business)"). Codex uses slug config ids instead (`moneybin`, `moneybin-alice`, `moneybin-business`) because Codex validates server ids. The server receives `--profile` as an argument, baked into the generated config.

**Flags:**

- `--print` — emit the snippet to stdout without writing to a config file. Use when scripting or when inspecting before installing. Stdout carries only the config bytes; advisory notes (the Gemini `trust` caveat, the Claude Code launch hint, the auto-load warning) go to stderr, so `mcp install --print | jq` and `> file` both work.
- `chatgpt-desktop` installs into the **shared Codex host config** (`~/.codex/config.toml`), because the ChatGPT desktop app hosts Codex and shares its MCP configuration — installing for `codex` or `chatgpt-desktop` is equivalent. ChatGPT on the **web/mobile** cannot reach a local server (it doesn't read local Codex config); that needs remote transport with auth, which is M3D.
- `--yes` / `-y` — skip the install confirmation prompt.
- Interactive mode (no `--client` flag) prompts the user to select a client and profile.

**Superseding implementation note.** The current CLI defaults an omitted
`--client` to `claude-desktop` and resolves an omitted profile from the active
profile; it does not prompt for either optional value. This supersedes only the
interaction detail above. [CLI Human Experience](cli-human-experience.md)
requires prompts for missing required choices, not optional defaults.

Scope: install only. Does not edit or remove existing entries — that's the user's responsibility. Re-running `--install` for a different profile **adds** an additional entry rather than replacing the previous one.

### `mcp config path`

Print the install-target config file path for a given client + profile, without modifying anything. Lookup-only; useful for scripting or for hand-editing a config file the user already controls.

```
$ moneybin mcp config path --client claude-desktop --profile alice
/Users/alice/Library/Application Support/Claude/claude_desktop_config.json
```

## Migration v1 → v2

This is a hard cut. No aliases, no deprecation period. v1 paths break in the same release that ships v2. MoneyBin is pre-1.0 single-user; the cost of clean is small and one-time.

### CLI moves

| v1 path | v2 path | Notes |
|---|---|---|
| `track balance show` | `accounts balance show` | Same surface, new parent |
| `track balance assert` | `accounts balance assert` | |
| `track balance list` | `accounts balance list` | |
| `track balance delete` | `accounts balance assertion-delete` | Renamed to clarify scope (deletes the assertion row, not the balance) |
| `track balance reconcile` | `accounts balance reconcile` | |
| `track balance history` | `accounts balance history` | |
| `track networth show` | `reports networth` | Cross-domain rollup (accounts + assets) — moved out of `accounts` to honor that it aggregates more than accounts |
| `track networth history` | `reports networth-history` | |
| `track budget *` | `budget *` | Top-level (mutation). The budget-vs-actual read command (`reports budget`) is de-registered pending the `reports.budget` view (M3C); it returns when the view ships. |
| `track recurring *` | `transactions recurring *` | Pattern detection on transactions |
| `track investments *` | `investments *` | Top-level domain group (4-pillar: holdings, lots, cost basis) per `investments-data-model.md` |
| `matches *` | `transactions matches *` | Workflow on transactions |
| `categorize *` (workflow + rules + auto + ml) | `transactions categorize *` | Workflow on transactions |
| `categorize categories / create-category / toggle-category` | `categories list / create / set / delete` | Reference-data taxonomy → top-level entity group |
| `categorize merchants / create-merchants` | `merchants list / create` | Reference-data taxonomy → top-level entity group |
| (none) | `accounts list / get / set / resolve` | New entity ops; rename/include/archive/unarchive fold into `accounts set` flags per #164 |
| (none) | `transactions list / get / search` | New entity ops |
| (none) | `reports {spending, cashflow, budget}` | New analytical group (subcommands future) |

The `track` group is dissolved entirely.

### MCP outcome mappings

The v2 CLI migration preserved command ergonomics while MCP moved to the
bounded standard registry. The historical name-by-name cutover is preserved in
ADR-016 and the archived MCP catalog. Current sibling mappings are:

| CLI paths | Standard MCP contract |
|---|---|
| `accounts list/get/summary/resolve` | `accounts(view=..., account=..., query=...)` |
| `accounts balance show/history/list/reconcile` | `accounts_balances(view=..., account=...)` |
| `reports *` | `reports(report_id=..., parameters=...)` |
| `transactions matches pending/history` | `reviews(kind="matches", status=...)` |
| `transactions categorize pending` | `reviews(kind="categorization", status="pending")` |
| `categories list`, `merchants list` | `taxonomy(view=...)` |
| `categories mappings pending` | `reviews(kind="source_categories", status="pending")` |
| `categories mappings set/remove` | `taxonomy_set(items=[...])` with `kind="source_category"` items |
| `transactions matches run` | `refresh_run(steps=["match"])` |
| `investments matches run` | `refresh_run`, with `steps` set to `investment_match` after M1J.7 slice 2 |
| `transform apply` | `refresh_run(steps=["transform"])` |

## Migration Table (v0 → v1, historical)

### Removed commands

| Command | Reason |
|---|---|
| `config show` | Replaced by `profile show` |
| `config get-default-profile` | Replaced by `profile list` (marks active) |
| `config set-default-profile` | Replaced by `profile switch` |
| `config reset` | Too blunt. `profile delete` + `profile create` is more intentional |
| `config path` | Developer convenience; `profile show` includes paths |
| `config credentials validate` | Moves to relevant subsystems |
| `config credentials list-services` | Provider discovery happens through `sync link` |
| `data extract ofx` | Superseded by `import file` |
| `data extract csv` | Superseded by `import file` |

### Moved/renamed commands

| From | To | Notes |
|---|---|---|
| `data transform plan` | `transform plan` | Promoted from dissolved `data` subgroup |
| `data transform apply` | `transform apply` | Promoted from dissolved `data` subgroup |
| `data categorize apply-rules` | `categorize apply-rules` | Promoted to top-level |
| `data categorize seed` | `categorize seed` | Promoted to top-level |
| `data categorize stats` | `categorize stats` | Promoted to top-level |
| `data categorize list-rules` | `categorize list-rules` | Promoted to top-level |
| `mcp show` | `db ps` | It's about DB connections, not MCP |
| `mcp kill` | `db kill` | Same |
| `sync all` | `sync pull` | Per sync-overview spec |

### Dissolved groups

The `config` and `data` command groups are fully dissolved. `config` is replaced by `profile`. `data`'s children are either removed (extract), promoted (categorize, transform), or no longer needed.

## Implementation Phasing

### v2 implementation pass (current)

Restructure-only. Move and rename existing commands to the new tree; rename MCP tools to the new convention. **No new functionality** — that stays with the owning specs.

| Change | Scope |
|---|---|
| Create `accounts` group with `list`, `get`, `set`, `resolve` (thin entity ops); `rename`/`include`/`archive`/`unarchive` fold into `accounts set` flags per #164 | New CLI module |
| Move `track balance` → `accounts balance` (preserve subcommands as stubs where they were) | Rename + reparent |
| Move `track networth` → `reports networth` (preserve subcommands as stubs) | Rename + reparent into reports group |
| Add top-level `assets` group (placeholder; workflows owned by `asset-tracking.md`) | New CLI module, all stubs |
| Create `transactions` group with `list`, `get`, `search` (thin entity ops) | New CLI module |
| Move `matches` → `transactions matches` (existing functionality preserved) | Reparent + update tests |
| Move `categorize` → `transactions categorize` (workflow tools + rules + auto + ml) | Reparent + update tests |
| Pull `categorize categories *` and `categorize create-category` / `categorize toggle-category` → top-level `categories` group | Promote to entity group |
| Pull `categorize merchants *` and `categorize create-merchants` → top-level `merchants` group | Promote to entity group |
| Move `track budget` → `budget` (top-level, still stub) | Rename + flatten |
| Move `track recurring` → `transactions recurring` (still stub) | Reparent |
| Add top-level `investments` group (placeholder; workflows owned by `investments-data-model.md`); supersedes the `accounts investments` stub | New CLI module |
| Dissolve `track` group | Delete CLI module |
| Add `reports` group with stubbed subcommands (`spending`, `cashflow`, `budget`) | New CLI module, all stubs |
| Bind MCP tools to capability IDs and service outcomes | Update the standard registry and executable capability map |
| Collapse `transactions matches review` and `transactions categorize review` into unified `transactions review` (CLI) | Map queue reads through `reviews(kind=..., status=...)` |
| Make import preview format-agnostic | Map the CLI preview command through `import_preview(file_path=...)` |
| Expose sync outcomes to MCP except secret-material and operator-only controls | Map through `sync_link`, `sync_status`, `sync_pull`, and `sync_disconnect` |
| Keep transform plan/validate/audit/status as CLI operator controls | Map transform application through `refresh_run(steps=["transform"])` |
| Update `moneybin-mcp.md` with current coarse contracts | Doc edit |
| Update specs that reference v1 CLI paths | Doc edits across specs (see [Specs Requiring CLI Section Updates](#specs-requiring-cli-section-updates)) |

Hard cut. v1 paths break in the same release. Tests, scripts, docs, and `mcp install` output all update together.

### v1 phasing (historical, completed)

The following phases describe the original v1 implementation (completed 2026-04-20). Retained for reference; the v2 implementation pass above supersedes Phase 2/3 entries that touched `track`, `matches`, `categorize`.

#### Phase 1 (v1, historical)

Structural changes, profile system, and thin wrappers around existing tools.

| Change | Scope |
|---|---|
| `profile` command group (full lifecycle) | New: create, list, switch, delete, show, set |
| `get_base_dir()` rewrite | Rewrite config.py resolution logic |
| Per-profile config.yaml generation | Part of `profile create` |
| Migration from old config format | Auto-detect and migrate on first run |
| Remove `config` command group | Delete CLI module |
| Remove `data extract *` | Delete CLI module |
| Dissolve `data` subgroup | Move categorize + transform to top-level |
| `db ps` / `db kill` (moved from `mcp show`/`mcp kill`) | Rename |
| `db lock` / `db unlock` / `db rotate-key` | Per privacy-data-protection spec |
| `mcp serve` DB lock error handling | Add try/catch with helpful message |
| `mcp list-tools` / `mcp list-prompts` | Enumerate from tool registry |
| `mcp install` / `mcp config path` | Template generation + file write (install); install-target lookup (config path) |
| `transform status` | Thin wrapper: `sqlmesh info` |
| `transform validate` | Thin wrapper: `sqlmesh plan --no-prompts` (dry) |
| `transform audit` | Thin wrapper: `sqlmesh audit` |
| `transform restate` | Thin wrapper: `sqlmesh restate` (with confirmation) |
| `logs clean` / `logs path` / `logs tail` | File system operations on log directory |

#### Phase 2 (v1, historical) — Stub now ("not implemented" message)

Reserve the namespace. Users see the command in `--help` but get a clear message directing them to the relevant spec or future release.

| Command group | Owning spec |
|---|---|
| `sync` subcommands | `sync-overview.md` |
| `matches` group | `matching-same-record-dedup.md`, `matching-transfer-detection.md` |
| `track balance` / `track networth` | `reports-net-worth.md` |
| `track budget` | `budget-tracking.md` |
| `track recurring` | Future spec |
| `investments` | [`investments-data-model.md`](investments-data-model.md) (draft) |
| `stats` | `observability.md` (depends on metrics tables) |
| `db migrate` | `database-migration.md` |

#### Phase 3 (v1, historical) — Defer to owning spec

These commands are fully implemented when their owning spec is implemented. The owning spec should reference this document for command placement and flag conventions.

| Command | Owning spec | Notes |
|---|---|---|
| `matches run/review/log/undo/backfill` | `matching-same-record-dedup.md`, `matching-transfer-detection.md` | Implementation lands with matching feature |
| `categorize auto-review/auto-confirm/auto-stats/auto-rules` | `categorization-auto-rules.md` | Implementation lands with auto-rules feature |
| `track balance show/assert/list/delete/reconcile/history` | `reports-net-worth.md` | Updated from original top-level `balance`/`reconciliation` placement |
| `track networth show/history` | `reports-net-worth.md` | Updated from original top-level `networth` placement |
| `track budget *` | `budget-tracking.md` | CLI TBD when spec matures |
| `track recurring *` | Future spec | Recurring transaction detection |
| `investments add/list/holdings/lots/gains/securities` | [`investments-data-model.md`](investments-data-model.md) | Top-level group (was placeholder `accounts investments`); implementation lands with the foundation child |
| `sync login/logout/connect/disconnect/pull/status/schedule/rotate-key` | `sync-overview.md` | Full sync implementation |
| `export bundle`, `export report`, `export destination *` | [`export.md`](export.md) | Canonical bundle, one registered report, and named destination management shipped in M1O |
| `stats` | `observability.md` | Depends on metrics tables and instrumentation |
| `db migrate apply/status` | `database-migration.md` | Depends on migration framework |
| `import file` pipeline orchestration (auto match + categorize) | `smart-import-tabular.md` | Detection engine + pipeline wiring |

## Specs Requiring CLI Section Updates

These existing specs define CLI commands that need updates to reflect v2's taxonomy:

| Spec | CLI change needed (v2) | MCP change needed (v2) |
|---|---|---|
| `reports-net-worth.md` | `track balance` → `accounts balance`. `track networth` → `reports net-worth` (cross-domain rollup, accounts + assets). `reconciliation show` → `accounts balance reconcile`. | Use `accounts_balances(view=...)` for balances and `reports(report_id="core:net_worth")` for net worth. |
| `asset-tracking.md` | CLI namespace: top-level `assets` group (parallel to `accounts`). Net worth contribution flows through `reports.net_worth` consumed by `reports net-worth`. | Future MCP capabilities remain unnamed until bounded-registry admission. |
| `account-management.md` (planned) | Owns the `accounts` namespace entity ops (`list`, `get`, `set`, `resolve`). Settings updates (display name, include/exclude, archive/unarchive) fold into `accounts set` flags. Balance subcommands stay nested per `reports-net-worth.md`. | Use `accounts(view=...)` for reads and `accounts_set(...)` for settings. |
| `matching-same-record-dedup.md` / `matching-transfer-detection.md` | `matches *` → `transactions matches *` | Use `reviews(kind="matches", status="pending")` and `reviews_decide(decisions=[{"kind":"match","decision_id":"<id>","decision":"accept"}])`. Locate an operation with `system_audit(view="history", ...)` or inspect events with `system_audit(view="events", ...)` before `system_audit_undo(operation_id=...)`; use `refresh_run(steps=["match"])` to rerun matching. |
| `categorization-overview.md` / `categorization-auto-rules.md` / `categorization-bulk.md` | `categorize *` workflow → `transactions categorize *`. Pull category-taxonomy and merchant-mapping commands to top-level `categories *` and `merchants *` groups | Use the admitted categorization operations, `reviews(kind=...)`, and `taxonomy(view=...)` / `taxonomy_set(...)`. |
| `budget-tracking.md` | `track budget *` → `budget *`; the budget-vs-actual read command (`reports budget`) is de-registered pending the `reports.budget` view (M3C) and returns when the view ships | Future MCP capabilities remain unnamed until bounded-registry admission. |
| `moneybin-mcp.md` | n/a | Maintain the current registry and selectors; historical names stay in ADR-016 and the archived catalog. |
| `observability.md` | No structural change. Verify command signatures match. | n/a |
| `privacy-data-protection.md` | `db lock`/`unlock`/`rotate-key` already match. | n/a |
| `database-migration.md` | Verify `db migrate apply/status` matches. | n/a |

## Future Specs to Add

These were identified during design and should be added to the spec index:

| Spec | Type | Summary |
|---|---|---|
| `cli-ux-standards.md` | Architecture | CLI interaction patterns: progressive disclosure, review queues, status command conventions, output formatting. Revisit after implementing `import` and `profile` to learn from real usage. |
| `mcp-ux-standards.md` | Architecture | MCP interaction patterns: tool naming, error surfaces, prompt design, resource conventions. Revisit after MCP tools are in production use. |

## Testing Strategy

### Profile system
- Create/list/switch/delete lifecycle
- `get_base_dir()` resolution: all four priority levels
- Migration from old config format
- Profile isolation (switching profiles changes database, logs, config)
- Profile name normalization (spaces, caps, special characters)
- Concurrent profile operations (create while another is active)

### Command routing
- All removed commands return helpful "use X instead" message (not silent failure)
- All moved commands work at their new location
- All stubbed commands show "not implemented" with owning spec reference
- `--help` output for every command group

### Pipeline orchestration
- `import file` executes full pipeline (mock each stage)
- `--skip-*` flags suppress their respective stages
- `--validate` parses without writing
- Pipeline failure at each stage preserves prior work
- Error messages identify failed stage and recovery command

### MCP enhancements
- `mcp serve` with locked DB shows helpful error
- `mcp list-tools/list-prompts` enumerate correctly
- `mcp install --print` produces valid config for each supported client
- `mcp install` writes to the correct location for the named client
- `mcp install --profile` bakes profile into server args

### Transform wrappers
- Each wrapper invokes the correct `sqlmesh` primitive
- `transform restate` requires confirmation (or `--yes`)
- Error output from `sqlmesh` is surfaced cleanly

## Dependencies

- `privacy-data-protection.md` — `db lock/unlock/rotate-key` commands, `Database` class
- `smart-import-tabular.md` — `import file` detection flags
- `sync-overview.md` — `sync` subcommand surface
- SQLMesh — `transform` wrapper commands
- `typer` — CLI framework (existing dependency)

## Out of Scope

- **Runtime profile switching in MCP sessions.** One profile per session by design. Each MCP server instance is scoped to one profile via `--profile` arg in client config.
- **Editing other tools' MCP configs.** `mcp install` adds entries only. Removal and modification are the user's responsibility.
- **CLI UX standards** (progressive disclosure, review queue patterns, output formatting). Deferred to `cli-ux-standards.md` — learn from real usage first.
- **MCP UX standards** (tool naming, error surfaces, prompt design). Deferred to `mcp-ux-standards.md`.
- **`stats` implementation.** Depends on `observability.md` metrics tables. Stubbed only.
- **`db migrate` implementation.** Depends on `database-migration.md` migration framework. Stubbed only.
- **MCP and HTTP UX standards.** Naming and hierarchy are settled here. Tool-level error surfaces, prompt design, response envelopes, content negotiation, auth, and rate limiting belong in `moneybin-mcp.md`, `mcp-ux-standards.md`, and a future `http-api.md`. v2 only mandates the naming convention.
- **Future HTTP layer.** No HTTP server is built or designed in v2. The cross-interface taxonomy reserves the URL paths and naming so future HTTP work inherits a coherent surface.

## Revision History

| Date | Version | Summary |
|---|---|---|
| 2026-09-13 | v2 audit | Added `reports realized-fx` (`core:realized_fx`) — the seventh view-backed report, framework-generated from an `@report` runner exactly like its six siblings, exposing realized foreign-exchange gain/loss per consumed Currency lot: `--from-date`, `--to-date`, `--currency`, `--coverage`. |
| 2026-07-26 | v2 audit | Added seven tier-spanning `reports` verbs for user-created reports ([`reports-dynamic.md`](reports-dynamic.md) R5/R6): `list`, `run`, and `explain` serve built-in, extension, and user tiers; `create`, `set`, `delete`, and `reclassify` own the user tier. All seven are CLI-only — no MCP identity is named for a lifecycle or inspection verb, and `reports(report_id=..., parameters=...)` remains the only MCP identity in this area. `HANDLE` resolves a `report_id` first, then a name, on every verb that takes one. |
| 2026-07-19 | v2 audit | Executable capability/outcome parity replaces canonical-name parity. Added `accounts summary`; implemented the formerly-placeholder `categories list/create/set` and `merchants list/create` routes through `CategorizationService`; `sync logout` now clears both credentials and pending profile-scoped device-auth sessions. The MCP peers consolidate under `accounts`, `taxonomy`/`taxonomy_set`, and the existing sync quartet. |
| 2026-07-04 | v2 audit | Added `transactions categorize improve-ai` — upgrades AI-guessed (`categorized_by='ai'`) transactions to confident Plaid `provider_native` categories via the category-source bridge (`>=MEDIUM` confidence gate); never overrides user, rule, or merchant categorizations. Its MCP sibling is `transactions_categorize_run(operation="improve_ai")`. |
| 2026-05-23 | v2 audit | Report auto-generation shipped: the six view-backed report commands (`cashflow`, `spending`, `recurring`, `merchants`, `large-transactions`, `balance-drift`) are now framework-generated from `@report` runners in `src/moneybin/reports/definitions/` (names + result shapes unchanged; flags auto-derive from runner param names, plus `--output`/`--quiet`). `cashflow`/`spending` bespoke `--from`/`--to` became `--from-month`/`--to-month`. `reports budget` (BudgetService-synthesized, no backing view) and `reports health` (unimplemented stub) were removed; `reports budget` returns when the `reports.budget` view lands. `networth`/`networth-history` stay hand-written. |
| 2026-05-17 | v2 audit | Refreshed command tree to match shipped implementation. Notable shipped PRs reflected: #159 (noun-only MCP reads), #163 (`reports recurring` through the registered report catalog), #164 (`accounts set` absorbs rename/include/archive/unarchive), #166 (`categories delete --force`), #167 (`categorize rules create + delete` parity), #171 (`categorize commit`, `categorize run`, and `categorize assist`), #173 (`refresh` umbrella, `transform apply` operator-only). Renamed CLI commands documented: `accounts balance delete` → `accounts balance assertion-delete`; `db rotate-key` → `db key rotate`; `sync rotate-key` → `sync key rotate`; `import file` → `import files`; `matches log` → `matches history`. New top-level groups not previously enumerated: `privacy`, `synthetic`; new sub-groups: `transactions {notes, tags, splits, create, audit}`, `import {history, revert, preview, formats, inbox, labels}`, `db {info, backup, restore, key {show, rotate, export, import, verify}}`, `system {doctor, audit}`. Auto-rule workflow uses `accept` (not `confirm`) and adds `rules`. |
| 2026-05-02 | v2 | Dissolved `track`; introduced entity groups (`accounts`, `transactions`); added `reports` group; unified taxonomy across CLI / MCP / future HTTP; renamed MCP tools to path-prefix-verb-suffix convention. Hard cut, no aliases. |
| 2026-04-20 (orig) | v1 | Initial restructure: profile system, dissolved `config`/`data`, top-level `matches`/`categorize`/`track`. Implemented. |
