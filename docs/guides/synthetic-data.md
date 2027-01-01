<!-- Last reviewed: 2026-12-26 -->
# Generate synthetic data

Build a multi-year transaction history from a declared persona, in its own profile, and read the reports against it. The generator reads no real statement: every input is a persona YAML file shipped in the repo.

## Choose a persona

Pick the persona closest to the finances you want to see. For each one's accounts, years, and income, see [Persona defaults and behaviors](#persona-defaults-and-behaviors).

| If you... | Pick | Why |
|---|---|---|
| Are a single-income renter, few accounts, no kids, want a fast smoke test | `basic` | 995 transactions over 3 years, 2 accounts (checking + credit card) |
| Have a mortgage, kids, dual income, multiple cards | `family` | 2,886 transactions over 3 years, 4 accounts, summer + holiday seasonality |
| Are self-employed with irregular income and business expenses | `freelancer` | Quarterly estimated tax payments, owner draws, business-vs-personal account split |
| Hold accounts in more than one currency | `international` | Five banks in five countries, one currency each (EUR, GBP, CAD, AED, USD); net worth reports per currency instead of one total |

If your real finances are closest to `family`, generate `family`. It also covers more of the reports surface than the other three. Compared with `basic`, it declares:

| Persona | Accounts | Recurring streams | Transfers |
|---|---|---|---|
| `family` | 4 | 11 | 3 |
| `basic` | 2 | 5 | 1 |

Those counts are the entries declared in `src/moneybin/synthetic/data/personas/family.yaml` and `basic.yaml`.

## Quick start

These steps build the `family` persona in the profile `bob` and read its reports. They need `moneybin` [installed](getting-started.md#1-install-from-source). A [profile](profiles.md) is an isolated database with its own encryption key.

### 1. Create the target profile

Create `bob` before generating, because `synthetic generate` does not create the profile. `--no-init-inbox` skips the import inbox:

```bash
moneybin profile create bob --no-init-inbox
```

This transcript shows the error first, then the fix. Against a missing profile, `synthetic generate` exits 1 without writing anything and names the command that would:

```console
$ moneybin synthetic generate --persona family --seed 42
× Profile 'bob' does not exist.
› Create it first: moneybin profile create bob
$ moneybin profile create bob --no-init-inbox
Profile created
Profile:            bob (active)
Reporting timezone: UTC
Home currency:      not set
› Set your home currency: moneybin profile set home_currency <CODE>
```

*Four lines trimmed; see [About these transcripts](#about-these-transcripts).*

`profile create` makes `bob` the active profile. `synthetic generate` writes into the profile its persona names (or `--profile`), not the active one. It leaves the active profile as it found it.

Other commands without `--profile` now run against `bob`, unless `MONEYBIN_PROFILE` is set. To return to the profile you used before, run `moneybin profile switch <name>`; see [Profiles](profiles.md#moneybin-profile-switch-name).

### 2. Generate the data

The command writes raw rows, then runs SQLMesh to build core (the canonical tables) and reports. The [data pipeline guide](data-pipeline.md) describes each layer:

```console
$ moneybin synthetic generate --persona family --seed 42
Generating synthetic data
Saving generated data
Materializing reports
Generation complete
Profile:             bob
Persona:             family
Seed:                42
History:             2023-01-01 through 2025-12-31
Accounts saved:      4
Transactions saved:  2,886
Ground-truth labels: 2,886
Transfer pairs:      108
Transforms:          Completed
```

*One warning trimmed; see [About these transcripts](#about-these-transcripts).*

The receipt names the profile, persona, chosen seed, date range, writer-confirmed counts, transfer pairs, and transform outcome. Ground-truth labels are the known-correct answers used to [score the categorizer](#score-the-categorizer). Progress is transient on a capable terminal; the receipt is the durable result to capture.

### 3. Read the reports

Read the reports against the fresh data:

```console
$ moneybin --profile bob reports net-worth-accounts
┏━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━┓
┃ account_name        ┃ currency_code ┃ account_balance ┃ account_balance_home ┃
┡━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━┩
│ Ally Bank savings   │ USD           │       33,000.00 │                    - │
│ …0002               │               │                 │                      │
│ Chase Bank checking │ USD           │      387,080.77 │                    - │
│ …0001               │               │                 │                      │
│ Chase Bank credit   │ USD           │            0.00 │                    - │
│ card                │               │                 │                      │
│ Citi credit card    │ USD           │            0.00 │                    - │
└─────────────────────┴───────────────┴─────────────────┴──────────────────────┘
4 of 14 columns shown — --wide for all
```

*Next-step hints trimmed; see [About these transcripts](#about-these-transcripts).*

`account_balance_home` is `-` because the profile has no home currency yet. These steps do not need one; [Multi-currency](multi-currency.md#choose-a-home-currency) shows how to set it.

These are the same commands that run against real data; the only difference is the data underneath:

```bash
moneybin --profile bob reports cash-flow --from-month 2024-01 --to-month 2024-12 --by category
moneybin --profile bob reports recurring-subscriptions
moneybin --profile bob reports spending-trend
```

- **`reports net-worth-accounts`** shows each generated account's latest balance.
- **`reports cash-flow`** rolls up monthly inflow, outflow, and net, grouped by account, category, or both. Transactions ship uncategorized, so `--by category` shows only `Uncategorized` until you [commit categories](#score-the-categorizer).
- **`reports recurring-subscriptions`** lists the detected recurring stream (rent, utilities, subscriptions, statement payments).
- **`reports spending-trend`** compares outflow by category and month; see [Reports](reports.md#spending).

### 4. Check the provenance

Every generated row carries its provenance. This query reads the CSV-routed rows. OFX-routed rows are marked by the `source_file` prefix instead; see [Where output lands](#where-output-lands).

Direct database queries begin with a privacy warning:

```console
$ moneybin --profile bob db query "SELECT DISTINCT source_origin FROM raw.tabular_transactions"
! Direct DB access - no privacy middleware applies.
   Account numbers and sensitive fields are NOT masked here.
   For agent-mediated access with privacy enforcement, use:
     moneybin sql query "<your SQL>"
+------------------+
|  source_origin   |
+------------------+
| synthetic_family |
+------------------+
```

The ground-truth row count matches the receipt's `Transactions saved: 2,886`, one ground-truth row per generated transaction:

```console
$ moneybin --profile bob db query "SELECT COUNT(*) AS ground_truth_rows FROM synthetic.ground_truth"
+-------------------+
| ground_truth_rows |
+-------------------+
| 2886              |
+-------------------+
```

*Initialization trace trimmed from both blocks, and the repeated privacy notice from the second; see [About these transcripts](#about-these-transcripts).*

## Profile isolation

The generator is safe to run on a laptop that already has real data on it, because each persona generates into its **own profile**.

A profile means its own encrypted DuckDB file, its own keychain entry, its own backups directory, and its own logs. The default mappings are:

| Persona | Default profile |
|---|---|
| `basic` | `alice` |
| `family` | `bob` |
| `freelancer` | `charlie` |
| `international` | `eve` |

If `alice`/`bob`/`charlie`/`eve` collide with profiles you already use, pass `--profile <name>` to route the generator into a different name. Your real profile is never touched.

Each mapping is declared twice and the two agree:

- in the CLI's persona table (`src/moneybin/cli/commands/synthetic.py:16-21`);
- in the persona's own YAML (`profile: bob` at `src/moneybin/synthetic/data/personas/family.yaml:2`).

### Remove synthetic data

To completely remove synthetic data when you're done, delete the profile. `profile delete` refuses the active profile, so [switch away](profiles.md#moneybin-profile-switch-name) first.

> [!WARNING]
> `profile delete` removes the DuckDB file, the encryption key in the keychain, the backups directory, and the config entry. It leaves no synthetic data on disk. Without `--yes`/`-y` it confirms first.

```console
$ moneybin profile delete alice --yes
Profile deleted
Profile: alice
```

To reseed the *same* profile with a different seed or year count without deleting it, use [`synthetic reset`](#reset) instead.

## What it generates

The generator drives one of four named personas (`basic`, `family`, `freelancer`, `international`) through a multi-year transaction history. It writes the rows into the same raw tables that real CSV and OFX imports populate.

Downstream staging, core, and reports models work identically against synthetic and real data. The goal is to exercise the full pipeline end-to-end.

The output is **not a realistic distribution of any specific user's spending**. Volumes, merchant mixes, and income shapes are parametric: deliberate, declared, deterministic. They are not learned from real data and should not be treated as representative of a real household.

### Accounts

Per persona you get multiple accounts: checking, savings, and credit-card.

- **No investment accounts yet.** Brokerage / 401(k), retirement, and crypto accounts are planned.
- **Mixed source paths.** Some accounts route through the OFX loader (`raw.ofx_*`); others through the tabular CSV loader (`raw.tabular_*`). [Provenance columns](#where-output-lands) flag them as synthetic.

### Merchants and categories

Generated transactions carry **no pre-applied category**. Each one is generated against a catalog of categorized merchants. The expected category is recorded in `synthetic.ground_truth`. The raw transaction itself ships uncategorized so the categorizer has work to do.

Each catalog ships a weighted list of real-world merchant names, so descriptions look like what a categorizer would actually see.

- **Fourteen US catalogs** cover the categories a US persona spends in: `grocery`, `dining`, `transport`, `subscriptions`, `health`, `utilities`, `insurance`, `kids`, `shopping`, `entertainment`, `personal_care`, `travel`, `education`, `gifts`.
- **Twelve more** hold non-US merchants and non-US cities for `international`: `grocery`, `dining`, and `transport`, each in a `_eu`, `_uk`, `_ca`, and `_ae` edition.

### Income and recurring transactions

Income depends on the persona:

- **`basic`, `family`:** biweekly direct deposits; `family` is a dual-income household.
- **`freelancer`:** irregular freelance invoices plus a monthly retainer.
- **`international`:** one local monthly stream per country.

Recurring transactions fire on declared days of month. They cover rent or mortgage, utilities, insurance premiums, subscription services, and (for `freelancer`) quarterly IRS estimated payments.

Seasonal modifiers add November/December grocery and shopping spikes, and summer kids-activities bumps for `family`.

### Transfers and currencies

Transfers are inter-account movements: checking → savings, credit-card statement payments, and (for `freelancer`) business → personal owner draws. Both legs of every transfer share a `transfer_pair_id` in ground truth.

The generator infers no conversion. Accounts carry their own `currency_code` (see the `international` persona).

- **Same-currency transfer.** It moves one magnitude to both sides.
- **Cross-currency transfer.** It must declare `received_amount` in the persona YAML. The generator writes the two declared magnitudes and looks up no rate.
- **Missing `received_amount`.** A cross-currency transfer without it is refused at persona load (`src/moneybin/synthetic/models.py`).

`international` declares two monthly USD/EUR transfers whose received amount is written in the YAML (`src/moneybin/synthetic/data/personas/international.yaml`). Each leg therefore carries its own currency's magnitude.

Without a home currency set, reports sub-total per currency; see [Multi-currency](multi-currency.md).

### Date range and volume

Each persona declares its own default range, ending at the calendar year before the current year. Generating in 2026 covers 2023-01-01 through 2025-12-31 for a 3-year persona. `international` declares 2 years (`src/moneybin/synthetic/data/personas/international.yaml:11`); the other three declare 3. Override with `--years`.

Volume scales with persona complexity. At `--seed 42`, over three years:

- `basic` generates 995 transactions;
- `family` generates 2,886.

Both are shown in the receipts under [Quick start](#quick-start). `freelancer` and `international` fall between those two.

Counts are deterministic given a seed and a MoneyBin version; see [Seed stability](#seed-stability). The completion receipt reports the saved transaction count, so read the count from that receipt rather than pinning one from this page.

## Score the categorizer

Categorize the transactions, then compare the assigned categories with the known-correct labels. On a new profile the rule-based pass matches nothing, so the categories come from the assist step. Synthetic transactions ship **uncategorized**. Ground truth lives in `synthetic.ground_truth`, separate from the raw rows the categorizer sees. That separation is what makes the score possible.

```bash
# Rule-based pass (deterministic, local, no LLM).
moneybin --profile bob transactions categorize run

# LLM-assist for whatever's still uncategorized.
moneybin --profile bob transactions categorize assist

# Score: compare assigned categories against ground truth.
moneybin --profile bob db query "
  SELECT
    SUM(CASE WHEN ft.category = gt.expected_category THEN 1 ELSE 0 END) AS correct,
    SUM(CASE WHEN ft.category IS NULL THEN 1 ELSE 0 END) AS uncategorized,
    COUNT(*) AS total
  FROM core.fct_transactions ft
  JOIN prep.int_transactions__matched m
    ON m.transaction_id = ft.transaction_id
  JOIN synthetic.ground_truth gt
    ON gt.source_transaction_id = m.source_transaction_id
  WHERE gt.expected_category IS NOT NULL
"
```

- **The assist step.** `assist` never writes. It returns records with recognized PII patterns scrubbed, an LLM proposes categories, and a separate commit saves the ones you accept. See [Categorization](categorization.md).
- **Transfers.** They have `expected_category = NULL`, because a transfer is not a spending category. Filter them out with the `WHERE` clause above when scoring categorizer accuracy.
- **The bridge join.** `core.fct_transactions.transaction_id` is a gold key computed by the dedup/matching pipeline, not the generator's original ID. `synthetic.ground_truth.source_transaction_id` only survives through `prep.int_transactions__matched`, so the join bridges through that table.

This is the same join `moneybin`'s own categorization-accuracy evaluation uses (`tests/validation/evaluations/categorization.py`).

## Connect an AI client

The MCP surface works against a synthetic profile with no special configuration:

```bash
moneybin --profile bob mcp install --client claude-desktop
```

Every MCP tool returns the same shape it would against real data. A synthetic profile holds no real data, so an agent pointed at one cannot read any.

To point Claude Code, Codex, VS Code, or Gemini CLI at the profile instead, change the `--client` value. See `moneybin mcp install --help` for the supported clients.

## Generate and reset behavior

`moneybin synthetic` has two commands: `generate` writes a persona's rows, and `reset` wipes and regenerates them. This section covers behavior `--help` does not carry.

Every flag, its type, and its bounds are in the reference for [`generate`](../reference/cli/synthetic.md#moneybin-synthetic-generate) and [`reset`](../reference/cli/synthetic.md#moneybin-synthetic-reset), generated from the command tree.

### Generate

```bash
moneybin synthetic generate --persona <name> [--profile <name>] [--years <N>] [--seed <int>] [--skip-transform]
```

- **The target profile must already exist.** Run `moneybin profile create <name>` first. Against a missing profile the command exits 1, says the profile does not exist, and names that command.
- **It refuses to write into a profile that already holds imported data.** It exits 1 and points you at `synthetic reset`. If that profile holds your real data, pass `--profile <name>` with a new profile instead.
- **Omitting `--seed` picks a value in `1..9999`.** The completion receipt shows the chosen seed. Save it for reproducibility, or pass an explicit seed.

After raw rows are written, the command runs SQLMesh to materialize the staging, core, and reports models against the new data.

- **With `--skip-transform`,** it keeps just the raw write. This is an intentional successful raw-only generation, useful when you want to inspect the loader output before transformation.
- **If requested transforms fail after the raw write,** the receipt says that raw data was saved and the command exits nonzero. Reports may remain stale.

#### Write raw rows only

To stop after the raw write, pass `--skip-transform`. `basic` is the smaller build. It writes to the profile `alice`, so run `moneybin profile create alice --no-init-inbox` first:

```console
$ moneybin synthetic generate --persona basic --seed 42 --skip-transform
Generating synthetic data
Saving generated data
Generation complete
Profile:             alice
Persona:             basic
Seed:                42
History:             2023-01-01 through 2025-12-31
Accounts saved:      2
Transactions saved:  995
Ground-truth labels: 995
Transfer pairs:      36
Transforms:          Skipped by request
```

Raw-only generation succeeds but leaves reports unmaterialized. Omit `--skip-transform` when you need reports; the family receipt under [Quick start](#quick-start) is from a full transform.

### Reset

Reset wipes the synthetic rows from a profile and regenerates from scratch:

```bash
moneybin synthetic reset --persona <name> [--profile <name>] [--years <N>] [--seed <int>] [--yes] [--skip-transform]
```

To start over with a different seed or year count:

```bash
moneybin synthetic reset --persona family --seed 7 --years 5 --yes
```

- **Refuses to delete non-synthetic data.** It first checks that `synthetic.ground_truth` exists in the target profile. If ordinary imports created the profile rather than the generator, reset bails out and tells you to use `moneybin profile delete` instead.
- **Scopes deletes to synthetic rows.** Tables are filtered by `source_file LIKE 'synthetic://%'`, so a partially-synthetic profile (rare, but possible) keeps its real rows.
- **Confirms interactively** unless you pass `--yes`/`-y`.

## Where output lands

Synthetic data is written to the **same raw tables** as real imports. There is no separate "synthetic" data path.

```mermaid
flowchart LR
    YAML[persona YAML +<br/>merchant catalogs] --> Engine[GeneratorEngine]
    Engine --> Writer[SyntheticWriter]
    Writer --> RawOFX[raw.ofx_*]
    Writer --> RawTab[raw.tabular_*]
    Writer --> GT[synthetic.ground_truth]
    RawOFX --> SQLMesh[SQLMesh transforms]
    RawTab --> SQLMesh
    SQLMesh --> Core[core.* / reports.*]
```

Only two signals mark a row as coming from the generator:

- the `source_file` prefix (`synthetic://<persona>/<seed>/...`);
- for tabular rows, `source_origin = 'synthetic_<persona>'`.

| Table | Purpose |
|---|---|
| `raw.ofx_accounts` | Account metadata for OFX-routed accounts |
| `raw.ofx_balances` | Opening balance snapshots |
| `raw.ofx_transactions` | OFX-routed transactions (checking, savings) |
| `raw.tabular_accounts` | Account metadata for CSV-routed accounts |
| `raw.tabular_transactions` | CSV-routed transactions (credit cards) with running balance |
| `synthetic.ground_truth` | Per-transaction expected category and `transfer_pair_id` |

Unless `--skip-transform` is set, SQLMesh then builds `prep.*`, `core.*`, and `reports.*` from these raw rows just like a real import.

Two things the generator does not produce:

- **No Plaid pull semantics.** It writes directly to raw tables. It does not exercise the Plaid sync cursor, incremental-pull skip logic, or auth refresh flows; those paths are covered by mocks elsewhere.
- **No manual entries or rule training.** It produces raw transactions and ground truth. It does not seed `app.*` user-state tables (manual entries, custom rules, budgets).

### `synthetic.ground_truth` schema

The generator executes this DDL on demand, from `src/moneybin/sql/schema/synthetic_ground_truth.sql`:

```sql
-- Create synthetic schema on demand (not during normal init)
CREATE SCHEMA IF NOT EXISTS synthetic;

/* Known-correct labels for scoring categorization and transfer detection accuracy against synthetic data */
CREATE TABLE IF NOT EXISTS synthetic.ground_truth (
    source_transaction_id VARCHAR NOT NULL, -- Joins to raw/core transaction identity; primary key
    account_id VARCHAR NOT NULL, -- Synthetic source-system account ID; joins to raw account tables
    expected_category VARCHAR, -- Ground-truth category label; NULL for transfers
    transfer_pair_id VARCHAR, -- Non-NULL for transfer pairs; both sides share the same ID
    persona VARCHAR NOT NULL, -- Which persona generated this row
    seed INTEGER NOT NULL, -- Seed used for reproducibility
    generated_at TIMESTAMP NOT NULL, -- When this ground truth was produced
    PRIMARY KEY (source_transaction_id)
);
```

- **`source_transaction_id`** joins directly to `raw.ofx_transactions.source_transaction_id` and `raw.tabular_transactions.transaction_id`. Reaching `core.fct_transactions` requires the `prep.int_transactions__matched` bridge; see [Score the categorizer](#score-the-categorizer).
- **`expected_category`** uses the canonical category vocabulary, the same one the categorizer assigns into.
- **Transfers** have `expected_category = NULL` and a shared `transfer_pair_id` across the two legs.

## Persona defaults and behaviors

| Persona | Default profile | Accounts | Default years | Income shape |
|---|---|---|---|---|
| `basic` | `alice` | 1 checking, 1 credit card | 3 | Single biweekly salary, 3% annual raise |
| `family` | `bob` | 1 checking, 1 savings, 2 credit cards | 3 | Dual biweekly salaries |
| `freelancer` | `charlie` | 2 checking (personal + business), 1 credit card | 3 | Irregular client invoices + monthly retainer |
| `international` | `eve` | 5 checking, one each at a Dutch, British, Canadian, Emirati, and US bank | 2 | One local monthly stream per account, in that account's currency |

Account counts, types, and `years_default` come from the persona YAML files. Transaction volume is seed-dependent and printed by the build; see [Date range and volume](#date-range-and-volume).

Notable behaviors of `basic`:

- holiday shopping bump;
- weekend dining bias;
- statement-balance card payoff.

Notable behaviors of `family`:

- mortgage, 3 subscriptions, 2 card payments, and an automatic savings transfer;
- summer kids-activities bump;
- holiday grocery + shopping spike.

Notable behaviors of `freelancer`:

- quarterly IRS estimated tax (Jan/Apr/Jun/Sep);
- business-vs-personal account split;
- monthly owner draw.

Notable behaviors of `international`:

- five currencies (EUR, GBP, CAD, AED, USD);
- two monthly USD/EUR transfers with declared received amounts and no inferred rate;
- local merchants and cities per country;
- AED sits outside the FX provider's published set, so its rate is unavailable by construction.

### Add a persona or catalog

To add a new persona or expand a catalog, drop a YAML file and follow the existing schema; see [`CONTRIBUTING.md`](../../CONTRIBUTING.md).

- Persona definitions are YAML files under `src/moneybin/synthetic/data/personas/`; `family.yaml` is one to copy from.
- Merchant catalogs live in `src/moneybin/synthetic/data/merchants/`.

## Call the generator from Python

The contributor surface is `moneybin.synthetic`:

- **`GeneratorEngine`** (`engine.py`) produces the data as plain structures with no database access.
- **`SyntheticWriter`** (`writer.py`) persists a result to the active profile.

The package layout and the month-by-month generation pipeline are documented in [`testing-synthetic-data.md`](../specs/testing-synthetic-data.md).

For full scenario assertions against ground truth, use the YAML-driven scenario runner. It covers Tier 1 invariants, structural checks, and categorization scoring; see [`scenario-authoring.md`](scenario-authoring.md). It composes on top of the same `GeneratorEngine` + `SyntheticWriter` primitives and handles the `tmp_path` profile plumbing for you.

## Seed stability

Output is identical for the same persona and seed within a release, and not guaranteed across releases. Be deliberate about which scope you depend on.

**Within a release.** Same persona + same seed + same MoneyBin version → identical accounts, transactions, IDs, and ground truth.

- Account IDs are derived from the seed (`SYN00420001`, `SYN00420002`, …).
- Transaction IDs are assigned in stable sort order (`SYN0000000001`, …).
- Every distribution sample comes from a seeded RNG.

**Across releases.** No formal stability promise today. A refactor to a merchant catalog, persona YAML, or the generation algorithm can shift exact row counts and IDs. After upgrading MoneyBin, expect to re-record any pinned expected counts.

Practical implications for CI and regression tests:

- Pin both the seed **and** the MoneyBin version your expected counts were derived against.
- Prefer assertions on **shape** over assertions on exact row counts. Examples are counts ≥ N, distribution within tolerance, and every transfer having a paired counterpart.
- After a MoneyBin upgrade, re-run `synthetic reset && synthetic generate` and re-record any pinned values.

## Next steps

- [Scenario authoring](scenario-authoring.md) — assert against ground truth with the YAML-driven runner.
- [Multi-currency](multi-currency.md) — choose a home currency and read a report in one currency.

## About these transcripts

The examples were captured against an isolated synthetic profile at 80 columns. Every line carrying an absolute path is trimmed. So is the DuckDB initialization trace, which is transient. The trims per block:

- **`profile create`, four lines.** Two are the `Location:` label and the absolute path under it, above the closing fence. Two are SQLMesh `Target data object ... dropping it` lines above `Profile created`.
- **`synthetic generate --persona family`.** A third-party SQLMesh `FutureWarning` observed between progress and the receipt. The receipt itself is copied verbatim.
- **`reports net-worth-accounts`.** A blank line and three trailing next-step hints, which wrap onto five lines at this width.
- **The `source_origin` query.** The initialization trace.
- **The ground-truth count query.** The four-line privacy notice shown in the block before it, and the initialization trace.
