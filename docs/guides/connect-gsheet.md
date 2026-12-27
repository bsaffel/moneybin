<!-- Last reviewed: 2026-12-26 -->
# Connect a Google Sheet

Connect a Google Sheet once as a live data source, and every `moneybin refresh` re-pulls its current state. Additions, edits, and deletions all flow through. MoneyBin authenticates once via direct OAuth.

Tiller-style ledger sheets, with date, amount, description, and account columns, participate in the full matching and categorization pipeline. Any other sheet lands as queryable JSON with an auto-generated typed view.

## When to use it

Use Google Sheets sync when:

- You maintain a Tiller-style transaction sheet by hand and want it in MoneyBin without exporting CSVs.
- You have an arbitrary tabular sheet to query alongside your transactions in SQL or MCP. Examples are asset valuations, a subscription tracker, or a budget tab.
- You want changes in the sheet to reflect in MoneyBin within one `moneybin refresh` (`refresh_run` over MCP), without re-importing files.

This is not:

- **A two-way sync.** MoneyBin only reads from your sheet, under the `spreadsheets.readonly` OAuth scope. It never writes back. Exporting *to* a Google Sheet is a separate feature: see [`moneybin export`](../reference/cli/export.md).
- **An aggregator integration like Plaid.** MoneyBin's client speaks Google's API directly. There is no moneybin-sync mediation, and no third party ever sees your refresh token.
- **A schema designer.** You bring your sheet's shape; MoneyBin detects it. To restructure, edit the sheet and run `gsheet reconnect`.
- **A sheet creator.** MoneyBin provisions no sheets or templates; bring your own.

## 1. Authorize MoneyBin

You need MoneyBin installed and a [profile](profiles.md) created; [Getting started](getting-started.md) covers both. Authorize once per profile:

```bash
moneybin gsheet auth
```

This opens your browser to Google's OAuth consent screen using the **Desktop app** PKCE flow. If you skip this step, `gsheet connect` triggers `gsheet auth` automatically on first run.

No third party sees your refresh token. On consent it lands in your local `SecretStore` (keychain or passphrase-derived key), the same as every other MoneyBin secret.

- **Scope.** MoneyBin requests `https://www.googleapis.com/auth/spreadsheets.readonly` only. Write-scope is deferred to a future version (stable-ID write-back design).
- **Identity.** v1 supports a single Google identity per profile. Multi-identity support is deferred.
- **Client.** The shipped OAuth client needs no configuration. To use your own, see [Bring your own Google OAuth client](#bring-your-own-google-oauth-client-optional).

## 2. Connect a sheet

Pass the sheet's URL. If a ledger sheet has no account column, add `--new-account` or `--account`, described under [the `transactions` adapter](#transactions--integrated-path):

```bash
moneybin gsheet connect "https://docs.google.com/spreadsheets/d/1AbC.../edit#gid=0"
```

MoneyBin parses the spreadsheet ID and `gid` from the URL, then fetches the sheet's headers and a sample of rows. From those it decides which adapter to use:

- **High-confidence transactions match** → `transactions` adapter (the integrated path).
- **Low-confidence or arbitrary shape** → offers the `seed` adapter (the catch-all).
- **Medium-confidence** → you pick.

To skip auto-detection, pass `--adapter=transactions` or `--adapter=seed`.

The initial pull runs automatically. To check the connection, run `moneybin gsheet status`; [a sample of its output](#find-the-drifted-connection) is below.

## Example: a Tiller-style ledger, end to end

This sequence authorizes, connects a ledger sheet, refreshes, and reads a report:

```bash
# 1. Authenticate once
moneybin gsheet auth

# 2. Connect a Tiller-style ledger sheet
moneybin gsheet connect \
  "https://docs.google.com/spreadsheets/d/1AbC.../edit#gid=0" \
  --new-account "Joint Checking"

# 3. Confirm the detected column mapping (or pass --yes to auto-accept)

# 4. Initial pull runs automatically; subsequent pulls happen on every refresh
moneybin refresh

# 5. Query the result like any other source
moneybin reports cash-flow --from-month 2026-01
```

Step 3 has no command of its own. When detection is only medium-confidence, `gsheet connect` saves nothing and asks you to re-run it with `--yes`.

After step 2, rows move through the pipeline the same way OFX or CSV imports do:

1. They land in `raw.tabular_transactions`, with `source_origin = <connection_id>`.
2. They pass through the staging layer into `core.fct_transactions`.
3. They go through matching and categorization.

## Choose an adapter

Use `transactions` for a ledger and `seed` for everything else.

### `transactions` — integrated path

Best for Tiller, Tiller-style hand-maintained ledgers, and anything with date / amount / description / account columns.

Rows land in `raw.tabular_transactions` and participate in **all** downstream machinery: cross-source dedup, transfer detection, categorization rules, LLM-assist, and reports.

The column mapping is detected once at connect time, pinned, and reused on every pull. MoneyBin does not re-detect it unless [the sheet's structure drifts](#recover-from-drift).

**Account.** If the sheet doesn't carry an account column, one of these flags is required:

- `--new-account` names an account that does not exist yet.
- `--account` picks one that does, by name, handle or id.

**Amount sign.** `--sign` sets the convention: `negative_is_expense`, `negative_is_income` (inverted), or `split_debit_credit` (separate debit and credit columns).

- Pass it when MoneyBin can't derive the convention from the selected columns. One example is a column mapping that replaces the amount source MoneyBin auto-detected.
- When MoneyBin infers that the whole ledger is inverted (`negative_is_income`), it always requires an explicit `--sign` to confirm before it's saved.

### `seed` — catch-all

Best for anything else: asset valuations, a subscription tracker, a budget tab, scratch data you want SQL access to.

> [!WARNING]
> **Nothing in the generated view `raw.gsheet_<alias>` is masked.** You chose the sheet, so its cells come back as you typed them, an account number included. Through the `sql_query` MCP tool they reach your AI provider.

If the sheet's cells should not reach a model, leave it unconnected. If it is already connected, disconnect it with `moneybin gsheet disconnect <connection-id> --purge`. Find the ID with `moneybin gsheet list`. See [`sql_query` rules](sql-access.md#sql_query-rules-mcp-tool-and-moneybin-sql-query-cli).

To connect a sheet with this adapter, name the view with `--alias`:

```bash
moneybin gsheet connect "https://docs.google.com/spreadsheets/d/.../edit#gid=42" \
  --adapter=seed --alias=subscriptions
# Now queryable:
moneybin db query "SELECT * FROM raw.gsheet_subscriptions"
```

- **Storage.** Rows land in `raw.gsheet_seeds` as JSON, one row per sheet row.
- **Typed view.** An **auto-generated** view at `raw.gsheet_<alias>` exposes the rows with inferred column types (string, number, date). It is visible in `moneybin://schema`, an [MCP resource](mcp-server.md#make-the-first-calls).
- **Reading it.** Use `moneybin db query`, `db shell`, `moneybin sql query`, or the `sql_query` MCP tool. [Choose a query path](sql-access.md#choose-a-query-path) says when to use each.
- **Naming it.** `--alias=<slug>` names the generated view (required for the seed adapter; derived from sheet name if omitted).
- **Not in the pipeline.** Seed rows do **not** participate in matching, categorization, or reports. There is no schema contract beyond "rectangular tabular data."

Choose `seed` when:

- The sheet has no transaction-like shape, so you'd be force-fitting columns.
- The data is reference material rather than a transaction stream (asset prices, valuations, lookup tables).
- You want SQL/MCP access without committing the sheet to the canonical pipeline.

The `seed` adapter is the learn-from-usage path. Common shapes that show up here over time become candidates for future typed adapters. Examples are categories / budgets / AutoCat for Tiller, and asset valuations.

## How the live mirror works

Every `moneybin refresh` (or explicit `gsheet pull`) runs this per connection:

```mermaid
flowchart LR
    A[Fetch sheet content] --> B{Drift check<br/>headers + required<br/>columns populated?}
    B -->|Yes| C[Diff vs raw state]
    B -->|No| Z[Refuse pull,<br/>set drift state]
    C --> D[Insert new rows]
    C --> E[Update changed rows]
    C --> F[Soft-delete missing rows<br/>deleted_from_source_at = now]
    D --> G[Continue refresh<br/>match → transform → categorize → identity → rates]
    E --> G
    F --> G
```

The two commands differ by one step after the pull:

- **`moneybin refresh`** runs all five steps in the order match → transform → categorize → identity → rates.
- **`moneybin gsheet pull`** runs four of them, leaving out identity backfill. `rates` is included because a sheet can carry foreign-currency rows.

### Edits, deletions, and failures

- **Edits in the sheet update the matching MoneyBin row.** A stable-key heuristic identifies "this is the same row" across pulls. Edits don't create duplicate rows.
- **Deletions soft-delete.** A row removed from the sheet gets `deleted_from_source_at = NOW()` in `raw.tabular_transactions`. It disappears from reports by default but survives in the raw layer for audit.
- **Connections are isolated.** A failure on connection A (auth expired, sheet deleted, drift detected) doesn't block connection B's pull.

To inspect soft-deleted rows, use the connection's ID from `moneybin gsheet list`:

```sql
SELECT *
FROM raw.tabular_transactions
WHERE deleted_from_source_at IS NOT NULL
  AND source_origin = '<connection_id>'
ORDER BY deleted_from_source_at DESC;
```

### Google API quotas

A single pull of 30 connections reaches Google's per-user cap, and a connection Google keeps refusing waits for the next pull. Stagger pulls past that.

- **Google's limits.** Google allows 60 read requests per minute per user per Cloud project, under a 300-per-minute project ceiling.
- **MoneyBin's use.** Each pull issues two requests per connection: workbook metadata, then sheet values. MoneyBin does not throttle client-side.
- **When Google returns `429`.** MoneyBin retries with backoff, for 3 attempts total. The connection is then left in `rate_limited` state and the next pull picks it up.

## Recover from drift

When a sheet's structure drifts, MoneyBin **refuses the pull for that connection**. The refusal is intentional: silent re-mapping is the cause of most data-quality bugs in spreadsheet ETL. It exists so you never accidentally pull half-typed data into a shifted schema.

### What counts as drift

It depends on the adapter. A `transactions` connection pins a column mapping. The next pull detects drift when:

- you rename or remove a column MoneyBin has mapped; or
- the cells of a *required* column go mostly empty. Required means the date column, plus either the amount column or the debit/credit pair.

These are not drift on a `transactions` connection:

- **A mostly-blank optional column** like Description or Notes. This is normal and never trips it.
- **Adding a new column or reordering existing ones.** MoneyBin matches headers by set membership, not position, and ignores columns outside the pinned mapping.

A `seed` connection pins nothing. It regenerates its view on every pull, so renamed, added, and reordered columns are absorbed silently. Only a sheet with no header row at all refuses.

### Find the drifted connection

Run `moneybin gsheet status` and look for `status=drift_detected`. Whichever adapter it uses, a refused connection enters `drift_detected` state, and the rest of your connections keep pulling normally.

```bash
moneybin gsheet status
```

Will show something like:

```
abc123  status=healthy  adapter=seed  last_success=2026-07-24T14:32:00  failures=0
def456  status=drift_detected  adapter=transactions  last_success=2026-07-23T09:00:00  failures=1
   ! missing headers: ['description']
```

A requested `moneybin gsheet pull` that detects drift exits nonzero even when another connection completed. Scripts and agents can then inspect the receipt instead of treating the partial result as success.

### Reconnect it

Re-pin the mapping to the sheet's current structure:

```bash
moneybin gsheet reconnect def456
```

This re-runs detection and shows you the diff vs. the pinned mapping. On confirmation it updates the mapping and re-runs the pull.

## Disconnect a sheet

A soft disconnect, the default, stops pulling and keeps the raw data. `--purge` is a hard delete.

> [!WARNING]
> `--purge` removes the raw rows too. The delete cascades through the raw layer, and downstream `core.*` and `reports.*` reflect the removal on the next refresh.

```bash
# Soft disconnect — keeps raw data, stops pulling
moneybin gsheet disconnect abc123

# Hard delete — removes raw rows too
moneybin gsheet disconnect abc123 --purge --yes
```

Soft disconnect is reversible. The rows stay in `raw.tabular_transactions`, and `app.gsheet_connections` keeps the row at `status=disconnected`.

## The Google OAuth client

The shipped client works for reading a sheet with nothing to configure. Exporting *to* a sheet requires your own.

### Bring your own Google OAuth client (optional)

Register your own client when:

- **You export *to* a sheet.** The shipped client is registered read-only, and MoneyBin refuses to request write with it.
- **You want a private quota.** This is the main reason to bother. The numbers are in [Google API quotas](#google-api-quotas).
- **You would rather not trust MoneyBin's project identity** on the consent screen.

1. Register a **Desktop app** client in [Google Cloud Console](https://console.cloud.google.com/apis/credentials) with the Sheets API enabled.
2. Set both variables:

   ```bash
   export MONEYBIN_GSHEET__OAUTH_CLIENT_ID="<your-client-id>.apps.googleusercontent.com"
   export MONEYBIN_GSHEET__OAUTH_CLIENT_SECRET="<your-client-secret>"
   ```

3. Run `moneybin gsheet auth`, again if you had already authorized with the shipped client.

**Set both or neither.** A secret belongs to the client ID it was issued with. Setting only the secret leaves it paired with MoneyBin's embedded ID, which Google never issued it for. `gsheet auth` refuses that by name, rather than letting it fail at the token exchange after you have already consented.

**Export them where your scheduled runs will see them**, not just in your interactive shell. The [configuration reference](../reference/configuration.md) names the files MoneyBin also reads settings from. The refresh grant needs the same pair as the initial exchange. A `launchd`/`cron` `moneybin refresh` that starts without them fails once the cached access token ages out. That is roughly an hour after an authorization that looked fine.

**Switching clients means authorizing again**, in either direction. Google issues a refresh token to one specific client and will not honor it for another. MoneyBin therefore records which client obtained each grant and refuses to reuse it under a different one.

`gsheet auth` reports such a grant as unauthorized and walks you through consent again. Otherwise it would report success, then fail an hour later when the cached access token ages out and the refresh is rejected.

### Why MoneyBin ships a client secret

MoneyBin ships a public client ID *and* the client secret Google issued for it, so `gsheet auth` works on a fresh install. That is a deliberate choice, and worth understanding before you decide whether to keep it.

**Google's Desktop clients require both halves.** The secret is needed to exchange the authorization code for a token even under PKCE. Only Android, iOS and Chrome clients are exempt: they bind to a signing certificate, and desktop has no equivalent attestation.

Google's [OAuth for installed apps](https://developers.google.com/identity/protocols/oauth2/native-app) documentation puts the exemption exactly there. The `client_secret` is "not applicable to requests from clients registered as Android, iOS, or Chrome applications."

**A shipped secret is not a confidential secret.** This is the settled position for installed apps, not a MoneyBin shortcut. [RFC 8252 §8.5](https://datatracker.ietf.org/doc/html/rfc8252#section-8.5) puts it plainly:

> Secrets that are statically included as part of an app distributed to multiple users should not be treated as confidential secrets, as one user may inspect their copy and learn the shared secret.

The same section adds that it is "NOT RECOMMENDED for authorization servers to require client authentication of public native apps clients using a shared secret." Google says the same of its own flow: "it is assumed that these apps cannot keep secrets."

PKCE and the loopback redirect are what carry the security. The client ID and secret identify the app; they do not authenticate you.

**The alternative was worse.** A wheel carries no dotenv. With a user-supplied secret, every `pip install` begins with registering a Desktop client in the Google Cloud Console. That is the 15 minutes of setup this connector chose OAuth to avoid in the first place.

### What the shared client costs

The shared client carries MoneyBin's name, stays read-only, and shares one quota.

**The consent screen carries MoneyBin's name.** Anyone holding the credential can render one, though that is further from a working phish than it sounds:

- **A mailed consent link** delivers the code to the victim's own machine, not the sender's. Google delivers the code only to a redirect URI registered for the client. A Desktop client may register only loopback (`http://127.0.0.1:port`) or a custom scheme.
- **The manual copy/paste flow** once let a remote attacker collect a code. It has been [blocked for every client](https://developers.google.com/identity/protocols/oauth2/resources/oob-migration) since January 2023, explicitly because it "poses a remote phishing risk".
- **What remains** is a malicious app you install and run yourself. An attacker already running code on your machine can read the stored refresh token directly. The shipped credential adds nothing to their reach.

**MoneyBin never requests write access with this client.** Its consent screen declares `spreadsheets.readonly` and nothing else, which keeps a warning signal alive. Google shows an [unverified-app warning](https://support.google.com/cloud/answer/7454865) whenever an app requests a sensitive scope its consent screen does not declare. So a screen carrying MoneyBin's name that asks to *edit* your spreadsheets is never a legitimate one.

That costs something real: exporting *to* a Google Sheet needs [your own client](#bring-your-own-google-oauth-client-optional). Requesting write here would declare the scope on the shared screen and spend the signal for everyone.

**The API quota is shared.** Google meters the Sheets API [per Cloud project](https://developers.google.com/workspace/sheets/api/limits) at 300 read requests per minute. A separate cap allows 60 per minute per user per project. The per-user cap stops any one user monopolizing it, but the project ceiling is genuinely shared.

**The shared client is a starting point, not a permanent foundation.** rclone is the most-cited precedent for this pattern. It now tells its users that "the shared client_id is being retired and will stop working during 2026" ([rclone Google Drive docs](https://rclone.org/drive/)). If you get throttled, or would rather not trust MoneyBin's project identity on the consent screen, bring your own client.

## Why the command is `connect`, not `link`

Google Sheets uses `connect` because MoneyBin reaches the sheet by direct OAuth. `link` is for connections a third-party aggregator mediates.

MoneyBin has two verbs for "establish a relationship with an external data source". The verb predicts the trust model, so you should never need a qualifier to know which is which.

- **`sync_link`** (Plaid, future SimpleFIN/MX) is for *mediated* third-party financial aggregators. Credentials are server-held; the client never speaks the bank's API directly.
- **`gsheet_connect`** is *direct* OAuth to data the user owns. Tokens live in the local `SecretStore`, with no server mediation.

Google Sheets is the first entry in the `connect-*` family. Future siblings (Airtable, Smartsheet, Notion) share the same lifecycle. Future direct-storage connectors remain unnamed until bounded-registry admission.

Full rationale: [`.claude/rules/surface-design.md`](../../.claude/rules/surface-design.md) verb vocabulary.

## CLI commands

| Command | Purpose |
|---------|---------|
| `moneybin gsheet auth` | One-time OAuth (interactive browser flow). |
| `moneybin gsheet connect <url>` | Connect a sheet; runs detection + initial pull. |
| `moneybin gsheet pull [<id>]` | Pull one connection or all healthy connections. |
| `moneybin gsheet list` | List all connections with status. |
| `moneybin gsheet status [<id>]` | Detailed status — pinned mapping, drift detail, recent pulls. |
| `moneybin gsheet reconnect <id>` | Re-detect after drift; update the pinned mapping. |
| `moneybin gsheet disconnect <id>` | Soft disconnect by default; `--purge` for hard delete. |

Full spec coverage: [`connect-gsheet.md`](../specs/connect-gsheet.md) §CLI Interface.

## MCP tools

An AI client connected over [MCP](mcp-server.md) reaches the same outcomes as the CLI through these four standard tools. All calls return the standard `ResponseEnvelope`.

| Tool | Purpose |
|------|---------|
| `gsheet_connect` | Authenticate, connect a sheet, or re-establish a drifted connection with `connection_id=...`. |
| `gsheet_pull` | Pull one or all healthy connections. |
| `gsheet` | List connections (`view='connections'`) or inspect their health (`view='status'`). |
| `gsheet_disconnect` | Set a connection disconnected, or use the explicitly confirmed absent state to purge it. |

`gsheet_connect` covers authentication, new connections, and reconnects. Two responses point to it:

- **Drift** responses populate `actions[]` with a `gsheet_connect(connection_id=...)` hint.
- **Auth-expired** responses direct callers to `gsheet_connect(force_reauth=true)`.

## Next steps

- [SQL access guide](sql-access.md) — querying the `raw.gsheet_*` tables and views directly.
- [Data import guide](data-import.md) — broader ingestion patterns (CSV, OFX, Plaid sync). The [data pipeline guide](data-pipeline.md) covers how `raw` → `prep` → `core` → `reports` works downstream of the connector.
- [`connect-gsheet.md`](../specs/connect-gsheet.md) — full feature spec (architecture, data model, OAuth flow, drift semantics, adapter contract).
