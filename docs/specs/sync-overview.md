# Sync — Overview

> Last updated: 2026-12-22 — reconcile Phase 2 scheduling implementation with ADR-017 and the in-progress [Client-owned sync encryption](sync-client-encryption.md) delivery protocol
> Status: In-progress — umbrella doc for the sync initiative. Phase 1 shipped in [`sync-plaid.md`](sync-plaid.md) (PR #151 added the post-pull refresh umbrella; PR #160 made `MONEYBIN_PROFILE` honored from non-CLI SQLMesh entry points). Phase 2 desktop-session scheduling is implemented in this PR, with native lifecycle acceptance pending (MB-291). Phases 3-4 require protocol design under ADR-017. All older encryption mechanism sketches in this document are historical, not selected contracts.
> Companions: [`privacy-and-ai-trust.md`](privacy-and-ai-trust.md) (AI data flow governance, consent model), [`matching-overview.md`](matching-overview.md) (peer initiative, dedup of synced data), [`moneybin-mcp.md`](moneybin-mcp.md) (MCP tool conventions), `CLAUDE.md` "Architecture: Data Layers"
> Server contract: the moneybin-sync HTTP API is the authoritative integration surface. Endpoint shapes are restated inline where this spec depends on them; cross-repo paths intentionally omitted to keep this doc self-contained.
> Replaces: `plaid-integration.md` (removed in #28) and `sync-client-integration.md` (moved to `archived/`)

## Purpose

Sync is MoneyBin's framework for pulling financial data from external providers (banks, brokerages, aggregators) through moneybin-sync. This doc is the umbrella: it defines the client-side interaction model, infrastructure, CLI/MCP surface, error handling, and the contract for plugging in new providers. [ADR-017](../decisions/017-client-owned-encryption-and-recovery.md) governs accepted encryption custody and recovery principles. Provider-specific design and implementation details live in the child specs it points to.

## Vision

> **Connect your bank, pull your data, keep it local.** The broker handles readable provider data during processing. The client-owned encryption target protects stored financial content; it does not remove that processing trust boundary.

Three commitments, in order:

1. **Provider-agnostic framework.** The client speaks a single protocol: authenticate with moneybin-sync, connect an institution, pull data, load into DuckDB. The server handles provider-specific API calls (Plaid, SimpleFIN, MX). The broker owns upstream requests and credentials; the client consumes the negotiated provider-tagged response for provider-native Raw ingestion.
2. **Provider-specific raw schemas.** Each provider gets its own raw tables that preserve the provider's native data shape. No generic "sync schema" that forces every provider into a least-common-denominator format. The data warehouse layers (prep → core) handle homogenization through staging views and `UNION ALL`.
3. **Client-owned stored-data encryption.** Current broker contracts use JSON over TLS and encryption at rest; the broker can read credentials and financial payloads during processing. Broker envelope `contract_version=2` adds provider batches and acknowledgement semantics, not client-owned encryption. Local database encryption, sync delivery keys, and device authorization have separate responsibilities under ADR-017. A concrete protocol and its security evidence must establish those protections before release.

## Target users

Sync is the bridge between MoneyBin's power-user core and mainstream usability:

- **Trackers** (broadest appeal) — "just connect my bank" is the expected onboarding for anyone coming from Mint, YNAB, or Monarch. Sync eliminates the file-export friction that limits adoption.
- **Power users** — CLI-driven sync with scheduling, per-institution control, and `--output json` for scripting.
- **Budgeters** — automated nightly sync means budget tracking always has current data without manual imports.
- **Wealth managers** — Plaid Investments syncs holdings, positions, and investment transactions alongside cash transactions.

## Scope boundary

### What this spec defines (client-side)

- The provider-agnostic interaction model (authenticate → connect → pull → decrypt → load → transform)
- Client infrastructure: `SyncClient`, connection health tracking, provider extractors
- CLI namespace (`moneybin sync *`) and MCP tools
- Historical encryption sketch, superseded in principle by ADR-017
- Error handling and recovery patterns
- The contract new providers must satisfy to plug into the framework
- Schedule management for automated sync

### What this spec does NOT define (server-side)

- How the server talks to Plaid, SimpleFIN, MX, or any other aggregator
- Server-side token encryption, job orchestration, TTL stores
- Auth0 configuration details (server proxies auth; client calls `/auth/*`)
- Plaid Link implementation, webhook handling, cursor management

Server behavior is documented in the moneybin-sync project. The client treats the server as opaque — it consumes the API contract, nothing more, and endpoint shapes are restated inline in this spec where the client depends on them.

### What this spec does NOT define (provider-specific)

- Raw table schemas for individual providers
- Provider-specific error codes and re-auth flows
- Staging views and core model integration per provider
- Provider-specific testing strategies (e.g., Plaid Sandbox)

These live in provider child specs: [`sync-plaid.md`](sync-plaid.md) (first provider), [SimpleFIN](sync-simplefin.md) (in-progress), future `sync-mx.md`, etc.

---

## Interaction model

The sync lifecycle has five phases. Every provider follows the same sequence — provider-specific behavior is encapsulated behind the server's API.

```mermaid
sequenceDiagram
    actor User
    participant CLI as moneybin CLI
    participant Server as moneybin-sync
    participant Provider as Provider API<br/>(Plaid, SimpleFIN, etc.)
    participant DB as Local DuckDB

    Note over User,DB: Phase 1: Authenticate
    User->>CLI: moneybin sync login
    CLI->>Server: POST /auth/device/code
    Server-->>CLI: device_code, user_code, verification_uri
    CLI->>User: Visit URL, enter code
    User->>Server: Authorize in browser
    CLI->>Server: POST /auth/device/token (poll)
    Server-->>CLI: JWT + refresh token
    CLI->>CLI: Store JWT in OS keychain

    Note over User,DB: Phase 2: Link
    User->>CLI: moneybin sync link
    CLI->>Server: POST /sync/link/initiate
    Server-->>CLI: session_id, link_url, link_type, expiration
    CLI->>User: Open provider UI in browser
    User->>Server: Complete connection in browser
    CLI->>Server: GET /sync/link/status?session_id=...
    Server-->>CLI: status=linked, provider_item_id, institution_name

    Note over User,DB: Phase 3: Pull
    User->>CLI: moneybin sync pull
    CLI->>Server: POST /sync/trigger
    Server->>Provider: Fetch transactions
    Server-->>CLI: job_id, status, transaction_count

    Note over User,DB: Phase 4: Decrypt (v2 — designed, not yet implemented)
    CLI->>Server: GET /sync/data
    Server-->>CLI: Encrypted payload (v2) or plain JSON (v1), metadata.institutions
    CLI->>CLI: Decrypt with private key (v2) or parse directly (v1)

    Note over User,DB: Phase 5: Load & Transform
    CLI->>DB: Provider extractor → raw.{provider}_* tables
    CLI->>DB: Handle removed transactions
    CLI->>Server: POST /sync/ack (best effort)
    CLI->>DB: refresh cascade: SQLMesh apply → prep → core, then match, categorize, identity, rates
    CLI->>User: Summary: N transactions from M institutions
```

### Phase 1: Authenticate

- Login needs a server address first. It comes from configuration (see [Server address](#server-address)) or is supplied at login and saved to the active profile.
- Client calls `POST /auth/device/code`. Cloud login displays the verification URL and user code.
- For local pairing, the broker advertises `/auth/device/pending`. The client sends the secret device code and profile ID to the configured broker in the first token poll. Only HTTP 202 with `{"status":"pending"}` permits showing the temporary user code. This step cannot accept tokens.
- Run `moneybin-sync approve-device` on the broker, enter that user code and verify the profile. Approval survives restarts until revocation. The CLI continues polling. In MCP, call `sync_status` with the returned `auth_session_id` after approval. Neither path requires a browser.
- Client polls `POST /auth/device/token` until authorized, respecting `slow_down` backoff per RFC 8628 §3.5.
- JWT and refresh token are stored in the OS keychain through `SecretStore`. Login and refresh require writable keychain storage.
- The broker exchanges a refresh token when the JWT expires.
- One-time setup; subsequent commands use the stored token silently.

### Phase 2: Link

- Client calls `POST /sync/link/initiate` with `provider` and optional `provider_item_id` / `return_to`, receiving `session_id`, `link_url`, `link_type`, and `expiration`.
- The client presents `link_url`; the server owns the provider interaction.
- Client reads `GET /sync/link/status?session_id=...`, which returns `pending`, `linked`, or `failed` plus the session expiration. A linked response carries `provider_item_id` and may carry `institution_name`; a failed response carries `error`.
- Text-mode CLI may wait for a terminal status. MCP returns the session and later checks it with `sync_status(session_id=...)`; JSON CLI uses `moneybin sync link-status` after the user completes the browser flow.

### Phase 3: Pull

- Client calls `POST /sync/trigger`, optionally scoped to a single institution via `provider_item_id`.
- `--force` flag passes `reset_cursor: true` for full re-fetch of all available history.
- The endpoint waits for server-side completion and returns `job_id`, `status`, and `transaction_count`. The client requires `status="completed"` before it reads the payload.
- Per-institution outcomes are in `GET /sync/data` at `metadata.institutions`; some may succeed while others fail. The client handles partial success (see [Error handling](#error-handling--recovery)).

### Phase 4: Decrypt

The current baseline returns JSON over HTTPS and encrypts the local DuckDB
database. The broker has read access during provider processing.

Client-owned delivery encryption must follow ADR-017 and a separately reviewed
sync API contract. The former public-key registration and `application/age`
auto-negotiation sketch is unselected; server readiness alone does not activate
an approved client protocol. Compatibility and refusal behavior must be
explicit, including how a client prevents an unintended plaintext downgrade.

### Phase 5: Load & Transform

- Client downloads JSON via `GET /sync/data`.
- Provider-specific extractor parses JSON into provider-specific raw tables (e.g., `raw.plaid_*` for Plaid).
- Extractor handles provider-specific semantics (e.g., Plaid's `removed_transactions` — deletes from raw).
- After the raw writes are durable, client calls `POST /sync/ack` before transforming. Ack is best-effort: a failure is logged without failing the pull, leaving the broker cursor unadvanced so the next pull re-delivers a loss-free, deduplicated payload.
- Runs the refresh cascade, the same steps `moneybin refresh` runs: the SQLMesh apply (its `transform` step) propagates the raw rows through staging → core, and the matching, categorization, identity-resolution, and rate-backfill steps run over the result.
- Connection health remains server-authoritative and is read through `GET /institutions`.

---

## Client infrastructure

### SyncClient

`src/moneybin/connectors/sync_client.py` — the single HTTP client for all server communication. Provider-agnostic: it speaks the server's API contract, not any provider's API.

**Methods** (map 1:1 to the interaction model phases):

| Method | API call | Purpose |
|---|---|---|
| `login()` | `POST /auth/device/code`, `POST /auth/device/token` | Device Authorization Flow |
| `logout()` | Local only | Clear stored credentials |
| `initiate_link()` | `POST /sync/link/initiate` | Start a Link session and return its URL |
| `get_link_status()` | `GET /sync/link/status` | Read one Link-session status |
| `poll_link_status()` | `GET /sync/link/status` | Wait for a terminal Link-session status |
| `disconnect(institution_id)` | `DELETE /institutions/:id` | Remove an institution |
| `trigger_sync(provider_item_id, reset_cursor)` | `POST /sync/trigger` | Run a sync job server-side |
| `get_data(job_id)` | `GET /sync/data` | Fetch sync payload |
| `ack(job_id)` | `POST /sync/ack` | Confirm durable loading and advance the server cursor |
| `list_institutions()` | `GET /institutions` | Connected institutions and health |

**Auth handling:**

- JWT and refresh token are stored through `SecretStore`, preserving the `moneybin-sync` service and opaque profile-ID usernames.
- No new plaintext token files are written. A legacy `~/.moneybin/.sync_token-<profile_id>` records no issuing server, so it is never imported or presented: reading credentials for that exact profile removes it, and the profile logs in again (see [Server address](#server-address) → Changing it). Existing keychain credentials are authoritative. Never touch an unscoped legacy file from a named profile.
- Headless sync requires a working OS keychain (for example Linux Secret Service); an unavailable or locked backend produces an actionable error. Database environment-key injection does not provide storage for rotating sync tokens.
- `Authorization: Bearer {token}` header on all authenticated requests.
- Automatic refresh via refresh token when JWT expires (transparent to callers).
- A timeout or temporary broker failure retains both tokens for retry. A 401 from refresh or the retried request clears only the rejected pair. A concurrent login takes precedence over a delayed response.
- One refresh exchange runs at a time per profile in a MoneyBin home. Both key and ordinary requests recheck the stored pair before refreshing. Login and logout can proceed during the exchange.
- Logout removes only the selected sync identity's credentials. A named profile never deletes unscoped legacy credentials or another profile's token file.
- Same storage pattern as the DB encryption key (`privacy-data-protection.md`).

**Configuration:**

- `SyncConfig` in `src/moneybin/config.py` (already exists): `server_url`, request timeouts, polling intervals.
- Env vars: `MONEYBIN_SYNC__SERVER_URL`, `MONEYBIN_SYNC__TIMEOUT`, etc. (`MONEYBIN_` prefix with `__` nesting per `CLAUDE.md`).

#### Server address

`sync.server_url` names the moneybin-sync server a profile talks to. The browser
is sent there to authenticate and bank linking runs through it, so the address
is a trust anchor: a wrong one is a phishing page, and a changed one must never
inherit the old server's credentials.

**Where it comes from.** Settings resolve the first source that supplies a
value:

| Priority | Source | Use |
|---|---|---|
| 1 | `MONEYBIN_SYNC__SERVER_URL` in the process environment | Override for CI, scripts, and development |
| 2 | The same key in `<home>/.env.<profile>` or `<home>/.env` | Operator-managed override file |
| 3 | `sync.server_url` in the profile's `config.yaml` | Where login saves it; the ordinary case |
| 4 | Built-in default | Unset today. Becomes MoneyBin's hosted address when hosted sync ships, which makes login need no address at all |

The profile `config.yaml` is a settings source for every setting, not only this
one (see `moneybin-cli.md` → Profile config).

**The offered address.** With nothing configured, login offers
`http://127.0.0.1:8000`, where moneybin-sync's compose file publishes the
server. It is offered, never assumed: the CLI prompt shows it as the default
answer, and the MCP confirmation names it and asks the user to decline unless
they run the server on this machine. An accepted offer is saved like a typed
address, so a later change to the offer, such as the hosted address, never
moves a profile that already chose. A silent built-in default was rejected for
four reasons: it would skip the MCP confirmation entirely, it would never be
saved and so would move with the next release, port 8000 is commonly held by
another development server, and a user with no local server gains nothing from
it.

**Saving it.** Login is the one place an address is saved, on either surface.
The address is written to the active profile's `config.yaml` only after the
server at that address answers `POST /auth/device/code` with a valid challenge,
so a typo or an unreachable host is never saved. A host that answers with
anything else, such as another web server's 404, is refused with
`mutation_invalid_input` rather than an unclassified HTTP error. A 5xx is the
right server failing rather than the wrong one, so it is reported as
unreachable and the address can be retried unchanged.

The MCP path plans the save, shows the prompt, then plans again and verifies
the result against what the person approved before saving, because the CLI can
save another address while the prompt is open. Each plan reloads settings
rather than reading the server's cached copy: a long-running MCP server would
otherwise treat an address the CLI has since replaced as unchanged and skip
the prompt.

**Changing it.** A token or device code issued by one server is never sent to
another. Two mechanisms hold that, because login is only one of five ways the
address can change (login, `profile set`, a hand edit, a dotenv, the
environment):

- *At save.* Login clears the profile's stored tokens and pending device-login
  sessions before it writes a new address — whether or not an address was
  saved before, since credentials can outlive one that came from the
  environment.
- *At use.* Each stored token pair and each pending device-login session
  records the server that issued it. A client bound to a different address
  treats the pair as absent and refuses to poll the session. The pair is kept,
  so an override that points elsewhere for one run does not sign the profile
  out of its own server. A pair or session stored before issuers were
  recorded counts as absent for every server, and a legacy plaintext token
  file is removed rather than imported. The address may have changed since
  either was written, and binding it to whichever server reads it first would
  send it to that server. The cost is one `moneybin sync login` after
  upgrading.

**When an override is in force.** If source 1 or 2 supplies the address and
login is asked to save a different one, login refuses and names the variable:
the saved value would be shadowed and the next command would silently talk to
the overriding server. Login asks the sources themselves whether they supply
the key, so an override equal to the saved address, or set to the empty
string, still counts.

**Order of clearing and saving.** Credentials are cleared before the new
address is written. If the write then fails, the profile is signed out and
still names its old server, which fails safe: logging in again recovers it.
The issuer binding already keeps the old pair from the new server; clearing
removes credentials the profile has stopped using.

**Shape.** `http` or `https` with a host; no credentials, query, or fragment.
Scheme and host are lowercased and a default port (80, 443) is dropped, so one
server has one spelling; a second spelling would read as a replacement and
sign the profile out of the server it already uses.
Plain `http` to a host other than loopback is accepted, because a self-hosted
server on a home network is a supported setup, and the prompt that saves it
says the connection is unencrypted.

**Observability.** `moneybin_sync_server_address_outcomes_total{surface, outcome}`
counts each attempt to save an address: `saved`, `replaced`, `unreachable`,
`rejected` (it answered, but not with a device code), `declined`,
`timed_out` (the prompt was shown and nobody answered), `prompt_unavailable`,
`override_conflict`. The address itself is
never a label.

**When it is missing.** Every sync operation other than login fails with the code
`sync_server_not_configured` and a hint naming
`moneybin sync login --server <url>`. The message never tells a user to set an
environment variable.

**Response models** (Pydantic):

All server responses are typed with Pydantic models: `AuthToken`,
`LinkInitiateResponse`, `LinkStatusResponse`, `SyncDataResponse`, and
`ConnectedInstitution`. Field constraints enforce validation at the system boundary per `.claude/rules/security.md`.

### Connection health

moneybin-sync owns the live connection set and its health. `SyncClient` reads
`GET /institutions`; `SyncService.list_connections()` maps that response to
the status view and its actionable guidance. `moneybin sync status` and
`sync_status` therefore read current server state, not a local cache.

`app.sync_connections` is not implemented in the shipped client and is not a
current requirement of this spec. A future local mirror would need its own
contract before it can become an implementation plan.

### Provider-specific extractors

Each provider owns an extractor package that translates server JSON to raw DuckDB tables:

| Responsibility | Where it lives |
|---|---|
| Raw table DDL | `src/moneybin/extractors/{provider}/schema/raw_{provider}_*.sql` |
| JSON → raw table loading | `src/moneybin/extractors/{provider}/extractor.py` |
| Provider-specific semantics | Extractor class (sign conventions, removed records, etc.) |
| Staging views | `src/moneybin/sqlmesh/models/prep/stg_{provider}__*.sql` |
| Core integration | New CTEs + `UNION ALL` in `src/moneybin/sqlmesh/models/core/` |

The `SyncClient` doesn't know about raw tables or DuckDB. The extractor doesn't know about HTTP. Clean separation — each component is testable independently.

**Loading pattern:** Provider extractors validate the response, build typed Polars DataFrames, and write through `Database.ingest_dataframe()` (Polars → Arrow → DuckDB). All writes use the encrypted `Database` connection.

---

## CLI surface

All sync commands live under the `moneybin sync` subgroup. This namespace maps to the paid sync tier — users without a server subscription never see or need these commands.

### Core workflow commands

| Command | Description |
|---|---|
| `moneybin sync login [--server URL]` | Authenticate with moneybin-sync via Device Authorization Flow. With no server address configured, a terminal session is asked for one; `--server` supplies it without a prompt. Either way the address is saved to the active profile once the server answers |
| `moneybin sync logout` | Clear stored JWT from keychain/file |
| `moneybin sync link` | Link a bank account — text output waits for completion; JSON returns the Link session and URL |
| `moneybin sync link-status --session-id ID` | Read a Link session's current state after a nonblocking JSON link |
| `moneybin sync disconnect --institution NAME \| --provider-item-id ID \| --connection-id ID [--purge]` | Remove one connection (resolves name or exact item id → id via `GET /institutions`); `--provider-item-id` targets one connection when an institution has more than one (e.g. after a relink). Local rows are kept by default. Purge is supported only for Plaid; SimpleFIN purge is refused before disconnect or local mutation. `--purge` previews, then also deletes every row the item pulled (`raw.plaid_*` and its `raw.security_prices` observations, scoped by `source_origin`), reverses the item's accepted `app.account_links`, and rejects pending merge proposals that only its accounts still describe; with `--provider-item-id` it also reaches an item the server no longer lists, which is the orphan a plain disconnect leaves behind (the server still has to answer: the by-item lookup asks it first, and an unreachable server fails the plan before any local row is read). The server call runs first, so a remote failure changes nothing and a local failure before the delete commits leaves a re-runnable orphan, with the error naming the `provider_item_id` to re-run with. Once the delete commits, purge restates the materialized models the deleted rows feed; a warehouse that was never built has nothing to restate. If the rebuild fails, the purge remains committed and the error names `moneybin refresh` as the recovery step |
| `moneybin sync pull [--force] [--institution NAME]` | Pull bank data: trigger a server-completed sync, download, load, transform |
| `moneybin sync status` | Show connected institutions, last sync times, health, errors with actionable guidance |

### Schedule management

**Design status: approved; implementation in progress (MB-291).** The following is the
Phase 2 contract, not a description of shipped commands. It replaces this
spec's earlier Linux cron proposal. Scheduling remains CLI-only.

| Command | Description |
|---|---|
| `moneybin sync schedule set --time HH:MM` | Install or update the selected profile's daily desktop-session job |
| `moneybin sync schedule show` | Show configured time, scheduler state, nominal next run, and latest attempt outcome |
| `moneybin sync schedule remove` | Disable and remove only the selected profile's owned job and scheduling state |

#### User contract

- macOS uses a user LaunchAgent in the graphical login session. Linux uses a
  systemd user timer and service bound to `graphical-session.target`. A Linux
  desktop without that session lifecycle is unsupported with an actionable
  refusal. Installation never enables lingering, installs a system service,
  adds cron fallback, or changes authentication policy.
- Linux requires systemd 232 or later, the first release whose
  `systemctl is-enabled --full` lists installation targets. Ownership needs
  that list: the graphical-session symlink alone cannot show that `disable`
  would leave unrelated installation links alone, so bare `enabled` output is
  refused. On an older manager `set` fails its final verification and rolls
  back; it never adopts the registration.
- A locked screen is still a logged-in session. Logout stops the owned job;
  lock, sleep, network availability, and credential availability are distinct
  conditions. Credential-store refusal always prevents authenticated work.
- The daily time follows the computer's local wall clock. The OS owns calendar
  triggering, including daylight-saving and clock changes. A terminal's `TZ`
  never reaches the native scheduler, so it is not used; output names the
  computer's zone in full and warns when a different `TZ` is ignored. The displayed next
  run is nominal, not a promise that the machine, session, network, or secrets
  will be available at that instant.
- Missed occurrences coalesce into one attempt after the session becomes
  eligible. The schedule does not wake the computer or replay every missed day.
  Installing or changing a schedule starts a new interval from installation;
  it does not sync retroactively. Setting identical configuration preserves
  the previous interval and attempt record.
- A failed attempt is consumed. Authentication failure, offline operation,
  writer contention, interruption, and incomplete refresh remain visible
  failures. There is no automatic retry loop; the next daily occurrence or a
  manual `sync pull` is the next opportunity. Manual pulls do not advance the
  scheduler's attempt record.

#### Native scheduling and the catch-up gap

The OS waits for time and manages process lifetime. MoneyBin has no persistent
scheduler process and no polling loop. A short scheduled entry point delegates
the actual work to the existing `sync pull` command with its normal validation,
credentials, writer lock, ingestion, refresh, and completion semantics.

On Linux, `OnCalendar` supplies the daily trigger and `Persistent=true`
coalesces missed triggers when the timer becomes active. Both timer and service
must stop with the graphical session and refuse activation without it; they
must not pull that session target into existence. This is stronger than merely
running a timer in a user manager that may outlive logout. Keep `WakeSystem`
disabled and use one service instance per owned job.

Linux unit files use an absolute `XDG_CONFIG_HOME` when configured, otherwise
`~/.config`; empty or relative values use that default. Preserve the selected
configuration root through native commands and scheduled child processes.
The desktop user manager must use the same unit location. Verify loaded paths
and exact persistent registration after installation; activity alone is not
success, and a location mismatch must not adopt or remove unrelated jobs.

On macOS, `StartCalendarInterval` already coalesces triggers missed during
sleep. It does not supply persistent catch-up across unloaded login sessions
or shutdown. A login/load trigger therefore invokes a small due-check, using
the configured daily time and the last scheduled-attempt record. Login and
calendar triggers share the same claim path. A login before any occurrence is
due exits without sync. Repeated login or simultaneous triggers cannot claim
the same occurrence again. Use `RunAtLoad` only for this short check, without
`KeepAlive` or repeated launch retries.

The macOS due-check evaluates elapsed occurrences since installation or the
last claim; it does not use financial data or the latest successful pull to
infer whether a launch was missed. Repeated wall-clock times must not create
two automatic attempts for one daily occurrence. Nonexistent times follow the
native scheduler's calendar behavior rather than a new cross-platform DST
guarantee; tests and user documentation must state that behavior explicitly.

#### Profile binding and local state

An owned job is identified by a deterministic digest of the canonical absolute
MoneyBin home and normalized profile name. Store the complete binding in its
owned metadata and verify it before use; a digest match alone is insufficient.
Two homes with the same profile name must remain independent.

Generated invocations pin the absolute executable, absolute `--home`, and
explicit `--profile`. Reuse the installed-versus-checkout launch-resolution
precedent used by MCP installation. An installed job binds either Homebrew's
`opt/moneybin` launcher, which survives an upgrade, or the existing console
entrypoint in the current persistent uv tool environment, verified through uv's
tool directory and the loaded installation. It never resolves a package through
`uv tool run` at execution time. Cache-only and unrecognized environments refuse
scheduling; checkout jobs retain their canonical offline launch shape.
Use argument arrays and each OS's native
escaping, never a shell command assembled from profile or path input. Reject
ephemeral or unresolved launch locations before changing any job. Current
persisted profile configuration is read on each real sync; the job does not
copy MoneyBin shell configuration overrides or environment secrets. Only validated
nonsecret stock-store addressing selectors are captured in the job binding.

Schedule metadata lives under the configured MoneyBin home, separately from
the encrypted database, so inspection and removal need no database key. Paths
are derived through settings. Owner-only directories and files contain only
the format version, binding, existing sync profile identity, daily time,
installation revision/time, and latest attempt summary. No token, encryption
key, account, institution, balance, downloaded data, or raw exception text is
stored there. Read the existing sync profile identity without creating it;
require a configured sync profile before enabling a schedule.

For macOS, keep a last-claimed-occurrence marker. Linux's persistent timer owns
its missed-trigger timestamp; do not duplicate that scheduling algorithm in
MoneyBin. Both platforms keep a single bounded latest-attempt summary for
`show`: start/end time, attempted/running/completed/failed/interrupted-or-unknown
state, exit status, and a stable recovery code when available. This summary is
not a history or proof that the remote server or every local step succeeded.

Use a separate stable lock file for schedule changes and macOS claims. Write
state through a same-directory temporary file and atomic replacement; never
replace the inode used for the lock. Commit a claim before starting sync. If
the claim cannot be durably written, do no sync. A crash after the claim but
before work consumes that occurrence and leaves an unknown completion result;
this deliberately prevents duplicate automatic attempts, not all missed work.
Launch the sync child under that short lock, then release it without waiting
for sync completion. This prevents removal from completing between a claim and
its process launch; never hold the metadata lock across the sync duration.

The due-check and no-op path must not open DuckDB, access secrets, generate a
profile identity, or construct a sync client. A missing profile or mismatched
identity is stale configuration, never permission to recreate or adopt a
profile with the same name. Before moving or deleting a profile, remove its
schedule. `show` and `remove` must also work with an explicit stale profile
name, without invoking first-run setup. Automated profile-delete cleanup and
profile rename support are outside this slice.

#### Lifecycle, output, and failures

`set` validates the target, launcher, time, and supported session before any
installation. Serialize changes against runs, stage the complete definition,
and verify the OS accepted the intended binding before reporting success.
An identical `set` is a no-op only while the owned registration is complete.
Linux inspection verifies persistent enablement and the exact owned
`graphical-session.target.wants` link; an active but disabled timer is partial.
Runtime-only or unrelated registration refuses modification. An owned missing
registration can be repaired by setting the same time again.
A changed schedule disables and stops its old
owned process tree before activating a new revision. Completion writes must
match their original revision so an older process cannot overwrite new state.
Refuse modification of an unrecognized or
externally edited job. If replacement fails, restore the prior owned definition
when safe; otherwise report the actual partial state and a concrete removal or
repair action. Never report a failed install as successful or delete unrelated
jobs to recover.

The first implementation has no shipped MoneyBin schedule format to migrate.
Do not adopt cron entries or other unowned jobs. Across executable upgrades,
`set` may refresh the launch path of a recognized owned definition; unknown
metadata versions fail with an upgrade/removal action rather than silent
reinterpretation.

`remove` disables future launches before stopping the owned running process
and removing its definition/state. Preserve the stable lock until competing
operations are excluded. Repeat removal succeeds as a no-op. If stopping or
unregistering fails, retain enough metadata to retry and report that failure.
On Linux, remove the native timer's persistent timestamp as well. A surviving
invocation must revalidate ownership before attempting work.

If native definitions are missing after failed installation or removal, require
known inactive manager state, matching loaded paths, no drop-ins, and stopped
service PID evidence. Reload stale inactive cache and prove missing units absent
before restoring only their exact owned definitions for native timestamp cleanup.
Never activate them. Stop/clean before unlinking; retain definitions and metadata
when recovery or cleanup fails. Unknown native evidence refuses recovery.

`show` compares owned configuration with live OS state and distinguishes
absent, installed, inactive-session, running, stale, and partially installed
jobs. Report the mechanism, local time zone, nominal next run when known, latest
attempt outcome, and diagnostic log location. When a finished sync's receipt
cannot be saved, the run still returns and counts the sync's own outcome;
"refused" means the sync never started. A stale running receipt
with no live process is interrupted-or-unknown, never completed. Keep text and
JSON outcomes consistent with existing CLI result/error conventions.

Scheduled execution never prompts, starts a browser, unlocks a credential
store, or adds an environment fallback. Preserve the existing command's
nonzero result for institution, transform, security-resolution, and refresh
failures. Logout or removal terminates the owned process tree through the OS;
it does not undo already committed sync work. Subsequent work uses existing
transaction, refresh, and recovery behavior.

Scheduled credentials support the selected stock macOS Keychain or Linux
Secret Service backend only. Refuse custom backends, chains, unsupported
persisted selectors, and third-party discovery plugins before they can evaluate
their access policy. Preserve the selected store's collection, scheme,
application attributes, and existing credential addresses; do not substitute a
backend or migrate credentials. Ordinary manual commands retain their existing
authentication behavior.

The pre-release scheduling format requires a typed store-address descriptor.
For Secret Service, capture only its known scheme, preferred collection object
path, and application attribute, with bounded values and no control characters.
Reject arbitrary backend-property overrides before creating a schedule. The
descriptor also binds the original keyring config path and its validated stock
backend selection. Revalidate that file on each scheduled access; changed,
unreadable, or unsupported configuration refuses access. An explicitly selected
stock backend loads through keyring's public loader inside the no-UI scope,
without forwarding a custom XDG configuration directory globally. Default
discovery retains its guarded selection and exact-class check; a custom empty
config also requires no competing effective global selection. The native
definition binds the descriptor and the runner forwards only its known nonsecret
store-address selectors to its fresh pull child; changed addressing starts a new
revision. These selectors are not MoneyBin shell overrides or credential material.
A direct scheduled child verifies the binding before keyring or database access.
Older unbound metadata is refused through the existing unknown-format guidance;
this unshipped format has no credential or schedule migration path.

On macOS, disable process keychain interaction with the public Security
framework API, restoring its previous state on exit. This deprecated API is
required by the existing file-keychain backend; data-protection-keychain query
flags do not govern that backend. Before each operation, conservatively require
the default and every search-list file keychain to report unlocked, including
unrelated listed stores. An unknown status refuses access. Check again after
mutations; read the addressed item before deletion, because native deletion can
otherwise succeed against a locked keychain. These checks cannot make OS lock
state atomic: a lock racing an already-authorized operation can leave a partial
mutation and failed receipt. Never unlock or show UI, and never treat an observed
failure as success. Existing mixed-token publication protection remains in force.

On Linux, use SecretStorage's public existing-collection and item operations
over a guarded Jeepney connection. Refuse Unlock, Prompt, CreateCollection,
interactive authorization flags, unknown outgoing methods, and prompt waits
before transmission. Close each operation's connection even on refusal. This
assumes a compliant Secret Service daemon; no guarantee is made for a daemon
that displays UI contrary to the protocol. Missing collections fail rather than
being created or replaced. An initially absent token publication marker may be
created inside an existing unlocked collection.

The fresh internal `sync pull --scheduled` child activates this policy before
opening the database or constructing its sync service, clears the process key
cache at both policy boundaries, and retains the policy through token rotation,
readback, cleanup, and metrics persistence. Remove its atexit metrics hook before
leaving the policy; failed policy setup discards that hook without database
access. Recover unavailable credentials in a manual command, then let the next
daily attempt run; scheduled execution never adds a fallback or retry.

The child also carries the claimed profile ID and revision. Validate these
against owned schedule metadata and the existing profile before constructing
the client, after client construction before opening the database, and after
database construction before yielding the sync service. Pass the expected ID
explicitly through the existing client factory; never resolve or create another
ID in that path. A delayed child cannot adopt a replacement same-name profile,
including a replacement during client construction. These checks do not provide
an atomic lock against arbitrary external filesystem replacement after a
connection is opened, or revoke already-open OS resources. The client remains
bound to its original broker identity; remove the schedule before profile
deletion, as required above.

Do not redirect raw CLI receipts or raw stderr into scheduler log files or the
system journal. Keep diagnostics in MoneyBin's existing daily logs
and expose the bounded attempt summary through `show`. The earlier Phase 2
size-limited-log promise is not implemented by the current daily file handler;
this slice does not claim global log retention or introduce a second logger.
Validate the child binding before resolving profile presentation settings, then
explicitly initialize the existing profile logging pipeline. Initialization
refusals must discard the metrics shutdown hook without DB or credential access.

#### Components and observability

Keep the CLI responsible for flags and presentation, a schedule service for
owned lifecycle/state, and two small platform adapters for native definitions
and process supervision. Evaluate native tools and standard-library plist/JSON
serialization first: they cover these fixed jobs without a new scheduler
framework, background daemon, or authentication library. Financial work stays
in the existing sync pipeline.

Reuse current sync duration, ingestion, and authentication metrics. Add bounded
schedule operation and attempt outcome counters to `metrics/registry.py`, using
only operation, mechanism, and fixed outcome labels. Do not label by home,
profile, job ID, path, or exception. Metric emission must not open the database
on a due-check or metadata-only path. The existing pull-success counter is
recorded before refresh, so scheduled completion follows the full CLI result.

#### Verification and delivery boundary

- Test idempotent set/show/remove, two homes with the same profile name,
  missing/recreated profiles, malformed state, external edits, paths requiring
  escaping, unavailable launchers, and partial OS-install failures.
- Test install after today's time, unchanged and changed schedules, several
  missed days, login before/after the deadline, sleep/wake, repeated triggers,
  daylight-saving transitions, clock changes, and claim/write failures.
- Prove no secrets, profile creation, database access, or network work occurs
  on the no-op due-check path. Prove concurrent macOS login/calendar triggers
  claim at most one attempt, and a post-claim crash never looks successful.
- Exercise the real sync command boundary for auth refusal, offline failure,
  writer contention, incomplete refresh, cancellation, and successful completion.
  Preserve existing financial and audit tests.
- Validate native definitions with the OS tools and run disposable-profile
  lifecycle tests on actual macOS and a supported Linux desktop: install,
  login, logout, sleep, wake, locked credential store, removal during a run,
  and process-tree cleanup. Mocked definitions alone do not establish support.
- Run the affected suites and repository quality checks locally; CI owns the
  broad test tiers. Record any unavailable real-OS verification as incomplete.

Native Windows scheduling, SSH-only/server scheduling, retry policy expansion,
and MCP schedule management remain outside this first implementation. Existing
Windows support and broader headless-operation work retain their own boundaries.

Native behavior references: [launchd timed jobs](https://developer.apple.com/library/archive/documentation/MacOSX/Conceptual/BPSystemStartup/Chapters/ScheduledJobs.html),
[launchd session lifecycle](https://developer.apple.com/library/archive/documentation/MacOSX/Conceptual/BPSystemStartup/Chapters/CreatingLaunchdJobs.html),
[systemd timers](https://www.freedesktop.org/software/systemd/man/latest/systemd.timer.html),
and [graphical-session.target](https://www.freedesktop.org/software/systemd/man/latest/systemd.special.html#graphical-session.target).

**Current native inspection boundary.** macOS ownership verification compares
the complete argument blocks from both `launchctl list` and `launchctl print`,
the registered origin path, and the owned plist bytes. These raw text formats
are compatibility-bound: an unknown rendering refuses ownership rather than
adopting a same-label job. Comparing both argument renderings prevents quoted
or newline delimiters in one rendering from impersonating another argument.
This does not establish untested macOS versions or desktop lifecycle behavior.

### Non-interactive parity

Per `.claude/rules/cli.md`, every interactive behavior has a flag equivalent for AI agents and scripts:

| Interactive behavior | Flag equivalent |
|---|---|
| Browser opens for login | `--no-browser` (prints URL only — for headless/SSH) |
| Server address prompt at login | `--server URL`. Without a terminal and without the flag, login fails with `sync_server_not_configured` rather than waiting on input |
| Browser opens for link | `--no-browser` |
| Confirmation before disconnect | `--yes` / `-y` |
| Purge preview confirmation (`--purge`) | `--yes` / `-y` — required outside an interactive terminal; the preview still prints to stderr |
| Institution selection when ambiguous | `--institution NAME` |

All commands support `--output json` for AI agent consumption per `mcp-architecture.md` §7.

### CLI output examples

```
$ moneybin sync login
To sign in, visit: https://api.moneybin.app/auth/activate
Enter code: ABCD-EFGH
Waiting for authorization...
✅ Logged in as user@example.com

$ moneybin sync link
⚙️  Opening bank connection...
Visit: https://api.moneybin.app/link/abc123
Waiting for connection...
✅ Linked Chase (****1234, ****5678)

$ moneybin sync pull
⚙️  Starting sync for all connected institutions...
Waiting for sync job abc-123... completed
Loading accounts... 2 accounts
Loading transactions... 142 transactions
Loading balances... 2 balance snapshots
Running SQLMesh plan...
✅ Synced 142 transactions from 1 institution

$ moneybin sync status
Chase (connected 2026-03-15, via plaid)
  Accounts: ****1234 (checking), ****5678 (savings)
  Last sync: 2026-04-07 14:30 UTC (142 transactions)
  Status: active

Schwab (connected 2026-03-20, via plaid)
  Last sync: 2026-04-07 14:30 UTC
  Status: ❌ error — ITEM_LOGIN_REQUIRED
  💡 Run 'moneybin sync link' to re-authenticate Schwab

```

Schedule receipts report the native mechanism, state, daily local time,
nominal next run, diagnostic log location, and latest attempt summary.
The command and outcome contract is in [Schedule management](#schedule-management).

---

## MCP surface

MCP tools mirror the CLI under a `sync` namespace. Designed for AI agents (Claude, ChatGPT, Claude Code, Codex) to manage sync on behalf of the user.

### Tools

| Tool | Description | Parameters |
|---|---|---|
| `sync_pull` | Trigger a bank data sync, wait for completion, and load results | `institution: str \| None` |
| `sync_status` | Show connected institutions and health, inspect one link session, or advance one device-login session | `session_id: str \| None` or `auth_session_id: str \| None` (mutually exclusive) |
| `sync_link` | Start a bank link or device-login flow | `institution: str \| None`, `mode: "institution" \| "login"`, `server_url: str \| None` (login only); returns session URL or device credentials |
| `sync_disconnect` | Remove a bank connection or clear profile-scoped credentials | `institution: str \| None`, `provider_item_id: str \| None`, `connection_id: str \| None` (exactly one selector for institution mode), `mode: "institution" \| "logout"`, `state: "disconnected" \| "absent"` (institution mode only; `absent` purges Plaid local rows; SimpleFIN is refused), `confirmation_token: str \| None` |

Underscore separators per `.claude/rules/surface-design.md` and the Anthropic/OpenAI tool-name regex (`mcp-architecture.md` §3).

### MCP authentication lifecycle

- Start device login with `sync_link(mode="login")`.
- When no server address is configured, that call offers the local address
  (see [The offered address](#server-address)) through the same prompt as
  below. If the user declines, the call fails with
  `mutation_confirmation_declined` and a hint to ask the user for the address
  and retry with `server_url=<address>`. An agent never chooses the address: the
  value must come from the user.
- A `server_url` that differs from the profile's current address — including
  the first one — is saved only through a prompt answered by a person, which
  shows the full address and says when it replaces an existing one or is
  unencrypted. No confirmation token is issued or accepted for it, because a
  token is returned to the calling agent and would let it approve its own
  choice of server. A client that cannot prompt is refused and pointed at
  `moneybin sync login --server <url>`. A `server_url` equal to the current
  address needs no prompt.
- After the user completes the verification URL, advance that session with
  `sync_status(auth_session_id=...)`.
- Disconnecting an institution is a two-call confirmation flow. First call
  `sync_disconnect(mode="institution", institution=<institution>)` (or
  `connection_id=<id>` or `provider_item_id=<id>` from `sync_status` to target
  one exact connection
  when the institution has more than one, e.g. after a relink); when it
  returns `confirmation_required`, retry the same call with
  `confirmation_token=<token>`. The confirmation message and binding name
  the exact connection, credential generation, and complete account identity
  set being removed.
- `sync_disconnect(mode="institution", state="absent", ...)` is the purging
  form for Plaid only; SimpleFIN purge is refused before mutation. The same
  two-call flow applies, and the binding carries the credential generation,
  complete account identity set, per-table row counts, link ids, and proposal
  ids the purge will touch, so a pull that
  lands between preview and confirm changes the digest and the confirm is
  refused. The response reports `status="purged"`, `rows_deleted`, and
  `account_links_reversed`; `institution` is `null` when the server no longer
  listed the item and only its local rows were removed. Remote revocation is
  reported from the broker response; orphan-only cleanup has no newly observed
  revocation result. The server still has to answer for that orphan, because
  the by-item lookup asks it before any
  local row is read.
  After the delete commits, purge restates the affected materialized models.
  Rebuild failure preserves the committed purge and directs `moneybin refresh`;
  successful purge needs no separate refresh action.
- Clear profile-scoped credentials with `sync_disconnect(mode="logout")`. Logout
  does not accept `institution`, `confirmation_token`, or `state="absent"`.
- Provider-specific operations remain abstracted behind the provider-agnostic
  tools above.

### Prompt

| Prompt | Purpose |
|---|---|
| `sync_review` | "Review my sync status and suggest actions" — checks connection health, reports stale institutions, suggests re-auth or first-time connect, recommends scheduling if not configured |

### How synced data surfaces

No additional sync-specific read tools are needed. Once data is pulled and transformed, it flows through the existing core tables and the standard query and report surface automatically includes synced data via `source_type = '{provider}'`.

---

## E2E encryption design

**Historical sketch.** This section's protocol, key-storage paths, enrollment,
and algorithm-upgrade assumptions are retained for context, not implementation
authority. [ADR-017](../decisions/017-client-owned-encryption-and-recovery.md)
supersedes its custody and recovery model. Concrete mechanisms require separate
design and validation; the legacy section title remains for existing links.
Its legacy “v2” labels describe the proposed encryption phase, separate from
the current broker envelope `contract_version=2`, which uses JSON over TLS and
encryption at rest while remaining readable by the broker.

### Threat model

| Layer | Protects against | Limitation |
|---|---|---|
| **TLS (v1 baseline)** | Network observers, MITM | Server can read plaintext |
| **Server TTL store** | Persistent server-side storage | Data exists in-memory for 30 minutes |
| **DuckDB encryption at rest** | Stolen laptop, cloud sync exposure | Only protects the local database file |
| **Client-owned encrypted storage (target)** | Disclosure of stored ciphertext without usable client keys | Broker still sees provider plaintext; active processing, metadata, and client compromise remain separate risks |

v1 provides defense-in-depth: TLS in transit, ephemeral server storage (30-minute TTL, no persistent plaintext), and AES-256-GCM encryption at rest once data reaches DuckDB. This is an acceptable baseline for a beta product with a single-digit user count.

The broker receives provider plaintext before encryption. ADR-017 therefore
rejects the former full-zero-knowledge claim. This section does not establish
that the target protections are implemented.

### Key lifecycle

```mermaid
stateDiagram-v2
    [*] --> Generated: First moneybin sync login<br/>(no existing key)
    Generated --> Stored: Private key → OS keychain<br/>(or passphrase-protected)
    Stored --> Registered: Public key → POST /auth/register-key
    Registered --> Active: Server encrypts payloads<br/>to this public key
    Active --> Rotated: moneybin sync key rotate
    Rotated --> Generated: Generate new key pair

    note right of Active
        Normal operation:
        GET /sync/data returns
        age-encrypted blob.
        Client decrypts with
        private key from keychain.
    end note
```

1. **Generation.** Client generates an asymmetric key pair on first `moneybin sync login` if no key exists. v1 uses age/X25519 (see [Cryptographic algorithm selection](#cryptographic-algorithm-selection)). Future versions swap to hybrid post-quantum via the `EncryptionBackend` abstraction.
2. **Storage.** Private key stored in OS keychain (`keyring`), same storage path as the DB encryption key (`privacy-data-protection.md`). Never written to disk in plaintext. If the user opts for passphrase-based storage, the private key is encrypted with an Argon2id-derived key from the passphrase — same pattern as DB passphrase mode (ADR-009).
3. **Registration.** Client sends public key to server via `POST /auth/register-key`. Server stores it alongside the user record. The server uses this key to encrypt all sync payloads before returning them.
4. **Encryption.** Server encrypts sync payloads to the client's registered public key before returning from `GET /sync/data`. Response body is an encrypted blob instead of raw JSON.
5. **Decryption.** Client decrypts with its private key. The JSON inside is identical to the unencrypted format — extractors, staging views, and core models are all unchanged.
6. **Rotation.** `moneybin sync key rotate` generates a new key pair, registers the new public key with the server. Old key retained briefly for in-flight payloads during the transition window.

### Key protection

Two storage paths for the private key, mirroring the DB encryption key design:

```
Path A (default, zero friction):
  OS keychain → age private key → decrypts sync payload

Path B (passphrase, shared-machine protection):
  User passphrase → [Argon2id] → derived key → unlocks age private key → decrypts sync payload
```

These were proposed storage paths. The passphrase protection depends on which
usable keys persist, not the choice of keyring library; ADR-009's persistence
policy remains a separate decision.

### Multi-device

ADR-017 replaces login-only enrollment: an existing authorized device or the
user's recovery secret must authorize decryption on a new device. Device-local
database keys need not be shared. The concrete distribution and revocation
protocol remains to be designed; an independently registered public key alone
does not establish access to existing encrypted history.

### Auto-negotiation

The client detects the server's encryption state from the response:

| `Content-Type` | Behavior |
|---|---|
| `application/json` | Parse JSON directly (v1 server) |
| `application/age` | Decrypt with private key, then parse JSON (v2 server) |

No client-side flag or configuration is needed. A v2 client reads both v1 JSON and v2 encrypted responses.

### Cryptographic algorithm selection

**v1: age/X25519 (Curve25519)**

Selected for simplicity, auditability, and mature library support. X25519 is the same elliptic curve used by Signal, WireGuard, and SSH. The age encryption format is opinionated and minimal, reducing implementation surface area.

**Known limitations:**

- **Not quantum-resistant.** X25519 is vulnerable to Shor's algorithm on a fault-tolerant quantum computer. The threat to personal financial data is not imminent, but the design must not preclude an upgrade.
- **Not FIPS 140-3 compliant.** X25519 is not a NIST-approved curve. FIPS requires P-256, P-384, or P-521 for ECC. Argon2id (used for passphrase-based key protection) is also not FIPS-approved (FIPS requires PBKDF2 or HKDF). If MoneyBin ever pursues SOC 2 certification or serves regulated entities, these algorithms would need to be swapped.

**Upgrade path: hybrid X25519 + ML-KEM (CRYSTALS-Kyber)**

NIST finalized the post-quantum standard ML-KEM (FIPS 203) in 2024. The industry is moving to hybrid schemes — classical + post-quantum together — as Signal (PQXDH), Apple (iMessage PQ3), and Chrome (TLS) have already shipped.

MoneyBin's upgrade path:

1. The `EncryptionBackend` abstraction (see below) encapsulates key generation, encryption, and decryption behind a swappable interface.
2. v1 ships the `AgeX25519Backend`.
3. When a mature hybrid library emerges, a `HybridPQBackend` (X25519 + ML-KEM) replaces it without changing the protocol, the CLI, or the server API.

### `EncryptionBackend` abstraction

```python
class EncryptionBackend(Protocol):
    """Swappable encryption backend for sync payload protection."""

    def generate_keypair(self) -> tuple[bytes, bytes]:
        """Generate a (public_key, private_key) pair."""
        ...

    def encrypt(self, plaintext: bytes, public_key: bytes) -> bytes:
        """Encrypt plaintext to a public key."""
        ...

    def decrypt(self, ciphertext: bytes, private_key: bytes) -> bytes:
        """Decrypt ciphertext with a private key."""
        ...

    @property
    def algorithm_id(self) -> str:
        """Identifier sent to server during key registration (e.g., 'age-x25519', 'hybrid-x25519-mlkem')."""
        ...
```

The server stores `algorithm_id` alongside the registered public key, allowing per-device algorithm selection during the transition period. A device on v1 (age) and a device on v2 (hybrid) can coexist.

---

## Error handling & recovery

Sync errors fall into three categories with distinct recovery paths.

### Authentication errors

| Error | Cause | Client behavior |
|---|---|---|
| `401 Unauthorized` | JWT expired or invalid | Refresh once. If the broker rejects the current pair, run `moneybin sync login`. Retry temporary failures with the stored credentials. |
| `403 Forbidden` | User denied authorization during device flow | Log error, exit cleanly with guidance. |
| Token not found | No stored credential | Direct user to `moneybin sync login`. |
| `sync_server_not_configured` | No server address from any source | Direct user to `moneybin sync login --server <url>`; over MCP, to `sync_link(mode="login", server_url=...)` with an address the user supplies. |

### Connection errors

`moneybin sync pull` exposes provider-specific error codes from `GET /sync/data`
at `metadata.institutions` as raw per-institution results. It does not map or
retry those codes. `moneybin sync status` reads `GET /institutions` and maps
known connection-health codes to actionable guidance.

| Error code | Cause | `sync status` guidance |
|---|---|---|
| `ITEM_LOGIN_REQUIRED` | Bank requires re-authentication | "{institution} needs re-authentication — run `moneybin sync link --institution {institution}`." |
| `ITEM_NOT_FOUND` | Connection revoked or expired | "{institution} connection was revoked. Run `moneybin sync link` to reconnect." |
| `INSTITUTION_NOT_RESPONDING` | Bank's system unavailable | "{institution} is temporarily unavailable. Try again later." |
| `INSTITUTION_DOWN` | Bank's system unavailable | "{institution} is down for maintenance. Try again later." |
| `RATE_LIMIT_EXCEEDED` | Too many API calls | "Rate limit reached. Sync will resume on the next scheduled run." |
| `PRODUCTS_NOT_READY` | Initial data pull is incomplete | "{institution} is still processing initial data. Try again in a few minutes." |

The error-code vocabulary is owned by the server. Pull leaves unknown codes raw;
for an error-state connection with an unknown code, `sync status` supplies its
generic re-authentication guidance.

### Infrastructure errors

| Error | Cause | Client behavior |
|---|---|---|
| Server unreachable | Network or server down | Retry with exponential backoff (3 attempts). Clear error: "Cannot reach moneybin-sync at {url}." |
| Sync job timeout | The synchronous trigger request exceeded its wait | Report that completion is unknown; no job id was returned. Retry `moneybin sync pull`. Use `moneybin sync status` only to inspect current connection health. |
| Load failure | DuckDB write error during load | Roll back partial load (transaction). No raw data corruption. |
| Transform failure | SQLMesh apply error after load | Raw data is safely loaded. User can re-run `moneybin transform apply` (or `moneybin refresh`) independently. |

### Partial success handling

The server can return mixed per-institution outcomes. The client:

1. Loads data from all successful institutions.
2. Reports per-institution results to the user.
3. Reads the server's current connection health through `sync_status` when a
   follow-up status check is needed.
4. Exits with code 0 if any institution succeeded, code 1 if all failed.

```
$ moneybin sync pull
⚙️  Starting sync for all connected institutions...
Chase: ✅ 142 transactions
Schwab: ❌ ITEM_LOGIN_REQUIRED
💡 Run 'moneybin sync link' to re-authenticate Schwab
✅ Synced 142 transactions from 1 of 2 institutions
```

---

## Data flow & provider contract

### How provider data flows through the warehouse

```
Server JSON → Provider Extractor → raw.{provider}_* → prep.stg_{provider}__* → core.dim/fct_*
```

Each layer has a clear owner and responsibility:

| Layer | Owner | Responsibility |
|---|---|---|
| JSON response | Server ([server API contract](../reference/server-api-contract.md)) | Provider-shaped data in server's native format |
| Raw tables | Provider extractor (e.g., `PlaidExtractor`) | Faithful storage of provider data — no transformations, no sign flips |
| Staging views | SQLMesh models in `prep` | Light cleaning, type casting, sign convention normalization, column renaming to core-compatible names |
| Core tables | SQLMesh models in `core` | `UNION ALL` from all sources with `source_type` discriminator |

### Provider contract

These artifacts are necessary for a new provider, but they are not a complete
plug-in contract. Today `SyncClient.get_data()` validates the Plaid-shaped
`SyncDataResponse`, and the CLI/MCP service builders instantiate
`PlaidExtractor`. Provider #2 therefore also requires the unresolved response
model and extractor-dispatch decision described in
[Cross-provider response shape](#cross-provider-response-shape-open-design-question).

**1. Raw table DDL** — `src/moneybin/extractors/{provider}/schema/raw_{provider}_*.sql`

Tables preserve the provider's native shape. Column comments follow database conventions (`.claude/rules/database.md`). No generic "sync transactions" table — each provider defines its own columns, types, and primary keys.

**2. Extractor class** — `src/moneybin/extractors/{provider}/extractor.py`

Parses provider-shaped JSON from `SyncClient.get_data()` and loads typed DataFrames into raw tables through `Database.ingest_dataframe()`. Handles provider-specific semantics:

- Sign convention (e.g., Plaid: positive = expense; the extractor preserves this — the flip happens in staging)
- Removed/deleted records (e.g., Plaid's `removed_transactions`)
- Dedup on re-load (primary key constraints, `INSERT OR REPLACE`)
- Client-side metadata generation (`source_file = 'sync_{job_id}'`, `extracted_at = metadata.synced_at`, `loaded_at = CURRENT_TIMESTAMP`)

**3. Staging views** — `src/moneybin/sqlmesh/models/prep/stg_{provider}__*.sql`

Normalize column names and types to be core-compatible. Apply sign convention flips. Output schema must match what the core models expect for `UNION ALL`. Per database conventions, `stg_` views get no column comments (internal layer).

**4. Core model additions** — new CTE + `UNION ALL` in the relevant core models

Add `{provider}_transactions` CTE in `fct_transactions.sql`, `{provider}_accounts` CTE in `dim_accounts.sql`, etc. Set `source_type = '{provider}'`.

**What a provider implementation does NOT duplicate:**

After its response model and dispatch are designed, it should not duplicate the
shared CLI/MCP workflow, connection health state, or transport encryption.
- Connection health — server-owned; providers do not add local connection state
- `EncryptionBackend` — encryption is at the transport layer, not the provider layer

**Partial-payload guard (provider robustness).** A provider response can be internally incomplete — some accounts, holdings, or securities present, others missing — while still returning success at the transport layer. This is distinct from [Partial success handling](#partial-success-handling), which is per-institution success/failure across a sync job; here a single institution's response is itself partial. An extractor must never treat a partial payload as complete (e.g. inferring an absent account was closed, or that missing holdings mean an empty portfolio). Detect the partial condition, load what arrived, and surface which accounts/entities were skipped so downstream reconciliation and the user can see the gap. This matters most for the investments product (holdings/securities frequently arrive partial), but the guard is provider-agnostic and belongs here so every provider inherits it.

### Cross-provider response shape (open design question)

Two architectural decisions intersect when a second provider lands. The artifact-level decision is already made in the "Provider contract" section above: per-provider raw tables, per-provider extractors, per-provider staging views. The **HTTP-layer decision** — what shape the server returns to the client — is currently implicit, and the answer Phase 1 baked in deserves a deliberate revisit before provider #2 ships.

**What's in the code today.**

The client's response models in `src/moneybin/connectors/sync_models.py` are named `Sync*` (`SyncDataResponse`, `SyncTransaction`, `SyncAccount`, `SyncBalance`, `SyncMetadata`) but the field semantics are Plaid's:

| Field | Plaid-specific assumption |
|---|---|
| `SyncTransaction.amount` | positive = expense (Plaid convention). The MoneyBin sign flip lives in `prep.stg_plaid__transactions`, NOT in the extractor or model. |
| `SyncTransaction.category` | single flat string. We're collapsing Plaid's `personal_finance_category.primary` + `.detailed` somewhere in the server pipeline. |
| `SyncTransaction.merchant_name` | populated by Plaid's merchant enrichment. SimpleFIN doesn't send this; OFX/MX use different sources. |
| `SyncTransaction.pending` | meaningful (Plaid models pending → posted transitions). SimpleFIN also exposes optional pending rows; its approved child contract excludes them from the posted ledger. |
| `SyncMetadata.institutions[].provider_item_id` | one item per institution per response — matches Plaid's item model. |

The names suggest provider-agnostic; the contents don't.

**SimpleFIN decision.** [M1G.5](sync-simplefin.md) retains the mediated boundary and selects Option B with an explicitly negotiated broker envelope, provider-specific batches, and durable per-scope acknowledgement. The implementation uses explicitly negotiated contract-v2 provider batches, provider-owned Raw ingestion and local completeness evidence; deployment and non-author live acceptance remain separate gates in the child spec.

**Two paths when provider #2 lands.**

**Option A — Server normalizes per-provider data to a canonical client shape.** The server speaks Plaid/SimpleFIN/MX/etc. internally and produces a single normalized stream. The sign flip, category flattening, and pending semantics all move server-side. `SyncDataResponse` becomes the genuinely-shared contract its name suggests.

- Pros: client stays one code path; one extractor, one set of staging views; future providers are pure server-side work.
- Cons: lossy when a provider exposes data the canonical shape doesn't capture; server team carries the per-provider transformation debt; the per-provider `raw.{provider}_*` artifact convention in the section above would collapse to `raw.sync_*` with a `provider` discriminator column — which contradicts the established OFX/tabular pattern.

**Option B — Server passes provider-shaped data through; client normalizes per provider.** `SyncDataResponse` becomes a tagged union (or splits into `PlaidSyncResponse`, `SimpleFINSyncResponse`, etc.). Each provider extractor (`PlaidExtractor`, `SimpleFINExtractor`) reads its variant and writes to its own `raw.{provider}_*` tables. Per-provider staging views apply the right sign/category/pending semantics. Core models `UNION ALL` from each as today.

- Pros: matches the per-provider artifact pattern already in this spec and already in OFX/tabular; lossless preservation; new providers don't require server-side normalization work.
- Cons: client carries more per-provider code; the `Sync*` model names become misleading and need renaming.

**The two paths are currently inconsistent.**

The artifact-level convention this spec defines (per-provider raw tables, extractors, staging views) is **Option B**. The HTTP-layer model names (`Sync*` in `sync_models.py`) suggest **Option A**. Phase 1 worked because there's only one provider — the inconsistency doesn't bite. Provider #2 will force the call.

**Recommendation.**

Commit to **Option B** at provider #2's design spec, and rename the Pydantic models in `sync_models.py` from `Sync*` to `PlaidSync*` (preserving a shared envelope at whatever level survives, or splitting fully — to be decided when the second provider's response shape is concrete). This keeps the architecture honest, matches OFX/tabular, and avoids pushing per-provider semantics onto a server team that may not own categorization or sign conventions for every aggregator.

The rename is cheap now (one provider, no external API consumers) but should land in the same PR that introduces provider #2's `*_models.py`, so the boundary becomes explicit at the moment it starts mattering. Until then, the `Sync*` naming is a Phase 1 simplification we live with — documented here so future work doesn't mistake it for a settled abstraction.

### `source_type` and `source_origin`

Per `.claude/rules/database.md` column name consistency rules:

- `source_type = '{provider}'` (e.g., `'plaid'`, `'simplefin'`, `'mx'`) — identifies the data provider. Same column name from raw through core.
- `source_origin = item_id` — the specific institution connection. For Plaid: the `item_id`. Scopes dedup to the connection level, same pattern as tabular import's format-scoped dedup (`smart-import-tabular.md`).

### Legacy cleanup note

The legacy `raw.csv_transactions` table and its staging views should be removed in a future implementation pass. The tabular import pipeline (`raw.tabular_transactions` per `smart-import-tabular.md`) supersedes it. External-facing docs may still refer to "CSV import" for user familiarity, but internal schemas should not carry both.

---

## Testing strategy

### Tests with no server dependency

All unit tests and SQL tests run against mocked HTTP responses and in-memory DuckDB. No moneybin-sync instance required.

| Area | What's tested |
|---|---|
| `SyncClient` methods | Mocked httpx responses: success, auth errors, server errors, timeouts, polling logic (including `slow_down` backoff) |
| Provider extractors | JSON parsing, raw table loading, dedup on re-load, removed-record handling |
| Auth flow | Device Authorization polling (success, timeout, denied, slow_down), token storage/retrieval (fake SecretStore, verified legacy-file import, denied/unavailable keychain), refresh logic |
| Connection health | `GET /institutions` response mapping and error-code-to-guidance mapping |
| Schedule management | Plist/systemd definitions, profile binding, idempotent lifecycle, catch-up claims, failure outcomes, and real desktop-session verification |
| Staging views (SQL) | Sign convention flip, column mapping to core-compatible schema |
| Core integration (SQL) | Provider data appears with correct `source_type`, `UNION ALL` produces no duplicates |
| Dedup (SQL) | Same JSON loaded twice → no duplicate rows in raw tables |
| E2E encryption (v2) | Encrypt/decrypt round-trip, key generation, `EncryptionBackend` interface compliance |

### Tests requiring a running server

Integration tests require a coordinated test environment: a running moneybin-sync instance configured with provider sandbox credentials (e.g., Plaid Sandbox), a test user in Auth0, and at least one linked sandbox institution.

| Scenario | What's tested |
|---|---|
| Full flow | Login → connect → pull → verify data in DuckDB core tables |
| Incremental sync | First pull loads N transactions, second pull loads only new ones |
| Partial failure | One institution fails, others succeed — data loads, errors reported |
| Re-auth flow | Simulate `ITEM_LOGIN_REQUIRED`, verify error guidance |

**Integration test environment** is a separate concern that will get its own spec. Server-side test environment setup is documented in moneybin-sync, not here. Integration tests are:

- Marked `@pytest.mark.integration`
- Skipped by default in `uv run pytest tests/`
- Gated by `MONEYBIN_SYNC__TEST_SERVER_URL` env var
- Documented setup instructions reference moneybin-sync's test environment docs

### Synthetic data interaction

The [`testing-overview.md`](testing-overview.md) umbrella spec deferred Plaid Sandbox testing to this spec. The testing strategy here completes that contract: golden-file payloads captured from sandbox for offline unit tests, live sandbox for integration tests.

---

## Build order & phasing

### Phase 1: Core sync flow (M1G deliverable)

- `SyncClient` with login, logout, Link-session initiation/status, disconnect, pull
- `PlaidExtractor` with raw table DDL, JSON loading, `removed_transactions`
- Plaid staging views and core model integration (see `sync-plaid.md`)
- Server-authoritative connection health through `GET /institutions`
- CLI commands: `login`, `logout`, `link`, `link-status`, `disconnect`, `pull`, `status`
- MCP tools: `sync_pull`, `sync_status`, `sync_link`, `sync_disconnect`
- MCP prompt: `sync_review`
- Error handling with actionable guidance
- Unit tests and SQL tests (no server dependency)

### Phase 2: Automation

- `moneybin sync schedule set/show/remove` CLI commands
- Scheduling remains CLI-only until a bounded MCP capability is separately admitted.
- Desktop-session launchd (macOS) and systemd (Linux) job generation
- One coalesced catch-up attempt, using native timers and a macOS login due-check
- Existing daily-log diagnostics plus a bounded latest-attempt summary
- Profile-bound lifecycle management (idempotent set, verified show, clean remove)
- Approved implementation contract, in progress: [Schedule management](#schedule-management)

### Phase 3: E2E encryption

The legacy phase name is retained for navigation. Deliver client-owned stored
payload protection under ADR-017 through a reviewed sync API and key-lifecycle
contract. This includes rotation, interruption, recovery, and downgrade
handling. The historical named backend, registration endpoint, and content-type
negotiation are not implementation instructions.

### Phase 4: Post-quantum upgrade

Any algorithm upgrade needs a separate protocol and compatibility assessment.
The historical hybrid-backend sketch does not establish an algorithm choice,
release date, or a guarantee of unchanged CLI and server APIs.

### Relationship to roadmap

Phase 1 of this spec maps to **M1G — Plaid Transactions sync** in [`docs/roadmap.md`](../roadmap.md). Phases 2–4 are post-launch enhancements. The build order here refines the internal phasing within the M1G deliverable — it does not change the roadmap sequencing.

---

## Provider child specs

| Provider | Child spec | Status | Notes |
|---|---|---|---|
| Plaid | [`sync-plaid.md`](sync-plaid.md) | implemented | First provider. Transactions product shipped; investments is a separate implemented child. Liabilities remains a separate future child. |
| SimpleFIN | [sync-simplefin.md](sync-simplefin.md) | In-progress | M1G.5: mediated cash/credit sync, pinned protocol versions, bounded history, durable acknowledgement and visible partial coverage; deployment and Early Access live acceptance remain open. |
| MX | `sync-mx.md` | Planned | Enterprise-grade aggregator. Potential alternative to Plaid for hosted tier. |

Adding a provider requires a child spec, the four artifacts from the
[provider contract](#provider-contract), and the provider-two response-model
and extractor-dispatch decision. The workflow, connection health, transport
encryption, error handling, and schedule-management concepts remain shared;
their current Plaid-only wiring does not yet dispatch another provider.

---

## Adjacent initiatives

### Smart Import — `smart-import-overview.md`

Peer initiative. Smart Import handles files the user has (CSV, Excel, PDF). Sync handles live connections to banks. No overlap — they produce different raw tables, go through different staging views, and meet in core via `UNION ALL`. A user can use one, the other, or both.

### Transaction Matching — `matching-overview.md`

Peer initiative. Sync produces raw rows that may duplicate records already loaded from files (e.g., the same transaction in an OFX export and a Plaid sync). Transaction matching deduplicates them in core. Sync's `source_type` and `source_origin` columns feed the matching engine's blocking and scoring pipeline.

### Privacy & AI Trust — `privacy-and-ai-trust.md`

Framework spec. ADR-017 defines the accepted custody boundary for the
"Encrypted Sync" tier in ADR-002. This overview's historical encryption sketch
does not implement or prove that contract. Provider ingestion is a direct data
pipeline; any AI access to the resulting data remains subject to the separate
consent model.

### Data Protection — `privacy-data-protection.md`

Infrastructure spec. The `Database` class that sync extractors write through handles encryption at rest, schema initialization, and migrations. Sync does not interact with encryption directly — it uses `get_database()` like every other component.

---

## Future directions

Not designed here. Architectural constraints noted so the current design does not preclude them.

1. **`sync push`** — multi-device sync. Push encrypted DuckDB state (or deltas) to the server so another device can pull it. Would add `moneybin sync push` command and bidirectional protocol extensions. **Merge at the matcher/provenance layer, never at raw rows.** A generic row-level three-way merge treats the same real transaction imported on two devices as two distinct rows and "cleanly" duplicates it; MoneyBin's transaction-identity semantics — content-derived identity plus the cross-source matcher and `meta.fct_transaction_provenance` — are exactly what collapse that duplicate. Any replication design routes conflict resolution through matching/provenance, not raw-row diffing.
2. **Plaid Liabilities** — sync loan, mortgage, and credit card debt details. Separate child spec.
3. **Webhook-based sync** — server pushes notifications when new data is available, eliminating polling. Requires a client-side listener or notification mechanism.
4. **Integration test environment** — coordinated setup for running server-dependent tests. Separate spec covering docker-compose, Auth0 test tenant, sandbox credential management.
5. **Compliance gap analysis** — assessment of MoneyBin's security posture against SOC 2, FIPS 140-3, and other certifications. Tracked separately.

## Success criteria

- **Time-to-first-sync.** A user goes from `moneybin sync login` to seeing bank transactions in `core.fct_transactions` in under 5 minutes. The flow is: login (30s) → link (2 min, mostly bank UI) → pull (30s) → done.
- **Incremental reliability.** Daily scheduled attempts complete without intervention for 30+ consecutive days when the desktop session, credentials, and network are available. Missed triggers coalesce into one catch-up attempt; failures expose their outcome and recovery action.
- **Provider expansion boundary.** A second provider (SimpleFIN or MX) needs a
  child spec, the provider artifacts, and the unresolved response-model and
  extractor-dispatch decision; it is not yet a no-framework-change extension.
- **Encryption readiness.** The client and server satisfy a reviewed delivery and key-lifecycle contract under ADR-017, with recovery and adversarial evidence. Server availability or key generation alone does not establish readiness.
- **Plaintext handling.** The current baseline receives JSON over TLS and loads it into the encrypted local database. Payload processing may use transient plaintext in memory, but must not persist plaintext payloads to disk or emit unsanitized financial data to logs. Client-owned delivery encryption must meet the same handling requirements; verification must cover its failure paths and logs.

## Open questions

- **Multi-provider institution.** If the same bank is connectable through both Plaid and SimpleFIN, how does the client prevent duplicate data? Likely a matching-engine concern (same institution, different `source_type`), but worth noting.
- **Cross-provider response shape.** Whether the server normalizes per-provider payloads into a canonical client shape (Option A) or passes provider-shaped data through (Option B). Phase 1 baked in Option B at the artifact layer (`raw.plaid_*`, `stg_plaid__*`) but named the HTTP-layer models as if they were Option A (`SyncTransaction`, `SyncDataResponse`). See "Cross-provider response shape" under "Data flow & provider contract" — must be reconciled before provider #2 ships.
- **Rate limiting.** Should the client enforce any rate limiting on `sync pull` calls, or is this purely a server-side concern?
