<!-- Last reviewed: 2026-12-26 -->

# Profiles

A profile is the isolation boundary in MoneyBin — its own encrypted DuckDB file, its own keychain entry, its own logs and metrics. This guide covers creating, switching, moving, and deleting profiles. It includes the edge cases to know before you delete one or move it to a second machine.

## What a profile is

A profile is a directory under `<base>/profiles/<name>/`, holding everything that belongs to one logical user, household, or environment. Nothing leaks across profile boundaries: separate file, separate key, separate audit trail.

```mermaid
flowchart LR
    base["&lt;base&gt;/"] --> cfg["config.yaml<br/>(active profile pointer)"]
    base --> profiles["profiles/"]
    profiles --> personal["personal/"]
    profiles --> business["business/"]
    personal --> p_db["moneybin.duckdb<br/>(encrypted)"]
    personal --> p_cfg["config.yaml"]
    personal --> p_logs["logs/"]
    personal --> p_bak["backups/"]
    personal --> p_tmp["temp/"]
    business --> b_db["moneybin.duckdb<br/>(encrypted)"]
    business --> b_cfg["config.yaml"]
    business --> b_logs["logs/"]
```

What lives inside a profile:

- **Database.** `<base>/profiles/<name>/moneybin.duckdb`, AES-256-GCM encrypted at rest. Holds every `raw`, `prep`, `core`, `reports`, and `app.*` table (see the [data model](../reference/data-model.md)). Created with file mode `0600`.
- **Encryption key.** Profiles never share keys. The key takes one of two forms:
    - **Auto-key mode (default):** a per-profile keychain entry under service name `moneybin-<name>`.
    - **Passphrase mode:** a per-profile passphrase you type to unlock.
- **Logs.** `<base>/profiles/<name>/logs/` — daily-rotating files. One profile's logs never mix with another's.
- **Metrics.** The `app.metrics` table lives inside each profile's database, so metric counters are profile-internal.
- **Audit trail.** The `app.audit_log` table is also profile-internal. Privacy consent grants, redaction decisions, and tool invocations are scoped to the profile that recorded them.
- **Config.** `<base>/profiles/<name>/config.yaml` holds overridable defaults: logging level, sync server address, encryption mode.
    - Its presence marks the profile as registered.
    - `profile show` and `db info` read the profile's encryption mode from it.
    - The active-profile pointer is in the user-level `<base>/config.yaml` instead.
- **Backups.** `db backup` writes into `<base>/profiles/<name>/backups/` by default. `profile delete` removes the entire profile directory, including backups stored there.

### Base directory resolution

`<base>` is the MoneyBin home, resolved in this order (first match wins):

1. `--home <path>` global flag, or the `MONEYBIN_HOME` env var. This is the explicit override; the flag wins when both are given.
2. `MONEYBIN_ENVIRONMENT=development` → `<repo-root>/.moneybin` inside a MoneyBin checkout; otherwise `<cwd>/.moneybin`
3. CWD is the MoneyBin repo checkout → `<cwd>/.moneybin`
4. Default → `~/.moneybin`

So a typical install puts a profile at `~/.moneybin/profiles/<name>/`. See [`database-security.md`](database-security.md) for the full resolution rule and what it means for backups and sync.

A linked git worktree resolves the *main* checkout's home under rules 2 and 3. A worktree is a second checkout of one repository, not a second install, so it shares that repository's data.

Setting `MONEYBIN_HOME` inside a `.env` file does not work: MoneyBin looks for that file in `<base>`, which it can only know after resolving the home. MoneyBin refuses to start rather than silently using a different directory than the one you wrote down. Use the flag or a real environment variable.

## Profile lifecycle CLI

### `moneybin profile create <name>`

Creates a new profile end-to-end and makes it the active one:

```bash
moneybin profile create personal
moneybin profile create business --init-inbox
```

The command does the following:

- Normalizes the name (lowercase, hyphens — `"Alice Work"` becomes `alice-work`).
- Creates `<base>/profiles/<name>/` with `logs/` and `temp/` subdirectories.
- Writes a default `config.yaml` into the profile directory.
- Generates a fresh AES-256 encryption key and stores it under the keychain service `moneybin-<name>`.
- Initializes the encrypted DuckDB file at `<base>/profiles/<name>/moneybin.duckdb` and runs the baseline schema.
- Asks for your home currency, such as `USD`; Enter takes the suggestion from your computer's region. `--home-currency <CODE>` answers ahead, and a script that omits it leaves the currency unset. [New accounts can take it](multi-currency.md#where-a-currency-comes-from).
- Optionally creates the [import inbox](#import-inbox).
- Makes the new profile the active one, so the next command runs against it. When another profile was active, the receipt ends with a `›` line naming the `profile switch` command back to it.

If any step fails while creating a brand-new profile, the directory `profile create` made is rolled back. You can then retry without hitting a "profile already exists" error, and the active profile is left where it was. A directory it did not make is never rolled back, since it may already hold a database. See [Name collisions](#name-collisions).

#### Import inbox

The inbox layout is `<inbox_root>/<name>/{inbox,processed,failed,pending}/`. `profile create` prompts for it interactively unless a flag decides:

- `--init-inbox` forces it.
- `--no-init-inbox` skips it.

`<inbox_root>` is `~/Documents/MoneyBin` unless `MONEYBIN_IMPORT___INBOX_ROOT` moves it, and the receipt prints the path it used.

The inbox is created before the database, so a denied directory fails the command before any schema is built. The usual cause is macOS privacy controls on `~/Documents`.

#### Name collisions

`profile create` refuses only a name that is already *registered*. `ProfileExistsError` means a profile with a `config.yaml` already exists at `<base>/profiles/<normalized_name>/`.

A directory with no `config.yaml` is *adopted* instead. Such a directory is left behind by a bare `moneybin db init`, a hand `mkdir`, or an interrupted `profile delete`. `profile create <name>` completes it in place:

- It tightens the directory's permissions to `0700`.
- It initializes a database only if one isn't already there. An adopted directory's existing database is never touched.
- It writes `config.yaml` last, as the commit marker.

A failure partway through leaves the directory unregistered but intact. Retry `profile create <name>` to finish it.

#### Stale keychain entries

A **stale keychain entry** can remain after a failed deletion. `profile delete` removes the directory before clearing the database keychain entries, and reports an error if that cleanup is denied.

If keyring cleanup failed at delete time, the next `profile create <same-name>` overwrites the entry with the new key, which is the intended behavior. To verify or hand-clean before recreating, target the service name `moneybin-<name>`:

- **macOS:** `security delete-generic-password -s moneybin-<name> -a DATABASE__ENCRYPTION_KEY` (and `-a DATABASE__PASSPHRASE_SALT` for passphrase-mode entries).
- **Linux (Secret Service):** `secret-tool clear service moneybin-<name> username DATABASE__ENCRYPTION_KEY`.

The CLI does not yet expose a "list / clean orphan keychain entries" command.

### `moneybin profile list`

Lists every profile under `<base>/profiles/` (any subdirectory with a `config.yaml`), marking the active one. Supports `--output json` for scripting:

```bash
moneybin profile list
#   personal (active)
#   business

moneybin profile list --output json
```

The JSON envelope's `data` is a list of `{name, active, path}` objects.

### `moneybin profile switch <name>`

Sets `<name>` as the active profile. The choice is persisted in the user-level config file `<base>/config.yaml` under the `active_profile` key. Later invocations of `moneybin` with no `--profile` flag and no `MONEYBIN_PROFILE` env var pick up this value.

```bash
moneybin profile switch business
moneybin profile list   # shows business as (active)
```

**`switch` is a configuration write only.** It updates a single line in `<base>/config.yaml`. No database is opened, no key is touched, no migration runs. Use it to flip the default without any read-side work.

Switching to a profile whose database is missing or corrupt does not surface that problem until the next command that actually reads it.

### `moneybin profile show [<name>]`

Prints the resolved settings for a profile (defaults to the active one). Fields: name, active flag, profile directory, database path, database-exists flag, and the parsed `config.yaml`. `--output json` returns the same data as a `ResponseEnvelope`, the JSON envelope, for scripting.

### `moneybin profile set <section>.<field> <value>`

Writes a value into the profile-level `config.yaml`, which settings read on every command. Targets the active profile unless `--profile/-p` overrides it. This command accepts that flag after the subcommand, as the second example shows.

```bash
moneybin profile set logging.level DEBUG
moneybin profile set logging.log_to_file false --profile business
```

Three settings live in the database instead and take a bare name: `home_currency`, `reporting_timezone` and `display_currency_targets`. Every other key is two-level dotted (`logging.level`, `logging.log_to_file`, `database.encryption_key_mode`) and must name a setting in the [configuration reference](../reference/configuration.md), which lists every variable with its type and default. `profile set` refuses:

- **An unknown key.** The refusal lists the valid fields in that section.
- **A value the setting rejects.** It is refused before the file changes.
- **A secret** (an API key, a client secret). The file is plain text.

An environment variable or dotenv line for the same setting (`MONEYBIN_LOGGING__LEVEL`) takes precedence over the saved value for as long as it is set.

### `moneybin profile delete <name>`

Removes a profile permanently. It prompts once for confirmation; pass `--yes/-y` to skip the prompt for scripting. It refuses to delete the currently active profile, so switch away first.

What it removes:

- **Files.** The entire `<base>/profiles/<name>/` tree, including `logs/`, `backups/`, `temp/`, the `config.yaml`, and the encrypted database file.
- **Database keychain entries.** `DATABASE__ENCRYPTION_KEY` and `DATABASE__PASSPHRASE_SALT` under service `moneybin-<name>`. Missing entries are harmless. Sibling profiles' keychain entries are never touched.
- **Sync auth tokens.** Cleared from the OS keychain through `SecretStore`, before the directory is removed.

The order is sync tokens, then the directory's contents, then the database keychain entries, then the empty directory. Those keychain entries include the only copy of the encryption key.

Back up and record the key before you delete. The commands below do both, then delete. To test the backup, [restore it into a scratch profile](database-security.md#restore-verification-without-clobbering-live-data) before you run the last command.

> [!WARNING]
> **There is no undelete.** No grace period, no trash directory, no re-typing of the profile name beyond the single confirm prompt. **Before deleting any profile you care about, run `db backup -o <path-outside-profile>`**. Pick a location the delete won't sweep. Save the key (`db key show`) somewhere safe. Restoring the `.duckdb` file alone is not enough — you must also have an off-profile copy of the key.

```bash
moneybin profile switch personal

# Snapshot to a path outside the profile tree before deleting.
moneybin --profile business db backup -o ~/backups/business-final.duckdb.backup
moneybin --profile business db key show   # record the key out of band

moneybin profile delete business -y
```

#### If the keychain denies cleanup

Denied cleanup reports an error and leaves enough behind to retry:

- **Database keychain entries denied:** the empty directory stays, so `moneybin profile delete <name>` can retry after the keychain is unlocked. The empty directory is not shown by `profile list`.
- **Sync token cleanup denied:** the directory and identity remain available for retry.

The sync tokens' existing keychain service is keyed by the profile's internal `profile_id`. That is a local, opaque id in `<base>/profiles/<name>/profile_id`, unrelated to the sync server's own user identity.

#### If you deleted in error

MoneyBin cannot undo a delete. Recovery needs a copy of the database file and its key. Before doing anything else, check `~/.Trash` on macOS or your filesystem snapshot tool (Time Machine, ZFS / Btrfs snapshots, restic, Borg). The OS keychain entry is gone the moment delete finishes, so a recovered `.duckdb` file also needs your off-profile copy of the key.

## Selecting a profile per command

Three ways to pick the profile a command runs against, in precedence order:

1. **`--profile <name>` / `-p <name>` flag** — top-level flag, so it goes before the subcommand. Wins over everything (including an exported `MONEYBIN_PROFILE`). Use for one-off invocations against a non-active profile without changing the saved default or your shell environment.
2. **`MONEYBIN_PROFILE` env var** — shell-session-scoped override. Wins over the saved default, loses to the flag.
3. **Saved active profile** — the value persisted by `profile switch` or `profile create` (or set by the first-run wizard or `moneybin demo`) in `<base>/config.yaml`.

```bash
# One-off: import into 'business' without changing the active profile,
# even if MONEYBIN_PROFILE=personal is exported.
moneybin --profile business import files statement.qfx

# Whole shell session
export MONEYBIN_PROFILE=business
moneybin import status     # uses business

# Persistent default
moneybin profile switch business
```

## Multi-profile workflows

### Personal and business

Two profiles, separate files, separate keys. Switch for routine work; use `--profile` for cross-profile commands.

### Production and test / scratch

Keep a scratch profile distinct from your real data. Restore a backup into it, validate, then delete it.

Two things to do around the commands below:

- **Before the first command,** supply the source profile's key. A snapshot opens only with the key it was made under; [restore verification](database-security.md#restore-verification-without-clobbering-live-data) shows how to set it.
- **Before the last command,** run `moneybin profile switch personal`. `profile create` made `scratch` the active profile, and `profile delete` refuses the active one.

```bash
moneybin profile create scratch
moneybin --profile scratch db restore --from ~/.moneybin/profiles/personal/backups/moneybin_20260517.duckdb
moneybin --profile scratch accounts summary
moneybin profile delete scratch -y
```

### Backup automation across every profile

A simple loop snapshots each profile to a central directory. See [`database-security.md`](database-security.md#backup-automation) for the cron + retention pattern.

The loop needs `jq` and write access to `/backups`. Save each profile's key separately, because a backup cannot be opened without it.

```bash
DEST="/backups/$(date +%F)"
mkdir -p "$DEST"
for p in $(moneybin profile list --output json | jq -r '.data[].name'); do
  moneybin --profile "$p" db backup -o "$DEST/$p.duckdb.backup"
done
```

## Rename or copy a profile

To rename or copy a profile, back it up and restore it into a new one. There is no `profile copy`, `profile rename`, or clone command; backup and restore is the supported migration path.

A restore does not re-encrypt the snapshot, so the new profile must hold the source profile's key. The `app.audit_log` and `app.metrics` rows ride along inside the database file unchanged. Before the first command, read [restore verification](database-security.md#restore-verification-without-clobbering-live-data) for how to supply the source profile's key and check the result.

> [!WARNING]
> The last command deletes the source profile permanently and skips the prompt. Run it only after you've verified the target.

```bash
moneybin --profile source db backup
moneybin profile create target
moneybin --profile target db restore \
  --from ~/.moneybin/profiles/source/backups/moneybin_<timestamp>.duckdb
moneybin profile switch target
moneybin profile delete source -y   # only after you've verified target
```

## Use a profile with an AI client

Point each AI client config entry at one profile. The MCP server is bound to **one profile per process**. `moneybin mcp serve` resolves the profile once at startup (flag → env → saved default). It unlocks that profile's database and keeps the connection for the session lifetime.

- **Switching profiles between sessions:** supported. Restart the server with `--profile <name>` or after `profile switch`.
- **Switching profiles mid-session is not supported.** The DuckDB connection is bound to one profile's key. End the session, then restart with `--profile <name>`.
- **`profile switch` in another shell does NOT affect a running MCP server**. It only updates the pointer in `<base>/config.yaml`, read at the *next* unbound CLI or MCP startup. The running server keeps its original profile until you stop it.
- **To see which profile a client is using,** ask it to call `system_status`. `overview.profile` gives the profile's name and whether it holds sample data, personal data, or both. `moneybin system status` shows the same for the CLI's active profile.
- **Multiple profiles at once:** run one `moneybin --profile <name> mcp serve` process per profile. One process cannot serve several.
    - `--profile` is a root-level flag, so it goes before the subcommand.
    - Stdio MCP clients spawn each as a child process; each client config entry points at one profile.

## Multi-machine workflows

A profile's encrypted DuckDB file is portable across machines; the OS keychain entry is not.

### Move a profile to a second machine

Copy the database file, then transfer the key out of band:

1. Copy `<base>/profiles/<name>/moneybin.duckdb` (and any backups you want to keep) to the same path under the second machine's `<base>`.
2. On the source, run `moneybin --profile <name> db key show`.
3. On the target, supply the key in one of two ways:
    - Set `MONEYBIN_PROFILE__DEFAULT__DATABASE__ENCRYPTION_KEY` and run `db init --yes`. This re-persists the key into the local keychain.
    - Keep the env var set for every invocation.

    Enter the key [without writing it to a file or shell history](database-security.md#cross-machine-restore-walkthrough) (step 4).

`DEFAULT` in the variable stands for the profile name: for `alice-work`, write `ALICE_WORK`. Pass `--profile <name>` on the target so each command opens the copied profile.

The copied directory has no `config.yaml`, so it is not registered on the target. With the key supplied, `profile create <name>` [adopts it](#name-collisions) and leaves the database untouched.

See [Multi-machine sync](database-security.md#multi-machine-sync) for the full walkthrough.

### Sync from two machines under the same profile name

Syncing to moneybin-sync, the [bank-connection service](data-import.md#live-banking-sync-plaid), from two machines is supported. moneybin-sync treats the upload identity as the authenticated user. The profile name on each machine is a local label, not part of the remote identity.

Sync cursor state is tracked per local profile in `app.*` tables. Two machines syncing the same logical user each maintain their own cursors and last-sync timestamps. Conflicts at the row level are resolved server-side per the sync contract.

### Do not share one live file

**Shared live access to one file from two machines is NOT supported.** DuckDB is single-writer. A `.duckdb` file on NFS, SMB, Dropbox, iCloud, or any sync-on-save folder is a corruption hazard the moment a second process opens it. Active-passive (snapshot, copy, restore on the other end) is fine; concurrent open is not.

## How profile commands affect the key

Creating a profile stores its key, deleting it clears the key, and switching leaves keys alone. Every profile has its own key, stored under its own keychain service name:

- `profile create` generates a random key and stores it under `moneybin-<name>`. If the profile's key variable is set, it stores that key instead.
- `profile switch` does not touch keys — the next command that opens the database re-attaches with the new profile's key.
- `profile delete` clears the keychain entries along with the profile; [the delete section](#moneybin-profile-delete-name) gives the order and the retry path.

See [`database-security.md`](database-security.md) for the full key lifecycle, passphrase mode, headless deployments, key rotation, and cross-machine transfer.

## Headless and no-keychain operation

MoneyBin runs without an OS keyring when you supply the key through an environment variable. Auto-key mode (the default) otherwise requires a working OS keyring backend. The environment variable is the route for Docker containers, headless Linux servers without GNOME Keyring or KWallet running, CI runners, and NAS appliances.

The variable is `MONEYBIN_PROFILE__<PROFILE>__DATABASE__ENCRYPTION_KEY`, with the normalized profile name uppercased and hyphens replaced by underscores. Examples here use `DEFAULT`; replace it with the profile being opened. The old global variable is refused for named profiles.

### Set up a headless host

Create the profile on a machine with a keyring, then move the database and key to the headless host:

1. On a machine that *does* have a keyring, run `moneybin profile create <name>`.
2. On the same machine, capture the key: `moneybin --profile <name> db key show`.
3. Copy `<base>/profiles/<name>/moneybin.duckdb` to the same path under the headless target's `<base>`.
4. On the target, export `MONEYBIN_PROFILE__DEFAULT__DATABASE__ENCRYPTION_KEY=<hex>` before invoking moneybin. Every command — CLI, `mcp serve`, cron jobs — needs the env var set in its environment.
5. Run `moneybin --profile <name> db info` to confirm the database opens.

[Select the profile](#selecting-a-profile-per-command) with `--profile <name>` or `MONEYBIN_PROFILE` until it is the active one. To register the copied directory and make it active, [adopt it](#name-collisions) with `profile create <name>`.

If the headless target *does* have a keyring (unusual but possible), run `db init` with the env var set. It persists the key into the keyring, and you can stop exporting the env var afterwards.

See [Headless and cron deployments](database-security.md#headless-and-cron-deployments) for Docker, systemd, and cron patterns.

### What fails without a keyring

**`profile create` and `db init` cannot mint and persist a fresh random key on a no-keyring host**. The freshly minted key would be lost on process exit. The actual code path (`src/moneybin/secrets.py`):

- **Reads** (`SecretStore.get_key`) try the keychain first. If the backend raises `NoKeyringError`, they fall through to that profile's `MONEYBIN_PROFILE__<PROFILE>__<SECRET_NAME>` env var. An env-supplied key therefore works for every read path even with no keyring at all.
- **Writes** (`SecretStore.set_key`) try the keychain. If there is no backend, they raise `SecretStorageUnavailableError`. There is no file-backed or in-memory fallback.
- **Deletes** (`SecretStore.delete_key`) treat missing entries as harmless. Denied or unverified deletion raises a storage error; sync credentials require an available keychain to confirm cleanup.

### Passphrase mode on a headless host

Passphrase mode needs a keyring too. `db init --passphrase` and `db unlock` both store the derived key there, and both fail without one. On a host with no keyring, supply the key through `MONEYBIN_PROFILE__DEFAULT__DATABASE__ENCRYPTION_KEY`, as for [any headless host](#set-up-a-headless-host).

Enable passphrase mode with `db init --passphrase`, [while the profile is empty](getting-started.md#use-a-passphrase-instead). `db init` records the mode it used as `database.encryption_key_mode` in the profile's `config.yaml`, which is where `profile show` and `db info` read it.

### Sync login needs a keychain

Sync login and token refresh require a writable OS keychain, including on headless hosts. Run `moneybin sync login` once after upgrading to sign in again:

- Existing profile-specific plaintext sync token files are deleted without being used.
- A keychain token pair that records no issuing server is never sent to any server.

## Multi-user on one machine

Use a separate profile per OS user. A profile's keychain entry belongs to the OS user that ran `profile create`. Two human users on the same Linux box cannot share an auto-key profile via the keychain alone. User A's GNOME Keyring is not readable by User B.

### Per-user profile trees (default)

Each user runs MoneyBin under their own account. `<base>` resolves to `~/.moneybin/profiles/...` per user, and keychain entries are per-user. Profiles are fully isolated by Unix ownership; nothing else to do.

### Shared profile tree

A shared tree puts every authorized user's MoneyBin home in one directory, instead of one per account. `profile create` still sets each profile directory to the owner-only mode under [File permissions](#file-permissions).

1. Set `MONEYBIN_HOME=/var/lib/moneybin` (or similar) in every user's environment.
2. Use passphrase mode, or supply the key via `MONEYBIN_PROFILE__DEFAULT__DATABASE__ENCRYPTION_KEY`. The key can come from a root-owned `/etc/moneybin/env` that each authorized user can source, for example.
3. Lock down `/var/lib/moneybin` with Unix permissions so only group members read or write. Typically: `chown root:moneybin /var/lib/moneybin && chmod 2770 /var/lib/moneybin`.

**Concurrent writes to the same profile remain unsafe.** DuckDB enforces single-writer per file. Two simultaneous writers from two OS users to the same profile will serialize at best and corrupt at worst. Use separate profiles per user even when the tree is shared.

### File permissions

MoneyBin sets these permissions:

- **DuckDB file:** `0600`, set when it's created or copied (backup, restore, key rotate).
- **Per-day log files:** `0600`.
- **Profile directory:** `0700`, set by `profile create`.
    - For a fresh profile, it forces a `0o077` umask around `mkdir`.
    - For an adopted directory (one it didn't create — see [Name collisions](#name-collisions)), it explicitly runs `chmod` to `0700` before writing into it.
- **Inbox layout** (when `--init-inbox` is used): `0700` directories and `0600` files, set explicitly.

A profile directory made by an older MoneyBin version, or by hand outside `profile create`, may still carry your umask's default (often `0755`). If so, tighten it by hand:

```bash
chmod 700 ~/.moneybin/profiles/<name>
```

## Separate sync sign-in per profile

Sign in to sync once per profile, because each profile owns its own sync identity:

- its own `sync.server_url`, saved to that profile's `config.yaml` by `moneybin sync login --server <url>`;
- its own server credentials;
- its own list of remote connections (Plaid items, future cloud sources).

Switching profiles switches the sync identity entirely. A `moneybin sync pull` after `profile switch` talks to whatever server and credentials the new profile has configured, with no leak from the previous profile.

## Next steps

- [Database and security](database-security.md): the key lifecycle, backup, restore, and key rotation.
- [Configuration reference](../reference/configuration.md): every variable, with its type and default.
