<!-- Last reviewed: 2026-12-26 -->
# Database & Security

MoneyBin encrypts every profile database at rest. There is no unencrypted mode: every `.duckdb` file MoneyBin creates is AES-256-GCM encrypted from the moment it exists.

This guide shows how to keep the key safe, run unattended, move between machines, back up and restore, and recover from a lost key. It also covers what a stolen laptop or synced folder actually reveals.

**Save a copy of the key before you need it.** If every copy is gone, nothing can decrypt the file or its backups. Start with [Show the key](#show-the-key), then [test a restore](#restore-verification-without-clobbering-live-data).

If you only read one other doc on this topic, read the [Threat Model](threat-model.md). It is the honest one-pager about what encryption protects and what it doesn't.

Transcripts on this page use `uv run moneybin`, the form for a source checkout ([Getting started](getting-started.md)). Most other blocks use the bare `moneybin`; from a checkout, put `uv run` in front.

## At-rest encryption

Encryption is always on. There is no flag, config key, or build option that turns it off.

- **Algorithm.** AES-256-GCM, provided natively by DuckDB. MoneyBin opens the database with `ATTACH '<path>' AS moneybin (TYPE DUCKDB, ENCRYPTION_KEY '...')`. There is no separate cipher layer.
- **Key length.** 256 bits (32 bytes), hex-encoded as a 64-character string.
- **Per-profile keys.** Each profile has its own encryption key, stored under its own keychain service name (`moneybin-<profile>`). Switching profiles re-attaches the active database with a different key. There is no global "MoneyBin key".
- **DuckDB temp / spill files.** Automatically encrypted with the same key whenever DuckDB writes them. You cannot accidentally leak a spill file in plaintext.
- **File permissions.** On POSIX systems the database file is created with mode `0600` (user read/write only). If you re-open a database with looser permissions, MoneyBin logs a warning telling you to run `chmod 600 <path>`.

### File location

The database is at `<base>/profiles/<profile>/moneybin.duckdb`. A typical install puts it at `~/.moneybin/profiles/default/moneybin.duckdb`. `<base>` resolves in this order:

1. The `--home <path>` global flag, or the `MONEYBIN_HOME` env var. This is an explicit override, and the flag wins when both are given.
2. A repo-local `.moneybin` directory:
    - In development mode, `<repo-root>/.moneybin` inside a MoneyBin checkout or `<cwd>/.moneybin` outside one.
    - Otherwise, `<cwd>/.moneybin` when the CWD is the MoneyBin repo checkout. A linked git worktree resolves the main checkout's home.
3. `~/.moneybin/` (the normal user install).

## Key storage and lifecycle

Each profile database has one random 256-bit key, kept in your OS keychain. `moneybin profile create` generates it, as does `moneybin db init`:

- macOS → Keychain Services
- Linux → Secret Service (GNOME Keyring, KWallet, etc.)
- Windows → Credential Locker

You never type the key in daily use. Each command reads it from the keychain, under whatever policy your keychain enforces (typically: "this user is logged in").

### Protect data on a shared computer

Give each person a separate OS account, and lock your screen when you walk away. **MoneyBin has no lock or passphrase of its own**, so anyone using your logged-in session can open the data. [ADR-018](../decisions/018-one-database-key-mode.md) says why.

### Lifecycle commands

These commands create the database and manage its key:

| Command | What it does |
|---|---|
| `db init` | Creates the profile database and stores its key. |
| `db key show` | Prints the key, so you can save it. |
| `db key rotate` | Mints a fresh key and re-encrypts the file in place. |
| `db key verify` | Checks the current effective credential against the existing database. |
| `db key export`, `db key import` | Not implemented. See [Move a key by hand](#move-a-key-by-hand). |

Every flag and subcommand is in the generated [`db` CLI reference](../reference/cli/db.md).

#### Check the database and its key

`db info` reports the file size and whether the key is available:

```console
$ uv run moneybin db info
File size:      14.3 MB
Encryption:     AES-256-GCM (always on)
Key:            available
Tables:         20 of 81 shown, largest first
DuckDB version: v2.0.1
┏━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━┓
┃ schema         ┃ table                                      ┃  rows ┃
┡━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━┩
│ sqlmesh__core  │ core__fct_balances_daily__360401849        │ 4,376 │
│ synthetic      │ ground_truth                               │ 2,886 │
│ app            │ audit_log                                  │ 2,699 │
│ app            │ transaction_categories                     │ 2,473 │
│ raw            │ tabular_transactions                       │ 1,505 │
│ raw            │ ofx_transactions                           │ 1,381 │
│ sqlmesh__core  │ core__fct_exchange_rates_daily__3761139714 │ 1,097 │
│ app            │ user_merchants                             │   118 │
│ sqlmesh__seeds │ seeds__categories__3159909450              │   112 │
│ app            │ match_decisions                            │   108 │
│ sqlmesh__seeds │ seeds__category_source_map__3398480081     │    97 │
│ app            │ schema_migrations                          │    65 │
│ sqlmesh__seeds │ seeds__exchange_mic_map__2145957513        │    48 │
│ sqlmesh__seeds │ seeds__account_type_map__1855698420        │    19 │
│ app            │ seed_source_priority                       │    10 │
│ sqlmesh__seeds │ seeds__institutions__644297854             │     5 │
│ sqlmesh__seeds │ seeds__price_source_map__1154198268        │     5 │
│ sqlmesh__core  │ core__dim_accounts__581404330              │     4 │
│ app            │ versions                                   │     2 │
│ raw            │ ofx_accounts                               │     2 │
└────────────────┴────────────────────────────────────────────┴───────┘
› Show all tables: moneybin db info --limit 0
```

- **Needs the key.** The table count, the per-table row counts, and the DuckDB version appear only when the key is available. Without it, `db info` does not open the file, and the output stops after the `Key: missing` and `Tables` lines.
- **Table cap.** `db info` lists the 20 largest tables and discloses the cap on the `Tables:` line. `--limit 0` prints all 81; `--limit N` prints the N largest.
- **Trimmed.** Two lines are cut: the `Database:` label and the path under it (`<base>/profiles/demo/moneybin.duckdb`). No table rows are cut.

### Key management

The `db key` commands show, rotate, and verify the key. Moving a key to another machine is a manual step.

#### Show the key

`moneybin db key show` prints the 64-character hex encryption key to stdout and a security warning to stderr. Treat the key like a root password: anyone with this string and the database file can read everything. Save it in a password manager, and on paper in a safe.

```console
$ uv run moneybin db key show
! Security warning: this key provides full access to your database. Do not share it or store it in plain text.
```

The 64-character hex key line is cut from the block; the warning is what the block shows.

#### Rotate the key

`moneybin db key rotate` generates a new random key and re-encrypts the database with it. The old key no longer opens the live database, but it still opens every backup made under it.

> [!WARNING]
> Existing backups are still encrypted with the old key; they don't get re-encrypted. Before rotating, [save the old key](#show-the-key) and keep it as long as those backups.

```bash
moneybin db key rotate
```

After rotating:

1. Check access with `moneybin db key verify`.
2. Save the new key with `moneybin db key show`.
3. Take a fresh backup with `moneybin db backup`.

Keep the old key until you no longer need any backup made under it. To use one of those backups, see [Restore a backup made under an older key](#restore-a-backup-made-under-an-older-key).

If you supply the key through an environment variable, update every place that holds it, such as a cron script or a systemd `EnvironmentFile`. Without a keyring, the command exits `1` after re-encrypting and prints the new key once, to stderr. Save it before you close the terminal.

The command opens both the old and new databases, copies with DuckDB's `COPY FROM DATABASE old_db TO new_db`, and atomically replaces the file.

#### Verify the key

`moneybin db key verify` opens the selected profile’s existing encrypted database read-only with its effective credential. It exits `0` when the file can be opened or `1` when verification fails.

- **Which credential.** The OS keychain entry first, then the profile-specific environment fallback. It bypasses the process key cache.
- **What it leaves alone.** It prints no key. It does not initialize a profile or database, migrate schemas, refresh models, or change credentials or profile configuration.
- **What is logged.** Standard diagnostic and JSON privacy logs still apply.
- **What it proves.** Access, not full database integrity. A failure can mean a mismatched credential or an unreadable or corrupt database.

Use `--output json` for the standard result envelope.

#### Move a key by hand

Run `db key show` and store the output in a password manager or on paper in a safe. On a target machine with a keychain, `db restore` [asks for it](#cross-machine-restore-walkthrough). On one without, copy the database file over and set `MONEYBIN_PROFILE__DEFAULT__DATABASE__ENCRYPTION_KEY` to this key.

This is the off-machine recovery path until `moneybin db key export` and `import` ship. Those are reserved subcommands that do nothing: there is no key envelope (an exported key file) yet.

Both subcommands are hidden from `db key --help` and stay invocable so an existing script keeps its exit code.

`db key export` prints one line to stderr and exits `1`: ! This command is not yet implemented. Support for encryption key export is planned — run `moneybin --help` for what works today.

`db key import` takes a path, so a bare call exits `2` on the missing argument before reaching that body:

```console
$ uv run moneybin db key import  # <!-- cli-invocation-ok: shown bare on purpose, exits 2 for the missing path -->
Usage: moneybin db key import [OPTIONS] {envelope}
Try 'moneybin db key import --help' for help.
╭─ Error ──────────────────────────────────────────────────────────────────────────────────────────╮
│ Missing argument 'envelope'.                                                                     │
╰──────────────────────────────────────────────────────────────────────────────────────────────────╯
```

### Supply the key through an environment variable

For environments without an OS keychain, MoneyBin reads the encryption key from a profile-specific environment variable. Such environments are CI runners, headless Linux boxes, Docker containers, and NAS appliances.

The examples below use the `default` profile and `MONEYBIN_PROFILE__DEFAULT__DATABASE__ENCRYPTION_KEY`. For another profile, uppercase the normalized profile name and replace hyphens with underscores. `alice-work` uses `MONEYBIN_PROFILE__ALICE_WORK__DATABASE__ENCRYPTION_KEY`. Supply one variable per profile in a multi-profile process.

Named profiles never read the old `MONEYBIN_DATABASE__ENCRYPTION_KEY` fallback or another profile's variable. Rename existing exports when upgrading. The key value does not change.

- **Format.** A 64-character lowercase hex string: the *raw 256-bit key DuckDB uses*. For a new database, generate one with `openssl rand -hex 32`. For an existing one, run `moneybin db key show` on the machine that has it.
- **Precedence.** The keychain entry takes priority. The env var is read only without one (or with no keyring backend). Setting it has no effect while the keychain entry exists.
- **It is the key itself.** Anyone who can read your environment can read your database.
- **Where the key leaks from.** `/proc/<pid>/environ`, a systemd unit's `Environment=` line, a `.env` file on disk, shell history. Treat those locations like the key itself: mode `0600`, dedicated user, never in source control.

What `db init` does depends on the keyring:

- **With a working keyring backend,** an env-supplied key is persisted to the keychain. Subsequent commands still work after the env var is unset.
- **With *no* keyring backend,** the env var must stay set for every invocation. If it is unset, `db init` and `moneybin demo` refuse to mint a fresh random key, because it would be lost on process exit. They print the command that sets one.

## Headless and cron deployments

Each recipe here supplies the key through the profile-specific environment variable. [Supply the key through an environment variable](#supply-the-key-through-an-environment-variable) covers its name, format, and precedence.

### Systemd

Put the key in a unit-scoped `EnvironmentFile` (`chmod 0600`, owned by the service user). Do not put it in the unit body, which is world-readable on most distros:

```ini
[Service]
Type=oneshot
User=moneybin
EnvironmentFile=/etc/moneybin/secrets.env
ExecStart=/usr/local/bin/moneybin import inbox
```

### Cron

Put the export in a `chmod 0700` script, not the crontab itself (crontabs are world-readable):

```bash
#!/usr/bin/env bash
set -euo pipefail
export MONEYBIN_PROFILE__DEFAULT__DATABASE__ENCRYPTION_KEY="$(cat /home/moneybin/.moneybin-key)"  # chmod 0600
exec /usr/local/bin/moneybin import inbox
```

### Docker

MoneyBin publishes no container image. Build your own, then mount the data volume and pass the key via env:

```bash
docker run --rm \
  -v ~/.moneybin:/root/.moneybin \
  -e MONEYBIN_PROFILE__DEFAULT__DATABASE__ENCRYPTION_KEY="$(moneybin db key show)" \
  <your-image> import inbox
```

Most container images have no OS keyring running; the env var fallback is the supported path. That command passes the key of a database you already have. To start a new one inside the container, [generate a key](#linux-without-a-keyring) and pass it the same way.

### Linux without a keyring

Headless Debian, Alpine, or any Linux without GNOME Keyring / KWallet running behaves like a container. Generate a key before the first command that creates a database:

```bash
export MONEYBIN_PROFILE__DEFAULT__DATABASE__ENCRYPTION_KEY="$(openssl rand -hex 32)"
echo "$MONEYBIN_PROFILE__DEFAULT__DATABASE__ENCRYPTION_KEY"
```

Save the printed value in a password manager. Every later session must set the variable to that same value, and nothing else can open the database. For `moneybin demo` the variable is `MONEYBIN_PROFILE__DEMO__DATABASE__ENCRYPTION_KEY`.

There is no fallback file-store. With the env var unset and no keyring, every command fails with a clear "set `MONEYBIN_PROFILE__DEFAULT__DATABASE__ENCRYPTION_KEY`" error.

## Multi-machine sync

The encrypted DB file is portable; the key is not.

> [!WARNING]
> Concurrent access will corrupt the file. DuckDB is a single-writer embedded engine. Two machines attaching the same `.duckdb` over NFS, SMB, or a cloud-sync folder *at the same time* will corrupt it.

Use one of these patterns to avoid it:

- **Active-passive.** One writer, the other read-only or stopped.
- **Snapshot-and-copy.** `db backup` on source, restore on target. The two machines never share an open file.
- **Pause sync during writes.** Cloud-sync clients racing DuckDB are the same hazard as two machines.

The file and the key travel differently:

- **The file moves freely.** rsync, scp, a cloud-sync folder, and an external drive are all fine. The file is opaque without the key.
- **The key follows separately.** Carry it in a password manager, never in a file beside the snapshot. The [walkthrough](#cross-machine-restore-walkthrough) has you paste it once, at a hidden prompt.

### Cross-machine restore walkthrough

This moves the `default` profile from machine A to machine B. Machine B re-encrypts the data under its own key, so machine A's key is used once and never stored there. Machine B needs MoneyBin installed, a working keyring, and no `default` profile yet. For another profile, name it in `profile create` and add `--profile <name>` to the other commands.

1. On machine A, print the key and save it in your password manager:

    ```bash
    moneybin db key show
    ```

2. On machine A, write an encrypted snapshot:

    ```bash
    moneybin db backup -o ~/moneybin-snapshot.duckdb
    ```

3. Copy the snapshot to machine B. It is unreadable without the key:

    ```bash
    scp ~/moneybin-snapshot.duckdb userB@machineB:~/
    ```

4. On machine B, create the profile, then restore the snapshot in a terminal:

    ```bash
    moneybin profile create default
    moneybin db restore --from ~/moneybin-snapshot.duckdb
    ```

    Confirm the restore first. Then, at `Key this backup was made with`, paste machine A's key and press Enter. It is not displayed and stays out of shell history.

5. Confirm that machine B opens the database from its own keychain and shows your data:

    ```bash
    moneybin db key verify
    moneybin accounts list
    moneybin system doctor
    ```

6. Save machine B's own key in your password manager:

    ```bash
    moneybin db key show
    ```

If you paste the wrong key in step 4, nothing changes on machine B. Run the restore again.

`db key verify` reports `Verified (read-only open)`. Compare the account list and the transaction count on the last line of `system doctor` with machine A.

Keep machine A's database until every check passes and both keys are saved. Then delete both copies of `moneybin-snapshot.duckdb`, or keep one as a backup. The snapshot still opens only with machine A's key.

## Backup and restore

Back up with `moneybin db backup`, store the key separately, and test the restore.

### What `db backup` does

`db backup` publishes a verified, encrypted copy of the database with `0600` permissions. With no arguments it writes `<base>/profiles/<profile>/backups/moneybin_<timestamp>.duckdb`; `-o` takes an explicit destination. Flags are in the [`db` CLI reference](../reference/cli/db.md).

- **The key is separate.** The backup uses the same key as the live database. Retain that key separately: the snapshot contains your imported data (Raw evidence) and your edits (App state), but cannot recover a lost key.
- **What it verifies.** Backup verifies a quiescent encrypted snapshot (no writes in progress) before publishing a complete file.
- **When it refuses.** It refuses an active writer, pending WAL (changes DuckDB has not yet merged into the file), or an existing destination. Close the writer and retry with an unused destination.
- **Filesystem.** The output filesystem must support hard links, for atomic publication without overwriting another file. If backup reports that hard links are unavailable, choose another writable filesystem.
- **Failure messages.** Key, validation, and storage failures report separate recovery guidance rather than advising every failure to close writers.

### What `db backup` does *not* back up

**The keychain entry.** `db backup` copies the database file; it does not copy the OS keychain entry that holds the key.

You can lose access to the keychain through a new machine, a deleted keychain, or an OS reinstall. If you don't have the key written down elsewhere, every backup you ever made is then also unrecoverable. See [Disaster recovery](#disaster-recovery) below.

### What `db restore` does

`db restore` overwrites the live database. Before it does, MoneyBin takes an automatic safety backup (`moneybin_<timestamp>_pre_restore.duckdb`) so you can roll back.

```bash
# Interactive: lists backups in the profile's backup dir and prompts
moneybin db restore

# Pick the newest backup non-interactively
moneybin db restore --latest --yes

# Restore from an explicit path
moneybin db restore --from /path/to/snapshot.duckdb --yes
```

Before it replaces anything, `db restore` opens the backup with the current key. If the backup was made under a different key, it [asks for that key](#restore-a-backup-made-under-an-older-key). If it cannot open the backup, it exits `1` and leaves the live database unchanged.

#### Restore a backup made under an older key

A backup made before `db key rotate`, or on another machine, opens only with the key from that time. Run the restore in a terminal:

```bash
moneybin db restore --from /path/to/old-backup.duckdb
```

Confirm the restore first. Then, at `Key this backup was made with`, paste the **old** key and press Enter. It is not displayed.

MoneyBin re-encrypts the restored data under your current key. Your keychain does not change, the backup file stays as it was, and the automatic safety backup opens with your current key. With a wrong key, the restore exits `1` and your live database is unchanged.

A script cannot enter the key: without a terminal, the restore exits `1` and asks you to rerun it in one. On a host with no keychain, set the [profile's key variable](#supply-the-key-through-an-environment-variable) to the old key instead. The restored database then stays under that key, so keep the variable set to it.

### Restore verification (without clobbering live data)

A backup you've never restored is an assumption, not a backup. Do this at least once after the initial setup, and again whenever you change the backup pipeline.

There is no `db restore --dry-run` today. To verify a backup is restorable, restore it into a scratch profile.

A new profile gets its own key, so the restore asks for the one the snapshot was made with. Get it from `db key show` on the original profile, then paste it at the prompt:

```bash
moneybin profile create restore-test
moneybin --profile restore-test db restore --from /path/to/snapshot.duckdb
moneybin --profile restore-test db info        # confirm it opens
```

`profile create` made the scratch profile active. Switch back to your own profile, then delete the scratch copy:

```bash
moneybin profile switch default
moneybin profile delete restore-test -y
```

### Backup automation

Schedule `db backup` yourself; each run is a one-shot snapshot. **MoneyBin does not manage retention**: old snapshots accumulate until you prune them. Use the `find -mtime` line in this cron pattern, or your backup tool's own retention:

```bash
#!/usr/bin/env bash
set -euo pipefail
export MONEYBIN_PROFILE__DEFAULT__DATABASE__ENCRYPTION_KEY="$(cat /home/moneybin/.moneybin-key)"
DEST=/srv/backups/moneybin/moneybin_$(date +%Y-%m-%d).duckdb
moneybin db backup -o "$DEST"
find /srv/backups/moneybin -name 'moneybin_*.duckdb' -mtime +30 -delete
rsync -a /srv/backups/moneybin/ offsite:/backups/moneybin/
```

Two caveats:

- **Quiet database.** Check `db ps` before snapshotting or schedule for off-hours, because `db backup` refuses an active writer. Copying the file mid-write with another tool produces a corrupt snapshot.
- **Off-site key.** The off-site target stores the same opaque file, but the key still has to live somewhere. Treat the remote host accordingly.

## Disaster recovery

Recovery needs both the database file and its key. There is no vendor reset, no master key, no support email that can decrypt your file. Plan for the failure modes explicitly.

### Lost key + lost backups = irrecoverable

If both the keychain entry and any written-down copy of the key are gone, the database file is permanently opaque. Mitigation, in priority order:

1. **Write the key down once.** Run `moneybin db key show` after `db init`. Store the output in a password manager *and* a paper copy in a safe. Paper survives drive failures, malware, and OS reinstalls.
2. **Take regular backups.** See [What `db backup` does](#what-db-backup-does).
3. **Test a restore at least once.** See [Restore verification](#restore-verification-without-clobbering-live-data).

### Keychain wiped (OS reinstall, profile reset, new machine)

If the file survives but the keychain entry doesn't, the next command fails with `DatabaseKeyError: encryption key not found`. Recover by re-supplying the key. The commands below are for the `default` profile; [other profiles use their own variable](#supply-the-key-through-an-environment-variable):

- **Durably.** In bash or zsh, run this line alone, paste the saved key, and press Enter. It is not displayed:

    ```bash
    read -rs MONEYBIN_PROFILE__DEFAULT__DATABASE__ENCRYPTION_KEY
    ```

    Then store the key in the keychain. On an existing file, `db init` opens it with this key and erases nothing, even though it reports a database as created:

    ```bash
    export MONEYBIN_PROFILE__DEFAULT__DATABASE__ENCRYPTION_KEY
    moneybin db init --yes
    unset MONEYBIN_PROFILE__DEFAULT__DATABASE__ENCRYPTION_KEY
    moneybin db key verify
    ```

- **For a one-shot read.** Set and export the variable the same way, run the command you need, then `unset` it.

## Threat model: what a stolen laptop or synced folder reveals

What encryption at rest buys you depends on where the key is when the file leaves your control:

```mermaid
flowchart LR
    A[Stolen .duckdb file] -->|attacker has key?| B{Key location}
    B -->|"Keychain on<br/>stolen machine"| C[Readable if attacker<br/>gets into the user account]
    B -->|"Synced folder, but key only<br/>on original machine"| E[Unreadable to the<br/>cloud provider]
```

### Encrypted DB file alone, no key

Unreadable. AES-256-GCM with a 256-bit random key has no shortcut. This is the case for:

- a stolen disk image;
- a `.duckdb` file pulled out of a cloud-sync folder by the cloud provider;
- a backup tape;
- a leaked rsync target.

### Stolen laptop with the user logged in

The attacker has the key. The OS keychain is unlocked because your session is unlocked.

The practical defense is **full-disk encryption + screen-lock policy**, not the application-level encryption. MoneyBin already did its job by keeping the key out of the file.

### Synced folder on one machine, key on the same machine

The file in the cloud (iCloud, Dropbox, OneDrive) is encrypted, and the cloud provider cannot read it. Anyone with logged-in access to the *original* machine has both the file and the key. The encryption protects you against the cloud provider, not against the person at your unlocked desk.

### Synced folder, key only on another machine

The file on the second machine is unreadable until you put the key there. This is the deliberate behaviour, not a bug: your data doesn't follow the file just because the file follows the sync.

The full treatment (malware, AI-vendor data flow, a lost key) is in the [Threat Model](threat-model.md).

## What's intentionally not protected

Encryption at rest is a defense against snapshots of your data: disk images, sync replicas, backup tapes. These are outside it.

### Memory of running MoneyBin processes

While MoneyBin runs, the encryption key lives unmasked in the moneybin process's memory. A debugger or memory dump on the live process recovers it. The defense is OS-level.

### Anyone with a live unlocked keychain session on the same machine

Encryption at rest is not a defense against an attacker who can already act as you on a machine that's unlocked and running. Use a screen lock when you walk away.

### Tool results sent to a hosted LLM

If you connect Claude Desktop, ChatGPT, Cursor, or another MCP client and ask a question, the data needed to answer goes to the model provider. The MCP host's privacy policy applies. This is the entire point of the AI integration.

- **Masked.** Account and routing numbers, before a result leaves the process, when they sit in a field typed as one.
- **How masking decides.** On every typed surface it follows a field's declared class, not a content scan. An account number embedded in a description or a note is not caught.
- **`sql_query` on `raw` and `prep`.** These declare 70 columns built to hold an account identifier. Every other value there is returned as stored, and `raw.pdf_*` rows only after you consent.
- **Not masked today.** Amounts, balances, descriptions, merchant names, and dates. The consent gate that would withhold `medium` and `high` sensitivity results is on the roadmap.

**Local AI apps are not consent-gated.** A client on your computer gets amounts, balances, descriptions, and dates with no consent step. Only account and routing numbers are masked, and statement text and `raw.pdf_*` rows need consent.

Treat every answer as sent to that client's model provider. Read [What the AI Provider Sees](what-the-ai-sees.md), the per-tool account, before you connect real data. [MCP Server](mcp-server.md) has the trust model and what each surface sends.

### Logs

Treat the log directory (`<base>/profiles/<profile>/logs/`) as semi-trusted: don't paste log files into public bug reports without skimming them first.

MoneyBin's log statements record counts, ids, and status codes, not amounts, descriptions, or account numbers. Nothing filters a line after it is written, so a statement that got this wrong would reach disk.

## Migrations and schema evolution

MoneyBin applies schema migrations automatically on first open after a package update. You don't normally invoke the migration system; the power-user commands are there when you want to:

- `db migrate status` reports applied, failed, and pending migrations and drift.
- `db migrate apply` runs what is pending and retries what failed. `--dry-run` previews it.

The flags are in the [`db` CLI reference](../reference/cli/db.md). Status on a new profile:

```console
$ uv run moneybin db migrate status
Migration status
Baseline:             V082 (fresh-baseline)
Applied migrations:   1
Pending migrations:   0
Version moneybin:     0.1.0
Version sqlmesh:      0.236.3
Version utc_contract: 2
┏━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┓
┃ id   ┃ applied at                             ┃ name                                ┃
┡━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┩
│ V082 │ 2026-10-31 03:38:22.401611+00:00 [UTC] │ V082__alpha_baseline (success), 0ms │
└──────┴────────────────────────────────────────┴─────────────────────────────────────┘
```

A new profile records one baseline row. A profile that already reached V082 keeps its 79 rows and reports `absorbed-ladder`.

How migrations behave:

- **Baseline.** V001–V082 are absorbed into the schema files. A database that did not reach V082 is refused before any write, and the message names the revision that can bring a copy forward.
- **Forward-only.** Migrations apply in version order; there is no down-migration. Recovery from a bad migration is "restore from backup, fix the code, re-apply".
- **Atomic per step.** Each migration runs inside a transaction; a failure rolls back that step. Subsequent migrations don't run until the failure is resolved.
- **Self-heal on body changes.** A previously-failed migration's body may have changed since the failure (e.g. you pulled a fix). The runner then clears the stale failure row and retries automatically. No manual cleanup is required.
- **Retry the same body.** Run `moneybin db migrate apply`.
- **Drift detection.** `migrate status` reports if materialized `core.*` tables are missing columns the current models expect. The next command rebuilds them, or run `moneybin transform apply`.

After a schema change, downstream views and reports are refreshed by the data pipeline. See the [Data Pipeline guide](data-pipeline.md) for what gets re-derived and when.

## Day-to-day operational commands

These commands show what holds the database open, query it, and open a shell or browser UI on it. The flags and output formats are in the [`db` CLI reference](../reference/cli/db.md).

| Command | What it does |
|---|---|
| `db ps` | Lists the processes holding the database file open. |
| `db kill` | Sends them SIGTERM, as a last resort for a stuck writer. |
| `db shell` | Opens an interactive DuckDB shell with the encrypted database pre-attached as `moneybin`. |
| `db query` | Runs one statement. |
| `db ui` | Opens the DuckDB web UI in a browser, attached the same way. |
| `db info` | Reports path, size, tables, and whether the key is available. |

**`db shell`, `db query`, and `db ui` can change your data.** They attach the database read-write, so an `UPDATE` or `DELETE` you run is saved, with no audit record and no undo. They also show account and routing numbers unmasked.

While one of them is open, other `moneybin` commands cannot open the database. Most wait 10 seconds, then fail and name `duckdb` as the holder. Close the session (`.quit` in the shell, Ctrl+C for the UI) and run the command again.

No browser view is read-only today. For reads that cannot change data, use [`moneybin sql query`](sql-access.md) in the terminal, which also masks those numbers.

Check `db ps` before a backup or restore; backup refuses active writers and pending WAL:

```console
$ uv run moneybin db ps
Processes: No other processes have moneybin.duckdb open
```

### How `db shell`, `db query`, and `db ui` receive the key

The key appears in neither the command line nor a file.

1. MoneyBin resolves the profile-specific key.
2. It supplies the key through a private environment variable of the DuckDB CLI child process.
3. It passes the DuckDB CLI a key-free startup command. That runs `ATTACH '<path>' (..., ENCRYPTION_KEY getenv('MONEYBIN_DATABASE__ENCRYPTION_KEY'))` and then `USE moneybin`.

The DuckDB CLI binary must be installed separately (see [duckdb.org/docs/installation](https://duckdb.org/docs/installation/)). `db shell` exits with a hint if it's missing.

## Next steps

If you have not yet, [save the key](#show-the-key) off this machine and [test a restore](#restore-verification-without-clobbering-live-data). Then read:

- [Threat Model](threat-model.md): what's protected, what isn't, including the AI-vendor data flow.
- [Profiles](profiles.md): how per-profile databases and keychain entries are isolated.
- [MCP Server](mcp-server.md): sensitivity tiers and what tool output reveals.

## Capture notes

The `db info` key line, table-cap summary and next-step line use the current renderer. The next-step line was captured separately without reopening the profile. The retained table and receipt excerpts are from the original capture.
