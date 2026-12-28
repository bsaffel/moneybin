<!-- Last reviewed: 2026-12-26 -->

# CLI Startup Flow

Use this page when you change CLI startup, add a command, or debug a slow launch. It traces how `moneybin <command>` actually runs from the shell to the command body. This deep technical view documents the cold-start path (the `--help` invariant), profile resolution, and the lazy-import patterns that keep cold start fast.

If you use MoneyBin rather than work on it, start with one of these guides:

- [`docs/guides/cli-reference.md`](../guides/cli-reference.md) — the user-facing command reference.
- [`docs/guides/profiles.md`](../guides/profiles.md) — the profile model, including how to select a profile per command.
- [`docs/guides/database-security.md`](../guides/database-security.md) — the encryption-key lifecycle and headless deployments.

## The cold-start path

Startup imports the CLI, handles top-level flags in `main_callback`, and leaves profile-directory and database I/O to the command body.

```mermaid
sequenceDiagram
    participant Shell
    participant Python
    participant Main as moneybin.cli.main
    participant Typer
    participant Callback as main_callback
    participant Leaf as command body

    Shell->>Python: exec moneybin <cmd> [--profile X] [-v]
    Python->>Main: import moneybin.cli.main
    Main->>Main: instantiate Typer app, register groups
    Python->>Main: main()
    Main->>Typer: app()
    alt root --help
        Typer-->>Shell: complete grouped help, exit 0
    else callback path
    Typer->>Callback: parse top-level flags
    alt no subcommand
        Callback->>Callback: validate explicit profile-name format
        Callback-->>Shell: short command menu, exit 0
    else subcommand present
    Callback->>Callback: stash_cli_flags(profile_name, verbose)
    Callback->>Callback: setup_observability(profile=None)
    Callback->>Callback: maybe set_current_profile(name) — no I/O
    Callback->>Callback: register_profile_resolver(resolve_profile)
    Typer->>Leaf: dispatch to subcommand
    Leaf->>Leaf: lazy imports + get_database()
    Leaf-->>Shell: stdout / stderr, exit code
    end
    end
```

1. **Shell exec.** The `moneybin` console script is registered by `pyproject.toml`:

   ```toml
   [project.scripts]
   moneybin = "moneybin.cli.main:main"
   ```

   The launcher script created by `uv`/`pip` is what the shell finds on `PATH`.

2. **Python import.** Python imports `moneybin.cli.main`, which imports Typer, the config helpers, and the observability setup. Two things are **not** imported here:

   - Command-group modules in [`src/moneybin/cli/commands/`](../../src/moneybin/cli/commands/). The root group imports each one the first time that command is resolved.
   - Heavy transitive dependencies (`fastmcp`, `sqlmesh`, `polars`). They live inside individual command bodies (see [Cold-start hygiene](#cold-start-hygiene)).

3. **Typer app instantiation.** The root uses `cls=RootGroup`, `no_args_is_help=False`, and `invoke_without_command=True`.

   Commands are not attached with `app.add_typer(...)`. They are declared in `_MoneyBinRoot.lazy_commands` (`main.py`) as a module and attribute to import on first use.

   `navigation.HELP_SECTIONS` governs root ordering, section headings, and short descriptions. `RootGroup` renders root help and completion from those entries alone, so listing every command imports none of them.

4. **Typer argument parsing.** Typer (a thin layer over Click) parses argv, identifies the leaf command, and routes through `main_callback` on the way down.

5. **`main_callback` runs.** It does no I/O against the profile dir or database.

   - **Without a subcommand:** validates an explicit profile-name format, prints the nine-command starting menu, and returns before runtime setup.
   - **With a subcommand:** stashes flags and calls `setup_observability` with no profile. It eagerly validates the profile name when one is explicit, and registers the lazy resolver where needed.

6. **Leaf command body runs.** First call to `get_settings()` / `get_current_profile()` fires the lazy resolver. First call to `get_database()` opens the encrypted DuckDB connection.

## Cold-start hygiene

`--help`, shell autocomplete, every E2E test, and every CLI invocation pay the module-import cost for `moneybin.cli.main`. That cost is the budget. The rules in [`.claude/rules/cli.md`](../../.claude/rules/cli.md) → "Cold-Start Hygiene" enforce three invariants.

### The `--help` invariant

`--help` and `-h` MUST be side-effect free:

- No first-run wizard, no `config.yaml` writes.
- No profile-directory creation, no log file rotation.
- No database connection, no keychain lookup.
- No network calls.

Three paths stay safe for different reasons:

- **Root `moneybin --help`.** Typer short-circuits it before any callback or command body runs.
- **Bare-group invocations** (`moneybin db`, `moneybin import`). They exit via `no_args_is_help=True` before the subcommand body runs.
- **`moneybin <subgroup> --help`.** The callback runs, but only stashes flags and registers the resolver. `main_callback` itself is inert: no `get_settings()`, no `resolve_profile()` call.

Bare `moneybin` runs the callback's discovery branch and exits successfully. This branch validates an explicit profile name without selecting a profile. It then renders the starting menu without observability setup or resolver registration. Subcommand paths use `set_current_profile(name)`, a format-and-cache update with no I/O.

### Lazy imports in command bodies

Heavy transitive imports MUST be deferred inside the function that needs them:

```python
# src/moneybin/cli/commands/mcp.py
@app.command("list-prompts")
def mcp_list_prompts(...) -> None:
    from moneybin.mcp.server import (
        mcp,  # defer fastmcp import to subcommand body
    )
    ...
```

A plain comment naming the cost is the whole convention; there is no
suppression to add. Ruff's `select` omits `PL`, so a `# noqa: PLC0415` would
suppress nothing. `RUF100` (in `select`) rejects any inert `noqa` in
`ruff check .`, not just this one. The pattern itself is greppable by
structure: an `import` indented inside a function body.

The same applies to anything that pulls a parser, ORM, or large package graph:
`fastmcp`, `sqlmesh`, `polars`.

The non-obvious failure mode is `from x import Y` at module top of any command file. Transitive imports from helper modules those files load count too. Either one loads the heavy graph for *every* invocation: `--help`, autocomplete, every E2E subprocess.

The CLI feels fine in isolation but the test suite slows by a factor of N over time. The CI guard described [below](#measuring-cold-start) catches regressions early.

### `main_callback` stays inert

The callback NEVER calls `resolve_profile()` directly. That is the single rule that keeps `--help` and bare-group invocations side-effect free.

The callback in [`src/moneybin/cli/main.py`](../../src/moneybin/cli/main.py) first handles discovery: with no subcommand, it validates an explicit profile-name format and renders the starting menu. It returns before the following subcommand setup:

1. **Stash flags.** `stash_cli_flags(profile_name, verbose)` writes to a module-level `_CLIFlags` dataclass.
2. **Start console logging.** `setup_observability(stream="cli", verbose=verbose, profile=None)` sets up console logging only. There is no file handler yet because the profile isn't resolved.
3. **Guard `demo`.** If `ctx.invoked_subcommand == "demo"` and `--profile` was passed explicitly, raise `typer.BadParameter` (exit 2). There is still no directory or DB I/O.
4. **Set an explicit profile.** When `--profile <name>` or `MONEYBIN_PROFILE` is explicit, call `set_current_profile(name)`. This validates the name format and updates the `_current_profile` module variable: no directory check, no YAML read, no DB open.
5. **Register the resolver.** When `ctx.invoked_subcommand` is none of `"profile"`, `"synthetic"`, `"demo"`, call `register_profile_resolver(resolve_profile)`. The resolver fires the first time anything calls `get_settings()` or `get_current_profile()`.

The `demo` guard exists because `demo` always targets the dedicated `demo` profile and rejects being pointed elsewhere. An ambient `MONEYBIN_PROFILE` env var is tolerated and overridden; only the explicit flag is rejected.

## Measuring cold start

Measure import cost with `-X importtime`. There is no formal latency target pinned in the codebase. As a working baseline, `moneybin --help` runs in roughly **250 ms** end-to-end, best of three subprocess invocations. That figure is from a developer laptop with warm OS file caches. The underlying `import moneybin.cli.main` accounts for the bulk of it.

First invocation after a cold boot or branch switch can be 1–2 s while Python's `.pyc` cache and the OS page cache warm up. Numbers vary across machines, so measure on yours rather than trusting these.

Profile heavy imports with `-X importtime`:

```bash
uv run python -X importtime -c "import moneybin.cli.main" 2>&1 | tail -30
```

Read the rightmost `cumulative` column to find the heavy modules. None of these should appear on the cold-start path:

- `fastmcp` (~150 ms)
- `sqlmesh` (~300 ms cold)
- `polars` (~100 ms)

The regression guard is the unit test [`tests/moneybin/test_cli/test_cold_start.py`](../../tests/moneybin/test_cli/test_cold_start.py). It imports `moneybin.cli.main` in a clean subprocess and asserts that none of `fastmcp.*`, `sqlmesh.*`, or `polars.*` end up in `sys.modules`. It runs as part of the unit-test job in [`ci.yml`](../../.github/workflows/ci.yml), so an eager import added in a PR fails CI before merge.

### Verifying `--help` is side-effect free

The behavioral test is [`tests/moneybin/test_cli/test_help_no_wizard.py`](../../tests/moneybin/test_cli/test_help_no_wizard.py). It covers both the behavioral path and the filesystem, as defense-in-depth:

1. It parametrizes every command group and mocks `ensure_default_profile`.
2. It runs `--help` via Typer's `CliRunner`.
3. It asserts the wizard was never called.
4. It asserts nothing wrote `profiles/` under a fake `HOME`.

For a manual smoke check, point [`MONEYBIN_HOME`](../guides/profiles.md#base-directory-resolution) at a clean home:

```bash
rm -rf /tmp/mb-test-home
MONEYBIN_HOME=/tmp/mb-test-home moneybin --help
ls -la /tmp/mb-test-home 2>/dev/null   # should not exist
```

## Profile resolution flow

For subcommands, a profile name you supply is set before the command body runs. Without one, the name is chosen on first use:

- **Eager:** the user supplies a profile name explicitly.
- **Lazy:** the resolver fires from the first `get_settings()` call inside the command body.

Root discovery returns before either path.

```mermaid
flowchart TD
    A[main_callback entry] --> R{no subcommand?}
    R -->|yes| S[validate explicit profile-name format<br/>render short menu and return]
    R -->|no| Z{invoked_subcommand == demo<br/>AND --profile explicit?}
    Z -->|yes| ZZ["raise BadParameter (exit 2)<br/>demo owns its own profile"]
    Z -->|no| B{--profile flag<br/>or MONEYBIN_PROFILE?}
    B -->|yes| C["set_current_profile(name)<br/>name validation only"]
    B -->|no| D[skip eager set]
    C --> E{invoked_subcommand in<br/>profile / synthetic / demo?}
    D --> E
    E -->|yes| F[return — these manage<br/>their own profile lifecycle]
    E -->|no| G[register_profile_resolver]
    G --> H[command body runs]
    F --> H
    H --> I{first get_settings or<br/>get_current_profile call?}
    I -->|profile already set<br/>by eager path| J[skip resolution]
    I -->|profile is None<br/>and resolver registered| K[resolve_profile fires]
    K --> L[walk priority chain]
    L --> M["set_current_profile(name)"]
    M --> N[validate profile dir exists]
    N --> O[re-init observability<br/>with profile-scoped log files]
```

### Eager path (no I/O)

For a subcommand, when `--profile <name>` is on argv, or `MONEYBIN_PROFILE` is in the environment, `main_callback` calls `stash_cli_flags(...)` followed by `set_current_profile(name)`. This is just module-state mutation:

- `_current_profile` gets the normalized name.
- `_current_settings` is invalidated.
- The per-process encryption-key cache is invalidated so the next `Database()` open re-fetches.

No filesystem touch. No keychain touch. Safe for `--help` and bare-group invocations.

### Lazy path

When neither flag nor env var is set, `main_callback` registers the lazy resolver `resolve_profile` (in [`src/moneybin/cli/utils.py`](../../src/moneybin/cli/utils.py)). The resolver fires the first time a command body actually needs configuration. The trigger is the `_maybe_resolve_profile()` shim inside `config.get_settings()` / `config.get_current_profile()`.

### Profile-selection precedence

The `--profile` flag wins, and the first-run wizard is the last resort. `resolve_profile()` walks this chain top-down, and the first source that produces a name wins:

| Priority | Source | Notes |
|---|---|---|
| 1 | `--profile <name>` flag | Stashed by `main_callback` via `stash_cli_flags`. Source = `"--profile flag"`. |
| 2 | `MONEYBIN_PROFILE` env var | Read once per process at resolver time, not at module import. Source = `"MONEYBIN_PROFILE env var"`. |
| 3 | `<base>/config.yaml` → `active_profile` | Set by `moneybin profile switch <name>`. Read via `ensure_default_profile()`. |
| 4 | First-run wizard | Interactive prompt that creates the profile and writes `config.yaml`. Only fires when (1)–(3) all miss. |

`<base>` is the MoneyBin home: `~/.moneybin` on a typical install, unless `--home` or `MONEYBIN_HOME` overrides it. See [Base directory resolution](../guides/profiles.md#base-directory-resolution) for the full order.

Setting both `--profile` and `MONEYBIN_PROFILE` is fine; the flag wins. To pin a profile for a long-running process, set `MONEYBIN_PROFILE` in a systemd unit or `Dockerfile` `ENV`. This is the recommended way. It overrides whatever `config.yaml` says without modifying user state.

After the chain returns a profile name, the resolver:

1. Calls `set_current_profile(name)`.
2. Checks `<base>/profiles/<normalized>/` exists. If not, emits a hint to `profile list` / `profile create <name>` and exits 1.
3. Calls `setup_observability(stream="cli", verbose=_flags.verbose, profile=name)`. This is the call that actually opens the log file.
4. Logs `Using profile: X` at INFO, and the resolution source (`--profile`, `MONEYBIN_PROFILE`, config file, or first-run wizard) after it.

**Where the log file is.** It is scoped to the profile and stream: `<base>/profiles/<profile>/logs/cli_<YYYY-MM-DD>.log`. There is one file per stream per day; see `session_log_path()` in [`src/moneybin/logging/config.py`](../../src/moneybin/logging/config.py).

**Where the two messages go.** Both reach the log file. On the CLI stream, INFO records reach the console only under `--verbose`, so a normal run prints neither (`_ConsoleNoiseFilter` in `src/moneybin/logging/config.py`). See `.claude/rules/cli.md` → "Keeping the console readable".

### Bare-group invocations and recovery commands

`moneybin db --help`, `moneybin import` (no args), and `moneybin db` (no args) all reach `main_callback`. The callback runs, stashes flags, optionally validates an explicit `--profile`, and registers the resolver.

Typer then exits **before** any command body runs. It prints the group's help text (via `no_args_is_help=True`) or the `--help` output. The resolver is registered but never fires. No profile dir is read, no log file is opened.

When `ctx.invoked_subcommand` is `"profile"`, `"synthetic"`, or `"demo"`, `main_callback` returns before `register_profile_resolver(...)`. All three manage their own profile lifecycle:

- **`profile` and `synthetic`** call `get_current_profile(auto_resolve=False)` internally. They never trigger the lazy chain, even if the resolver were registered. `profile create <new>` legitimately runs against a profile that doesn't exist yet.
- **`demo`** never calls the resolver either. It always points itself at the hardcoded `demo` profile via `DemoService`. Per the [`demo` guard](#main_callback-stays-inert), it rejects an explicit `--profile` before reaching this branch.

## Settings load

`get_settings()` is a pure read:

1. It returns the cached `MoneyBinSettings` if present.
2. Otherwise it calls `_maybe_resolve_profile()` to fire the lazy resolver.
3. It then constructs and caches `MoneyBinSettings(profile=_current_profile)`.

It does not create directories, load the encryption key, or touch the database. Calling it before any profile is set raises `RuntimeError`. Environment variables use the `MONEYBIN_` prefix with `__` for nesting (e.g. `MONEYBIN_DATABASE__PATH`).

## Database open

Database open happens inside the command body, on the first `get_database()` call. Two pages cover the details:

- [`docs/guides/database-security.md`](../guides/database-security.md) → "How encryption works in MoneyBin" for the attach mechanics.
- [`docs/specs/database-writer-coordination.md`](../specs/database-writer-coordination.md) for the read/write contract.

Two errors are routinely surfaced by `handle_cli_errors()`:

- `DatabaseKeyError` — encryption key not in keychain or env. Recovery: `moneybin db unlock` (or set `MONEYBIN_PROFILE__DEFAULT__DATABASE__ENCRYPTION_KEY` for `default`; [other profiles use their own variable](#encryption-key-resolution)).
- `DatabaseNotInitializedError` — the `.duckdb` file does not exist for this profile. Recovery: `moneybin db init`.

Both are classified user-facing errors. Stack traces are not surfaced.

## Encryption-key resolution

The encryption key comes from the OS keychain, then from an environment variable. It is only loaded on the first `get_database()` call inside the command body; cold-start does not load it. [`SecretStore.get_key`](../../src/moneybin/secrets.py) walks this chain:

1. **OS keychain** — `service="moneybin-<profile>"`, `username="DATABASE__ENCRYPTION_KEY"`. The default mode on macOS/Linux desktops with a working keyring.
2. **Profile-scoped env var** — `MONEYBIN_PROFILE__DEFAULT__DATABASE__ENCRYPTION_KEY` for `default`. This fallback supports headless deployments when the keychain entry is missing or the backend is unavailable.
3. **`SecretNotFoundError`** — raised by `SecretStore`, wrapped by `Database` as `DatabaseKeyError` with a recovery message naming the active profile's environment variable.

To name the env var for another profile, uppercase the normalized profile name and replace hyphens with underscores.

The runtime read path is always "keychain → env var." There is no separate "passphrase mode" at startup. Passphrase derivation (Argon2id) happens during `moneybin db init` / `db key rotate` and writes the derived AES-256-GCM key to the keychain.

The key is cached with its profile identity in `database.py:_cached_encryption_key` after the first successful read; a different profile cannot reuse it. `set_current_profile()` also invalidates this cache so profile switches re-fetch.

In a container, inject the key via `--env-file` or Docker secrets and pre-set `MONEYBIN_PROFILE`. Full headless-deployment recipes live in [`docs/guides/database-security.md`](../guides/database-security.md) → "Headless and cron deployments."

## State available to the command body

The leaf command body starts with its settings and database one call away:

- The profile is resolved (eagerly or lazily) and `_current_profile` is set.
- `get_settings()` returns a frozen `MoneyBinSettings` for that profile.
- The first `get_database()` call inside the body opens the encrypted connection.
- The body typically wraps work in `with handle_cli_errors():`, or `with sqlmesh_command(...)` for SQLMesh-fronted operations. The wrapper routes classified user errors to the standard `×`-prefixed console line and `typer.Exit(1)`.

Three contracts govern what the body emits:

- **Rendering** follows the `--output {text,json}` contract from [`.claude/rules/cli.md`](../../.claude/rules/cli.md). JSON output uses the response envelope defined in `moneybin.protocol.envelope`.
- **Streams:** diagnostic output goes to stderr; data output goes to stdout.
- **Exit codes** follow the docker/kubectl convention (`0` success, `1` runtime error, `2` usage error). See [`docs/guides/cli-reference.md`](../guides/cli-reference.md) for the full table.

## Headless and non-TTY behavior

Resolve the profile before the command runs, so the first-run wizard never enters the chain. Do it in one of two ways.

**Set environment variables** in a container or systemd unit:

```dockerfile
ENV MONEYBIN_PROFILE=primary
ENV MONEYBIN_PROFILE__PRIMARY__DATABASE__ENCRYPTION_KEY=<hex>
```

- **Profile.** Its directory must already exist, or the resolver exits 1. See [Set up a headless host](../guides/profiles.md#set-up-a-headless-host).
- **Key.** `<hex>` is the output of `moneybin db key show`. See [Supply the key through an environment variable](../guides/database-security.md#supply-the-key-through-an-environment-variable).
- **Containers.** Inject the key via `--env-file` or Docker secrets, as [Encryption-key resolution](#encryption-key-resolution) describes.

**Or mount a pre-initialized profile.** Mount `<base>/config.yaml` with `active_profile` set, plus a `<base>/profiles/<name>/` tree created on a machine that had a working keyring.

### When the wizard fires without a terminal

If stdin is closed or empty, the command exits with code 1: a clean failure, but not a friendly one. The first-run wizard (`ensure_default_profile` → `prompt_for_profile_name`) is a raw blocking `input()` call with no `sys.stdin.isatty()` guard in front of it. In that context:

1. `input()` raises `EOFError`.
2. The wizard catches it as a cancellation and raises `KeyboardInterrupt`.
3. The resolver maps that to `typer.Abort()` (exit code 1).

### Container build time

`moneybin --help` during `docker build` is safe: the `--help` invariant guarantees no filesystem writes.

`moneybin profile create` during build is discouraged. It touches `$HOME`, requires a keyring, and bakes the encryption key into an image layer. Run `profile create` at container start, not at image build.

## Concurrency across processes

Two `moneybin` processes can read the same profile at once, but writers take turns. DuckDB is single-writer per file:

- **Readers.** Multiple `read_only=True` attaches against the same profile DB coexist freely across processes.
- **Writers.** Multiple write-mode `Database()` opens serialize via the file lock. The second writer acquires the lock when the first releases it, or surfaces `DatabaseLockError`.

The second writer retries with exponential backoff until `max_wait` seconds have passed (default 10 s, `DEFAULT_WRITE_LOCK_MAX_WAIT_SECONDS` in [`src/moneybin/config.py`](../../src/moneybin/config.py)). The error message identifies the blocking process when `lsof` is available.

For containers sharing a volume, pick active-passive rather than active-active. Multiple sidecars writing to the same profile DB at once will see lock errors under load. The safe pattern is one container as the writer (sync, transform) and others as read-only consumers (MCP server, query CLI).

See [`docs/specs/database-writer-coordination.md`](../specs/database-writer-coordination.md) for the full coordination model.

## Failure-mode catalog

Match the symptom of a regression in this layer to its likely cause and where to look first:

| Symptom | Likely cause | Where to look |
|---|---|---|
| `moneybin --help` slow (>500 ms steady state) | Eager import of `fastmcp` / `sqlmesh` / `polars` (or a transitive helper) at module top of a command file | `uv run pytest tests/moneybin/test_cli/test_cold_start.py -v`; then `-X importtime` to find the offender |
| First-run wizard fires during a CLI call that should be inert (e.g. `--help`, `moneybin db --help`) | `main_callback` calling `resolve_profile()` directly, or a callback running inside a leaf that should defer | `test_help_no_wizard.py`; audit `main.py` for any path that hits `ensure_default_profile` outside the resolver |
| Log file written to an unexpected path | `setup_observability(profile=...)` called with the wrong profile, or before `set_current_profile` | Trace the `profile=` argument in every `setup_observability` call site |
| Cold start blocks on network or DB unlock | Violation of the `--help` invariant or the inert-callback rule — something on the import path is opening a connection or hitting an API | Reproduce with `MONEYBIN_HOME=/tmp/empty moneybin --help`; if it hangs, bisect via `-X importtime` |
| `moneybin <cmd>` in a container exits with `typer.Abort` and no obvious error | Wizard fired in a non-interactive context; stdin EOF cancelled it | Pre-set `MONEYBIN_PROFILE` and ensure the profile dir exists |

## Edge cases by invocation

These cases cover root and group help, commands that manage their own profile, and `logs` with no stream.

- **`moneybin` (bare root).** `main_callback` prints the short menu and exits 0 without loading a profile or initializing observability. A malformed explicit `--profile` value exits 2 before rendering the menu.
- **`moneybin --help`.** Typer prints help and exits. `main_callback` does not run. No profile resolution, no DB open.
- **`moneybin <subgroup> --help`.** `main_callback` runs (inert), Typer prints the subgroup help, exits. Resolver is registered but never fires.
- **`moneybin db` (bare group).** `main_callback` runs (inert), Typer exits with the group's help via `no_args_is_help=True`. Resolver is registered but never fires.
- **`moneybin profile create <new>` / `moneybin synthetic ...`.** `main_callback` skips `register_profile_resolver(...)`. The eager `set_current_profile(name)` still runs if `--profile` was supplied. Both subgroups use `get_current_profile(auto_resolve=False)` internally.
- **`moneybin demo`.** `main_callback` skips `register_profile_resolver(...)` the same way. `DemoService` sets the active profile to the hardcoded `demo` profile itself rather than relying on the lazy chain.
- **`moneybin demo --profile other`.** Rejected before any profile or I/O work. The guard clause in `main_callback` raises `typer.BadParameter` (exit 2) because `demo` cannot be pointed at a non-`demo` profile. <!-- cli-invocation-ok: documents the rejection -->
- **`moneybin logs` (no stream argument).** Exits 2 with the command's own usage message *before* calling `get_settings()`, so the wizard never runs for usage errors.

The `logs` check is explicit body validation, not Typer's built-in required-argument check. `stream` is an optional Typer argument, so `--print-path` and `--prune` can run without one. The command body itself checks `stream is None and not print_path and not prune`.

## Extending the CLI

Where to add a new command (per [`.claude/rules/cli.md`](../../.claude/rules/cli.md) → "Leaf Commands vs Sub-Groups"):

- **New subcommand in an existing group:** add a function in the relevant module under `src/moneybin/cli/commands/<group>/`. Use `<group>_<verb>` naming.
- **New sub-group:** create `src/moneybin/cli/commands/<group>/__init__.py` with its own `typer.Typer(no_args_is_help=True)`, then register it from `src/moneybin/cli/main.py` via `app.add_typer(...)`.
- **New top-level leaf:** add a free function named `<name>_command` and register with `app.command(name=...)(...)`.

For either root registration, update the menu entries too:

1. Add the command and its concise summary to the appropriate section in `navigation.HELP_SECTIONS`, alphabetically within that section.
2. Add it to `SHORT_COMMANDS` only when it belongs in the starting menu.
3. Keep detailed help on the command or sub-app itself.
4. When intentionally changing the menu, update the independent approved-layout expectations in [`test_help_navigation.py`](../../tests/moneybin/test_cli/test_help_navigation.py). Its catalog comparison catches omissions and drift.

If your new command needs a heavy import, put it inside the function body. Add a plain comment naming the cost (`# <dep> is not cold-start cheap`), per the pattern in `mcp.py` and `transform.py`.

Before opening the PR, verify cold start stays clean:

```bash
uv run pytest tests/moneybin/test_cli/test_cold_start.py tests/moneybin/test_cli/test_help_no_wizard.py -v
```

See [CONTRIBUTING.md → "Adding a new CLI command"](../../CONTRIBUTING.md#adding-a-new-cli-command) for the full recipe (test layer expectations, JSON-output parity, `--help` audit).
