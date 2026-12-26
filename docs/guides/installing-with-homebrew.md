<!-- Last reviewed: 2026-12-26 -->
# Install MoneyBin with Homebrew

Install, upgrade, and remove the `moneybin` command with Homebrew. The formula becomes available with the first MoneyBin release; until then, [install from source](getting-started.md#1-install-from-source).

## Before you begin

- **[Homebrew](https://brew.sh/)** on an Apple silicon Mac or on Linux. Intel Macs are not supported, because several dependencies publish no Intel macOS build. Install from source there.
- **A network connection.** Homebrew downloads MoneyBin from its GitHub Release and the dependencies from PyPI. It checks every file against a pinned checksum, except the build tools for one small dependency compiled from source.

## Install

1. Install the formula:

   ```bash
   brew install bsaffel/tap/moneybin
   ```

2. Build the synthetic demo profile to check that it works:

   ```bash
   moneybin demo
   ```

3. Connect your AI client:

   ```bash
   moneybin mcp install --client claude-desktop
   ```

Other guides write commands as `uv run moneybin …` for a source checkout. With Homebrew, leave out `uv run`.

## Upgrade

> [!WARNING]
> A new version can migrate your database to a newer format. An older version can't open it afterwards, so a backup is the only way back.

1. Back up the active profile's database. Repeat with `--profile <name>` for each other profile:

   ```bash
   moneybin db backup
   ```

2. Upgrade:

   ```bash
   brew upgrade moneybin
   ```

3. Restart your AI client so it starts the new version.

A plain `brew upgrade` upgrades MoneyBin along with everything else. To upgrade MoneyBin only when you choose, run `brew pin moneybin`.

## Remove

```bash
brew uninstall moneybin
```

Your profiles, databases, backups, and settings stay in `~/.moneybin`, and the encryption keys stay in your system keychain. If you scheduled a daily sync, run `moneybin sync schedule remove` before uninstalling. Remove the MoneyBin entry from your AI client's settings too.

## Next steps

- [Getting started](getting-started.md#2-try-it-on-synthetic-data) — import your own data
- [Database and security](database-security.md) — back up and restore a profile
