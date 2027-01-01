#!/usr/bin/env bash
#
# Install MoneyBin with Homebrew from a rendered formula and run the real user
# path: first run, demo, MCP config, scheduled-sync launcher, uninstall.
#
# Usage: scripts/smoke_homebrew.sh DIST_DIR | FORMULA_FILE
#   DIST_DIR       Unpublished files; the formula is rendered to install them.
#   FORMULA_FILE   A published formula, installed from the URLs it names.
#   WORK_DIR   Scratch directory outside the repo. Default: a fresh mktemp -d.

set -euo pipefail

SCRIPTS="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export WORK_DIR="${WORK_DIR:-$(mktemp -d)}"
export HOMEBREW_NO_AUTO_UPDATE=1 HOMEBREW_NO_ENV_HINTS=1
TAP=moneybin/smoke

if [ -d "$1" ]; then
  FORMULA="$(mktemp -d)/moneybin.rb"
  uv run --no-project --python 3.12 "$SCRIPTS/render_homebrew_formula.py" --dist "$1" \
    --base-url "file://$(cd "$1" && pwd)" --output "$FORMULA"
else
  FORMULA="$1"
fi

# GitHub's Linux runners ship Homebrew but leave it off PATH.
command -v brew > /dev/null || eval "$(/home/linuxbrew/.linuxbrew/bin/brew shellenv)"

brew tap-new --no-git "$TAP"
cp "$FORMULA" "$(brew --repository "$TAP")/Formula/moneybin.rb"
brew style "$TAP"
brew install --formula "$TAP/moneybin"
brew test "$TAP/moneybin"

prefix="$(brew --prefix)"
libexec="$(brew --prefix moneybin)/libexec"
if [ "$(uname -s)" = Darwin ]; then
  echo "==> Homebrew left the remote-access programs unchanged"
  "$libexec/bin/python" -I "$SCRIPTS/check_remote_bundle.py"
fi
# The headless keyring smoke_install.sh selects; a real user has a desktop one.
uv pip install --quiet --python "$libexec/bin/python" keyrings.alt
INSTALLED_VENV="$libexec" "$SCRIPTS/smoke_install.sh"

cd "$WORK_DIR"
export MONEYBIN_HOME="$WORK_DIR/moneybin-home"

echo "==> AI client config survives a brew upgrade"
"$prefix/bin/moneybin" mcp install --client claude-desktop --print > mcp.json
grep -F "\"$prefix/bin/moneybin\"" mcp.json

echo "==> scheduled sync launcher survives a brew upgrade"
launcher="$("$libexec/bin/python" -c '
from moneybin.services.sync_schedule_native import resolve_schedule_launcher
print(*resolve_schedule_launcher())')"
test "$launcher" = "$prefix/opt/moneybin/bin/moneybin"

echo "==> uninstall keeps the user's data"
brew uninstall --formula "$TAP/moneybin"
test -d "$MONEYBIN_HOME/profiles/demo"
brew untap "$TAP"

echo "==> Homebrew smoke test passed."
