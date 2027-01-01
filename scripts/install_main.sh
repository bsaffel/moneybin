#!/usr/bin/env bash
#
# Install MoneyBin from the newest commit on main, or update to it, on an Apple
# silicon Mac. Includes the remote-access programs. Needs git, uv and Go.
#
# Usage: curl -fsSL https://raw.githubusercontent.com/bsaffel/moneybin/main/scripts/install_main.sh | bash
#        ... | bash -s -- [--bundle] [REF]
#
#   --bundle   Also write the Claude Desktop bundle to ~/Downloads.
#   REF        Another branch, or pull/<number>/head for a pull request.

set -euo pipefail

fail() {
  echo "❌ $1" >&2
  exit 1
}

# One function, so a download cut short runs nothing.
main() {
  local bundle=false ref=main tool source commit version python
  while [ $# -gt 0 ]; do
    case "$1" in
      --bundle) bundle=true ;;
      -*) fail "Unknown option: $1" ;;
      *) ref="$1" ;;
    esac
    shift
  done

  [ "$(uname -sm)" = "Darwin arm64" ] || fail "This installer needs an Apple silicon Mac."
  for tool in git uv go; do
    command -v "$tool" > /dev/null || fail "$tool is missing. Install it with: brew install $tool"
  done

  source="$(mktemp -d)"
  # shellcheck disable=SC2064  # expand now: the variable is local
  trap "rm -rf '$source'" EXIT
  cd "$source"
  echo "==> Downloading $ref"
  git init --quiet
  git fetch --quiet --depth 1 "${MONEYBIN_REPOSITORY:-https://github.com/bsaffel/moneybin}" "$ref"
  git checkout --quiet --detach FETCH_HEAD
  commit="$(git rev-parse --short=9 HEAD)"

  # The commit in the version tells two builds of main apart.
  version="$(uv version --short)+g$commit"
  uv version --quiet --frozen "$version"
  echo "==> Building MoneyBin $version (the first time takes a few minutes)"
  uv build --quiet --wheel --out-dir plain
  uv run --quiet --frozen --no-dev python scripts/build_mac_wheel.py build --wheel plain/*.whl --out-dir mac \
    --programs "$HOME/Library/Caches/moneybin/mac-programs"
  uv export --quiet --frozen --no-dev --extra remote --no-emit-project --no-hashes \
    --output-file requirements.txt > /dev/null

  echo "==> Installing"
  uv tool install --quiet --force --reinstall-package moneybin-finance --python 3.13 \
    --constraints requirements.txt "moneybin-finance[remote] @ file://$(echo "$source"/mac/*.whl)"
  python="$(uv tool dir)/moneybin-finance/bin/python"
  "$python" -I scripts/check_remote_bundle.py

  if [ "$bundle" = true ]; then
    uv run --quiet --frozen --no-dev python scripts/build_mcpb.py --wheel mac/*.whl --out-dir "$HOME/Downloads"
  fi

  tool="$(uv tool dir --bin)/moneybin"
  "$tool" --version
  if [ "$(command -v moneybin || true)" != "$tool" ]; then
    echo "⚠️  Typing 'moneybin' does not start this build. Run 'uv tool update-shell' and open a new terminal, or remove the other MoneyBin." >&2
  fi
  echo "✅ Installed. Restart your AI apps so they start this version."
}

main "$@"
