#!/usr/bin/env bash
#
# Build every file a release publishes: the sdist, the wheel for any platform,
# the Apple silicon wheel with the remote-access programs, the hash-locked
# dependency list, and the Homebrew formula that installs them. Needs Go.
#
# Usage: scripts/build_release.sh [DIST_DIR]   (default: ./dist)

set -euo pipefail

DIST_DIR="${1:-dist}"

uv build --out-dir "$DIST_DIR"
scripts_dir="$(dirname "${BASH_SOURCE[0]}")"
wheels=("$DIST_DIR"/moneybin_finance-*.whl)
if [ "${#wheels[@]}" -ne 1 ]; then
  echo "Expected one MoneyBin wheel in $DIST_DIR, found ${#wheels[@]}. Empty it first." >&2
  exit 1
fi
wheel="$(basename "${wheels[0]}")"
version="$(cut -d- -f2 <<< "$wheel")"
uv run python "$scripts_dir/build_mac_wheel.py" build \
  --wheel "${wheels[0]}" --out-dir "$DIST_DIR"
uv export --quiet --frozen --no-dev --extra remote --no-emit-project --no-header \
  --format requirements-txt \
  --output-file "$DIST_DIR/moneybin_finance-$version-requirements.txt" > /dev/null
uv run --no-project --python 3.12 "$scripts_dir/render_homebrew_formula.py" \
  --dist "$DIST_DIR" --output "$DIST_DIR/moneybin.rb"
