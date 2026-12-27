#!/usr/bin/env bash
#
# Build every file a release publishes: the sdist and wheel, the hash-locked
# dependency list, and the Homebrew formula that installs both.
#
# Usage: scripts/build_release.sh [DIST_DIR]   (default: ./dist)

set -euo pipefail

DIST_DIR="${1:-dist}"

uv build --out-dir "$DIST_DIR"
wheels=("$DIST_DIR"/moneybin_finance-*.whl)
if [ "${#wheels[@]}" -ne 1 ]; then
  echo "Expected one MoneyBin wheel in $DIST_DIR, found ${#wheels[@]}. Empty it first." >&2
  exit 1
fi
wheel="$(basename "${wheels[0]}")"
version="$(cut -d- -f2 <<< "$wheel")"
uv export --quiet --frozen --no-dev --no-emit-project --no-header \
  --format requirements-txt \
  --output-file "$DIST_DIR/moneybin_finance-$version-requirements.txt" > /dev/null
uv run --no-project --python 3.12 scripts/render_homebrew_formula.py \
  --dist "$DIST_DIR" --output "$DIST_DIR/moneybin.rb"
