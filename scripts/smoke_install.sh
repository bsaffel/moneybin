#!/usr/bin/env bash
#
# Clean-install smoke test: prove a built wheel actually runs the real user
# path once installed.
#
# Why this runs from a directory OUTSIDE the checkout: when the working
# directory is the repo, Python and every resource lookup can resolve through
# the source tree, so a wheel that ships none of its SQL schema, migrations,
# SQLMesh models or seed data still "works". That is exactly the defect this
# guard exists to catch — it is invisible to the normal test suite, which
# always runs inside the repo against the locked dependency set. Installing
# into a venv with no repo on sys.path and running from elsewhere is the only
# way to exercise what a `pip install moneybin-finance` user actually gets.
#
# Usage:
#   scripts/smoke_install.sh [DIST_DIR]
#
#   DIST_DIR   Directory holding exactly one py3-none-any wheel. Default: ./dist
#              (may also be passed as the DIST_DIR environment variable)
#   INSTALLED_VENV
#              Venv that already holds MoneyBin and keyrings.alt, such as the
#              one Homebrew makes. Skips the install; DIST_DIR is not read.
#   WORK_DIR   Scratch directory to install and run in. Must be outside the
#              repo. Default: a fresh mktemp -d. CI passes $RUNNER_TEMP.
#
# Called by .github/workflows/ci.yml on every PR and by the release workflow
# across its OS x Python matrix — one definition of "does the wheel work", so
# the release matrix cannot drift from the PR guard.

set -euo pipefail

DIST_DIR="${1:-${DIST_DIR:-dist}}"
WORK_DIR="${WORK_DIR:-$(mktemp -d)}"

mkdir -p "$WORK_DIR"
WORK_DIR="$(cd "$WORK_DIR" && pwd)"

if [ -n "${INSTALLED_VENV:-}" ]; then
  VENV="$INSTALLED_VENV"
else
  # Resolve to an absolute path before leaving the repo, or the wheel becomes
  # unfindable the moment we cd away.
  DIST_DIR="$(cd "$DIST_DIR" && pwd)"

  shopt -s nullglob
  wheels=("$DIST_DIR"/moneybin_finance-*-py3-none-any.whl)
  shopt -u nullglob

  if [ "${#wheels[@]}" -ne 1 ]; then
    echo "Expected exactly one wheel in $DIST_DIR, found ${#wheels[@]}" >&2
    printf '  %s\n' "${wheels[@]}" >&2
    exit 1
  fi
  WHEEL="${wheels[0]}"

  VENV="$WORK_DIR/smoke-venv"
  echo "==> Installing $(basename "$WHEEL") into a clean venv at $VENV"

  # --seed provides pip: this venv stands in for a user's environment, so the
  # wheel goes in with pip exactly as a real `pip install moneybin-finance` would. That
  # is not a violation of the project's uv-only rule, which governs project
  # tooling, not the simulated user.
  uv venv --seed --clear "$VENV"

  # keyrings.alt is the headless keyring backend. SecretStore.set_key raises
  # SecretStorageUnavailableError when no OS keyring exists and its own error
  # message names keyrings.alt as the fix, so this is the documented path for a
  # machine with no desktop keyring — not a test-only shim.
  "$VENV/bin/pip" install --quiet "$WHEEL" keyrings.alt
fi

MB="$VENV/bin/moneybin"

# Everything below runs from OUTSIDE the checkout (see header).
cd "$WORK_DIR"

export MONEYBIN_HOME="$WORK_DIR/moneybin-home"
export PYTHON_KEYRING_BACKEND="keyrings.alt.file.PlaintextKeyring"
# Pin the plaintext keyring's store into the scratch dir so the smoke run stays
# hermetic and never touches the real user's (or the runner's) keyring data.
export XDG_DATA_HOME="$WORK_DIR/xdg-data"

echo "==> moneybin --version"
"$MB" --version

# demo exercises the resources the wheel must actually ship: profile creation
# (SQL schema + migrations), the SQLMesh transform (models), and seed/synthetic
# data. A wheel missing any of them fails here.
echo "==> moneybin demo --persona basic"
"$MB" demo --persona basic | tee "$WORK_DIR/demo-receipt.txt"

# A user has the installed `moneybin` on PATH, so run each suggestion as printed.
grep -o 'moneybin --profile demo .*' "$WORK_DIR/demo-receipt.txt" \
  > "$WORK_DIR/demo-suggestions.txt"
while IFS= read -r suggestion; do
  echo "==> $suggestion"
  answer="$(PATH="$VENV/bin:$PATH" bash -c "$suggestion" < /dev/null)"
  echo "$answer"
  if grep -qE 'has no rows|No rows matched' <<< "$answer"; then
    echo "The demo suggested a command with no answer: $suggestion" >&2
    exit 1
  fi
done < "$WORK_DIR/demo-suggestions.txt"

echo "==> installed wheel categorization merchant learning"
"$VENV/bin/python" - "$WORK_DIR/merchant-learning-proposal.json" <<'PY'
import json
import sys
from datetime import date
from decimal import Decimal

from moneybin.config import set_current_profile
from moneybin.database import get_database
from moneybin.services.transaction_service import TransactionService

proposal_path = sys.argv[1]
set_current_profile("demo")
with get_database(read_only=False) as db:
    account_id = db.execute(
        "SELECT account_id FROM core.dim_accounts ORDER BY account_id LIMIT 1"
    ).fetchone()[0]
    result = TransactionService(db).create_manual_batch(
        [{
            "account": account_id,
            "amount": Decimal("-12"),
            "transaction_date": date(2026, 1, 1),
            "description": "SMOKE MERCHANT LEARNING",
        }],
        actor="smoke",
    )
    transaction_id = result.results[0].transaction_id

with open(proposal_path, "w", encoding="utf-8") as proposal_file:
    json.dump([{
        "transaction_id": transaction_id,
        "category": "Food & Drink",
        "canonical_merchant_name": "Smoke Merchant",
    }], proposal_file)
PY
"$MB" transform apply
"$MB" transactions categorize commit-from-file \
  "$WORK_DIR/merchant-learning-proposal.json" --output json
"$VENV/bin/python" - <<'PY'
from moneybin.config import set_current_profile
from moneybin.database import get_database

set_current_profile("demo")
with get_database(read_only=True) as db:
    merchants = db.execute(
        "SELECT canonical_name FROM app.user_merchants "
        "WHERE canonical_name = 'Smoke Merchant'"
    ).fetchall()
assert merchants == [("Smoke Merchant",)]
PY

echo "==> moneybin system doctor"
"$MB" system doctor

echo "==> Smoke test passed: the installed wheel runs the real user path."
