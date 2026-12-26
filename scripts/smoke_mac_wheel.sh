#!/usr/bin/env bash
#
# Install a Mac wheel and prove its remote-access programs work as installed.
# No session starts: nothing signs in, opens a port or reads a profile.
#
# Usage: scripts/smoke_mac_wheel.sh WHEEL   (Apple silicon macOS only)
#   WORK_DIR   Scratch directory outside the repo. Default: a fresh mktemp -d.

set -euo pipefail

SCRIPTS="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WHEEL="$(cd "$(dirname "$1")" && pwd)/$(basename "$1")"
WORK_DIR="${WORK_DIR:-$(mktemp -d)}"
VENV="$WORK_DIR/mac-wheel-venv"

mkdir -p "$WORK_DIR"
cd "$WORK_DIR"
uv venv --quiet --clear "$VENV"
uv pip install --quiet --python "$VENV/bin/python" "moneybin-finance[remote] @ file://$WHEEL"

echo "==> Installed programs match the release digests"
"$VENV/bin/python" -I "$SCRIPTS/check_remote_bundle.py"

native="$("$VENV/bin/python" -Ic '
import moneybin.mcp.remote, pathlib
print(pathlib.Path(moneybin.mcp.remote.__file__).parent / "native")')"

echo "==> Programs are signed and run on this Mac"
for name in tailscale tailscaled caddy pocket-id; do
  codesign --verify --strict "$native/$name"
  codesign --display --verbose=2 "$native/$name" 2>&1 | grep -E '^(Authority|Signature|TeamIdentifier)=' | sed "s/^/$name: /"
  # Homebrew rewrites, and so breaks the digest of, a program whose links are
  # not absolute system paths.
  if otool -L "$native/$name" | tail -n +2 | grep -vE '^[[:space:]]+/(usr/lib|System)/'; then
    echo "$name links outside the system" >&2
    exit 1
  fi
done
"$native/tailscale" version | grep -x '1\.104\.5'
"$native/tailscaled" --version | grep -x '1\.104\.5'
"$native/caddy" version | grep -F 'v2.11.9'
"$native/pocket-id" version | grep -F '3.2.0'

echo "==> The guardian reaches a waiting caller"
"$VENV/bin/python" -I - <<'EOF'
import subprocess

from moneybin.mcp.remote.caller import guardian_executable
from moneybin.mcp.remote.guardian_job import rendezvous

with rendezvous() as (endpoint, accept):
    guardian = subprocess.Popen(
        [guardian_executable(), endpoint, "0" * 64], env={"PATH": "/nonexistent"}
    )
    accept().close()
    assert guardian.wait(timeout=30) == 1, "guardian accepted an empty request"
EOF

echo "==> Mac wheel smoke test passed."
