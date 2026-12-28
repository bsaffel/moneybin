"""Verify the active MoneyBin Mac package without starting a remote session."""

import sys

from moneybin.mcp.remote import caller, native_session
from moneybin.mcp.remote.guardian_job import HandoffError
from moneybin.mcp.remote.identity import NativeIdentityRecipe


def main() -> int:
    """Use the same embedded digests and asset policy as the two runtime processes."""
    problems: list[str] = []
    try:
        caller.guardian_executable()
    except HandoffError:
        problems.append("moneybin-guardian")
    for name in native_session.COMPANION_NAMES:
        try:
            native_session.verified_companion(name)
        except HandoffError:
            problems.append(name)
    try:
        NativeIdentityRecipe.validate_assets(native_session.POCKET_ASSETS)
    except ValueError:
        problems.append("Pocket ID assets")
    if problems:
        sys.stderr.write(
            "Missing or invalid Mac release inputs include "
            + ", ".join(problems)
            + ".\n"
        )
        return 1
    sys.stdout.write(
        f"Verified {1 + len(native_session.COMPANION_NAMES)} executables and validated {len(native_session.POCKET_ASSETS)} Pocket ID asset paths.\n"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
