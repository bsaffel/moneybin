"""Render the Homebrew formula for the built wheels and their locked requirements.

The release job renders it against the GitHub Release URL and the smoke test
against `file://`, so what a user installs differs from what was tested only in
where the same checksummed files come from.
"""

import argparse
import hashlib
from pathlib import Path

_TEMPLATE = Path(__file__).parent.parent / "packaging/homebrew/moneybin.rb.in"
_RELEASES = "https://github.com/bsaffel/moneybin/releases/download"


def render_formula(dist: Path, base_url: str | None = None) -> str:
    """Return the formula for the release files in dist."""
    (wheel,) = dist.glob("moneybin_finance-*-py3-none-any.whl")
    (mac_wheel,) = dist.glob("moneybin_finance-*-macosx_*_arm64.whl")
    version = wheel.name.split("-")[1]
    requirements = dist / f"moneybin_finance-{version}-requirements.txt"
    values = {
        "BASE_URL": base_url or f"{_RELEASES}/v{version}",
        "VERSION": version,
        "WHEEL": wheel.name,
        "WHEEL_SHA256": _sha256(wheel),
        "MAC_WHEEL": mac_wheel.name,
        "MAC_WHEEL_SHA256": _sha256(mac_wheel),
        "REQUIREMENTS": requirements.name,
        "REQUIREMENTS_SHA256": _sha256(requirements),
    }
    formula = _TEMPLATE.read_text()
    for name, value in values.items():
        formula = formula.replace(f"@{name}@", value)
    return formula


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main() -> None:
    """Write the formula rendered from the command line's dist directory."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dist", type=Path, default=Path("dist"))
    parser.add_argument("--base-url", help="Default: the version's GitHub Release")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    args.output.write_text(render_formula(args.dist, args.base_url))


if __name__ == "__main__":
    main()
