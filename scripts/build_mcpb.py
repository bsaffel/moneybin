"""Build the Claude Desktop bundle (.mcpb) around one built Mac wheel.

The wheel travels inside the bundle and every dependency is hash-locked to the
version in the repository's uv.lock, so installing never looks MoneyBin up on a
package index and a client restart never changes its version.
"""

import argparse
import json
import re
import shutil
import subprocess  # noqa: S404  # fixed uv invocations, no shell
import sys
import tempfile
import zipfile
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
SOURCE_DIR = REPO_ROOT / "packaging" / "mcpb"

_WHEEL = re.compile(
    r"^moneybin_finance-(?P<version>[^-]+)-py3-none-macosx_\d+_\d+_arm64\.whl$"
)
# A build of an unreleased commit names it after "+", as semver does too.
_VERSION = re.compile(r"^(\d+\.\d+\.\d+)(?:(a|b|rc)(\d+))?(\+[a-z0-9.]+)?$")
_PRERELEASE = {"a": "alpha", "b": "beta", "rc": "rc"}
SOURCE_FILES = {
    "server/main.py": SOURCE_DIR / "server" / "main.py",
    "icon-light.png": SOURCE_DIR / "icon-light.png",
    "icon-dark.png": SOURCE_DIR / "icon-dark.png",
    "LICENSE": REPO_ROOT / "LICENSE",
}

# The project name must not be MoneyBin's own: config.py treats a directory
# declaring that name as a checkout and could keep the user's data in it, where
# removing the extension would delete it.
#
# Intel Macs are absent because cryptography ships no wheel for them, so uv
# refuses up front instead of failing halfway through a Rust build.
_PYPROJECT = """\
[project]
name = "moneybin-claude-desktop"
version = "{version}"
requires-python = ">=3.12,<3.14"
dependencies = ["moneybin-finance[remote]"]

[tool.uv]
package = false
environments = [
    "sys_platform == 'darwin' and platform_machine == 'arm64'",
]
constraint-dependencies = {constraints}

[tool.uv.sources]
moneybin-finance = {{ path = "{wheel}" }}
"""


def semver(version: str) -> str:
    """Return the manifest's semantic version for a PEP 440 release version."""
    match = _VERSION.match(version)
    if match is None:
        raise ValueError(f"'{version}' is not a release version (expected X.Y.Z).")
    release, kind, number, commit = match.groups()
    prerelease = "" if kind is None else f"-{_PRERELEASE[kind]}.{number}"
    return f"{release}{prerelease}{commit or ''}"


def wheel_version(wheel: Path) -> str:
    """Return the version named by a MoneyBin wheel's filename."""
    match = _WHEEL.match(wheel.name)
    if match is None:
        raise ValueError(f"'{wheel.name}' is not a MoneyBin wheel for Apple silicon.")
    return match["version"]


def render_manifest(version: str) -> dict[str, Any]:
    """Return the committed manifest stamped with this release's version."""
    manifest = json.loads((SOURCE_DIR / "manifest.json").read_text())
    manifest["version"] = semver(version)
    return manifest


def render_pyproject(version: str, wheel_name: str, constraints: list[str]) -> str:
    """Return the bundle's pyproject, holding dependencies to ``constraints``."""
    return _PYPROJECT.format(
        version=version,
        wheel=wheel_name,
        # A JSON array of strings is also a valid TOML array.
        constraints=json.dumps(constraints, indent=4),
    )


def write_archive(staged: Path, output: Path) -> None:
    """Zip ``staged`` so that equal contents always give equal bytes."""
    with zipfile.ZipFile(output, "w") as archive:
        for path in sorted(p for p in staged.rglob("*") if p.is_file()):
            info = zipfile.ZipInfo(path.relative_to(staged).as_posix())
            info.compress_type = zipfile.ZIP_DEFLATED
            info.external_attr = 0o100644 << 16
            archive.writestr(info, path.read_bytes())


def _uv(*args: str, cwd: Path) -> str:
    return subprocess.run(  # noqa: S603  # fixed uv argv, no shell
        ["uv", *args],  # noqa: S607  # uv is the project's required tool on PATH
        cwd=cwd,
        check=True,
        stdout=subprocess.PIPE,
        text=True,
    ).stdout


def locked_dependencies() -> list[str]:
    """Return the repository's locked runtime dependencies as requirements."""
    exported = _uv(
        "export",
        "--frozen",
        "--no-dev",
        "--extra",
        "remote",
        "--no-emit-project",
        "--no-hashes",
        "--no-annotate",
        "--no-header",
        cwd=REPO_ROOT,
    )
    return [line.strip() for line in exported.splitlines() if line.strip()]


def build(wheel: Path, out_dir: Path) -> Path:
    """Build the bundle for ``wheel`` and return its path."""
    version = wheel_version(wheel)
    manifest = render_manifest(version)
    out_dir.mkdir(parents=True, exist_ok=True)
    output = out_dir / f"moneybin-{version}.mcpb"
    with tempfile.TemporaryDirectory() as scratch:
        staged = Path(scratch)
        shutil.copyfile(wheel, staged / wheel.name)
        for name, source in SOURCE_FILES.items():
            (staged / name).parent.mkdir(exist_ok=True)
            shutil.copyfile(source, staged / name)
        (staged / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
        (staged / "pyproject.toml").write_text(
            render_pyproject(version, wheel.name, locked_dependencies())
        )
        _uv("lock", cwd=staged)
        write_archive(staged, output)
    return output


def main() -> int:
    """Build a bundle from the command line."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wheel", type=Path, required=True)
    parser.add_argument("--out-dir", type=Path, default=Path("dist-mcpb"))
    args = parser.parse_args()
    try:
        output = build(args.wheel, args.out_dir)
    except ValueError as e:
        print(f"❌ {e}", file=sys.stderr)  # noqa: T201  # script output
        return 1
    print(f"✅ Built {output}")  # noqa: T201  # script output
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
