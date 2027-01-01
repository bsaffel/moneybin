"""Add the remote-access programs to a built MoneyBin wheel for Apple silicon.

``build`` leaves the wheel's Python untouched and refuses any program that does
not match the digests committed in ``release_pins.py``. ``pin`` regenerates that
file after a version change here. Both run on Linux or macOS and need Go.

Tailscale publishes no standalone Mac programs, so it and Caddy are compiled
from their tagged modules, which Go checks against its public checksum database.
Pocket ID is its own signed and notarized release file.
"""

import argparse
import base64
import csv
import hashlib
import io
import os
import re
import shutil
import struct
import subprocess  # noqa: S404  # fixed go, gh and ruff invocations, no shell
import tempfile
import urllib.request
import zipfile
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
PACKAGING = REPO_ROOT / "packaging" / "macos"
PINS = REPO_ROOT / "src/moneybin/mcp/remote/release_pins.py"
NATIVE = "moneybin/mcp/remote/native"
# Go 1.27 programs need macOS 13.
PLATFORM_TAG = "py3-none-macosx_13_0_arm64"

GO_TOOLCHAIN = "go1.27.5"
# The build tags are the ones Caddy's own releases use.
# Without a stamp both projects report an unknown version.
_TAILSCALE_STAMP = (
    "-X tailscale.com/version.shortStamp=1.104.5"
    " -X tailscale.com/version.longStamp=1.104.5"
)
GO_PROGRAMS = (
    ("tailscale", "tailscale.com/cmd/tailscale@v1.104.5", "", _TAILSCALE_STAMP),
    ("tailscaled", "tailscale.com/cmd/tailscaled@v1.104.5", "", _TAILSCALE_STAMP),
    (
        "caddy",
        "github.com/caddyserver/caddy/v2/cmd/caddy@v2.11.9",
        "nobadger,nomysql,nopgx",
        "-X github.com/caddyserver/caddy/v2.CustomVersion=v2.11.9",
    ),
)
POCKET_REPOSITORY = "pocket-id/pocket-id"
POCKET_URL = f"https://github.com/{POCKET_REPOSITORY}/releases/download/v3.2.0/pocket-id_darwin_arm64"

_ASSET_ROOT = b"dist/_app/immutable/"


def collect_programs(directory: Path) -> None:
    """Put the five programs in ``directory``."""
    shutil.copyfile(PACKAGING / "moneybin-guardian", directory / "moneybin-guardian")
    with urllib.request.urlopen(POCKET_URL) as response:
        (directory / "pocket-id").write_bytes(response.read())
    with tempfile.TemporaryDirectory() as scratch:
        for name, package, tags, stamp in GO_PROGRAMS:
            # Everything that can change the output is set here, so any machine
            # produces the bytes that were pinned.
            subprocess.run(  # noqa: S603  # fixed argv
                [  # noqa: S607  # the release job's Go
                    "go",
                    "install",
                    "-trimpath",
                    f"-ldflags=-s -w -buildid= {stamp}",
                    f"-tags={tags}",
                    package,
                ],
                check=True,
                env={
                    **os.environ,
                    "CGO_ENABLED": "0",
                    "GOARCH": "arm64",
                    "GOARM64": "v8.0",
                    "GOEXPERIMENT": "",
                    "GOFLAGS": "",
                    "GOOS": "darwin",
                    "GOPATH": scratch,
                    "GOMODCACHE": _go_module_cache(),
                    "GOSUMDB": "sum.golang.org",
                    "GOTOOLCHAIN": GO_TOOLCHAIN,
                    "GOWORK": "off",
                },
            )
            # Go adds a darwin_arm64 directory only when cross-compiling.
            (built,) = (
                path for path in Path(scratch, "bin").rglob(name) if path.is_file()
            )
            shutil.copyfile(built, directory / name)


def _go_module_cache() -> str:
    return subprocess.run(
        ["go", "env", "GOMODCACHE"],  # noqa: S607  # the release job's Go
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def digests(directory: Path) -> dict[str, str]:
    """Return each program's SHA-256."""
    return {
        path.name: hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted(directory.iterdir())
    }


def embedded_assets(program: bytes) -> tuple[str, ...]:
    """List the immutable web files compiled into a Pocket ID Mac program.

    Go stores each embedded file as a (name pointer, name length, ...) record.
    Reading those records gives exact names; searching the text would not,
    because Go stores names back to back with no separator.
    """
    magic, cpu, _, _, commands = struct.unpack_from("<5I", program)
    if (magic, cpu) != (0xFEEDFACF, 0x0100000C):
        raise ValueError("Pocket ID is not an Apple silicon program.")
    segments: list[tuple[bytes, int, int, int]] = []
    position = 32
    for _ in range(commands):
        command, size = struct.unpack_from("<2I", program, position)
        if command == 0x19:  # LC_SEGMENT_64
            name = program[position + 8 : position + 24].rstrip(b"\0")
            address, _, offset, length = struct.unpack_from(
                "<4Q", program, position + 24
            )
            segments.append((name, address, offset, length))
        position += size

    found: set[str] = set()
    for name, _, offset, length in segments:
        if not name.startswith(b"__DATA"):
            continue
        words = struct.unpack_from(f"<{length // 8}Q", program, offset)
        for pointer, size in zip(words, words[1:], strict=False):
            if not len(_ASSET_ROOT) < size < 512:
                continue
            # The linker keeps fixup flags in a pointer's upper bits.
            target = pointer & ((1 << 36) - 1)
            for _, address, start, span in segments:
                at = start + target - address
                if address <= target < address + span and program.startswith(
                    _ASSET_ROOT, at
                ):
                    found.add(program[at : at + size].decode("ascii"))
    # Directories end in "/". Pocket ID serves the .gz and .br copies under the
    # plain name, so browsers never ask for them.
    assets = tuple(
        sorted(
            path.removeprefix("dist")
            for path in found
            if not path.endswith(("/", ".gz", ".br"))
        )
    )
    if not assets:
        raise ValueError("Pocket ID's embedded web files were not found.")
    return assets


def render_pins(programs: dict[str, str], assets: tuple[str, ...]) -> str:
    """Return the source of ``release_pins.py``."""
    companions = {
        name: digest for name, digest in programs.items() if name != "moneybin-guardian"
    }
    return (
        '"""Digests and web files of the bundled Mac programs.\n\n'
        "Generated by scripts/build_mac_wheel.py pin. Do not edit.\n"
        '"""\n\n'
        f"GUARDIAN_SHA256 = {programs['moneybin-guardian']!r}\n"
        f"COMPANION_SHA256 = {companions!r}\n"
        f"POCKET_ASSETS: tuple[str, ...] = {assets!r}\n"
    )


def write_wheel(source: Path, programs: Path, output_directory: Path) -> Path:
    """Write ``source`` plus the programs as a Mac wheel, reproducibly."""
    match = re.fullmatch(r"(moneybin_finance-[^-]+)-py3-none-any\.whl", source.name)
    if match is None:
        raise ValueError(f"'{source.name}' is not a platform-independent wheel.")
    dist_info = f"{match[1]}.dist-info"
    output = output_directory / f"{match[1]}-{PLATFORM_TAG}.whl"
    with zipfile.ZipFile(source) as wheel, zipfile.ZipFile(output, "w") as target:
        records = {
            row[0]: row
            for row in csv.reader(
                io.StringIO(wheel.read(f"{dist_info}/RECORD").decode())
            )
        }

        def write(name: str, data: bytes, mode: int) -> None:
            # Unlike a bare name, ZipInfo carries a fixed date.
            info = zipfile.ZipInfo(name)
            info.compress_type = zipfile.ZIP_DEFLATED
            info.external_attr = (0o100000 | mode) << 16
            target.writestr(info, data)

        def add(name: str, data: bytes, mode: int) -> None:
            write(name, data, mode)
            digest = base64.urlsafe_b64encode(hashlib.sha256(data).digest())
            records[name] = [
                name,
                "sha256=" + digest.rstrip(b"=").decode(),
                str(len(data)),
            ]

        for item in wheel.infolist():
            if item.filename == f"{dist_info}/WHEEL":
                metadata = wheel.read(item).decode()
                add(
                    item.filename,
                    metadata.replace("py3-none-any", PLATFORM_TAG).encode(),
                    0o644,
                )
            elif item.filename != f"{dist_info}/RECORD":
                target.writestr(item, wheel.read(item))
        for path in sorted(programs.iterdir()):
            add(f"{NATIVE}/{path.name}", path.read_bytes(), 0o755)
        for path in sorted((PACKAGING / "licenses").iterdir()):
            add(f"{NATIVE}/licenses/{path.name}", path.read_bytes(), 0o644)
        text = io.StringIO()
        csv.writer(text, lineterminator="\n").writerows(records.values())
        # The record cannot hold its own digest, so it is written last.
        write(f"{dist_info}/RECORD", text.getvalue().encode(), 0o644)
    return output


def build(source: Path, output_directory: Path, programs: Path) -> Path:
    """Build the Mac wheel from pinned programs only.

    Programs already in ``programs`` are used again. Only their digests decide
    whether they are the right ones, so the directory can come from a cache.
    """
    from moneybin.mcp.remote import release_pins

    pinned = {
        "moneybin-guardian": release_pins.GUARDIAN_SHA256,
        **release_pins.COMPANION_SHA256,
    }
    programs.mkdir(parents=True, exist_ok=True)
    if digests(programs) != pinned:
        collect_programs(programs)
    actual = digests(programs)
    if actual != pinned:
        changed = sorted(
            name for name in {*actual, *pinned} if actual.get(name) != pinned.get(name)
        )
        raise ValueError(f"Not the pinned programs: {', '.join(changed)}.")
    output_directory.mkdir(parents=True, exist_ok=True)
    return write_wheel(source, programs, output_directory)


def pin() -> None:
    """Rewrite ``release_pins.py`` from freshly collected programs."""
    with tempfile.TemporaryDirectory() as directory:
        programs = Path(directory)
        collect_programs(programs)
        pocket = programs / "pocket-id"
        # The digest is only worth committing if Pocket ID's own release
        # workflow produced the file.
        subprocess.run(  # noqa: S603  # fixed argv
            [  # noqa: S607  # gh is preinstalled where this runs
                "gh",
                "attestation",
                "verify",
                str(pocket),
                "--repo",
                POCKET_REPOSITORY,
            ],
            check=True,
        )
        PINS.write_text(
            render_pins(digests(programs), embedded_assets(pocket.read_bytes()))
        )
    subprocess.run(["uv", "run", "ruff", "format", str(PINS)], check=True)  # noqa: S603, S607  # project formatter


def main() -> None:
    """Run ``pin`` or ``build`` from the command line."""
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("pin")
    build_command = commands.add_parser("build")
    build_command.add_argument("--wheel", type=Path, required=True)
    build_command.add_argument("--out-dir", type=Path, required=True)
    build_command.add_argument(
        "--programs",
        type=Path,
        default=REPO_ROOT / "build" / "mac-programs",
        help="Where the programs are kept between builds",
    )
    args = parser.parse_args()
    if args.command == "pin":
        pin()
    else:
        print(build(args.wheel, args.out_dir, args.programs))  # noqa: T201  # script output


if __name__ == "__main__":
    main()
