"""Build the Mac wheel from synthetic programs without Go or a network."""

import hashlib
import os
import shutil
import struct
import subprocess  # noqa: S404  # installs a synthetic wheel and runs the launcher
import zipfile
from pathlib import Path

import pytest

from moneybin.mcp.remote import release_pins
from scripts import build_mac_wheel

PROGRAMS = ("caddy", "moneybin-guardian", "pocket-id", "tailscale", "tailscaled")


def _write_programs(directory: Path) -> None:
    for name in PROGRAMS:
        (directory / name).write_bytes(b"synthetic " + name.encode())


@pytest.fixture
def plain_wheel(tmp_path: Path) -> Path:
    path = tmp_path / "moneybin_finance-1.0-py3-none-any.whl"
    info = "moneybin_finance-1.0.dist-info"
    files = {
        "moneybin/__init__.py": "",
        f"{info}/METADATA": "Metadata-Version: 2.1\nName: moneybin-finance\nVersion: 1.0\n",
        f"{info}/WHEEL": "Wheel-Version: 1.0\nRoot-Is-Purelib: true\nTag: py3-none-any\n",
    }
    with zipfile.ZipFile(path, "w") as wheel:
        for name, text in files.items():
            wheel.writestr(name, text)
        wheel.writestr(
            f"{info}/RECORD",
            "".join(f"{name},,\n" for name in files) + f"{info}/RECORD,,\n",
        )
    return path


def test_installed_programs_are_executable_and_unchanged(
    plain_wheel: Path, tmp_path: Path
) -> None:
    programs = tmp_path / "programs"
    programs.mkdir()
    _write_programs(programs)
    wheel = build_mac_wheel.write_wheel(plain_wheel, programs, tmp_path)
    assert wheel.name == "moneybin_finance-1.0-py3-none-macosx_13_0_arm64.whl"

    site = tmp_path / "site"
    subprocess.run(  # noqa: S603  # fixed argv
        [  # noqa: S607  # uv is the project's required tool
            "uv",
            "pip",
            "install",
            "--offline",
            "--no-deps",
            "--target",
            site,
            "--python-platform",
            "aarch64-apple-darwin",
            wheel,
        ],
        check=True,
        capture_output=True,
    )
    native = site / build_mac_wheel.NATIVE
    for name in PROGRAMS:
        assert (native / name).read_bytes() == b"synthetic " + name.encode()
        assert os.access(native / name, os.X_OK)
        assert not (native / name).stat().st_mode & 0o022
    assert (native / "licenses" / "tailscale.txt").is_file()


def test_same_inputs_give_the_same_wheel(plain_wheel: Path, tmp_path: Path) -> None:
    programs = tmp_path / "programs"
    programs.mkdir()
    _write_programs(programs)
    wheel = build_mac_wheel.write_wheel(plain_wheel, programs, tmp_path)
    first = wheel.read_bytes()
    build_mac_wheel.write_wheel(plain_wheel, programs, tmp_path)
    assert wheel.read_bytes() == first
    # Two builds in the same two seconds would hide a clock-dependent entry.
    with zipfile.ZipFile(plain_wheel) as source, zipfile.ZipFile(wheel) as built:
        copied = {item.filename: item.date_time for item in source.infolist()}
        for item in built.infolist():
            assert item.date_time in {(1980, 1, 1, 0, 0, 0), copied.get(item.filename)}
        record = built.getinfo("moneybin_finance-1.0.dist-info/RECORD")
        assert record.date_time == (1980, 1, 1, 0, 0, 0)


def test_build_refuses_programs_that_are_not_pinned(
    plain_wheel: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(build_mac_wheel, "collect_programs", _write_programs)
    output = tmp_path / "out"
    with pytest.raises(ValueError, match="pocket-id"):
        build_mac_wheel.build(plain_wheel, output, tmp_path / "programs")
    assert not output.exists()


def test_build_collects_only_when_the_kept_programs_are_not_pinned(
    plain_wheel: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    collected: list[Path] = []

    def collect(directory: Path) -> None:
        collected.append(directory)
        _write_programs(directory)

    monkeypatch.setattr(build_mac_wheel, "collect_programs", collect)
    pins = {
        name: hashlib.sha256(b"synthetic " + name.encode()).hexdigest()
        for name in PROGRAMS
    }
    monkeypatch.setattr(release_pins, "GUARDIAN_SHA256", pins.pop("moneybin-guardian"))
    monkeypatch.setattr(release_pins, "COMPANION_SHA256", pins)
    programs = tmp_path / "programs"

    build_mac_wheel.build(plain_wheel, tmp_path / "first", programs)
    build_mac_wheel.build(plain_wheel, tmp_path / "second", programs)
    assert len(collected) == 1

    (programs / "caddy").write_bytes(b"changed")
    build_mac_wheel.build(plain_wheel, tmp_path / "third", programs)
    assert len(collected) == 2


def test_committed_guardian_digest_matches_its_source() -> None:
    source = build_mac_wheel.PACKAGING / "moneybin-guardian"
    assert (
        hashlib.sha256(source.read_bytes()).hexdigest() == release_pins.GUARDIAN_SHA256
    )


def _mach_o(names: list[str]) -> bytes:
    """Lay out names back to back, as Go does, with one record for each."""
    base = 0x100000000
    text = "".join(names).encode()
    text += b"\0" * (-len(text) % 8)
    header = 32 + 2 * 72
    records = b""
    offset = header
    for name in names:
        # Bit 51 stands for the linker's fixup flags.
        records += struct.pack("<2Q", (base + offset) | 1 << 51, len(name))
        offset += len(name)

    def segment(name: bytes, address: int, start: int, size: int) -> bytes:
        return struct.pack(
            "<2I16s4Q4I", 0x19, 72, name, address, size, start, size, 0, 0, 0, 0
        )

    data_at = header + len(text)
    return (
        struct.pack("<8I", 0xFEEDFACF, 0x0100000C, 0, 2, 2, 144, 0, 0)
        + segment(b"__TEXT", base, 0, data_at)
        + segment(b"__DATA_CONST", base + data_at, data_at, len(records))
        + text
        + records
    )


def test_lists_exact_browser_files() -> None:
    root = "dist/_app/immutable/"
    program = _mach_o([
        root + "chunks/",
        root + "chunks/b.js",
        root + "chunks/b.js.br",
        root + "chunks/b.js.gz",
        root + "assets/a.css",
        "dist/index.html-and-longer",
    ])
    assert build_mac_wheel.embedded_assets(program) == (
        "/_app/immutable/assets/a.css",
        "/_app/immutable/chunks/b.js",
    )


def test_missing_web_files_stop_the_build() -> None:
    with pytest.raises(ValueError, match="not found"):
        build_mac_wheel.embedded_assets(_mach_o(["dist/index.html-and-longer"]))


def test_guardian_uses_only_its_own_environment(tmp_path: Path) -> None:
    env_dir = tmp_path / "an env"
    native = env_dir / "lib/python3.13/site-packages" / build_mac_wheel.NATIVE
    native.mkdir(parents=True)
    guardian = native / "moneybin-guardian"
    shutil.copyfile(build_mac_wheel.PACKAGING / "moneybin-guardian", guardian)
    guardian.chmod(0o755)
    python = env_dir / "bin/python"
    python.parent.mkdir()
    python.write_text('#!/bin/sh\nprintf "%s\\n" "$0" "$@"\n')
    python.chmod(0o755)
    result = subprocess.run(  # noqa: S603  # the launcher under test
        [guardian, "end point", "digest"],
        check=True,
        capture_output=True,
        text=True,
        env={},
    )
    assert result.stdout.splitlines() == [
        str(python),
        "-I",
        "-m",
        "moneybin.mcp.remote.native_session",
        "end point",
        "digest",
    ]
