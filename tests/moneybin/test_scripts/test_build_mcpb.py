"""Tests for scripts.build_mcpb: the Claude Desktop bundle builder."""

import hashlib
import json
import tomllib
import zipfile
from pathlib import Path

import pytest

from moneybin.config import get_base_dir
from moneybin.utils.user_config import normalize_profile_name
from scripts import build_mcpb


@pytest.mark.parametrize(
    ("release", "expected"),
    [
        ("0.1.0", "0.1.0"),
        ("0.1.0rc1", "0.1.0-rc.1"),
        ("1.2.3a4", "1.2.3-alpha.4"),
        ("1.2.3b2", "1.2.3-beta.2"),
        ("0.1.0rc1+main.1a2b3c", "0.1.0-rc.1+main.1a2b3c"),
    ],
)
def test_manifest_version_is_semver(release: str, expected: str) -> None:
    assert build_mcpb.render_manifest(release)["version"] == expected


@pytest.mark.parametrize("version", ["0.1", "0.1.0.dev1", "latest"])
def test_refuses_a_version_that_is_not_a_release(version: str) -> None:
    with pytest.raises(ValueError, match="not a release version"):
        build_mcpb.semver(version)


@pytest.mark.parametrize(
    "name",
    [
        "moneybin-0.1.0-py3-none-macosx_13_0_arm64.whl",
        # Without the remote-access programs.
        "moneybin_finance-0.1.0-py3-none-any.whl",
    ],
)
def test_refuses_any_wheel_but_the_mac_one(name: str) -> None:
    with pytest.raises(ValueError, match="not a MoneyBin wheel for Apple silicon"):
        build_mcpb.wheel_version(Path(name))


def test_manifest_names_only_files_the_bundle_ships() -> None:
    manifest = build_mcpb.render_manifest("0.1.0")
    named = {manifest["server"]["entry_point"], manifest["icon"]}
    named |= {icon["src"] for icon in manifest["icons"]}
    assert named <= set(build_mcpb.SOURCE_FILES)


def test_install_screen_supplies_a_usable_profile_name() -> None:
    manifest = build_mcpb.render_manifest("0.1.0")
    name = manifest["user_config"]["profile_name"]["default"]
    assert normalize_profile_name(name) == name
    assert manifest["server"]["mcp_config"]["env"] == {
        "MONEYBIN_FIRST_PROFILE": "${user_config.profile_name}"
    }


def test_pyproject_takes_moneybin_from_the_bundled_wheel() -> None:
    wheel = "moneybin_finance-0.1.0-py3-none-macosx_13_0_arm64.whl"
    constraints = ["duckdb==2.0.1", "colorama==0.4.6 ; sys_platform == 'win32'"]
    pyproject = tomllib.loads(build_mcpb.render_pyproject("0.1.0", wheel, constraints))
    uv = pyproject["tool"]["uv"]
    assert uv["sources"] == {"moneybin-finance": {"path": wheel}}
    assert uv["constraint-dependencies"] == constraints


def test_ledger_never_lives_inside_the_extension(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Data kept in a directory taken for a checkout would go with the extension."""
    extension = tmp_path / "extension"
    (extension / ".git").mkdir(parents=True)
    (extension / "pyproject.toml").write_text(
        build_mcpb.render_pyproject("0.1.0", "x.whl", [])
    )
    monkeypatch.delenv("MONEYBIN_HOME", raising=False)
    monkeypatch.delenv("MONEYBIN_ENVIRONMENT", raising=False)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.chdir(extension)
    assert get_base_dir() == (tmp_path / "home" / ".moneybin").resolve()


def test_build_is_deterministic_and_ships_the_given_wheel(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fake_uv(*args: str, cwd: Path) -> str:
        if args[0] == "lock":
            (cwd / "uv.lock").write_text("version = 1\n")
            return ""
        return "duckdb==2.0.1\n"

    monkeypatch.setattr(build_mcpb, "_uv", fake_uv)
    wheel = tmp_path / "moneybin_finance-0.1.0rc1-py3-none-macosx_13_0_arm64.whl"
    wheel.write_bytes(b"wheel bytes")

    first = build_mcpb.build(wheel, tmp_path / "a")
    second = build_mcpb.build(wheel, tmp_path / "b")

    assert first.name == "moneybin-0.1.0rc1.mcpb"
    assert (
        hashlib.sha256(first.read_bytes()).digest()
        == hashlib.sha256(second.read_bytes()).digest()
    )
    with zipfile.ZipFile(first) as archive:
        assert set(archive.namelist()) == {
            "manifest.json",
            "pyproject.toml",
            "uv.lock",
            wheel.name,
            *build_mcpb.SOURCE_FILES,
        }
        assert archive.read(wheel.name) == b"wheel bytes"
        assert json.loads(archive.read("manifest.json"))["version"] == "0.1.0-rc.1"
