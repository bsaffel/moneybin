"""Tests for scripts.render_homebrew_formula: the formula a release publishes."""

import hashlib
from pathlib import Path

import pytest

from scripts.render_homebrew_formula import render_formula


@pytest.fixture
def dist(tmp_path: Path) -> Path:
    (tmp_path / "moneybin_finance-0.2.0rc1-py3-none-any.whl").write_bytes(b"wheel")
    (tmp_path / "moneybin_finance-0.2.0rc1-py3-none-macosx_13_0_arm64.whl").write_bytes(
        b"mac wheel"
    )
    (tmp_path / "moneybin_finance-0.2.0rc1-requirements.txt").write_bytes(b"locked")
    return tmp_path


def test_pins_every_release_file_by_checksum(dist: Path) -> None:
    formula = render_formula(dist)
    release = "https://github.com/bsaffel/moneybin/releases/download/v0.2.0rc1"
    assert f'url "{release}/moneybin_finance-0.2.0rc1-py3-none-any.whl"' in formula
    assert f'url "{release}/moneybin_finance-0.2.0rc1-requirements.txt"' in formula
    assert (
        f'url "{release}/moneybin_finance-0.2.0rc1-py3-none-macosx_13_0_arm64.whl"'
        in formula
    )
    assert f'sha256 "{hashlib.sha256(b"wheel").hexdigest()}"' in formula
    assert f'sha256 "{hashlib.sha256(b"mac wheel").hexdigest()}"' in formula
    assert f'sha256 "{hashlib.sha256(b"locked").hexdigest()}"' in formula


def test_leaves_no_placeholder_behind(dist: Path) -> None:
    formula = render_formula(dist, base_url="file:///dist")
    assert "@BASE_URL@" not in formula
    assert "SHA256@" not in formula
    assert "@VERSION@" not in formula
    assert 'url "file:///dist/moneybin_finance-0.2.0rc1-py3-none-any.whl"' in formula
