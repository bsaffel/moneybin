"""Check the Mac release inventory without launching any packaged code."""

import hashlib
from pathlib import Path
from unittest.mock import patch

import pytest

from moneybin.mcp.remote import caller, native_session
from moneybin.mcp.remote.guardian_job import HandoffError

COMPANIONS = ("tailscale", "tailscaled", "pocket-id", "caddy")
ASSET = "/_app/immutable/entry/start.synthetic.js"


@pytest.fixture
def bundle(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    directory = tmp_path / "native"
    directory.mkdir(mode=0o755)
    pins: dict[str, str] = {}
    for name in (*COMPANIONS, "moneybin-guardian"):
        path = directory / name
        path.write_bytes(("synthetic " + name).encode())
        path.chmod(0o755)
        pins[name] = hashlib.sha256(path.read_bytes()).hexdigest()
    monkeypatch.setattr(caller, "__file__", str(tmp_path / "caller.py"))
    monkeypatch.setattr(native_session, "__file__", str(tmp_path / "native_session.py"))
    monkeypatch.setattr(caller, "GUARDIAN_SHA256", pins.pop("moneybin-guardian"))
    monkeypatch.setattr(native_session, "COMPANION_SHA256", pins)
    monkeypatch.setattr(native_session, "POCKET_ASSETS", (ASSET,))
    return directory


@pytest.mark.parametrize("name", [*COMPANIONS, "moneybin-guardian"])
@pytest.mark.parametrize(
    "case", ["missing", "changed", "link", "empty", "not-executable"]
)
def test_rejects_broken_payload(bundle: Path, name: str, case: str) -> None:
    from scripts.check_remote_bundle import main

    binary = bundle / name
    if case in {"missing", "link"}:
        moved = binary.rename(bundle.parent / name)
        if case == "link":
            binary.symlink_to(moved)
    elif case == "not-executable":
        binary.chmod(0o644)
    elif case == "empty":
        binary.write_bytes(b"")
        digest = hashlib.sha256(b"").hexdigest()
        if name == "moneybin-guardian":
            with patch.object(caller, "GUARDIAN_SHA256", digest):
                assert main() == 1
            return
        native_session.COMPANION_SHA256[name] = digest
    else:
        binary.write_bytes(b"changed")
    assert main() == 1


def test_untrusted_directory_blocks_launch(bundle: Path) -> None:
    bundle.chmod(0o777)
    with pytest.raises(HandoffError):
        caller.guardian_executable()


@pytest.mark.parametrize(
    "assets",
    [
        (),
        (ASSET, ASSET),
        ("/api/users",),
        ("/_app/immutable/../admin",),
        ("/_app/immutable/a.js?x",),
    ],
)
def test_bad_release_inventory(
    bundle: Path, assets: tuple[str, ...], monkeypatch: pytest.MonkeyPatch
) -> None:
    from scripts.check_remote_bundle import main

    monkeypatch.setattr(native_session, "POCKET_ASSETS", assets)
    assert main() == 1


def test_checks_all_inputs_without_execution_or_secret_reads(
    bundle: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    from scripts.check_remote_bundle import main

    with (
        patch("subprocess.Popen", side_effect=AssertionError),
        patch("socket.socket", side_effect=AssertionError),
        patch.object(
            native_session.SecretStore, "for_remote", side_effect=AssertionError
        ),
    ):
        assert main() == 0
    out = capsys.readouterr()
    assert "5 executables" in out.out
    assert not out.err
    assert str(bundle) not in out.out


def test_missing_pins_report_incomplete_without_paths(
    bundle: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    from scripts.check_remote_bundle import main

    monkeypatch.setattr(native_session, "COMPANION_SHA256", {})
    monkeypatch.setattr(caller, "GUARDIAN_SHA256", None)
    monkeypatch.setattr(native_session, "POCKET_ASSETS", ())
    assert main() == 1
    out = capsys.readouterr()
    assert all(name in out.err for name in (*COMPANIONS, "moneybin-guardian", "assets"))
    assert str(bundle) not in out.err
