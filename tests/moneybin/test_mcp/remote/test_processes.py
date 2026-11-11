"""Synthetic native processes retain profile ownership and stop independently."""

from __future__ import annotations

import os
import signal
import subprocess  # noqa: S404  # synthetic local children only
import sys
import time
from pathlib import Path

import pytest

from moneybin.services.remote_access.supervisor import (
    ProfileOwnership,
    ProfileOwnershipError,
)

pytestmark = pytest.mark.unit


@pytest.mark.parametrize("explicit", [False, True])
def test_child_environment_is_explicit_replacement(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, explicit: bool
) -> None:
    import json

    from moneybin.mcp.remote.processes import OwnedProcess

    monkeypatch.setenv("MONEYBIN_TEST_AMBIENT", "must-not-inherit")
    environment = {"IDENTITY_SECRET": "literal-$value;keep"}
    with ProfileOwnership(tmp_path / "alpha") as owner:
        arguments = [
            "-c",
            "import json,os,pathlib; pathlib.Path('env').write_text(json.dumps({key:os.environ.get(key) for key in ('MONEYBIN_TEST_AMBIENT','IDENTITY_SECRET')}))",
        ]
        if explicit:
            child = OwnedProcess.launch(
                owner, Path(sys.executable), arguments, environment=environment
            )
        else:
            child = OwnedProcess.launch(owner, Path(sys.executable), arguments)
        assert child.process.wait(timeout=5) == 0
        actual = json.loads((owner.state_dir / "env").read_text())
        assert actual["MONEYBIN_TEST_AMBIENT"] is None
        assert actual.get("IDENTITY_SECRET") == (
            environment["IDENTITY_SECRET"] if explicit else None
        )


@pytest.mark.parametrize(
    "environment", [{"bad=key": "x"}, {"key": "nul\x00value"}, {"": "value"}]
)
def test_child_rejects_invalid_environment_without_echoing_values(
    tmp_path: Path, environment: dict[str, str]
) -> None:
    from moneybin.mcp.remote.processes import OwnedProcess, OwnedProcessError

    with ProfileOwnership(tmp_path / "alpha") as owner:
        with pytest.raises(OwnedProcessError, match="environment") as error:
            OwnedProcess.launch(
                owner, Path(sys.executable), ("-c", "pass"), environment=environment
            )
        assert "value" not in str(error.value)


def test_child_runs_in_profile_with_literal_arguments(tmp_path: Path) -> None:
    from moneybin.mcp.remote.processes import OwnedProcess

    with ProfileOwnership(tmp_path / "alpha") as owner:
        child = OwnedProcess.launch(
            owner,
            Path(sys.executable),
            [
                "-c",
                "import pathlib,sys; pathlib.Path('result').write_text(sys.argv[1])",
                "$(touch escaped); literal",
            ],
        )
        assert child.process.wait(timeout=5) == 0
        assert (owner.state_dir / "result").read_text() == "$(touch escaped); literal"
        assert child.process.stdin is None
        assert child.process.stdout is None
        assert child.process.stderr is None


def test_stopping_one_profile_leaves_other_child_running(tmp_path: Path) -> None:
    from moneybin.mcp.remote.processes import OwnedProcess

    with ProfileOwnership(tmp_path / "alpha") as alpha:
        with ProfileOwnership(tmp_path / "beta") as beta:
            first = OwnedProcess.launch(
                alpha, Path(sys.executable), ["-c", "import time; time.sleep(60)"]
            )
            second = OwnedProcess.launch(
                beta, Path(sys.executable), ["-c", "import time; time.sleep(60)"]
            )
            try:
                first.stop(timeout=0.1)
                assert first.process.returncode is not None
                second.check_running()
            finally:
                first.stop(timeout=0.1)
                second.stop(timeout=0.1)


def test_sigterm_ignoring_child_is_killed_and_reaped(tmp_path: Path) -> None:
    from moneybin.mcp.remote.processes import OwnedProcess

    with ProfileOwnership(tmp_path / "alpha") as owner:
        child = OwnedProcess.launch(
            owner,
            Path(sys.executable),
            [
                "-c",
                "import signal,time,pathlib; "
                "signal.signal(signal.SIGTERM,signal.SIG_IGN); "
                "pathlib.Path('ready').touch(); time.sleep(60)",
            ],
        )
        try:
            deadline = time.monotonic() + 5
            while not (owner.state_dir / "ready").exists():
                assert time.monotonic() < deadline
                time.sleep(0.01)
            child.stop(timeout=0.1)
            assert child.process.returncode == -signal.SIGKILL
        finally:
            child.stop(timeout=0.1)


def test_unexpected_successful_exit_is_failure(tmp_path: Path) -> None:
    from moneybin.mcp.remote.processes import OwnedProcess, OwnedProcessError

    with ProfileOwnership(tmp_path / "alpha") as owner:
        child = OwnedProcess.launch(owner, Path(sys.executable), ["-c", "pass"])
        child.process.wait(timeout=5)
        with pytest.raises(OwnedProcessError, match="exited"):
            child.check_running()
        child.stop(timeout=0.1)


@pytest.mark.parametrize("executable", [Path("python"), Path("../python")])
def test_executable_must_be_absolute(tmp_path: Path, executable: Path) -> None:
    from moneybin.mcp.remote.processes import OwnedProcess, OwnedProcessError

    with ProfileOwnership(tmp_path / "alpha") as owner:
        with pytest.raises(OwnedProcessError):
            OwnedProcess.launch(owner, executable, ["-c", "pass"])


@pytest.mark.parametrize("cwd", [Path(".."), Path("../escape"), Path("/private/tmp")])
def test_child_cwd_cannot_escape_profile(tmp_path: Path, cwd: Path) -> None:
    from moneybin.mcp.remote.processes import OwnedProcess, OwnedProcessError

    with ProfileOwnership(tmp_path / "alpha") as owner:
        with pytest.raises(OwnedProcessError):
            OwnedProcess.launch(owner, Path(sys.executable), ["-c", "pass"], cwd=cwd)


def test_child_cwd_rejects_symlink(tmp_path: Path) -> None:
    from moneybin.mcp.remote.processes import OwnedProcess, OwnedProcessError

    with ProfileOwnership(tmp_path / "alpha") as owner:
        (owner.state_dir / "link").symlink_to(tmp_path, target_is_directory=True)
        with pytest.raises(OwnedProcessError):
            OwnedProcess.launch(
                owner, Path(sys.executable), ["-c", "pass"], cwd=Path("link")
            )


def test_only_explicit_fds_are_inherited(tmp_path: Path) -> None:
    from moneybin.mcp.remote.processes import OwnedProcess

    with ProfileOwnership(tmp_path / "alpha") as owner:
        extra = os.open(owner.state_dir / "extra", os.O_CREAT | os.O_RDWR, 0o600)
        os.set_inheritable(extra, True)
        try:
            child = OwnedProcess.launch(
                owner,
                Path(sys.executable),
                [
                    "-c",
                    "import os,sys; os.write(int(sys.argv[1]),b'explicit')",
                    str(extra),
                ],
                pass_fds=(extra,),
            )
            assert child.process.wait(timeout=5) == 0
            child = OwnedProcess.launch(
                owner,
                Path(sys.executable),
                [
                    "-c",
                    "import os,sys; os.write(int(sys.argv[1]),b'leaked')",
                    str(extra),
                ],
            )
            assert child.process.wait(timeout=5) != 0
            assert (owner.state_dir / "extra").read_text() == "explicit"
        finally:
            os.close(extra)


def test_owner_sigkill_does_not_release_surviving_child_lock(tmp_path: Path) -> None:
    state = tmp_path / "alpha"
    script = """
import sys
from pathlib import Path
from moneybin.services.remote_access.supervisor import ProfileOwnership
from moneybin.mcp.remote.processes import OwnedProcess
owner = ProfileOwnership(Path(sys.argv[1]))
child = OwnedProcess.launch(owner, Path(sys.executable),
    ['-c', 'import sys; sys.stdin.read()'], pass_fds=())
print(child.process.pid, flush=True)
sys.stdin.read()
"""
    # The child must stay alive independently of the owner's standard streams.
    script = script.replace(
        "import sys; sys.stdin.read()", "import time; time.sleep(30)"
    )
    owner = subprocess.Popen(  # noqa: S603  # fixed synthetic child program
        [sys.executable, "-c", script, str(state)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    child_pid: int | None = None
    try:
        assert owner.stdout is not None
        child_pid = int(owner.stdout.readline())
        owner.kill()
        owner.communicate(timeout=5)
        with pytest.raises(ProfileOwnershipError):
            ProfileOwnership(state)
    finally:
        if child_pid is not None:
            os.kill(child_pid, signal.SIGKILL)
        if owner.poll() is None:
            owner.kill()
        owner.communicate(timeout=5)
