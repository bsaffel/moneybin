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


def test_surviving_child_keeps_stable_profile_fence_after_owner_exit(
    tmp_path: Path,
) -> None:
    import select

    profile = tmp_path / "profiles" / "alpha"
    profile.mkdir(mode=0o700, parents=True)
    state = tmp_path / "old-state"
    read_gate, write_gate = os.pipe()
    read_ready, write_ready = os.pipe()
    script = """
import os, sys
from pathlib import Path
from moneybin.services.remote_access.supervisor import ProfileOwnership
from moneybin.mcp.remote.processes import OwnedProcess
owner = ProfileOwnership(Path(sys.argv[1]), profile_dir=Path(sys.argv[2]))
child = OwnedProcess.launch(owner, Path(sys.executable),
    ['-c', 'import os,sys; os.write(int(sys.argv[2]),b"ready"); os.read(int(sys.argv[1]),1)', sys.argv[3], sys.argv[4]],
    pass_fds=(int(sys.argv[3]),int(sys.argv[4])))
print(child.process.pid, flush=True)
sys.stdin.read(1)
os._exit(0)
"""
    parent = subprocess.Popen(  # noqa: S603  # fixed synthetic local process tree
        [
            sys.executable,
            "-c",
            script,
            str(state),
            str(profile),
            str(read_gate),
            str(write_ready),
        ],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        pass_fds=(read_gate, write_ready),
        text=True,
    )
    os.close(read_gate)
    os.close(write_ready)
    child_pid: int | None = None
    try:
        assert parent.stdout is not None
        assert parent.stdin is not None
        child_pid = int(parent.stdout.readline())
        assert select.select([read_ready], [], [], 5)[0]
        assert os.read(read_ready, 5) == b"ready"
        parent.stdin.write("x")
        parent.stdin.flush()
        assert parent.wait(timeout=5) == 0
        with pytest.raises(ProfileOwnershipError):
            ProfileOwnership(tmp_path / "new-state", profile_dir=profile)
        os.close(write_gate)
        write_gate = -1
        assert select.select([read_ready], [], [], 5)[0]
        assert os.read(read_ready, 1) == b""
        deadline = time.monotonic() + 5
        while True:
            try:
                with ProfileOwnership(tmp_path / "new-state", profile_dir=profile):
                    break
            except ProfileOwnershipError:
                assert time.monotonic() < deadline
                time.sleep(0.01)
    finally:
        if write_gate != -1:
            os.close(write_gate)
        os.close(read_ready)
        if child_pid is not None:
            try:
                os.kill(child_pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        if parent.poll() is None:
            parent.kill()
        parent.communicate(timeout=5)


def test_cancelled_child_registration_reaps_child_before_releasing_profile(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin.mcp.remote.processes import OwnedProcess

    profile = tmp_path / "profiles" / "alpha"
    profile.mkdir(mode=0o700, parents=True)
    children: list[subprocess.Popen[str] | subprocess.Popen[bytes]] = []

    def cancel_registration(
        child: subprocess.Popen[str] | subprocess.Popen[bytes],
    ) -> None:
        children.append(child)
        raise KeyboardInterrupt

    owner = ProfileOwnership(tmp_path / "state", profile_dir=profile)
    monkeypatch.setattr(owner, "register_child", cancel_registration)
    try:
        with pytest.raises(KeyboardInterrupt):
            OwnedProcess.launch(
                owner, Path(sys.executable), ["-c", "import time; time.sleep(60)"]
            )
        assert len(children) == 1
        assert children[0].poll() is not None
    finally:
        for child in children:
            if child.poll() is None:
                child.kill()
            child.wait(timeout=5)
        owner.close()
    with ProfileOwnership(tmp_path / "other-state", profile_dir=profile):
        pass


def test_spawn_failure_does_not_leak_lifetime_duplicate(tmp_path: Path) -> None:
    from moneybin.mcp.remote.processes import OwnedProcess, OwnedProcessError

    profile = tmp_path / "profiles" / "alpha"
    profile.mkdir(mode=0o700, parents=True)
    with ProfileOwnership(tmp_path / "state", profile_dir=profile) as owner:
        with pytest.raises(OwnedProcessError):
            OwnedProcess.launch(owner, tmp_path / "missing", [])
    with ProfileOwnership(tmp_path / "other-state", profile_dir=profile):
        pass
