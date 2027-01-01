"""Native argument serialization, session lifetime, and ownership."""

import plistlib
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import Mock

import pytest

from moneybin.services.sync_schedule_native import ScheduleDefinition

pytestmark = pytest.mark.unit


@pytest.fixture(autouse=True)
def isolate_xdg_config_home(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("XDG_CONFIG_HOME", raising=False)


@pytest.mark.parametrize("setting", [None, "", "relative/config", "custom"])
def test_linux_config_home_paths_and_runner_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, setting: str | None
) -> None:
    from moneybin.services.sync_schedule_native import (
        SystemdScheduleAdapter,
        clean_environment,
    )

    home = tmp_path / "home"
    monkeypatch.setattr("moneybin.services.sync_schedule_native.sys.platform", "linux")
    custom = tmp_path / "config space %literal"
    if setting is not None:
        monkeypatch.setenv(
            "XDG_CONFIG_HOME", str(custom) if setting == "custom" else setting
        )
    adapter = SystemdScheduleAdapter(user_home=home)
    job = make_job(tmp_path).model_copy(update={"mechanism": "systemd"})
    root = custom if setting == "custom" else home / ".config"
    assert adapter.service_path(job) == root / "systemd/user" / f"{job.job_id}.service"
    assert adapter.timer_path(job) == root / "systemd/user" / f"{job.job_id}.timer"
    service = adapter.render(job)[adapter.service_path(job)].decode()
    if setting == "custom":
        assert f'"XDG_CONFIG_HOME={str(custom).replace("%", "%%")}"' in service
        assert clean_environment()["XDG_CONFIG_HOME"] == str(custom)
    else:
        assert "XDG_CONFIG_HOME=" not in service
        assert "XDG_CONFIG_HOME" not in clean_environment()
    assignments = [
        f"HOME={home}",
        "PATH=/usr/bin:/bin:/usr/sbin:/sbin",
        "XDG_RUNTIME_DIR=%t",
        "DBUS_SESSION_BUS_ADDRESS=unix:path=%t/bus",
        *(
            [f"XDG_CONFIG_HOME={str(custom).replace('%', '%%')}"]
            if setting == "custom"
            else []
        ),
        *(
            f"{key}={value}"
            for key, value in job.secret_addressing.environment().items()
        ),
    ]
    prefix = 'ExecStart="/usr/bin/env" "-i" ' + " ".join(
        f'"{arg}"' for arg in assignments
    )
    assert service.split("ExecStart=", 1)[1].startswith(
        prefix.removeprefix("ExecStart=") + ' "/opt/space path/uv" '
    )


@pytest.mark.parametrize("custom", [False, True])
def test_linux_install_preserves_effective_config_home_in_native_commands(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, custom: bool
) -> None:
    import subprocess  # noqa: S404  # compare subprocess constants, no execution

    from moneybin.services.sync_schedule_native import NativeStatus, clean_environment

    config = tmp_path / "config space %literal" if custom else tmp_path / ".config"
    if custom:
        monkeypatch.setenv("XDG_CONFIG_HOME", str(config))
    manager = RemovalManager(tmp_path)
    command = Mock(wraps=manager.run)
    manager.adapter.command = command
    monkeypatch.setattr(
        manager.adapter,
        "inspect",
        Mock(
            side_effect=[
                NativeStatus(False, True, False, False),
                NativeStatus(True, True, True, False),
            ]
        ),
    )
    manager.adapter.install(manager.job)
    assert any(
        call.args[0][0] == "/usr/bin/systemd-analyze" for call in command.call_args_list
    )
    for call in command.call_args_list:
        assert call.kwargs == {
            "capture_output": True,
            "text": True,
            "stdin": subprocess.DEVNULL,
            "env": {
                **clean_environment(),
                "HOME": str(tmp_path),
                "XDG_CONFIG_HOME": str(config),
            },
            "timeout": 30,
            "check": False,
        }


@pytest.mark.parametrize("postcondition", ["unowned", "partial", "inactive"])
def test_linux_install_refuses_unverified_postcondition(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, postcondition: str
) -> None:
    from moneybin.errors import UserError
    from moneybin.services.sync_schedule_native import NativeStatus

    manager = RemovalManager(tmp_path)
    monkeypatch.setattr(
        manager.adapter,
        "inspect",
        Mock(
            side_effect=[
                NativeStatus(False, True, False, False),
                NativeStatus(
                    True,
                    postcondition != "unowned",
                    postcondition != "inactive",
                    False,
                    postcondition == "partial",
                ),
            ]
        ),
    )
    with pytest.raises(UserError, match="could not be verified"):
        manager.adapter.install(manager.job)


class RemovalManager:
    """Model native missing-unit failures and cached definitions without jobs."""

    def __init__(self, tmp_path: Path) -> None:
        """Start with absent native units and a synthetic persistent timestamp."""
        from moneybin.services.sync_schedule_native import SystemdScheduleAdapter

        self.adapter = SystemdScheduleAdapter(user_home=tmp_path, command=self.run)
        self.job = make_job(tmp_path).model_copy(update={"mechanism": "systemd"})
        self.files = self.adapter.render(self.job)
        self.loaded: set[str] = set()
        self.active = False
        self.external = False
        self.persistent = True
        self.fail_final_reload = False
        self.fail_clean = False
        self.omit_service_pid = False
        self.commands: list[list[str]] = []
        self.registration = "disabled"
        self.registration_output: str | None = None
        self.registration_returncode: int | None = None

    def run(self, args: list[str], **kwargs: Any) -> Mock:
        self.commands.append(args)
        operation = args[2] if args[0].endswith("systemctl") else "verify"
        suffix = "timer" if any(arg.endswith(".timer") for arg in args) else "service"
        path = (
            self.adapter.timer_path(self.job)
            if suffix == "timer"
            else self.adapter.service_path(self.job)
        )
        if operation == "show":
            loaded = suffix in self.loaded or path.exists()
            fragment = (
                str(path.parent / "external.service") if self.external else str(path)
            )
            pid = (
                f"MainPID={123 if self.active else 0}\n"
                if suffix == "service" and not self.omit_service_pid
                else ""
            )
            output = (
                f"LoadState={'loaded' if loaded else 'not-found'}\n"
                f"ActiveState={'active' if self.active else 'inactive'}\n"
                f"{pid}"
                f"FragmentPath={fragment if loaded else ''}\nDropInPaths=\n"
                f"NeedDaemonReload={'yes' if loaded and not path.exists() else 'no'}\n"
            )
            return Mock(returncode=0, stdout=output, stderr="")
        if operation == "is-enabled":
            link = path.parent / "graphical-session.target.wants" / path.name
            if self.registration == "other-target":
                link = path.parent / "default.target.wants" / path.name
            state = "enabled-runtime" if self.registration == "runtime" else "enabled"
            return Mock(
                returncode=(
                    self.registration_returncode
                    if self.registration_returncode is not None
                    else 0
                    if self.registration != "disabled"
                    else 1
                ),
                stdout=self.registration_output
                if self.registration_output is not None
                else f"{state}\n  {link}\n"
                if self.registration != "disabled"
                else "disabled\n",
                stderr="",
            )
        if operation == "daemon-reload":
            if self.fail_final_reload and not any(path.exists() for path in self.files):
                self.fail_final_reload = False
                return Mock(returncode=1, stdout="", stderr="synthetic reload failure")
            self.loaded = {path.suffix[1:] for path in self.files if path.exists()}
        if operation in {"disable", "stop", "clean"}:
            if suffix not in self.loaded and not path.exists():
                return Mock(returncode=5, stdout="", stderr="Unit not loaded")
            if operation == "clean":
                if self.fail_clean:
                    return Mock(
                        returncode=1, stdout="", stderr="synthetic clean failure"
                    )
                assert all(
                    path.read_bytes() == content for path, content in self.files.items()
                )
                self.persistent = False
        return Mock(returncode=0, stdout="", stderr="")


@pytest.mark.parametrize(
    "registration",
    ["disabled", "missing-link", "wrong-target", "other-target", "runtime"],
)
def test_linux_active_timer_requires_owned_persistent_graphical_registration(
    tmp_path: Path, registration: str
) -> None:
    manager = RemovalManager(tmp_path)
    for path, content in manager.files.items():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
    manager.active = True
    timer = manager.adapter.timer_path(manager.job)
    link = timer.parent / "graphical-session.target.wants" / timer.name
    if registration != "disabled":
        manager.registration = (
            registration if registration in {"other-target", "runtime"} else "enabled"
        )
    if registration == "wrong-target":
        link.parent.mkdir()
        link.symlink_to(timer.parent / "unrelated.timer")
    status = manager.adapter.inspect(manager.job)
    assert status.partial
    assert status.owned is (registration == "disabled")
    if not status.owned:
        from moneybin.errors import UserError

        with pytest.raises(UserError):
            manager.adapter.remove(manager.job)
        assert all(path.exists() for path in manager.files)
        assert not any("disable" in args for args in manager.commands)


def test_linux_registered_timer_stays_owned_in_inactive_session(tmp_path: Path) -> None:
    manager = RemovalManager(tmp_path)
    for path, content in manager.files.items():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
    manager.registration = "enabled"
    timer = manager.adapter.timer_path(manager.job)
    link = timer.parent / "graphical-session.target.wants" / timer.name
    link.parent.mkdir()
    link.symlink_to(timer)

    def inactive(args: list[str], **kwargs: Any) -> Mock:
        if "is-active" in args:
            return Mock(returncode=3, stdout="inactive", stderr="")
        return manager.run(args, **kwargs)

    manager.adapter.command = inactive
    status = manager.adapter.inspect(manager.job)
    assert status.owned and not status.partial and not status.active


def _owned_systemd_registration(manager: RemovalManager) -> Path:
    for path, content in manager.files.items():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
    timer = manager.adapter.timer_path(manager.job)
    link = timer.parent / "graphical-session.target.wants" / timer.name
    link.parent.mkdir()
    link.symlink_to(timer)
    return link


@pytest.mark.parametrize("indent", [" ", "  ", "    ", "\t", " \t "])
@pytest.mark.parametrize("custom", [False, True])
def test_linux_registration_accepts_indented_exact_target(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, indent: str, custom: bool
) -> None:
    home = tmp_path / "schedule home"
    home.mkdir()
    config = tmp_path / "config space %literal" if custom else home / ".config"
    if custom:
        monkeypatch.setenv("XDG_CONFIG_HOME", str(config))
    manager = RemovalManager(home)
    link = _owned_systemd_registration(manager)
    assert link.parent == config / "systemd/user/graphical-session.target.wants"
    manager.registration = "enabled"
    manager.registration_output = f"enabled\n{indent}{link}\n"

    def inactive(args: list[str], **kwargs: Any) -> Mock:
        if "is-active" in args:
            return Mock(returncode=3, stdout="inactive", stderr="")
        return manager.run(args, **kwargs)

    manager.adapter.command = inactive

    status = manager.adapter.inspect(manager.job)

    assert status.owned and not status.partial


@pytest.mark.parametrize(
    ("output", "returncode"),
    [
        ("enabled\n", 0),
        ("enabled\n  \n", 0),
        ("enabled\n  {link}\n  {link}\n", 0),
        ("enabled\n  {link}\n  {other}\n", 0),
        ("enabled\n  {other}\n", 0),
        ("enabled\n  {link} \n", 0),
        ("enabled\nx{link}\n", 0),
        ("enabled\n  {link}\n", 1),
        ("enabled-runtime\n  {link}\n", 0),
        ("enabled\n  {link}", 0),
    ],
)
def test_linux_registration_refuses_nonexact_target_output(
    tmp_path: Path, output: str, returncode: int
) -> None:
    from moneybin.errors import UserError

    manager = RemovalManager(tmp_path)
    link = _owned_systemd_registration(manager)
    other = link.parent.parent / "default.target.wants" / link.name
    manager.registration = "enabled"
    manager.registration_output = output.format(link=link, other=other)
    manager.registration_returncode = returncode

    status = manager.adapter.inspect(manager.job)

    assert not status.owned and status.partial
    with pytest.raises(UserError):
        manager.adapter.remove(manager.job)
    assert all(
        path.exists() and path.read_bytes() == content
        for path, content in manager.files.items()
    )
    assert not any("disable" in args for args in manager.commands)


def test_linux_indented_target_refuses_invalid_owned_link(tmp_path: Path) -> None:
    from moneybin.errors import UserError

    manager = RemovalManager(tmp_path)
    link = _owned_systemd_registration(manager)
    link.unlink()
    link.symlink_to(link.parent / "unrelated.timer")
    manager.registration = "enabled"
    manager.registration_output = f"enabled\n {link}\n"

    status = manager.adapter.inspect(manager.job)

    assert not status.owned and status.partial
    with pytest.raises(UserError):
        manager.adapter.remove(manager.job)
    assert all(
        path.exists() and path.read_bytes() == content
        for path, content in manager.files.items()
    )
    assert not any("disable" in args for args in manager.commands)


@pytest.mark.parametrize("live_unit", ["timer", "service"])
def test_linux_missing_both_files_with_live_cached_unit_is_partial(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, live_unit: str
) -> None:
    manager = RemovalManager(tmp_path)
    states = [
        {
            "LoadState": "loaded",
            "ActiveState": "active" if suffix == live_unit else "inactive",
            "FragmentPath": str(path),
            "DropInPaths": "",
            # Classification must not depend on the manager noticing file deletion.
            "NeedDaemonReload": "no",
            **(
                {"MainPID": "123" if live_unit == "service" else "0"}
                if suffix == "service"
                else {}
            ),
        }
        for suffix, path in (
            ("timer", manager.adapter.timer_path(manager.job)),
            ("service", manager.adapter.service_path(manager.job)),
        )
    ]
    monkeypatch.setattr(manager.adapter, "_unit_states", Mock(return_value=states))
    status = manager.adapter.inspect(manager.job)
    assert status.present and status.owned
    assert status.partial
    assert not any(path.exists() for path in manager.files)


def test_linux_missing_files_and_absent_manager_units_remain_absent(
    tmp_path: Path,
) -> None:
    manager = RemovalManager(tmp_path)
    status = manager.adapter.inspect(manager.job)
    assert not status.present and not status.partial
    assert status.owned and not status.active and not status.running


def test_linux_remove_recovers_install_failure_before_any_native_file(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manager = RemovalManager(tmp_path)
    with monkeypatch.context() as context:
        context.setattr(
            "moneybin.services.sync_schedule_native.atomic_write",
            Mock(side_effect=OSError("synthetic write failure")),
        )
        with pytest.raises(OSError):
            manager.adapter.install(manager.job)
    manager.adapter.remove(manager.job)
    assert not manager.persistent
    assert not any(path.exists() for path in manager.files)
    assert not any(
        "enable" in args or "start" in args or "restart" in args
        for args in manager.commands
    )


def test_linux_remove_retry_after_unlink_then_reload_failure(tmp_path: Path) -> None:
    from moneybin.errors import UserError

    manager = RemovalManager(tmp_path)
    for path, content in manager.files.items():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
    manager.loaded = {"timer", "service"}
    manager.fail_final_reload = True
    with pytest.raises(UserError):
        manager.adapter.remove(manager.job)
    assert not any(path.exists() for path in manager.files)
    manager.adapter.remove(manager.job)
    assert not manager.persistent
    assert not any(path.exists() for path in manager.files)


@pytest.mark.parametrize("unsafe", ["active", "external", "missing_service_pid"])
def test_linux_absent_file_recovery_refuses_unsafe_loaded_units(
    tmp_path: Path, unsafe: str
) -> None:
    from moneybin.errors import UserError

    manager = RemovalManager(tmp_path)
    manager.loaded = {"timer", "service"}
    manager.active = unsafe == "active"
    manager.external = unsafe == "external"
    manager.omit_service_pid = unsafe == "missing_service_pid"
    with pytest.raises(UserError):
        manager.adapter.remove(manager.job)
    assert manager.persistent
    assert not any(path.exists() for path in manager.files)
    assert not any(
        "disable" in args or "stop" in args or "clean" in args
        for args in manager.commands
    )


def test_linux_failed_recovery_cleanup_retains_exact_definitions(
    tmp_path: Path,
) -> None:
    from moneybin.errors import UserError

    manager = RemovalManager(tmp_path)
    manager.fail_clean = True
    with pytest.raises(UserError):
        manager.adapter.remove(manager.job)
    assert manager.persistent
    assert all(
        path.exists() and path.read_bytes() == content
        for path, content in manager.files.items()
    )


def make_job(tmp_path: Path) -> ScheduleDefinition:
    from moneybin.secrets import (
        ScheduledKeyringConfiguration,
        ScheduledSecretAddressing,
    )
    from moneybin.services.sync_schedule_native import ScheduleDefinition

    return ScheduleDefinition(
        home=str(tmp_path / 'space "quote" %percent\nline'),
        profile="alice",
        profile_id="0123456789ab",
        job_id="com.moneybin.sync." + "a" * 24,
        revision="b" * 32,
        time="09:05",
        mechanism="launchd",
        installed_at=datetime(2026, 10, 18, 8, tzinfo=UTC),
        launcher=("/opt/space path/uv", "run", "--directory", "/opt/repo"),
        secret_addressing=ScheduledSecretAddressing(
            backend="keychain",
            configuration=ScheduledKeyringConfiguration(
                path=str(tmp_path / "keyringrc.cfg"),
                present=False,
                source="default",
                selector=None,
            ),
        ),
    )


@pytest.mark.parametrize(
    "installation", ["persistent", "import-name", "cache", "unresolved"]
)
def test_installed_launcher_binds_current_persistent_tool_console(
    monkeypatch: pytest.MonkeyPatch, installation: str
) -> None:
    from moneybin.errors import UserError
    from moneybin.services import sync_schedule_native as native

    prefixes = {
        "persistent": "/opt/uv-tools/moneybin-finance",
        # uv names the tool environment after the distribution, not the import.
        "import-name": "/opt/uv-tools/moneybin",
        "cache": "/opt/uv-cache/archive-v0/synthetic",
        "unresolved": "/opt/unregistered-venv",
    }
    prefix = prefixes[installation]
    monkeypatch.setattr(native.sys, "prefix", prefix)
    monkeypatch.setattr(native.sys, "executable", f"{prefix}/bin/python")
    monkeypatch.setattr(native, "__file__", f"{prefix}/lib/moneybin/native.py")
    monkeypatch.setattr(native.shutil, "which", Mock(return_value="/opt/uv"))
    monkeypatch.setattr(native, "running_checkout_root", lambda: None)
    monkeypatch.setattr(Path, "exists", Mock(return_value=True))
    monkeypatch.setattr(Path, "is_file", Mock(return_value=True))
    monkeypatch.setattr(native.os, "access", Mock(return_value=True))
    monkeypatch.setattr(
        native.subprocess,
        "run",
        Mock(return_value=Mock(returncode=0, stdout="/opt/uv-tools\n", stderr="")),
    )
    if installation == "persistent":
        assert native.resolve_schedule_launcher() == (f"{prefix}/bin/moneybin",)
    else:
        with pytest.raises(UserError):
            native.resolve_schedule_launcher()


@pytest.mark.parametrize("linked", [True, False])
def test_homebrew_launcher_binds_the_link_that_survives_an_upgrade(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, linked: bool
) -> None:
    from moneybin.errors import UserError
    from moneybin.services import sync_schedule_native as native

    keg = tmp_path / "Cellar/moneybin/0.1.0"
    (keg / "libexec/bin").mkdir(parents=True)
    (keg / "libexec/bin/moneybin").touch()
    (keg / "bin").mkdir()
    (keg / "bin/moneybin").symlink_to("../libexec/bin/moneybin")
    if linked:
        (tmp_path / "opt").mkdir()
        (tmp_path / "opt/moneybin").symlink_to("../Cellar/moneybin/0.1.0")
    monkeypatch.setattr(native.sys, "prefix", str(keg / "libexec"))
    monkeypatch.setattr(native, "running_checkout_root", lambda: None)
    # A brewed install has no uv; tmp_path sits under the refused temporary root.
    monkeypatch.setattr(native.shutil, "which", Mock(return_value=None))

    def durable(args: tuple[str, ...], *_paths: Path) -> tuple[str, ...]:
        return args

    monkeypatch.setattr(native, "_durable", durable)

    if linked:
        console = tmp_path.resolve() / "opt/moneybin/bin/moneybin"
        assert native.resolve_schedule_launcher() == (str(console),)
    else:
        with pytest.raises(UserError):
            native.resolve_schedule_launcher()


def test_checkout_launcher_keeps_canonical_offline_resolution(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from moneybin.services import sync_schedule_native as native

    monkeypatch.setattr(native.shutil, "which", Mock(return_value="/opt/uv"))
    monkeypatch.setattr(native, "running_checkout_root", lambda: Path("/opt/worktree"))
    monkeypatch.setattr(
        native, "canonical_checkout_root", Mock(return_value=Path("/opt/main"))
    )
    monkeypatch.setattr(Path, "exists", Mock(return_value=True))
    assert native.resolve_schedule_launcher() == (
        "/opt/uv",
        "run",
        "--offline",
        "--no-sync",
        "--directory",
        "/opt/main",
        "moneybin",
    )


def test_launchd_is_aqua_daily_and_load_due_check_with_null_streams(
    tmp_path: Path,
) -> None:
    from moneybin.services.sync_schedule_native import LaunchdScheduleAdapter

    adapter = LaunchdScheduleAdapter(user_home=tmp_path)
    job = make_job(tmp_path)
    contents = adapter.render(job)
    payload = plistlib.loads(next(iter(contents.values())))
    assert payload["Label"] == job.job_id
    assert payload["LimitLoadToSessionType"] == "Aqua"
    assert payload["StartCalendarInterval"] == {"Hour": 9, "Minute": 5}
    assert payload["RunAtLoad"] is True
    assert "KeepAlive" not in payload
    assert payload["AbandonProcessGroup"] is False
    assert payload["StandardOutPath"] == "/dev/null"
    assert payload["StandardErrorPath"] == "/dev/null"
    args = payload["ProgramArguments"]
    assert args[:2] == ["/usr/bin/env", "-i"]
    assert args[-9:] == [
        "--home",
        job.home,
        "--profile",
        "alice",
        "sync",
        "schedule",
        "_run",
        "--revision",
        job.revision,
    ]


def test_systemd_units_bind_session_without_starting_it_and_escape_args(
    tmp_path: Path,
) -> None:
    from moneybin.services.sync_schedule_native import SystemdScheduleAdapter

    adapter = SystemdScheduleAdapter(user_home=tmp_path)
    job = make_job(tmp_path).model_copy(update={"mechanism": "systemd"})
    files = adapter.render(job)
    timer = files[adapter.timer_path(job)].decode()
    service = files[adapter.service_path(job)].decode()
    for text in (timer, service):
        assert "Requisite=graphical-session.target\n" in text
        assert "PartOf=graphical-session.target\n" in text
        assert "After=graphical-session.target\n" in text
        assert "Requires=" not in text and "Wants=" not in text
    assert "WantedBy=graphical-session.target\n" in timer
    assert "OnCalendar=*-*-* 09:05:00\n" in timer
    assert "Persistent=true\n" in timer
    assert "WakeSystem=false\n" in timer
    assert "KillMode=control-group\n" in service
    assert "Restart=no\n" in service
    assert "StandardOutput=null\nStandardError=null\n" in service
    assert "%%percent\\nline" in service
    assert '\\"quote\\"' in service
    assert 'ExecStart="/usr/bin/env" "-i"' in service


def test_linux_preserves_session_bus_without_copying_manager_environment(
    tmp_path: Path,
) -> None:
    from moneybin.services.sync_schedule_native import SystemdScheduleAdapter

    adapter = SystemdScheduleAdapter(user_home=tmp_path)
    job = make_job(tmp_path).model_copy(update={"mechanism": "systemd"})
    service = adapter.render(job)[adapter.service_path(job)].decode()
    assert '"XDG_RUNTIME_DIR=%t"' in service
    assert '"DBUS_SESSION_BUS_ADDRESS=unix:path=%t/bus"' in service
    assert "MONEYBIN_" not in service


def test_linux_timer_does_not_cycle_through_basic_and_graphical_targets(
    tmp_path: Path,
) -> None:
    from moneybin.services.sync_schedule_native import SystemdScheduleAdapter

    adapter = SystemdScheduleAdapter(user_home=tmp_path)
    job = make_job(tmp_path).model_copy(update={"mechanism": "systemd"})
    timer = adapter.render(job)[adapter.timer_path(job)].decode()
    # Default timer Before=timers.target -> basic.target -> graphical-session
    # conflicts with this timer's required After=graphical-session.target.
    assert "DefaultDependencies=no\n" in timer
    assert "Conflicts=shutdown.target\n" in timer
    assert "Before=shutdown.target\n" in timer


def test_linux_inactive_session_refused_without_mutation(tmp_path: Path) -> None:
    from moneybin.errors import UserError
    from moneybin.services.sync_schedule_native import SystemdScheduleAdapter

    run = Mock(return_value=Mock(returncode=3, stdout="inactive", stderr=""))
    adapter = SystemdScheduleAdapter(user_home=tmp_path, command=run)
    with pytest.raises(UserError, match="graphical"):
        adapter.install(make_job(tmp_path))
    assert not (tmp_path / ".config/systemd/user").exists()


def test_unmanaged_definition_is_refused(tmp_path: Path) -> None:
    from moneybin.errors import UserError
    from moneybin.services.sync_schedule_native import LaunchdScheduleAdapter

    run = Mock(return_value=Mock(returncode=0, stdout="", stderr=""))
    adapter = LaunchdScheduleAdapter(user_home=tmp_path, command=run)
    job = make_job(tmp_path)
    path = next(iter(adapter.render(job)))
    path.parent.mkdir(parents=True)
    path.write_text("unmanaged")
    assert not adapter.inspect(job).owned
    with pytest.raises(UserError, match="owned"):
        adapter.remove(job)
    assert path.read_text() == "unmanaged"


@pytest.mark.parametrize(
    "drift",
    [
        "none",
        "profile",
        "origin",
        "unknown-format",
        "delimiter",
        "collapsed-list",
        "collapsed-print",
    ],
)
def test_launchd_loaded_binding_must_match_complete_argv_and_origin(
    tmp_path: Path, drift: str
) -> None:
    from moneybin.services.sync_schedule_native import LaunchdScheduleAdapter

    job = make_job(tmp_path)
    adapter = LaunchdScheduleAdapter(user_home=tmp_path)
    path, content = next(iter(adapter.render(job).items()))
    path.parent.mkdir(parents=True)
    path.write_bytes(content)
    payload = plistlib.loads(content)
    arguments: list[str] = payload["ProgramArguments"]
    if drift == "profile":
        arguments[arguments.index("--profile") + 1] = "other"
    if drift == "delimiter":
        arguments.insert(3, '\n\t);\n\t"ProgramArguments" = (\n')
    if drift == "collapsed-list":
        arguments = ['";\n\t\t"'.join(arguments)]
    if drift == "collapsed-print":
        arguments = ["\n\t\t".join(arguments)]
    # Observed legacy list shape: literals are quoted but not escaped, including
    # actual embedded quotes/newlines. It is deliberately not a property list.
    listing = (
        '{\n\t"Program" = "/usr/bin/env";\n'
        f'\t"Label" = "{job.job_id}";\n\t"ProgramArguments" = (\n'
        + "".join(f'\t\t"{arg}";\n' for arg in arguments)
        + "\t);\n};\n"
    )
    if drift == "unknown-format":
        listing = "unknown new launchctl output"
    origin = path if drift != "origin" else tmp_path / "external.plist"

    printed = (
        f"job = {{\n\tpath = {origin}\n\targuments = {{\n"
        + "".join(f"\t\t{arg}\n" for arg in arguments)
        + "\t}\n}\n"
    )

    def run(args: list[str], **kwargs: object) -> Mock:
        stdout = listing if "list" in args else printed
        return Mock(returncode=0, stdout=stdout, stderr="")

    adapter.command = run
    assert adapter.inspect(job).owned is (drift == "none")


def test_linux_remove_cleans_persistent_timestamp_before_unlink(tmp_path: Path) -> None:
    from moneybin.services.sync_schedule_native import SystemdScheduleAdapter

    commands: list[list[str]] = []

    def run(args: list[str], **kwargs: object) -> Mock:
        commands.append(args)
        if "is-enabled" in args:
            return Mock(returncode=1, stdout="disabled\n", stderr="")
        if "show" in args:
            return Mock(
                returncode=0, stdout="ActiveState=inactive\nMainPID=0\n", stderr=""
            )
        return Mock(returncode=0, stdout="", stderr="")

    adapter = SystemdScheduleAdapter(user_home=tmp_path, command=run)
    job = make_job(tmp_path).model_copy(update={"mechanism": "systemd"})
    for path, content in adapter.render(job).items():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
    adapter.remove(job)
    assert [
        "/usr/bin/systemctl",
        "--user",
        "clean",
        "--what=state",
        job.job_id + ".timer",
    ] in commands
    assert not adapter.timer_path(job).exists()
    assert not adapter.service_path(job).exists()
